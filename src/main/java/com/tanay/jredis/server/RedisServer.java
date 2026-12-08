package com.tanay.jredis.server;

import com.tanay.jredis.command.CommandDispatcher;
import com.tanay.jredis.persistence.AofPersistence;
import com.tanay.jredis.protocol.RespEncoder;
import com.tanay.jredis.protocol.RespParser;
import com.tanay.jredis.protocol.RespValue;
import com.tanay.jredis.store.KeyValueStore;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Multi-client TCP Redis server built on Java 21 virtual threads.
 * Supports deadlock-free RESP2 pipelining, inline commands, optional AOF replay/persistence,
 * configurable connection cap ({@code maxClients}), client read timeout ({@code SO_TIMEOUT}),
 * configurable host/port (including ephemeral port {@code 0}), and graceful shutdown.
 */
public final class RedisServer implements AutoCloseable {

    public static final String DEFAULT_HOST = "127.0.0.1";
    public static final int DEFAULT_PORT = 6379;
    public static final int DEFAULT_MAX_CLIENTS = 1024;
    public static final int DEFAULT_CLIENT_SO_TIMEOUT_MS = 300_000;

    private static final int SERVER_BACKLOG = 128;
    private static final long ACCEPT_ERROR_BACKOFF_MS = 50L;
    private static final byte[] MAX_CLIENTS_ERROR =
            "-ERR max number of clients reached\r\n".getBytes(StandardCharsets.US_ASCII);

    private final String host;
    private final int configuredPort;
    private final int maxClients;
    private final int clientSoTimeoutMs;
    private final KeyValueStore store;
    private final AofPersistence aof;
    private final CommandDispatcher dispatcher;
    private final boolean ownsStore;

    private final Object lifecycleLock = new Object();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Set<Socket> activeClients = ConcurrentHashMap.newKeySet();
    private final Semaphore clientPermits;

    private volatile ServerSocket serverSocket;
    private volatile ExecutorService executor;
    private volatile long replayedAofCommands;

    public RedisServer(String host, int port) throws IOException {
        this(host, port, null, DEFAULT_MAX_CLIENTS, DEFAULT_CLIENT_SO_TIMEOUT_MS);
    }

    public RedisServer(String host, int port, Path aofPath) throws IOException {
        this(host, port, aofPath, DEFAULT_MAX_CLIENTS, DEFAULT_CLIENT_SO_TIMEOUT_MS);
    }

    public RedisServer(
            String host,
            int port,
            Path aofPath,
            int maxClients,
            int clientSoTimeoutMs) throws IOException {
        this(
                createAofIfRequested(aofPath),
                host,
                port,
                maxClients,
                clientSoTimeoutMs);
    }

    private RedisServer(
            AofPersistence aof,
            String host,
            int port,
            int maxClients,
            int clientSoTimeoutMs) {
        this(host, port, createStoreSafely(aof), aof, true, maxClients, clientSoTimeoutMs);
    }

    public RedisServer(
            String host,
            int port,
            KeyValueStore store,
            AofPersistence aof,
            boolean ownsStore) {
        this(host, port, store, aof, ownsStore, DEFAULT_MAX_CLIENTS, DEFAULT_CLIENT_SO_TIMEOUT_MS);
    }

    public RedisServer(
            String host,
            int port,
            KeyValueStore store,
            AofPersistence aof,
            boolean ownsStore,
            int maxClients,
            int clientSoTimeoutMs) {
        this.host = Objects.requireNonNull(host, "host must not be null");
        if (port < 0 || port > 65535) {
            if (ownsStore && store != null) {
                store.close();
            }
            safeClose(aof);
            throw new IllegalArgumentException("port must be in range 0..65535, got " + port);
        }
        if (maxClients < 1) {
            if (ownsStore && store != null) {
                store.close();
            }
            safeClose(aof);
            throw new IllegalArgumentException("maxClients must be >= 1, got " + maxClients);
        }
        if (clientSoTimeoutMs < 0) {
            if (ownsStore && store != null) {
                store.close();
            }
            safeClose(aof);
            throw new IllegalArgumentException("clientSoTimeoutMs must be >= 0, got " + clientSoTimeoutMs);
        }
        this.configuredPort = port;
        this.maxClients = maxClients;
        this.clientSoTimeoutMs = clientSoTimeoutMs;
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.aof = aof;
        this.ownsStore = ownsStore;
        this.dispatcher = new CommandDispatcher(store, aof);
        this.clientPermits = new Semaphore(maxClients);
    }

    private static AofPersistence createAofIfRequested(Path aofPath) throws IOException {
        return aofPath != null ? new AofPersistence(aofPath) : null;
    }

    private static KeyValueStore createStoreSafely(AofPersistence aof) {
        try {
            return new KeyValueStore();
        } catch (RuntimeException e) {
            safeClose(aof);
            throw e;
        }
    }

    /**
     * Replays any configured AOF file, binds the listening socket, and starts accepting clients.
     */
    public void start() throws IOException {
        synchronized (lifecycleLock) {
            if (closed.get()) {
                throw new IllegalStateException("Cannot start a closed RedisServer");
            }
            if (running.get()) {
                return;
            }

            if (aof != null) {
                replayedAofCommands = aof.replayAndOpen(dispatcher::replayCommand);
            }

            ServerSocket ss = new ServerSocket();
            try {
                ss.setReuseAddress(true);
                ss.bind(new InetSocketAddress(InetAddress.getByName(host), configuredPort), SERVER_BACKLOG);
            } catch (IOException | RuntimeException e) {
                safeClose(ss);
                throw e;
            }

            this.serverSocket = ss;
            this.executor = Executors.newVirtualThreadPerTaskExecutor();
            this.running.set(true);
            executor.submit(this::acceptLoop);
        }
    }

    public String getHost() {
        return host;
    }

    /**
     * Returns the actual bound TCP port (useful when started with port {@code 0}).
     */
    public int getPort() {
        ServerSocket ss = this.serverSocket;
        return ss != null ? ss.getLocalPort() : configuredPort;
    }

    public int getMaxClients() {
        return maxClients;
    }

    public boolean isRunning() {
        return running.get() && !closed.get();
    }

    public long getReplayedAofCommands() {
        return replayedAofCommands;
    }

    public KeyValueStore store() {
        return store;
    }

    public CommandDispatcher dispatcher() {
        return dispatcher;
    }

    private void acceptLoop() {
        ServerSocket ss = this.serverSocket;
        while (running.get() && ss != null && !ss.isClosed()) {
            Socket client;
            try {
                client = ss.accept();
            } catch (SocketException e) {
                if (!running.get() || ss.isClosed()) {
                    break;
                }
                backoffAfterAcceptError(e);
                continue;
            } catch (IOException e) {
                if (!running.get() || ss.isClosed()) {
                    break;
                }
                backoffAfterAcceptError(e);
                continue;
            }

            if (!clientPermits.tryAcquire()) {
                rejectMaxClients(client);
                continue;
            }

            boolean handedOff = false;
            try {
                client.setTcpNoDelay(true);
                if (clientSoTimeoutMs > 0) {
                    client.setSoTimeout(clientSoTimeoutMs);
                }
                activeClients.add(client);
                if (!running.get()) {
                    continue;
                }
                executor.submit(() -> handleClient(client));
                handedOff = true;
            } catch (IOException | RuntimeException e) {
                if (running.get()) {
                    System.err.println("[JRedis] Client setup error: " + e.getMessage());
                }
            } finally {
                if (!handedOff) {
                    activeClients.remove(client);
                    safeClose(client);
                    clientPermits.release();
                }
            }
        }
    }

    private void backoffAfterAcceptError(IOException e) {
        System.err.println("[JRedis] Accept error: " + e.getMessage());
        try {
            Thread.sleep(ACCEPT_ERROR_BACKOFF_MS);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private static void rejectMaxClients(Socket client) {
        try (Socket s = client) {
            s.setSoTimeout(1000);
            OutputStream out = s.getOutputStream();
            out.write(MAX_CLIENTS_ERROR);
            out.flush();
        } catch (IOException ignored) {
            // Best-effort error reply before closing.
        }
    }

    private void handleClient(Socket socket) {
        dispatcher.onClientConnected();
        try (Socket client = socket;
                BufferedOutputStream out = new BufferedOutputStream(client.getOutputStream(), 8192);
                BufferedInputStream in = new BufferedInputStream(
                        new FlushingInputStream(client.getInputStream(), out), 8192)) {
            RespParser parser = new RespParser(in);

            while (running.get() && !client.isClosed()) {
                RespValue request;
                try {
                    request = parser.readValue();
                } catch (RespParser.ProtocolException e) {
                    RespEncoder.encode(
                            RespValue.Error.of("ERR Protocol error: " + e.getMessage()), out);
                    out.flush();
                    break;
                } catch (SocketTimeoutException e) {
                    // Idle client timed out; flush any pending output and close cleanly.
                    out.flush();
                    break;
                }

                if (request == null) {
                    out.flush();
                    break; // Clean EOF
                }

                CommandDispatcher.DispatchResult result = dispatcher.dispatch(request);
                RespEncoder.encode(result.response(), out);

                if (result.shouldClose()) {
                    out.flush();
                    break;
                }
            }
        } catch (IOException ignored) {
            // Normal client disconnect or server shutdown.
        } finally {
            activeClients.remove(socket);
            dispatcher.onClientDisconnected();
            clientPermits.release();
        }
    }

    @Override
    public void close() {
        synchronized (lifecycleLock) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            running.set(false);

            ServerSocket ss = this.serverSocket;
            if (ss != null) {
                safeClose(ss);
            }

            for (Socket client : activeClients) {
                safeClose(client);
            }
            activeClients.clear();

            ExecutorService exec = this.executor;
            if (exec != null) {
                exec.shutdownNow();
                try {
                    exec.awaitTermination(2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            if (ownsStore) {
                store.close();
            }

            if (aof != null) {
                try {
                    aof.close();
                } catch (IOException e) {
                    System.err.println("[JRedis] Error closing AOF: " + e.getMessage());
                }
            }
        }
    }

    private static void safeClose(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Best-effort shutdown cleanup.
        }
    }

    /**
     * Input stream wrapper placed directly underneath {@link BufferedInputStream}.
     * Flushes any buffered outbound RESP replies right before blocking on the underlying
     * socket when {@code delegate.available() == 0}. This guarantees pipelined batches
     * coalesce efficiently while preventing flush deadlocks on trailing blank lines or
     * fragmented TCP frames.
     */
    private static final class FlushingInputStream extends InputStream {
        private final InputStream delegate;
        private final OutputStream out;

        FlushingInputStream(InputStream delegate, OutputStream out) {
            this.delegate = delegate;
            this.out = out;
        }

        private void flushBeforeBlocking() throws IOException {
            if (delegate.available() == 0) {
                out.flush();
            }
        }

        @Override
        public int read() throws IOException {
            flushBeforeBlocking();
            return delegate.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            flushBeforeBlocking();
            return delegate.read(b, off, len);
        }

        @Override
        public int available() throws IOException {
            return delegate.available();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
