package com.tanay.jredis.server;

import java.net.InetAddress;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/**
 * CLI entrypoint for the JRedis server.
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        String host = RedisServer.DEFAULT_HOST;
        int port = RedisServer.DEFAULT_PORT;
        Path aofPath = null;

        try {
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--help", "-h" -> {
                        printUsage();
                        return;
                    }
                    case "--host" -> {
                        if (i + 1 >= args.length) {
                            throw new IllegalArgumentException("--host requires a value");
                        }
                        host = args[++i];
                    }
                    case "--port" -> {
                        if (i + 1 >= args.length) {
                            throw new IllegalArgumentException("--port requires a value");
                        }
                        String rawPort = args[++i];
                        try {
                            port = Integer.parseInt(rawPort);
                            if (port < 0 || port > 65535) {
                                throw new NumberFormatException("out of range");
                            }
                        } catch (NumberFormatException e) {
                            throw new IllegalArgumentException(
                                    "invalid port '" + rawPort + "' (expected 0..65535)");
                        }
                    }
                    case "--aof" -> {
                        if (i + 1 >= args.length) {
                            throw new IllegalArgumentException("--aof requires a file path");
                        }
                        try {
                            aofPath = Path.of(args[++i]);
                        } catch (InvalidPathException e) {
                            throw new IllegalArgumentException("invalid --aof path: " + e.getMessage());
                        }
                    }
                    default -> throw new IllegalArgumentException("unknown argument '" + arg + "'");
                }
            }
        } catch (IllegalArgumentException e) {
            System.err.println("Error: " + e.getMessage());
            printUsage();
            System.exit(1);
            return;
        }

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        RedisServer server = null;
        try {
            InetAddress bindAddr = InetAddress.getByName(host);
            if (!bindAddr.isLoopbackAddress()) {
                System.err.println("""
                        [JRedis] SECURITY WARNING: Binding to non-loopback address %s.
                        [JRedis] JRedis does not provide authentication or TLS; exposing it on an
                        [JRedis] untrusted network allows unrestricted read/write access to all data."""
                        .formatted(host));
            }

            server = new RedisServer(host, port, aofPath);
            server.start();

            final RedisServer startedServer = server;
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\n[JRedis] Shutting down...");
                startedServer.close();
                shutdownLatch.countDown();
            }, "jredis-shutdown-hook"));

            System.out.printf(
                    "[JRedis] Listening on %s:%d (AOF: %s%s)%n",
                    server.getHost(),
                    server.getPort(),
                    aofPath != null ? aofPath : "disabled",
                    aofPath != null ? ", replayed=" + server.getReplayedAofCommands() : "");

            shutdownLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.err.println("[JRedis] Fatal error: " + e.getMessage());
            System.exit(1);
        } finally {
            if (server != null) {
                server.close();
            }
        }
    }

    private static void printUsage() {
        System.out.println("""
                JRedis — Pure Java 21 RESP2-compatible Redis server

                Usage:
                  java -cp build/main com.tanay.jredis.server.Main [options]

                Options:
                  --host <addr>   Bind address (default: 127.0.0.1)
                  --port <port>   Listening TCP port, 0 for ephemeral (default: 6379)
                  --aof <path>    Enable Append-Only File persistence at <path>
                  --help, -h      Show this help message
                """);
    }
}
