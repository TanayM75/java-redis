package com.tanay.jredis.persistence;

import com.tanay.jredis.protocol.RespEncoder;
import com.tanay.jredis.protocol.RespParser;
import com.tanay.jredis.protocol.RespValue;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * Append-Only File (AOF) persistence storing mutating commands as strict RESP2 arrays.
 * Supports atomic batch appends, startup replay with allowlisted mutating commands,
 * truncated trailing-frame recovery (Redis {@code aof-load-truncated} behavior),
 * symlink rejection, and owner-only POSIX file permissions.
 */
public final class AofPersistence implements AutoCloseable {

    private static final Set<PosixFilePermission> DIR_PERMISSIONS =
            PosixFilePermissions.fromString("rwx------");
    private static final Set<PosixFilePermission> FILE_PERMISSIONS =
            PosixFilePermissions.fromString("rw-------");

    private static final Set<String> ALLOWED_REPLAY_COMMANDS = Set.of(
            "SET", "MSET", "INCR", "DECR", "INCRBY", "APPEND",
            "DEL", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST", "FLUSHDB",
            "LPUSH", "RPUSH", "LPOP", "RPOP",
            "HSET", "HDEL",
            "SADD", "SREM");

    private final Path path;
    private final Object writeLock = new Object();
    private OutputStream out;
    private boolean closed;

    public AofPersistence(Path path) throws IOException {
        Objects.requireNonNull(path, "AOF path must not be null");
        this.path = path.toAbsolutePath().normalize();
        validateTargetPath(this.path);
        ensureParentDirectory(this.path.getParent());
    }

    public Path path() {
        return path;
    }

    /**
     * Replays all persisted RESP2 mutating commands from the AOF file using strict RESP2 mode,
     * truncates any incomplete trailing frame left by a crash, and opens the file for append.
     *
     * @param commandExecutor function executing each replayed command and returning its {@link RespValue}.
     * @return number of commands replayed.
     */
    public long replayAndOpen(Function<List<byte[]>, RespValue> commandExecutor) throws IOException {
        Objects.requireNonNull(commandExecutor, "commandExecutor must not be null");
        synchronized (writeLock) {
            if (closed) {
                throw new IllegalStateException("AofPersistence is already closed");
            }
            validateTargetPath(path);

            long replayed = 0;
            long lastValidOffset = 0;
            boolean truncateNeeded = false;

            if (Files.exists(path, LinkOption.NOFOLLOW_LINKS) && Files.size(path) > 0) {
                try (InputStream in = new BufferedInputStream(Files.newInputStream(path))) {
                    RespParser parser = RespParser.strictResp(in);
                    while (true) {
                        RespValue value;
                        try {
                            value = parser.readValue();
                        } catch (RespParser.ProtocolException e) {
                            if (parser.reachedEof()) {
                                System.err.printf(
                                        "[JRedis] Warning: truncated trailing AOF frame detected at byte offset %d; truncating cleanly.%n",
                                        lastValidOffset);
                                truncateNeeded = true;
                                break;
                            }
                            throw new IOException(
                                    "Corrupt AOF entry at byte offset " + lastValidOffset + ": " + e.getMessage(),
                                    e);
                        }

                        if (value == null) {
                            break;
                        }
                        if (!(value instanceof RespValue.Array array) || array.isNull()) {
                            throw new IOException(
                                    "Corrupt AOF entry at byte offset " + lastValidOffset
                                            + ": expected RESP array, got " + value.getClass().getSimpleName());
                        }
                        List<RespValue> elems = array.elements();
                        if (elems.isEmpty()) {
                            lastValidOffset = parser.bytesConsumed();
                            continue;
                        }

                        List<byte[]> args = new ArrayList<>(elems.size());
                        for (RespValue elem : elems) {
                            if (!(elem instanceof RespValue.BulkString bulk) || bulk.isNull()) {
                                throw new IOException(
                                        "Corrupt AOF entry at byte offset " + lastValidOffset
                                                + ": expected non-null bulk string");
                            }
                            args.add(bulk.bytes());
                        }

                        String cmd = new String(args.get(0), StandardCharsets.UTF_8).toUpperCase(Locale.ROOT);
                        if (!ALLOWED_REPLAY_COMMANDS.contains(cmd)) {
                            throw new IOException(
                                    "Disallowed command in AOF at byte offset " + lastValidOffset);
                        }

                        RespValue result = commandExecutor.apply(args);
                        if (result instanceof RespValue.Error err) {
                            throw new IOException(
                                    "AOF replay command failed at byte offset " + lastValidOffset
                                            + ": " + err.message());
                        }

                        lastValidOffset = parser.bytesConsumed();
                        replayed++;
                    }
                }

                if (truncateNeeded) {
                    validateTargetPath(path);
                    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
                        channel.truncate(lastValidOffset);
                        channel.force(true);
                    }
                }
            }

            openForAppend();
            return replayed;
        }
    }

    /**
     * Appends a single mutating command as a RESP2 array of bulk strings and flushes immediately.
     */
    public void append(List<byte[]> commandArgs) throws IOException {
        Objects.requireNonNull(commandArgs, "commandArgs must not be null");
        if (commandArgs.isEmpty()) {
            return;
        }
        appendBatch(List.of(commandArgs));
    }

    /**
     * Atomically encodes and appends a batch of mutating commands in a single write+flush,
     * ensuring multi-command records (such as {@code SET} + {@code PEXPIREAT}) are never interleaved.
     */
    public void appendBatch(List<List<byte[]>> frames) throws IOException {
        Objects.requireNonNull(frames, "frames must not be null");
        if (frames.isEmpty()) {
            return;
        }

        ByteArrayOutputStream encodedBatch = new ByteArrayOutputStream(128);
        for (List<byte[]> commandArgs : frames) {
            if (commandArgs == null || commandArgs.isEmpty()) {
                continue;
            }
            List<RespValue> bulkArgs = new ArrayList<>(commandArgs.size());
            for (byte[] arg : commandArgs) {
                bulkArgs.add(RespValue.BulkString.of(arg));
            }
            RespEncoder.encode(RespValue.Array.of(bulkArgs), encodedBatch);
        }

        if (encodedBatch.size() == 0) {
            return;
        }

        byte[] payload = encodedBatch.toByteArray();
        synchronized (writeLock) {
            if (closed) {
                return;
            }
            if (out == null) {
                openForAppend();
            }
            out.write(payload);
            out.flush();
        }
    }

    private void openForAppend() throws IOException {
        if (out == null) {
            validateTargetPath(path);
            ensureParentDirectory(path.getParent());
            OutputStream fileOut = Files.newOutputStream(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND);
            applyPosixPermissions(path, FILE_PERMISSIONS);
            this.out = new BufferedOutputStream(fileOut, 8192);
        }
    }

    private static void validateTargetPath(Path target) throws IOException {
        if (Files.isSymbolicLink(target)) {
            throw new IOException("Refusing to use symbolic link as AOF file: " + target.getFileName());
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)
                && !Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("AOF path is not a regular file: " + target.getFileName());
        }
    }

    private static void ensureParentDirectory(Path parent) throws IOException {
        if (parent == null) {
            return;
        }
        if (!Files.exists(parent)) {
            Files.createDirectories(parent);
            applyPosixPermissions(parent, DIR_PERMISSIONS);
        } else if (!Files.isDirectory(parent)) {
            throw new IOException("AOF parent path is not a directory");
        }
    }

    private static void applyPosixPermissions(Path target, Set<PosixFilePermission> perms) throws IOException {
        try {
            Files.setPosixFilePermissions(target, perms);
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystem (e.g., Windows): best-effort.
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (writeLock) {
            if (closed) {
                return;
            }
            closed = true;
            if (out != null) {
                try {
                    out.flush();
                } finally {
                    out.close();
                    out = null;
                }
            }
        }
    }
}
