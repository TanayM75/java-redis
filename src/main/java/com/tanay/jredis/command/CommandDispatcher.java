package com.tanay.jredis.command;

import com.tanay.jredis.persistence.AofPersistence;
import com.tanay.jredis.protocol.RespValue;
import com.tanay.jredis.store.DataEntry;
import com.tanay.jredis.store.KeyValueStore;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Case-insensitive Redis command router with strict arity/argument validation,
 * Redis-compatible error messages, server metrics, and write-lock-serialized AOF logging.
 */
public final class CommandDispatcher {

    public static final String SERVER_VERSION = "1.0.0";
    private static final int SUPPORTED_COMMAND_COUNT = 44;
    private static final int MAX_ECHOED_ARG_LENGTH = 64;

    public record DispatchResult(RespValue response, boolean shouldClose) {
        public static DispatchResult of(RespValue response) {
            return new DispatchResult(response, false);
        }

        public static DispatchResult closeWith(RespValue response) {
            return new DispatchResult(response, true);
        }
    }

    private final KeyValueStore store;
    private final AofPersistence aof;
    private final Instant startedAt = Instant.now();
    private final AtomicLong totalCommandsProcessed = new AtomicLong();
    private final AtomicLong totalConnectionsReceived = new AtomicLong();
    private final AtomicInteger activeConnections = new AtomicInteger();

    public CommandDispatcher(KeyValueStore store, AofPersistence aof) {
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.aof = aof;
    }

    public void onClientConnected() {
        totalConnectionsReceived.incrementAndGet();
        activeConnections.incrementAndGet();
    }

    public void onClientDisconnected() {
        activeConnections.decrementAndGet();
    }

    public long totalCommandsProcessed() {
        return totalCommandsProcessed.get();
    }

    public int activeConnections() {
        return activeConnections.get();
    }

    /**
     * Dispatches a parsed RESP2 command frame from a client connection.
     */
    public DispatchResult dispatch(RespValue request) {
        if (!(request instanceof RespValue.Array array) || array.isNull() || array.elements().isEmpty()) {
            return DispatchResult.of(RespValue.Error.of("ERR invalid command format"));
        }

        List<RespValue> elements = array.elements();
        List<byte[]> args = new ArrayList<>(elements.size());
        for (RespValue elem : elements) {
            if (!(elem instanceof RespValue.BulkString bulk) || bulk.isNull()) {
                return DispatchResult.of(RespValue.Error.of("ERR command arguments must be bulk strings"));
            }
            args.add(bulk.bytes());
        }
        return executeArgs(args, true);
    }

    /**
     * Replays a raw command from the AOF without re-logging it, returning its response
     * so callers can fail fast on errors.
     */
    public RespValue replayCommand(List<byte[]> args) {
        if (args == null || args.isEmpty()) {
            return RespValue.OK;
        }
        return executeArgs(args, false).response();
    }

    /**
     * Executes a command given as raw argument byte arrays.
     */
    public DispatchResult executeArgs(List<byte[]> args, boolean recordAof) {
        if (args == null || args.isEmpty()) {
            return DispatchResult.of(RespValue.Error.of("ERR empty command"));
        }

        if (recordAof) {
            totalCommandsProcessed.incrementAndGet();
        }

        String rawCmd = utf8(args.get(0));
        String cmd = rawCmd.toUpperCase(Locale.ROOT);

        try {
            return switch (cmd) {
                // Connection & Server
                case "PING" -> handlePing(args);
                case "ECHO" -> handleEcho(args);
                case "INFO" -> handleInfo(args);
                case "COMMAND" -> handleCommand(args);
                case "QUIT" -> handleQuit(args);

                // Strings
                case "SET" -> handleSet(args, recordAof);
                case "GET" -> handleGet(args);
                case "MGET" -> handleMget(args);
                case "MSET" -> handleMset(args, recordAof);
                case "INCR" -> handleIncr(args, 1L, recordAof);
                case "DECR" -> handleIncr(args, -1L, recordAof);
                case "INCRBY" -> handleIncrBy(args, recordAof);
                case "APPEND" -> handleAppend(args, recordAof);
                case "STRLEN" -> handleStrlen(args);

                // Keys & TTL
                case "DEL" -> handleDel(args, recordAof);
                case "EXISTS" -> handleExists(args);
                case "EXPIRE" -> handleExpire(args, true, recordAof);
                case "PEXPIRE" -> handleExpire(args, false, recordAof);
                case "EXPIREAT" -> handleExpireAt(args, true, recordAof);
                case "PEXPIREAT" -> handleExpireAt(args, false, recordAof);
                case "TTL" -> handleTtl(args, true);
                case "PTTL" -> handleTtl(args, false);
                case "PERSIST" -> handlePersist(args, recordAof);
                case "TYPE" -> handleType(args);
                case "KEYS" -> handleKeys(args);
                case "DBSIZE" -> handleDbSize(args);
                case "FLUSHDB" -> handleFlushDb(args, recordAof);

                // Lists
                case "LPUSH" -> handlePush(args, true, recordAof);
                case "RPUSH" -> handlePush(args, false, recordAof);
                case "LPOP" -> handlePop(args, true, recordAof);
                case "RPOP" -> handlePop(args, false, recordAof);
                case "LRANGE" -> handleLrange(args);
                case "LLEN" -> handleLlen(args);

                // Hashes
                case "HSET" -> handleHset(args, recordAof);
                case "HGET" -> handleHget(args);
                case "HDEL" -> handleHdel(args, recordAof);
                case "HGETALL" -> handleHgetAll(args);
                case "HEXISTS" -> handleHexists(args);
                case "HLEN" -> handleHlen(args);

                // Sets
                case "SADD" -> handleSadd(args, recordAof);
                case "SREM" -> handleSrem(args, recordAof);
                case "SMEMBERS" -> handleSmembers(args);
                case "SISMEMBER" -> handleSismember(args);
                case "SCARD" -> handleScard(args);

                default -> DispatchResult.of(unknownCommandError(rawCmd, args));
            };
        } catch (DataEntry.WrongTypeException e) {
            return DispatchResult.of(RespValue.Error.of(DataEntry.WrongTypeException.REDIS_MESSAGE));
        } catch (DataEntry.StringSizeLimitException e) {
            return DispatchResult.of(RespValue.Error.of(DataEntry.StringSizeLimitException.REDIS_MESSAGE));
        } catch (KeyValueStore.InvalidIntegerException | KeyValueStore.InvalidGlobPatternException e) {
            return DispatchResult.of(RespValue.Error.of(e.getMessage()));
        } catch (IOException e) {
            System.err.println("[JRedis] AOF persistence failure: " + e.getMessage());
            return DispatchResult.of(RespValue.Error.of("ERR persistence failure"));
        }
    }

    // ==================== Connection & Server Commands ====================

    private DispatchResult handlePing(List<byte[]> args) {
        if (args.size() == 1) {
            return DispatchResult.of(RespValue.PONG);
        }
        if (args.size() == 2) {
            return DispatchResult.of(RespValue.BulkString.of(args.get(1)));
        }
        return wrongArity("ping");
    }

    private DispatchResult handleEcho(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("echo");
        }
        return DispatchResult.of(RespValue.BulkString.of(args.get(1)));
    }

    private DispatchResult handleInfo(List<byte[]> args) {
        if (args.size() > 2) {
            return wrongArity("info");
        }
        String section = (args.size() == 2) ? utf8(args.get(1)).toLowerCase(Locale.ROOT) : "all";
        long uptimeSec = Duration.between(startedAt, Instant.now()).toSeconds();
        long keyCount = store.dbSize();

        StringBuilder sb = new StringBuilder();
        if ("all".equals(section) || "default".equals(section) || "server".equals(section)) {
            sb.append("# Server\r\n");
            sb.append("redis_version:7.0.0-jredis\r\n");
            sb.append("jredis_version:").append(SERVER_VERSION).append("\r\n");
            sb.append("uptime_in_seconds:").append(uptimeSec).append("\r\n");
            sb.append("\r\n");
        }
        if ("all".equals(section) || "default".equals(section) || "clients".equals(section)) {
            sb.append("# Clients\r\n");
            sb.append("connected_clients:").append(activeConnections.get()).append("\r\n");
            sb.append("\r\n");
        }
        if ("all".equals(section) || "default".equals(section) || "persistence".equals(section)) {
            sb.append("# Persistence\r\n");
            sb.append("aof_enabled:").append(aof != null ? 1 : 0).append("\r\n");
            sb.append("\r\n");
        }
        if ("all".equals(section) || "default".equals(section) || "stats".equals(section)) {
            sb.append("# Stats\r\n");
            sb.append("total_connections_received:").append(totalConnectionsReceived.get()).append("\r\n");
            sb.append("total_commands_processed:").append(totalCommandsProcessed.get()).append("\r\n");
            sb.append("\r\n");
        }
        if ("all".equals(section) || "default".equals(section) || "keyspace".equals(section)) {
            sb.append("# Keyspace\r\n");
            if (keyCount > 0) {
                sb.append("db0:keys=").append(keyCount).append("\r\n");
            }
        }
        return DispatchResult.of(RespValue.BulkString.of(sb.toString()));
    }

    private DispatchResult handleCommand(List<byte[]> args) {
        if (args.size() >= 2) {
            String sub = utf8(args.get(1)).toUpperCase(Locale.ROOT);
            if ("COUNT".equals(sub)) {
                return DispatchResult.of(RespValue.IntegerValue.of(SUPPORTED_COMMAND_COUNT));
            }
        }
        return DispatchResult.of(RespValue.EMPTY_ARRAY);
    }

    private DispatchResult handleQuit(List<byte[]> args) {
        if (args.size() != 1) {
            return wrongArity("quit");
        }
        return DispatchResult.closeWith(RespValue.OK);
    }

    // ==================== String Commands ====================

    private DispatchResult handleSet(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() < 3) {
            return wrongArity("set");
        }
        String key = utf8(args.get(1));
        byte[] value = args.get(2);

        long ttlMillis = 0L;
        boolean hasExpiryOption = false;
        KeyValueStore.SetCondition condition = KeyValueStore.SetCondition.NONE;

        int i = 3;
        while (i < args.size()) {
            String opt = utf8(args.get(i)).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "EX" -> {
                    if (hasExpiryOption || i + 1 >= args.size()) {
                        return syntaxError();
                    }
                    long seconds = KeyValueStore.parseRedisInt64(utf8(args.get(i + 1)));
                    if (seconds <= 0 || seconds > Long.MAX_VALUE / 1000L) {
                        return DispatchResult.of(RespValue.Error.of("ERR invalid expire time in 'set' command"));
                    }
                    ttlMillis = seconds * 1000L;
                    hasExpiryOption = true;
                    i += 2;
                }
                case "PX" -> {
                    if (hasExpiryOption || i + 1 >= args.size()) {
                        return syntaxError();
                    }
                    long ms = KeyValueStore.parseRedisInt64(utf8(args.get(i + 1)));
                    if (ms <= 0) {
                        return DispatchResult.of(RespValue.Error.of("ERR invalid expire time in 'set' command"));
                    }
                    ttlMillis = ms;
                    hasExpiryOption = true;
                    i += 2;
                }
                case "NX" -> {
                    if (condition != KeyValueStore.SetCondition.NONE) {
                        return syntaxError();
                    }
                    condition = KeyValueStore.SetCondition.NX;
                    i++;
                }
                case "XX" -> {
                    if (condition != KeyValueStore.SetCondition.NONE) {
                        return syntaxError();
                    }
                    condition = KeyValueStore.SetCondition.XX;
                    i++;
                }
                default -> {
                    return syntaxError();
                }
            }
        }

        final long finalTtlMillis = ttlMillis;
        final KeyValueStore.SetCondition finalCondition = condition;
        return store.withWriteLock(() -> {
            KeyValueStore.SetResult result = store.set(key, value, finalTtlMillis, finalCondition);
            if (!result.applied()) {
                return DispatchResult.of(RespValue.NULL_BULK);
            }
            if (recordAof && aof != null) {
                if (result.expiresAtMillis() != DataEntry.NO_EXPIRY) {
                    aof.appendBatch(List.of(
                            List.of(ascii("SET"), args.get(1), value),
                            List.of(ascii("PEXPIREAT"), args.get(1), ascii(Long.toString(result.expiresAtMillis())))));
                } else {
                    aof.append(List.of(ascii("SET"), args.get(1), value));
                }
            }
            return DispatchResult.of(RespValue.OK);
        });
    }

    private DispatchResult handleGet(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("get");
        }
        byte[] value = store.get(utf8(args.get(1)));
        return DispatchResult.of(value == null ? RespValue.NULL_BULK : RespValue.BulkString.of(value));
    }

    private DispatchResult handleMget(List<byte[]> args) {
        if (args.size() < 2) {
            return wrongArity("mget");
        }
        List<String> keys = new ArrayList<>(args.size() - 1);
        for (int i = 1; i < args.size(); i++) {
            keys.add(utf8(args.get(i)));
        }
        List<byte[]> values = store.mget(keys);
        List<RespValue> resp = new ArrayList<>(values.size());
        for (byte[] v : values) {
            resp.add(v == null ? RespValue.NULL_BULK : RespValue.BulkString.of(v));
        }
        return DispatchResult.of(RespValue.Array.of(resp));
    }

    private DispatchResult handleMset(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() < 3 || (args.size() - 1) % 2 != 0) {
            return wrongArity("mset");
        }
        Map<String, byte[]> entries = new LinkedHashMap<>();
        for (int i = 1; i < args.size(); i += 2) {
            entries.put(utf8(args.get(i)), args.get(i + 1));
        }
        return store.withWriteLock(() -> {
            store.mset(entries);
            logAof(recordAof, args);
            return DispatchResult.of(RespValue.OK);
        });
    }

    private DispatchResult handleIncr(List<byte[]> args, long delta, boolean recordAof) throws IOException {
        String name = delta > 0 ? "incr" : "decr";
        if (args.size() != 2) {
            return wrongArity(name);
        }
        String key = utf8(args.get(1));
        return store.withWriteLock(() -> {
            long updated = store.incrBy(key, delta);
            logAof(recordAof, args);
            return DispatchResult.of(RespValue.IntegerValue.of(updated));
        });
    }

    private DispatchResult handleIncrBy(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() != 3) {
            return wrongArity("incrby");
        }
        String key = utf8(args.get(1));
        long delta = KeyValueStore.parseRedisInt64(utf8(args.get(2)));
        return store.withWriteLock(() -> {
            long updated = store.incrBy(key, delta);
            logAof(recordAof, args);
            return DispatchResult.of(RespValue.IntegerValue.of(updated));
        });
    }

    private DispatchResult handleAppend(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() != 3) {
            return wrongArity("append");
        }
        String key = utf8(args.get(1));
        byte[] suffix = args.get(2);
        return store.withWriteLock(() -> {
            int newLen = store.append(key, suffix);
            logAof(recordAof, args);
            return DispatchResult.of(RespValue.IntegerValue.of(newLen));
        });
    }

    private DispatchResult handleStrlen(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("strlen");
        }
        return DispatchResult.of(RespValue.IntegerValue.of(store.strlen(utf8(args.get(1)))));
    }

    // ==================== Key & TTL Commands ====================

    private DispatchResult handleDel(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() < 2) {
            return wrongArity("del");
        }
        List<String> keys = new ArrayList<>(args.size() - 1);
        for (int i = 1; i < args.size(); i++) {
            keys.add(utf8(args.get(i)));
        }
        return store.withWriteLock(() -> {
            long removed = store.del(keys);
            if (removed > 0) {
                logAof(recordAof, args);
            }
            return DispatchResult.of(RespValue.IntegerValue.of(removed));
        });
    }

    private DispatchResult handleExists(List<byte[]> args) {
        if (args.size() < 2) {
            return wrongArity("exists");
        }
        List<String> keys = new ArrayList<>(args.size() - 1);
        for (int i = 1; i < args.size(); i++) {
            keys.add(utf8(args.get(i)));
        }
        return DispatchResult.of(RespValue.IntegerValue.of(store.exists(keys)));
    }

    private DispatchResult handleExpire(List<byte[]> args, boolean inSeconds, boolean recordAof)
            throws IOException {
        String name = inSeconds ? "expire" : "pexpire";
        if (args.size() != 3) {
            return wrongArity(name);
        }
        long value = KeyValueStore.parseRedisInt64(utf8(args.get(2)));
        long ttlMillis;
        if (inSeconds) {
            if (value > Long.MAX_VALUE / 1000L) {
                ttlMillis = Long.MAX_VALUE;
            } else if (value < Long.MIN_VALUE / 1000L) {
                ttlMillis = Long.MIN_VALUE;
            } else {
                ttlMillis = value * 1000L;
            }
        } else {
            ttlMillis = value;
        }

        String key = utf8(args.get(1));
        return store.withWriteLock(() -> {
            KeyValueStore.ExpireResult result = store.pexpire(key, ttlMillis);
            if (result.applied() && recordAof && aof != null) {
                if (result.deletedImmediately()) {
                    aof.append(List.of(ascii("DEL"), args.get(1)));
                } else {
                    aof.append(List.of(
                            ascii("PEXPIREAT"),
                            args.get(1),
                            ascii(Long.toString(result.expiresAtMillis()))));
                }
            }
            return DispatchResult.of(result.applied() ? RespValue.ONE : RespValue.ZERO);
        });
    }

    private DispatchResult handleExpireAt(List<byte[]> args, boolean inSeconds, boolean recordAof)
            throws IOException {
        String name = inSeconds ? "expireat" : "pexpireat";
        if (args.size() != 3) {
            return wrongArity(name);
        }
        long value = KeyValueStore.parseRedisInt64(utf8(args.get(2)));
        long expiresAtMillis;
        if (inSeconds) {
            if (value > Long.MAX_VALUE / 1000L) {
                expiresAtMillis = Long.MAX_VALUE;
            } else if (value < Long.MIN_VALUE / 1000L) {
                expiresAtMillis = Long.MIN_VALUE;
            } else {
                expiresAtMillis = value * 1000L;
            }
        } else {
            expiresAtMillis = value;
        }

        String key = utf8(args.get(1));
        return store.withWriteLock(() -> {
            KeyValueStore.ExpireResult result = store.pexpireAt(key, expiresAtMillis);
            if (result.applied() && recordAof && aof != null) {
                if (result.deletedImmediately()) {
                    aof.append(List.of(ascii("DEL"), args.get(1)));
                } else {
                    aof.append(List.of(
                            ascii("PEXPIREAT"),
                            args.get(1),
                            ascii(Long.toString(result.expiresAtMillis()))));
                }
            }
            return DispatchResult.of(result.applied() ? RespValue.ONE : RespValue.ZERO);
        });
    }

    private DispatchResult handleTtl(List<byte[]> args, boolean inSeconds) {
        String name = inSeconds ? "ttl" : "pttl";
        if (args.size() != 2) {
            return wrongArity(name);
        }
        String key = utf8(args.get(1));
        long result = inSeconds ? store.ttl(key) : store.pttl(key);
        return DispatchResult.of(RespValue.IntegerValue.of(result));
    }

    private DispatchResult handlePersist(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() != 2) {
            return wrongArity("persist");
        }
        String key = utf8(args.get(1));
        return store.withWriteLock(() -> {
            boolean persisted = store.persist(key);
            if (persisted) {
                logAof(recordAof, args);
            }
            return DispatchResult.of(persisted ? RespValue.ONE : RespValue.ZERO);
        });
    }

    private DispatchResult handleType(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("type");
        }
        return DispatchResult.of(new RespValue.SimpleString(store.type(utf8(args.get(1)))));
    }

    private DispatchResult handleKeys(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("keys");
        }
        List<String> keys = store.keys(utf8(args.get(1)));
        List<RespValue> resp = new ArrayList<>(keys.size());
        for (String k : keys) {
            resp.add(RespValue.BulkString.of(k));
        }
        return DispatchResult.of(RespValue.Array.of(resp));
    }

    private DispatchResult handleDbSize(List<byte[]> args) {
        if (args.size() != 1) {
            return wrongArity("dbsize");
        }
        return DispatchResult.of(RespValue.IntegerValue.of(store.dbSize()));
    }

    private DispatchResult handleFlushDb(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() > 2) {
            return wrongArity("flushdb");
        }
        if (args.size() == 2) {
            String mode = utf8(args.get(1)).toUpperCase(Locale.ROOT);
            if (!"SYNC".equals(mode) && !"ASYNC".equals(mode)) {
                return syntaxError();
            }
        }
        return store.withWriteLock(() -> {
            store.flushDb();
            logAof(recordAof, List.of(ascii("FLUSHDB")));
            return DispatchResult.of(RespValue.OK);
        });
    }

    // ==================== List Commands ====================

    private DispatchResult handlePush(List<byte[]> args, boolean left, boolean recordAof)
            throws IOException {
        String name = left ? "lpush" : "rpush";
        if (args.size() < 3) {
            return wrongArity(name);
        }
        String key = utf8(args.get(1));
        List<byte[]> values = args.subList(2, args.size());
        return store.withWriteLock(() -> {
            long len = left ? store.lpush(key, values) : store.rpush(key, values);
            logAof(recordAof, args);
            return DispatchResult.of(RespValue.IntegerValue.of(len));
        });
    }

    private DispatchResult handlePop(List<byte[]> args, boolean left, boolean recordAof)
            throws IOException {
        String name = left ? "lpop" : "rpop";
        if (args.size() != 2 && args.size() != 3) {
            return wrongArity(name);
        }
        String key = utf8(args.get(1));
        if (args.size() == 2) {
            return store.withWriteLock(() -> {
                byte[] val = left ? store.lpop(key) : store.rpop(key);
                if (val == null) {
                    return DispatchResult.of(RespValue.NULL_BULK);
                }
                logAof(recordAof, args);
                return DispatchResult.of(RespValue.BulkString.of(val));
            });
        }

        long rawCount = KeyValueStore.parseRedisInt64(utf8(args.get(2)));
        if (rawCount < 0 || rawCount > Integer.MAX_VALUE) {
            return DispatchResult.of(RespValue.Error.of("ERR value is out of range, must be positive"));
        }
        int count = (int) rawCount;
        return store.withWriteLock(() -> {
            List<byte[]> popped = left ? store.lpop(key, count) : store.rpop(key, count);
            if (popped == null) {
                return DispatchResult.of(RespValue.NULL_ARRAY);
            }
            if (!popped.isEmpty()) {
                logAof(recordAof, args);
            }
            List<RespValue> resp = new ArrayList<>(popped.size());
            for (byte[] item : popped) {
                resp.add(RespValue.BulkString.of(item));
            }
            return DispatchResult.of(RespValue.Array.of(resp));
        });
    }

    private DispatchResult handleLrange(List<byte[]> args) {
        if (args.size() != 4) {
            return wrongArity("lrange");
        }
        String key = utf8(args.get(1));
        long start = KeyValueStore.parseRedisInt64(utf8(args.get(2)));
        long stop = KeyValueStore.parseRedisInt64(utf8(args.get(3)));
        List<byte[]> items = store.lrange(key, start, stop);
        List<RespValue> resp = new ArrayList<>(items.size());
        for (byte[] item : items) {
            resp.add(RespValue.BulkString.of(item));
        }
        return DispatchResult.of(RespValue.Array.of(resp));
    }

    private DispatchResult handleLlen(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("llen");
        }
        return DispatchResult.of(RespValue.IntegerValue.of(store.llen(utf8(args.get(1)))));
    }

    // ==================== Hash Commands ====================

    private DispatchResult handleHset(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() < 4 || (args.size() - 2) % 2 != 0) {
            return wrongArity("hset");
        }
        String key = utf8(args.get(1));
        Map<String, byte[]> fieldValues = new LinkedHashMap<>();
        for (int i = 2; i < args.size(); i += 2) {
            fieldValues.put(utf8(args.get(i)), args.get(i + 1));
        }
        return store.withWriteLock(() -> {
            long added = store.hset(key, fieldValues);
            logAof(recordAof, args);
            return DispatchResult.of(RespValue.IntegerValue.of(added));
        });
    }

    private DispatchResult handleHget(List<byte[]> args) {
        if (args.size() != 3) {
            return wrongArity("hget");
        }
        byte[] val = store.hget(utf8(args.get(1)), utf8(args.get(2)));
        return DispatchResult.of(val == null ? RespValue.NULL_BULK : RespValue.BulkString.of(val));
    }

    private DispatchResult handleHdel(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() < 3) {
            return wrongArity("hdel");
        }
        String key = utf8(args.get(1));
        List<String> fields = new ArrayList<>(args.size() - 2);
        for (int i = 2; i < args.size(); i++) {
            fields.add(utf8(args.get(i)));
        }
        return store.withWriteLock(() -> {
            long removed = store.hdel(key, fields);
            if (removed > 0) {
                logAof(recordAof, args);
            }
            return DispatchResult.of(RespValue.IntegerValue.of(removed));
        });
    }

    private DispatchResult handleHgetAll(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("hgetall");
        }
        Map<String, byte[]> entries = store.hgetAll(utf8(args.get(1)));
        List<RespValue> resp = new ArrayList<>(entries.size() * 2);
        for (Map.Entry<String, byte[]> kv : entries.entrySet()) {
            resp.add(RespValue.BulkString.of(kv.getKey()));
            resp.add(RespValue.BulkString.of(kv.getValue()));
        }
        return DispatchResult.of(RespValue.Array.of(resp));
    }

    private DispatchResult handleHexists(List<byte[]> args) {
        if (args.size() != 3) {
            return wrongArity("hexists");
        }
        boolean exists = store.hexists(utf8(args.get(1)), utf8(args.get(2)));
        return DispatchResult.of(exists ? RespValue.ONE : RespValue.ZERO);
    }

    private DispatchResult handleHlen(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("hlen");
        }
        return DispatchResult.of(RespValue.IntegerValue.of(store.hlen(utf8(args.get(1)))));
    }

    // ==================== Set Commands ====================

    private DispatchResult handleSadd(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() < 3) {
            return wrongArity("sadd");
        }
        String key = utf8(args.get(1));
        List<String> members = new ArrayList<>(args.size() - 2);
        for (int i = 2; i < args.size(); i++) {
            members.add(utf8(args.get(i)));
        }
        return store.withWriteLock(() -> {
            long added = store.sadd(key, members);
            if (added > 0) {
                logAof(recordAof, args);
            }
            return DispatchResult.of(RespValue.IntegerValue.of(added));
        });
    }

    private DispatchResult handleSrem(List<byte[]> args, boolean recordAof) throws IOException {
        if (args.size() < 3) {
            return wrongArity("srem");
        }
        String key = utf8(args.get(1));
        List<String> members = new ArrayList<>(args.size() - 2);
        for (int i = 2; i < args.size(); i++) {
            members.add(utf8(args.get(i)));
        }
        return store.withWriteLock(() -> {
            long removed = store.srem(key, members);
            if (removed > 0) {
                logAof(recordAof, args);
            }
            return DispatchResult.of(RespValue.IntegerValue.of(removed));
        });
    }

    private DispatchResult handleSmembers(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("smembers");
        }
        List<String> members = store.smembers(utf8(args.get(1)));
        List<RespValue> resp = new ArrayList<>(members.size());
        for (String m : members) {
            resp.add(RespValue.BulkString.of(m));
        }
        return DispatchResult.of(RespValue.Array.of(resp));
    }

    private DispatchResult handleSismember(List<byte[]> args) {
        if (args.size() != 3) {
            return wrongArity("sismember");
        }
        boolean isMember = store.sismember(utf8(args.get(1)), utf8(args.get(2)));
        return DispatchResult.of(isMember ? RespValue.ONE : RespValue.ZERO);
    }

    private DispatchResult handleScard(List<byte[]> args) {
        if (args.size() != 2) {
            return wrongArity("scard");
        }
        return DispatchResult.of(RespValue.IntegerValue.of(store.scard(utf8(args.get(1)))));
    }

    // ==================== Helpers ====================

    private void logAof(boolean recordAof, List<byte[]> args) throws IOException {
        if (recordAof && aof != null) {
            aof.append(args);
        }
    }

    private static DispatchResult wrongArity(String cmdLower) {
        return DispatchResult.of(
                RespValue.Error.of("ERR wrong number of arguments for '" + cmdLower + "' command"));
    }

    private static DispatchResult syntaxError() {
        return DispatchResult.of(RespValue.Error.of("ERR syntax error"));
    }

    private static RespValue.Error unknownCommandError(String rawCmd, List<byte[]> args) {
        StringBuilder sb = new StringBuilder();
        sb.append("ERR unknown command '")
                .append(truncateForError(rawCmd))
                .append("', with args beginning with: ");
        int limit = Math.min(args.size(), 5);
        for (int i = 1; i < limit; i++) {
            sb.append('\'').append(truncateForError(utf8(args.get(i)))).append("' ");
        }
        return RespValue.Error.of(sb.toString().trim());
    }

    private static String truncateForError(String s) {
        StringBuilder sb = new StringBuilder(Math.min(s.length(), MAX_ECHOED_ARG_LENGTH + 3));
        int limit = Math.min(s.length(), MAX_ECHOED_ARG_LENGTH);
        for (int i = 0; i < limit; i++) {
            char c = s.charAt(i);
            sb.append((c >= 0x20 && c < 0x7F) ? c : '?');
        }
        if (s.length() > MAX_ECHOED_ARG_LENGTH) {
            sb.append("...");
        }
        return sb.toString();
    }

    private static String utf8(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }
}
