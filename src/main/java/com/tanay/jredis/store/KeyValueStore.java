package com.tanay.jredis.store;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe in-memory key-value store supporting Strings, Lists, Hashes, Sets,
 * lazy + active background TTL expiration, and strict {@code WRONGTYPE} enforcement.
 *
 * <p>Concurrency model: a {@link ReentrantReadWriteLock} allows concurrent reads while
 * serializing mutations atomically (and allows callers such as {@code CommandDispatcher}
 * to serialize store mutation + AOF append under the same write lock via {@link #withWriteLock}).
 * A dedicated {@code expiringKeys} index ensures active background expiry sweeps bounded
 * batches fairly without scanning non-expiring keys or starving behind long-TTL keys.
 */
public final class KeyValueStore implements AutoCloseable {

    public static final long DEFAULT_ACTIVE_EXPIRE_INTERVAL_MS = 100L;
    public static final int MAX_GLOB_PATTERN_LENGTH = 1024;

    private static final int ACTIVE_EXPIRE_BATCH_SIZE = 64;
    private static final int ACTIVE_EXPIRE_MAX_ROUNDS = 4;

    public enum SetCondition {
        NONE,
        NX,
        XX
    }

    public record SetResult(boolean applied, long expiresAtMillis) {
    }

    public record ExpireResult(boolean applied, long expiresAtMillis, boolean deletedImmediately) {
    }

    @FunctionalInterface
    public interface CheckedSupplier<T, E extends Exception> {
        T get() throws E;
    }

    public static final class InvalidIntegerException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public InvalidIntegerException(String message) {
            super(message);
        }
    }

    public static final class InvalidGlobPatternException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public InvalidGlobPatternException(String message) {
            super(message);
        }
    }

    private final ConcurrentHashMap<String, DataEntry> map = new ConcurrentHashMap<>();
    private final Set<String> expiringKeys = ConcurrentHashMap.newKeySet();
    private final Object expireCursorLock = new Object();
    private Iterator<String> expireCursor;

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final Clock clock;
    private final int maxStringSize;
    private final ScheduledExecutorService expiryExecutor;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public KeyValueStore() {
        this(Clock.systemUTC(), DEFAULT_ACTIVE_EXPIRE_INTERVAL_MS, DataEntry.MAX_STRING_SIZE);
    }

    public KeyValueStore(Clock clock, long activeExpireIntervalMs) {
        this(clock, activeExpireIntervalMs, DataEntry.MAX_STRING_SIZE);
    }

    public KeyValueStore(Clock clock, long activeExpireIntervalMs, int maxStringSize) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        if (maxStringSize < 1) {
            throw new IllegalArgumentException("maxStringSize must be >= 1");
        }
        this.maxStringSize = maxStringSize;
        if (activeExpireIntervalMs > 0) {
            this.expiryExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "jredis-active-expiry");
                t.setDaemon(true);
                return t;
            });
            this.expiryExecutor.scheduleAtFixedRate(
                    () -> {
                        try {
                            runActiveExpireCycle();
                        } catch (RuntimeException ignored) {
                            // Keep scheduled task alive on unexpected transient errors.
                        }
                    },
                    activeExpireIntervalMs,
                    activeExpireIntervalMs,
                    TimeUnit.MILLISECONDS);
        } else {
            this.expiryExecutor = null;
        }
    }

    /**
     * Executes an action while holding the store's exclusive write lock.
     * Reentrant with all store mutation methods so callers can atomically combine
     * store mutation with AOF append in strict execution order.
     */
    public <T, E extends Exception> T withWriteLock(CheckedSupplier<T, E> action) throws E {
        Objects.requireNonNull(action, "action must not be null");
        lock.writeLock().lock();
        try {
            return action.get();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private long nowMillis() {
        return clock.millis();
    }

    /**
     * Background active-expiry sweep over the dedicated {@code expiringKeys} index.
     * Uses a rotating cursor so every expiring key is visited fairly even when hundreds
     * of long-TTL keys are present, while never scanning non-expiring keys.
     */
    public int runActiveExpireCycle() {
        if (closed.get() || expiringKeys.isEmpty()) {
            return 0;
        }
        int totalRemoved = 0;
        synchronized (expireCursorLock) {
            for (int round = 0; round < ACTIVE_EXPIRE_MAX_ROUNDS; round++) {
                if (closed.get() || expiringKeys.isEmpty()) {
                    break;
                }
                int sampled = 0;
                int removedThisRound = 0;
                long now = nowMillis();

                lock.readLock().lock();
                try {
                    if (expireCursor == null || !expireCursor.hasNext()) {
                        expireCursor = expiringKeys.iterator();
                    }
                    while (sampled < ACTIVE_EXPIRE_BATCH_SIZE) {
                        if (!expireCursor.hasNext()) {
                            expireCursor = expiringKeys.iterator();
                            if (!expireCursor.hasNext()) {
                                break;
                            }
                            // Stop after wrapping once within the same round.
                            if (sampled > 0) {
                                break;
                            }
                        }
                        String key = expireCursor.next();
                        sampled++;
                        DataEntry entry = map.get(key);
                        if (entry == null || !entry.hasExpiry()) {
                            expiringKeys.remove(key);
                        } else if (entry.isExpired(now)) {
                            if (map.remove(key, entry)) {
                                removedThisRound++;
                            }
                            expiringKeys.remove(key);
                        }
                    }
                } finally {
                    lock.readLock().unlock();
                }

                totalRemoved += removedThisRound;
                // Continue extra rounds only when >= 25% of sampled keys were expired (Redis heuristic).
                if (sampled == 0 || removedThisRound * 4 < sampled) {
                    break;
                }
            }
        }
        return totalRemoved;
    }

    private DataEntry getAliveUnderReadLock(String key, long now) {
        DataEntry entry = map.get(key);
        if (entry == null) {
            return null;
        }
        if (entry.isExpired(now)) {
            map.remove(key, entry);
            expiringKeys.remove(key);
            return null;
        }
        return entry;
    }

    private DataEntry getAliveUnderWriteLock(String key, long now) {
        DataEntry entry = map.get(key);
        if (entry == null) {
            return null;
        }
        if (entry.isExpired(now)) {
            map.remove(key, entry);
            expiringKeys.remove(key);
            return null;
        }
        return entry;
    }

    private void removeKeyUnderWriteLock(String key) {
        map.remove(key);
        expiringKeys.remove(key);
    }

    // ==================== String Commands ====================

    public SetResult set(String key, byte[] value, long ttlMillis, SetCondition condition) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        Objects.requireNonNull(condition, "condition must not be null");
        if (value.length > maxStringSize) {
            throw new DataEntry.StringSizeLimitException();
        }

        lock.writeLock().lock();
        try {
            long now = nowMillis();
            DataEntry existing = getAliveUnderWriteLock(key, now);
            if (condition == SetCondition.NX && existing != null) {
                return new SetResult(false, DataEntry.NO_EXPIRY);
            }
            if (condition == SetCondition.XX && existing == null) {
                return new SetResult(false, DataEntry.NO_EXPIRY);
            }
            long expiresAt = (ttlMillis > 0) ? saturatingAdd(now, ttlMillis) : DataEntry.NO_EXPIRY;
            map.put(key, DataEntry.ofString(value, expiresAt));
            if (expiresAt != DataEntry.NO_EXPIRY) {
                expiringKeys.add(key);
            } else {
                expiringKeys.remove(key);
            }
            return new SetResult(true, expiresAt);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public byte[] get(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return null;
            }
            return entry.asStringBytes();
        } finally {
            lock.readLock().unlock();
        }
    }

    public List<byte[]> mget(List<String> keys) {
        lock.readLock().lock();
        try {
            long now = nowMillis();
            List<byte[]> result = new ArrayList<>(keys.size());
            for (String key : keys) {
                DataEntry entry = getAliveUnderReadLock(key, now);
                if (entry == null || entry.type() != ValueType.STRING) {
                    // Matches Redis: MGET returns nil for missing or non-string keys.
                    result.add(null);
                } else {
                    result.add(entry.asStringBytes());
                }
            }
            return result;
        } finally {
            lock.readLock().unlock();
        }
    }

    public void mset(Map<String, byte[]> entries) {
        for (byte[] val : entries.values()) {
            if (val.length > maxStringSize) {
                throw new DataEntry.StringSizeLimitException();
            }
        }
        lock.writeLock().lock();
        try {
            for (Map.Entry<String, byte[]> kv : entries.entrySet()) {
                map.put(kv.getKey(), DataEntry.ofString(kv.getValue(), DataEntry.NO_EXPIRY));
                expiringKeys.remove(kv.getKey());
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public long incrBy(String key, long delta) {
        lock.writeLock().lock();
        try {
            long now = nowMillis();
            DataEntry existing = getAliveUnderWriteLock(key, now);
            long current;
            if (existing == null) {
                current = 0L;
            } else {
                String str = new String(existing.asStringBytes(), StandardCharsets.UTF_8);
                current = parseRedisInt64(str);
            }

            long updated;
            try {
                updated = Math.addExact(current, delta);
            } catch (ArithmeticException e) {
                throw new InvalidIntegerException("ERR increment or decrement would overflow");
            }

            byte[] encoded = Long.toString(updated).getBytes(StandardCharsets.US_ASCII);
            if (existing == null) {
                map.put(key, DataEntry.ofString(encoded, DataEntry.NO_EXPIRY));
                expiringKeys.remove(key);
            } else {
                existing.setStringBytes(encoded);
            }
            return updated;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public int append(String key, byte[] suffix) {
        Objects.requireNonNull(suffix, "suffix must not be null");
        lock.writeLock().lock();
        try {
            long now = nowMillis();
            DataEntry existing = getAliveUnderWriteLock(key, now);
            if (existing == null) {
                if (suffix.length > maxStringSize) {
                    throw new DataEntry.StringSizeLimitException();
                }
                map.put(key, DataEntry.ofString(suffix, DataEntry.NO_EXPIRY));
                expiringKeys.remove(key);
                return suffix.length;
            }
            return existing.appendStringBytes(suffix, maxStringSize);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public int strlen(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return 0;
            }
            return entry.stringLength();
        } finally {
            lock.readLock().unlock();
        }
    }

    // ==================== Key & TTL Commands ====================

    public long del(List<String> keys) {
        lock.writeLock().lock();
        try {
            long now = nowMillis();
            long removed = 0;
            for (String key : keys) {
                DataEntry existing = getAliveUnderWriteLock(key, now);
                if (existing != null) {
                    removeKeyUnderWriteLock(key);
                    removed++;
                }
            }
            return removed;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public long exists(List<String> keys) {
        lock.readLock().lock();
        try {
            long now = nowMillis();
            long count = 0;
            for (String key : keys) {
                if (getAliveUnderReadLock(key, now) != null) {
                    count++;
                }
            }
            return count;
        } finally {
            lock.readLock().unlock();
        }
    }

    public ExpireResult pexpire(String key, long ttlMillis) {
        lock.writeLock().lock();
        try {
            long now = nowMillis();
            DataEntry entry = getAliveUnderWriteLock(key, now);
            if (entry == null) {
                return new ExpireResult(false, DataEntry.NO_EXPIRY, false);
            }
            if (ttlMillis <= 0) {
                removeKeyUnderWriteLock(key);
                return new ExpireResult(true, now, true);
            }
            long expiresAt = saturatingAdd(now, ttlMillis);
            entry.setExpiresAtMillis(expiresAt);
            expiringKeys.add(key);
            return new ExpireResult(true, expiresAt, false);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public ExpireResult pexpireAt(String key, long expiresAtMillis) {
        lock.writeLock().lock();
        try {
            long now = nowMillis();
            DataEntry entry = getAliveUnderWriteLock(key, now);
            if (entry == null) {
                return new ExpireResult(false, DataEntry.NO_EXPIRY, false);
            }
            if (expiresAtMillis <= now) {
                removeKeyUnderWriteLock(key);
                return new ExpireResult(true, expiresAtMillis, true);
            }
            entry.setExpiresAtMillis(expiresAtMillis);
            expiringKeys.add(key);
            return new ExpireResult(true, expiresAtMillis, false);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public long pttl(String key) {
        lock.readLock().lock();
        try {
            long now = nowMillis();
            DataEntry entry = getAliveUnderReadLock(key, now);
            if (entry == null) {
                return -2L;
            }
            if (!entry.hasExpiry()) {
                return -1L;
            }
            long remaining = entry.expiresAtMillis() - now;
            return Math.max(0L, remaining);
        } finally {
            lock.readLock().unlock();
        }
    }

    public long ttl(String key) {
        long pttl = pttl(key);
        if (pttl < 0) {
            return pttl;
        }
        return (pttl / 1000L) + (pttl % 1000L >= 500L ? 1L : 0L);
    }

    public boolean persist(String key) {
        lock.writeLock().lock();
        try {
            long now = nowMillis();
            DataEntry entry = getAliveUnderWriteLock(key, now);
            if (entry == null || !entry.hasExpiry()) {
                return false;
            }
            entry.setExpiresAtMillis(DataEntry.NO_EXPIRY);
            expiringKeys.remove(key);
            return true;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public String type(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            return entry == null ? "none" : entry.type().redisName();
        } finally {
            lock.readLock().unlock();
        }
    }

    public List<String> keys(String pattern) {
        Objects.requireNonNull(pattern, "pattern must not be null");
        if (pattern.length() > MAX_GLOB_PATTERN_LENGTH) {
            throw new InvalidGlobPatternException(
                    "ERR pattern exceeds maximum allowed length of " + MAX_GLOB_PATTERN_LENGTH);
        }
        lock.readLock().lock();
        try {
            long now = nowMillis();
            List<String> matched = new ArrayList<>();
            for (Map.Entry<String, DataEntry> kv : map.entrySet()) {
                DataEntry entry = kv.getValue();
                if (entry.isExpired(now)) {
                    map.remove(kv.getKey(), entry);
                    expiringKeys.remove(kv.getKey());
                    continue;
                }
                if (globMatch(pattern, kv.getKey())) {
                    matched.add(kv.getKey());
                }
            }
            Collections.sort(matched);
            return matched;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long dbSize() {
        lock.readLock().lock();
        try {
            long now = nowMillis();
            long count = 0;
            for (Map.Entry<String, DataEntry> kv : map.entrySet()) {
                DataEntry entry = kv.getValue();
                if (entry.isExpired(now)) {
                    map.remove(kv.getKey(), entry);
                    expiringKeys.remove(kv.getKey());
                } else {
                    count++;
                }
            }
            return count;
        } finally {
            lock.readLock().unlock();
        }
    }

    public void flushDb() {
        lock.writeLock().lock();
        try {
            map.clear();
            expiringKeys.clear();
        } finally {
            lock.writeLock().unlock();
        }
    }

    // ==================== List Commands ====================

    public long lpush(String key, List<byte[]> values) {
        lock.writeLock().lock();
        try {
            Deque<byte[]> list = getOrCreateList(key);
            for (byte[] v : values) {
                list.addFirst(v.clone());
            }
            return list.size();
        } finally {
            lock.writeLock().unlock();
        }
    }

    public long rpush(String key, List<byte[]> values) {
        lock.writeLock().lock();
        try {
            Deque<byte[]> list = getOrCreateList(key);
            for (byte[] v : values) {
                list.addLast(v.clone());
            }
            return list.size();
        } finally {
            lock.writeLock().unlock();
        }
    }

    public byte[] lpop(String key) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                return null;
            }
            Deque<byte[]> list = entry.asList();
            byte[] popped = list.pollFirst();
            if (list.isEmpty()) {
                removeKeyUnderWriteLock(key);
            }
            return popped == null ? null : popped.clone();
        } finally {
            lock.writeLock().unlock();
        }
    }

    public List<byte[]> lpop(String key, int count) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                return null;
            }
            Deque<byte[]> list = entry.asList();
            List<byte[]> popped = new ArrayList<>(Math.min(count, list.size()));
            for (int i = 0; i < count && !list.isEmpty(); i++) {
                popped.add(list.pollFirst().clone());
            }
            if (list.isEmpty()) {
                removeKeyUnderWriteLock(key);
            }
            return popped;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public byte[] rpop(String key) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                return null;
            }
            Deque<byte[]> list = entry.asList();
            byte[] popped = list.pollLast();
            if (list.isEmpty()) {
                removeKeyUnderWriteLock(key);
            }
            return popped == null ? null : popped.clone();
        } finally {
            lock.writeLock().unlock();
        }
    }

    public List<byte[]> rpop(String key, int count) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                return null;
            }
            Deque<byte[]> list = entry.asList();
            List<byte[]> popped = new ArrayList<>(Math.min(count, list.size()));
            for (int i = 0; i < count && !list.isEmpty(); i++) {
                popped.add(list.pollLast().clone());
            }
            if (list.isEmpty()) {
                removeKeyUnderWriteLock(key);
            }
            return popped;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public List<byte[]> lrange(String key, long start, long stop) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return List.of();
            }
            Deque<byte[]> list = entry.asList();
            int len = list.size();
            if (len == 0) {
                return List.of();
            }

            long s = start < 0 ? len + start : start;
            long e = stop < 0 ? len + stop : stop;
            if (s < 0) {
                s = 0;
            }
            if (e >= len) {
                e = len - 1;
            }
            if (s > e || s >= len) {
                return List.of();
            }

            int startIdx = (int) s;
            int stopIdx = (int) e;
            List<byte[]> result = new ArrayList<>(stopIdx - startIdx + 1);
            int idx = 0;
            for (byte[] item : list) {
                if (idx > stopIdx) {
                    break;
                }
                if (idx >= startIdx) {
                    result.add(item.clone());
                }
                idx++;
            }
            return result;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long llen(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return 0L;
            }
            return entry.asList().size();
        } finally {
            lock.readLock().unlock();
        }
    }

    private Deque<byte[]> getOrCreateList(String key) {
        DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
        if (entry == null) {
            entry = DataEntry.newList();
            map.put(key, entry);
        }
        return entry.asList();
    }

    // ==================== Hash Commands ====================

    public long hset(String key, Map<String, byte[]> fieldValues) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                entry = DataEntry.newHash();
                map.put(key, entry);
            }
            Map<String, byte[]> hash = entry.asHash();
            long added = 0;
            for (Map.Entry<String, byte[]> kv : fieldValues.entrySet()) {
                byte[] prev = hash.put(kv.getKey(), kv.getValue().clone());
                if (prev == null) {
                    added++;
                }
            }
            return added;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public byte[] hget(String key, String field) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return null;
            }
            byte[] val = entry.asHash().get(field);
            return val == null ? null : val.clone();
        } finally {
            lock.readLock().unlock();
        }
    }

    public long hdel(String key, List<String> fields) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                return 0L;
            }
            Map<String, byte[]> hash = entry.asHash();
            long removed = 0;
            for (String field : fields) {
                if (hash.remove(field) != null) {
                    removed++;
                }
            }
            if (hash.isEmpty()) {
                removeKeyUnderWriteLock(key);
            }
            return removed;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public Map<String, byte[]> hgetAll(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return Map.of();
            }
            Map<String, byte[]> hash = entry.asHash();
            Map<String, byte[]> copy = new LinkedHashMap<>(hash.size());
            for (Map.Entry<String, byte[]> kv : hash.entrySet()) {
                copy.put(kv.getKey(), kv.getValue().clone());
            }
            return copy;
        } finally {
            lock.readLock().unlock();
        }
    }

    public boolean hexists(String key, String field) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return false;
            }
            return entry.asHash().containsKey(field);
        } finally {
            lock.readLock().unlock();
        }
    }

    public long hlen(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return 0L;
            }
            return entry.asHash().size();
        } finally {
            lock.readLock().unlock();
        }
    }

    // ==================== Set Commands ====================

    public long sadd(String key, List<String> members) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                entry = DataEntry.newSet();
                map.put(key, entry);
            }
            Set<String> set = entry.asSet();
            long added = 0;
            for (String m : members) {
                if (set.add(m)) {
                    added++;
                }
            }
            return added;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public long srem(String key, List<String> members) {
        lock.writeLock().lock();
        try {
            DataEntry entry = getAliveUnderWriteLock(key, nowMillis());
            if (entry == null) {
                return 0L;
            }
            Set<String> set = entry.asSet();
            long removed = 0;
            for (String m : members) {
                if (set.remove(m)) {
                    removed++;
                }
            }
            if (set.isEmpty()) {
                removeKeyUnderWriteLock(key);
            }
            return removed;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public List<String> smembers(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return List.of();
            }
            return new ArrayList<>(entry.asSet());
        } finally {
            lock.readLock().unlock();
        }
    }

    public boolean sismember(String key, String member) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return false;
            }
            return entry.asSet().contains(member);
        } finally {
            lock.readLock().unlock();
        }
    }

    public long scard(String key) {
        lock.readLock().lock();
        try {
            DataEntry entry = getAliveUnderReadLock(key, nowMillis());
            if (entry == null) {
                return 0L;
            }
            return entry.asSet().size();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true) && expiryExecutor != null) {
            expiryExecutor.shutdownNow();
        }
    }

    // ==================== Utilities ====================

    private static long saturatingAdd(long a, long b) {
        if (b > 0 && a > Long.MAX_VALUE - b) {
            return Long.MAX_VALUE;
        }
        if (b < 0 && a < Long.MIN_VALUE - b) {
            return Long.MIN_VALUE;
        }
        return a + b;
    }

    /**
     * Strict Redis 64-bit signed integer parser (matches {@code string2ll} semantics:
     * rejects whitespace, leading {@code +}, leading zeros on multi-digit numbers, and {@code -0}).
     */
    public static long parseRedisInt64(String s) {
        if (s == null || s.isEmpty()) {
            throw new InvalidIntegerException("ERR value is not an integer or out of range");
        }
        int len = s.length();
        int start = 0;
        boolean negative = false;
        char first = s.charAt(0);
        if (first == '-') {
            if (len == 1) {
                throw new InvalidIntegerException("ERR value is not an integer or out of range");
            }
            negative = true;
            start = 1;
        }
        if (s.charAt(start) == '0' && (len - start > 1 || negative)) {
            throw new InvalidIntegerException("ERR value is not an integer or out of range");
        }
        for (int i = start; i < len; i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                throw new InvalidIntegerException("ERR value is not an integer or out of range");
            }
        }
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new InvalidIntegerException("ERR value is not an integer or out of range");
        }
    }

    /**
     * Iterative polynomial-time Redis glob matcher supporting {@code *}, {@code ?}, {@code [abc]},
     * {@code [^a]}, {@code [a-z]}, and {@code \} escapes. Immune to regex ReDoS, deep-recursion
     * {@link StackOverflowError}, and O(|P|^2) unclosed-bracket scans, with early exit when no
     * state remains reachable.
     */
    public static boolean globMatch(String pattern, String text) {
        if ("*".equals(pattern)) {
            return true;
        }
        int pLen = pattern.length();
        int tLen = text.length();
        boolean[] dp = new boolean[tLen + 1];
        boolean[] next = new boolean[tLen + 1];
        dp[0] = true;

        boolean noMoreClosingBrackets = false;
        int pi = 0;
        while (pi < pLen) {
            char pc = pattern.charAt(pi);
            boolean anyTrue = false;

            if (pc == '*') {
                while (pi < pLen && pattern.charAt(pi) == '*') {
                    pi++;
                }
                next[0] = dp[0];
                anyTrue = next[0];
                for (int ti = 1; ti <= tLen; ti++) {
                    boolean val = dp[ti] || next[ti - 1];
                    next[ti] = val;
                    if (val) {
                        anyTrue = true;
                    }
                }
            } else if (pc == '?') {
                pi++;
                next[0] = false;
                for (int ti = 1; ti <= tLen; ti++) {
                    boolean val = dp[ti - 1];
                    next[ti] = val;
                    if (val) {
                        anyTrue = true;
                    }
                }
            } else if (pc == '\\') {
                char literal = (pi + 1 < pLen) ? pattern.charAt(pi + 1) : '\\';
                pi += (pi + 1 < pLen) ? 2 : 1;
                next[0] = false;
                for (int ti = 1; ti <= tLen; ti++) {
                    boolean val = dp[ti - 1] && text.charAt(ti - 1) == literal;
                    next[ti] = val;
                    if (val) {
                        anyTrue = true;
                    }
                }
            } else if (pc == '[') {
                int close = noMoreClosingBrackets ? -1 : findClosingBracket(pattern, pi + 1);
                if (close < 0) {
                    noMoreClosingBrackets = true;
                    pi++;
                    next[0] = false;
                    for (int ti = 1; ti <= tLen; ti++) {
                        boolean val = dp[ti - 1] && text.charAt(ti - 1) == '[';
                        next[ti] = val;
                        if (val) {
                            anyTrue = true;
                        }
                    }
                } else {
                    int classStart = pi + 1;
                    pi = close + 1;
                    next[0] = false;
                    for (int ti = 1; ti <= tLen; ti++) {
                        boolean val = dp[ti - 1]
                                && matchCharClass(pattern, classStart, close, text.charAt(ti - 1));
                        next[ti] = val;
                        if (val) {
                            anyTrue = true;
                        }
                    }
                }
            } else {
                pi++;
                next[0] = false;
                for (int ti = 1; ti <= tLen; ti++) {
                    boolean val = dp[ti - 1] && text.charAt(ti - 1) == pc;
                    next[ti] = val;
                    if (val) {
                        anyTrue = true;
                    }
                }
            }

            if (!anyTrue) {
                return false;
            }
            boolean[] tmp = dp;
            dp = next;
            next = tmp;
        }
        return dp[tLen];
    }

    private static int findClosingBracket(String pattern, int start) {
        int len = pattern.length();
        int i = start;
        if (i < len && pattern.charAt(i) == '^') {
            i++;
        }
        while (i < len) {
            char c = pattern.charAt(i);
            if (c == '\\' && i + 1 < len) {
                i += 2;
                continue;
            }
            if (c == ']') {
                return i;
            }
            i++;
        }
        return -1;
    }

    private static boolean matchCharClass(String pattern, int start, int end, char ch) {
        boolean negate = false;
        int i = start;
        if (i < end && pattern.charAt(i) == '^') {
            negate = true;
            i++;
        }
        boolean matched = false;
        while (i < end) {
            char lo;
            if (pattern.charAt(i) == '\\' && i + 1 < end) {
                lo = pattern.charAt(i + 1);
                i += 2;
            } else {
                lo = pattern.charAt(i);
                i++;
            }

            if (i + 1 < end && pattern.charAt(i) == '-') {
                i++; // skip '-'
                char hi;
                if (pattern.charAt(i) == '\\' && i + 1 < end) {
                    hi = pattern.charAt(i + 1);
                    i += 2;
                } else {
                    hi = pattern.charAt(i);
                    i++;
                }
                if (lo <= hi && ch >= lo && ch <= hi) {
                    matched = true;
                }
            } else if (ch == lo) {
                matched = true;
            }
        }
        return negate ? !matched : matched;
    }
}
