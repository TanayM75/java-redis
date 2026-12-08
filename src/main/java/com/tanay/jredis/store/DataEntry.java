package com.tanay.jredis.store;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Internal value container stored for each key in {@link KeyValueStore}.
 * Uses typed fields rather than unchecked casts for strict compile-time type safety.
 */
public final class DataEntry {

    public static final long NO_EXPIRY = -1L;
    public static final int MAX_STRING_SIZE = 16 * 1024 * 1024; // 16 MiB

    private final ValueType type;
    private byte[] stringValue;
    private final ArrayDeque<byte[]> listValue;
    private final LinkedHashMap<String, byte[]> hashValue;
    private final LinkedHashSet<String> setValue;
    private volatile long expiresAtMillis;

    private DataEntry(
            ValueType type,
            byte[] stringValue,
            ArrayDeque<byte[]> listValue,
            LinkedHashMap<String, byte[]> hashValue,
            LinkedHashSet<String> setValue,
            long expiresAtMillis) {
        this.type = Objects.requireNonNull(type, "type must not be null");
        this.stringValue = stringValue;
        this.listValue = listValue;
        this.hashValue = hashValue;
        this.setValue = setValue;
        this.expiresAtMillis = expiresAtMillis;
    }

    public static DataEntry ofString(byte[] bytes, long expiresAtMillis) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        return new DataEntry(ValueType.STRING, bytes.clone(), null, null, null, expiresAtMillis);
    }

    public static DataEntry newList() {
        return new DataEntry(ValueType.LIST, null, new ArrayDeque<>(), null, null, NO_EXPIRY);
    }

    public static DataEntry newHash() {
        return new DataEntry(ValueType.HASH, null, null, new LinkedHashMap<>(), null, NO_EXPIRY);
    }

    public static DataEntry newSet() {
        return new DataEntry(ValueType.SET, null, null, null, new LinkedHashSet<>(), NO_EXPIRY);
    }

    public ValueType type() {
        return type;
    }

    public long expiresAtMillis() {
        return expiresAtMillis;
    }

    public void setExpiresAtMillis(long expiresAtMillis) {
        this.expiresAtMillis = expiresAtMillis;
    }

    public boolean hasExpiry() {
        return expiresAtMillis != NO_EXPIRY;
    }

    public boolean isExpired(long nowMillis) {
        long exp = expiresAtMillis;
        return exp != NO_EXPIRY && nowMillis >= exp;
    }

    public byte[] asStringBytes() {
        requireType(ValueType.STRING);
        return stringValue.clone();
    }

    public int stringLength() {
        requireType(ValueType.STRING);
        return stringValue.length;
    }

    public void setStringBytes(byte[] newBytes) {
        requireType(ValueType.STRING);
        this.stringValue = newBytes.clone();
    }

    public int appendStringBytes(byte[] suffix) {
        return appendStringBytes(suffix, MAX_STRING_SIZE);
    }

    public int appendStringBytes(byte[] suffix, int maxStringSize) {
        requireType(ValueType.STRING);
        Objects.requireNonNull(suffix, "suffix must not be null");
        long newSize = (long) stringValue.length + (long) suffix.length;
        if (newSize > maxStringSize) {
            throw new StringSizeLimitException();
        }
        if (suffix.length == 0) {
            return stringValue.length;
        }
        byte[] combined = new byte[(int) newSize];
        System.arraycopy(stringValue, 0, combined, 0, stringValue.length);
        System.arraycopy(suffix, 0, combined, stringValue.length, suffix.length);
        this.stringValue = combined;
        return combined.length;
    }

    public Deque<byte[]> asList() {
        requireType(ValueType.LIST);
        return listValue;
    }

    public Map<String, byte[]> asHash() {
        requireType(ValueType.HASH);
        return hashValue;
    }

    public Set<String> asSet() {
        requireType(ValueType.SET);
        return setValue;
    }

    private void requireType(ValueType expected) {
        if (this.type != expected) {
            throw new WrongTypeException();
        }
    }

    /**
     * Thrown when a command operates on a key holding a different Redis data type.
     */
    public static final class WrongTypeException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public static final String REDIS_MESSAGE =
                "WRONGTYPE Operation against a key holding the wrong kind of value";

        public WrongTypeException() {
            super(REDIS_MESSAGE);
        }
    }

    /**
     * Thrown when an {@code APPEND} or string mutation would exceed the configured max string size.
     */
    public static final class StringSizeLimitException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public static final String REDIS_MESSAGE = "ERR string exceeds maximum allowed size";

        public StringSizeLimitException() {
            super(REDIS_MESSAGE);
        }
    }
}
