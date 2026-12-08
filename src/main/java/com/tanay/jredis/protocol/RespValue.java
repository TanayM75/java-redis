package com.tanay.jredis.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Sealed algebraic representation of RESP2 wire protocol values.
 */
public sealed interface RespValue
        permits RespValue.SimpleString,
                RespValue.Error,
                RespValue.IntegerValue,
                RespValue.BulkString,
                RespValue.Array {

    SimpleString OK = new SimpleString("OK");
    SimpleString PONG = new SimpleString("PONG");
    IntegerValue ZERO = new IntegerValue(0L);
    IntegerValue ONE = new IntegerValue(1L);
    BulkString NULL_BULK = new BulkString(null);
    Array NULL_ARRAY = new Array(null);
    Array EMPTY_ARRAY = new Array(List.of());

    record SimpleString(String value) implements RespValue {
        public SimpleString {
            Objects.requireNonNull(value, "SimpleString value must not be null");
            if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
                throw new IllegalArgumentException("SimpleString must not contain CR or LF");
            }
        }
    }

    record Error(String message) implements RespValue {
        public Error {
            Objects.requireNonNull(message, "Error message must not be null");
            if (message.indexOf('\r') >= 0 || message.indexOf('\n') >= 0) {
                throw new IllegalArgumentException("Error message must not contain CR or LF");
            }
        }

        public static Error of(String rawMessage) {
            Objects.requireNonNull(rawMessage, "Error message must not be null");
            String sanitized = rawMessage.replace('\r', ' ').replace('\n', ' ');
            return new Error(sanitized);
        }
    }

    record IntegerValue(long value) implements RespValue {
        public static IntegerValue of(long value) {
            if (value == 0L) {
                return ZERO;
            }
            if (value == 1L) {
                return ONE;
            }
            return new IntegerValue(value);
        }
    }

    record BulkString(byte[] bytes) implements RespValue {
        public BulkString {
            bytes = (bytes == null) ? null : bytes.clone();
        }

        @Override
        public byte[] bytes() {
            return (bytes == null) ? null : bytes.clone();
        }

        public static BulkString of(String text) {
            if (text == null) {
                return NULL_BULK;
            }
            return new BulkString(text.getBytes(StandardCharsets.UTF_8));
        }

        public static BulkString of(byte[] data) {
            if (data == null) {
                return NULL_BULK;
            }
            return new BulkString(data);
        }

        public static BulkString nullBulk() {
            return NULL_BULK;
        }

        public boolean isNull() {
            return bytes == null;
        }

        public int length() {
            return bytes == null ? -1 : bytes.length;
        }

        public String asString() {
            return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof BulkString other)) {
                return false;
            }
            return Arrays.equals(this.bytes, other.bytes);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(this.bytes);
        }

        @Override
        public String toString() {
            return bytes == null ? "BulkString[null]" : "BulkString[" + asString() + "]";
        }
    }

    record Array(List<RespValue> elements) implements RespValue {
        public Array {
            elements = (elements == null) ? null : List.copyOf(elements);
        }

        public static Array of(RespValue... values) {
            if (values == null) {
                return NULL_ARRAY;
            }
            if (values.length == 0) {
                return EMPTY_ARRAY;
            }
            return new Array(List.of(values));
        }

        public static Array of(List<RespValue> values) {
            if (values == null) {
                return NULL_ARRAY;
            }
            if (values.isEmpty()) {
                return EMPTY_ARRAY;
            }
            return new Array(values);
        }

        public static Array nullArray() {
            return NULL_ARRAY;
        }

        public static Array empty() {
            return EMPTY_ARRAY;
        }

        public boolean isNull() {
            return elements == null;
        }
    }
}
