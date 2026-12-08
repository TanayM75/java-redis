package com.tanay.jredis.protocol;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Streaming RESP2 and optional Redis inline-command parser with strict size, element,
 * cumulative frame, and nesting-depth bounds to protect against memory exhaustion
 * and stack-overflow attacks.
 */
public final class RespParser {

    public static final int DEFAULT_MAX_BULK_SIZE = 16 * 1024 * 1024; // 16 MiB
    public static final int DEFAULT_MAX_ARRAY_LENGTH = 100_000;
    public static final int DEFAULT_MAX_LINE_LENGTH = 64 * 1024; // 64 KiB
    public static final int DEFAULT_MAX_NESTING_DEPTH = 32;
    public static final long DEFAULT_MAX_FRAME_BYTES = 32L * 1024 * 1024; // 32 MiB
    public static final int DEFAULT_MAX_TOTAL_ELEMENTS = 100_000;

    private static final int BULK_READ_CHUNK_SIZE = 8192;
    private static final int MAX_ERROR_SNIPPET_LENGTH = 64;

    private final BufferedInputStream in;
    private final int maxBulkSize;
    private final int maxArrayLength;
    private final int maxLineLength;
    private final int maxNestingDepth;
    private final long maxFrameBytes;
    private final int maxTotalElements;
    private final boolean allowInline;

    private long bytesConsumed;
    private boolean eofReached;

    public RespParser(InputStream inputStream) {
        this(
                inputStream,
                DEFAULT_MAX_BULK_SIZE,
                DEFAULT_MAX_ARRAY_LENGTH,
                DEFAULT_MAX_LINE_LENGTH,
                DEFAULT_MAX_NESTING_DEPTH,
                DEFAULT_MAX_FRAME_BYTES,
                DEFAULT_MAX_TOTAL_ELEMENTS,
                true);
    }

    public RespParser(
            InputStream inputStream,
            int maxBulkSize,
            int maxArrayLength,
            int maxLineLength,
            int maxNestingDepth) {
        this(
                inputStream,
                maxBulkSize,
                maxArrayLength,
                maxLineLength,
                maxNestingDepth,
                DEFAULT_MAX_FRAME_BYTES,
                DEFAULT_MAX_TOTAL_ELEMENTS,
                true);
    }

    public RespParser(
            InputStream inputStream,
            int maxBulkSize,
            int maxArrayLength,
            int maxLineLength,
            int maxNestingDepth,
            long maxFrameBytes,
            int maxTotalElements,
            boolean allowInline) {
        Objects.requireNonNull(inputStream, "inputStream must not be null");
        if (maxBulkSize < 0) {
            throw new IllegalArgumentException("maxBulkSize must be >= 0");
        }
        if (maxArrayLength < 0) {
            throw new IllegalArgumentException("maxArrayLength must be >= 0");
        }
        if (maxLineLength < 1) {
            throw new IllegalArgumentException("maxLineLength must be >= 1");
        }
        if (maxNestingDepth < 1) {
            throw new IllegalArgumentException("maxNestingDepth must be >= 1");
        }
        if (maxFrameBytes < 1) {
            throw new IllegalArgumentException("maxFrameBytes must be >= 1");
        }
        if (maxTotalElements < 1) {
            throw new IllegalArgumentException("maxTotalElements must be >= 1");
        }
        this.in = (inputStream instanceof BufferedInputStream bis)
                ? bis
                : new BufferedInputStream(inputStream, 8192);
        this.maxBulkSize = maxBulkSize;
        this.maxArrayLength = maxArrayLength;
        this.maxLineLength = maxLineLength;
        this.maxNestingDepth = maxNestingDepth;
        this.maxFrameBytes = maxFrameBytes;
        this.maxTotalElements = maxTotalElements;
        this.allowInline = allowInline;
    }

    /**
     * Creates a strict RESP2-only parser (inline commands disabled), suitable for AOF replay.
     */
    public static RespParser strictResp(InputStream inputStream) {
        return new RespParser(
                inputStream,
                DEFAULT_MAX_BULK_SIZE,
                DEFAULT_MAX_ARRAY_LENGTH,
                DEFAULT_MAX_LINE_LENGTH,
                DEFAULT_MAX_NESTING_DEPTH,
                DEFAULT_MAX_FRAME_BYTES,
                DEFAULT_MAX_TOTAL_ELEMENTS,
                false);
    }

    /**
     * Exact number of wire bytes consumed from the stream so far.
     */
    public long bytesConsumed() {
        return bytesConsumed;
    }

    /**
     * Returns {@code true} if the underlying stream hit EOF during parsing.
     */
    public boolean reachedEof() {
        return eofReached;
    }

    /**
     * Parses the next RESP2 value (or inline command when enabled) from the stream.
     *
     * @return the next {@link RespValue}, or {@code null} on clean EOF between messages.
     * @throws ProtocolException if the wire payload is malformed or exceeds safety bounds.
     * @throws IOException       if an underlying stream read fails.
     */
    public RespValue readValue() throws IOException {
        FrameBudget budget = new FrameBudget(maxFrameBytes, maxTotalElements);
        return readValue(0, allowInline, budget);
    }

    private RespValue readValue(int depth, boolean allowInlineHere, FrameBudget budget) throws IOException {
        if (depth > maxNestingDepth) {
            throw new ProtocolException("RESP array nesting depth exceeds maximum of " + maxNestingDepth);
        }

        while (true) {
            int first = readByte(null);
            if (first == -1) {
                if (depth == 0) {
                    return null;
                }
                throw new ProtocolException("Unexpected end of stream while reading nested RESP value");
            }
            // Top-level blank inline lines are ignored when inline mode is enabled.
            if (allowInlineHere && (first == '\r' || first == '\n')) {
                continue;
            }
            budget.consumeBytes(1);

            RespValue parsed = switch (first) {
                case '+' -> new RespValue.SimpleString(readCrlfLine(budget));
                case '-' -> new RespValue.Error(readCrlfLine(budget));
                case ':' -> RespValue.IntegerValue.of(parseLongStrict(readCrlfLine(budget), "integer"));
                case '$' -> readBulkString(budget);
                case '*' -> readArray(depth, budget);
                default -> {
                    if (!allowInlineHere) {
                        throw new ProtocolException(
                                "Invalid RESP type byte: 0x" + Integer.toHexString(first));
                    }
                    RespValue.Array inline = readInlineCommand(first, budget);
                    if (inline.elements().isEmpty()) {
                        // Reset per-frame budget for blank whitespace-only inline lines.
                        budget.reset();
                        yield null;
                    }
                    yield inline;
                }
            };
            if (parsed != null) {
                return parsed;
            }
        }
    }

    private RespValue.BulkString readBulkString(FrameBudget budget) throws IOException {
        String lenLine = readCrlfLine(budget);
        long length = parseLongStrict(lenLine, "bulk length");
        if (length == -1L) {
            return RespValue.BulkString.nullBulk();
        }
        if (length < -1L) {
            throw new ProtocolException("Invalid negative bulk length: " + length);
        }
        if (length > maxBulkSize) {
            throw new ProtocolException(
                    "Bulk string length " + length + " exceeds maximum allowed size of " + maxBulkSize);
        }

        int intLen = (int) length;
        // Pre-check cumulative frame byte budget (payload + trailing CRLF) before allocating.
        budget.checkRemainingBytes((long) intLen + 2L);

        // Read incrementally in bounded chunks to avoid heap amplification on truncated/hostile streams.
        ByteArrayOutputStream payload = new ByteArrayOutputStream(Math.min(intLen, BULK_READ_CHUNK_SIZE));
        byte[] chunk = new byte[Math.min(Math.max(intLen, 1), BULK_READ_CHUNK_SIZE)];
        int remaining = intLen;
        while (remaining > 0) {
            int toRead = Math.min(remaining, chunk.length);
            int read = readChunk(chunk, toRead, budget);
            if (read == -1) {
                throw new ProtocolException("Unexpected end of stream while reading bulk string payload");
            }
            payload.write(chunk, 0, read);
            remaining -= read;
        }

        int cr = readByte(budget);
        int lf = readByte(budget);
        if (cr != '\r' || lf != '\n') {
            throw new ProtocolException("Bulk string payload must be terminated by CRLF");
        }
        return RespValue.BulkString.of(payload.toByteArray());
    }

    private RespValue.Array readArray(int depth, FrameBudget budget) throws IOException {
        String countLine = readCrlfLine(budget);
        long count = parseLongStrict(countLine, "array length");
        if (count == -1L) {
            return RespValue.Array.nullArray();
        }
        if (count < -1L) {
            throw new ProtocolException("Invalid negative array length: " + count);
        }
        if (count > maxArrayLength) {
            throw new ProtocolException(
                    "Array length " + count + " exceeds maximum allowed length of " + maxArrayLength);
        }

        int intCount = (int) count;
        budget.consumeElements(intCount);
        if (intCount == 0) {
            return RespValue.Array.empty();
        }
        List<RespValue> elements = new ArrayList<>(Math.min(intCount, 64));
        for (int i = 0; i < intCount; i++) {
            elements.add(readValue(depth + 1, false, budget));
        }
        return RespValue.Array.of(elements);
    }

    /**
     * Reads a CRLF-terminated line (excluding the trailing CRLF), bounded by {@code maxLineLength}.
     */
    private String readCrlfLine(FrameBudget budget) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(64);
        while (true) {
            int b = readByte(budget);
            if (b == -1) {
                throw new ProtocolException("Unexpected end of stream before CRLF");
            }
            if (b == '\r') {
                int next = readByte(budget);
                if (next == '\n') {
                    return buf.toString(StandardCharsets.UTF_8);
                }
                if (next == -1) {
                    throw new ProtocolException("Unexpected end of stream after CR");
                }
                throw new ProtocolException("Expected LF after CR in RESP line");
            }
            if (b == '\n') {
                throw new ProtocolException("Unexpected bare LF in RESP frame (CRLF required)");
            }
            if (buf.size() >= maxLineLength) {
                throw new ProtocolException(
                        "RESP line length exceeds maximum allowed length of " + maxLineLength);
            }
            buf.write(b);
        }
    }

    /**
     * Parses a Redis inline command (e.g., {@code PING\r\n} or {@code SET "my key" "hello world"\n}).
     */
    private RespValue.Array readInlineCommand(int firstByte, FrameBudget budget) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(64);
        buf.write(firstByte);

        while (true) {
            int b = readByte(budget);
            if (b == -1) {
                break;
            }
            if (b == '\n') {
                break;
            }
            if (b == '\r') {
                in.mark(1);
                int next = in.read();
                if (next == '\n') {
                    bytesConsumed++;
                    budget.consumeBytes(1);
                } else if (next == -1) {
                    eofReached = true;
                } else {
                    in.reset();
                }
                break;
            }
            if (buf.size() >= maxLineLength) {
                throw new ProtocolException(
                        "Inline command length exceeds maximum allowed length of " + maxLineLength);
            }
            buf.write(b);
        }

        String line = buf.toString(StandardCharsets.UTF_8);
        List<RespValue> args = splitInlineArgs(line);
        if (args.size() > maxArrayLength) {
            throw new ProtocolException(
                    "Inline command argument count " + args.size()
                            + " exceeds maximum allowed length of " + maxArrayLength);
        }
        budget.consumeElements(args.size());
        return RespValue.Array.of(args);
    }

    private int readByte(FrameBudget budget) throws IOException {
        int b = in.read();
        if (b == -1) {
            eofReached = true;
            return -1;
        }
        bytesConsumed++;
        if (budget != null) {
            budget.consumeBytes(1);
        }
        return b;
    }

    private int readChunk(byte[] dst, int len, FrameBudget budget) throws IOException {
        int read = in.read(dst, 0, len);
        if (read == -1) {
            eofReached = true;
            return -1;
        }
        bytesConsumed += read;
        if (budget != null) {
            budget.consumeBytes(read);
        }
        return read;
    }

    private List<RespValue> splitInlineArgs(String line) throws ProtocolException {
        List<RespValue> args = new ArrayList<>();
        int i = 0;
        int len = line.length();

        while (i < len) {
            while (i < len && isInlineSpace(line.charAt(i))) {
                i++;
            }
            if (i >= len) {
                break;
            }

            ByteArrayOutputStream token = new ByteArrayOutputStream();
            char ch = line.charAt(i);
            if (ch == '"' || ch == '\'') {
                char quote = ch;
                i++;
                boolean closed = false;
                while (i < len) {
                    char c = line.charAt(i);
                    if (c == quote) {
                        closed = true;
                        i++;
                        break;
                    }
                    if (quote == '"' && c == '\\' && i + 1 < len) {
                        i++;
                        char esc = line.charAt(i);
                        switch (esc) {
                            case 'n' -> token.write('\n');
                            case 'r' -> token.write('\r');
                            case 't' -> token.write('\t');
                            case 'b' -> token.write('\b');
                            case 'a' -> token.write(0x07);
                            case '"' -> token.write('"');
                            case '\\' -> token.write('\\');
                            case 'x' -> {
                                if (i + 2 < len) {
                                    int hi = Character.digit(line.charAt(i + 1), 16);
                                    int lo = Character.digit(line.charAt(i + 2), 16);
                                    if (hi >= 0 && lo >= 0) {
                                        token.write((hi << 4) | lo);
                                        i += 2;
                                    } else {
                                        token.write('x');
                                    }
                                } else {
                                    token.write('x');
                                }
                            }
                            default -> {
                                int cp = line.codePointAt(i);
                                writeUtf8(token, cp);
                                i += Character.charCount(cp) - 1;
                            }
                        }
                        i++;
                    } else if (quote == '\'' && c == '\\' && i + 1 < len && line.charAt(i + 1) == '\'') {
                        token.write('\'');
                        i += 2;
                    } else {
                        int cp = line.codePointAt(i);
                        writeUtf8(token, cp);
                        i += Character.charCount(cp);
                    }
                }
                if (!closed) {
                    throw new ProtocolException("unbalanced quotes in request");
                }
                if (i < len && !isInlineSpace(line.charAt(i))) {
                    throw new ProtocolException("unbalanced quotes in request");
                }
            } else {
                while (i < len && !isInlineSpace(line.charAt(i))) {
                    char c = line.charAt(i);
                    if (c == '"' || c == '\'') {
                        throw new ProtocolException("unbalanced quotes in request");
                    }
                    int cp = line.codePointAt(i);
                    writeUtf8(token, cp);
                    i += Character.charCount(cp);
                }
            }

            if (token.size() > maxBulkSize) {
                throw new ProtocolException(
                        "Inline argument length exceeds maximum allowed size of " + maxBulkSize);
            }
            args.add(RespValue.BulkString.of(token.toByteArray()));
        }
        return args;
    }

    private static boolean isInlineSpace(char c) {
        return c == ' ' || c == '\t';
    }

    private static void writeUtf8(ByteArrayOutputStream out, int codePoint) {
        if (codePoint < 0x80) {
            out.write(codePoint);
        } else {
            byte[] encoded = new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8);
            out.writeBytes(encoded);
        }
    }

    /**
     * Strict RESP2 integer parser: rejects empty strings, whitespace, leading {@code +},
     * negative zero ({@code -0}), and leading zeros on multi-digit integers.
     */
    private static long parseLongStrict(String s, String kind) throws ProtocolException {
        if (s.isEmpty()) {
            throw new ProtocolException("Empty " + kind + " in RESP frame");
        }
        int len = s.length();
        int start = 0;
        boolean negative = false;
        char first = s.charAt(0);
        if (first == '-') {
            if (len == 1) {
                throw new ProtocolException("Invalid " + kind + ": '" + truncateSnippet(s) + "'");
            }
            negative = true;
            start = 1;
        }
        if (s.charAt(start) == '0' && (len - start > 1 || negative)) {
            throw new ProtocolException("Invalid " + kind + ": '" + truncateSnippet(s) + "'");
        }
        for (int i = start; i < len; i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                throw new ProtocolException("Invalid " + kind + ": '" + truncateSnippet(s) + "'");
            }
        }
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new ProtocolException("Invalid " + kind + ": '" + truncateSnippet(s) + "'");
        }
    }

    private static String truncateSnippet(String raw) {
        StringBuilder sb = new StringBuilder(Math.min(raw.length(), MAX_ERROR_SNIPPET_LENGTH + 3));
        int limit = Math.min(raw.length(), MAX_ERROR_SNIPPET_LENGTH);
        for (int i = 0; i < limit; i++) {
            char c = raw.charAt(i);
            sb.append((c >= 0x20 && c < 0x7F) ? c : '?');
        }
        if (raw.length() > MAX_ERROR_SNIPPET_LENGTH) {
            sb.append("...");
        }
        return sb.toString();
    }

    private static final class FrameBudget {
        private final long maxBytes;
        private final int maxElements;
        private long bytesUsed;
        private int elementsUsed;

        FrameBudget(long maxBytes, int maxElements) {
            this.maxBytes = maxBytes;
            this.maxElements = maxElements;
        }

        void consumeBytes(long count) throws ProtocolException {
            bytesUsed += count;
            if (bytesUsed > maxBytes) {
                throw new ProtocolException(
                        "RESP frame exceeds maximum allowed size of " + maxBytes + " bytes");
            }
        }

        void checkRemainingBytes(long additional) throws ProtocolException {
            if (additional > maxBytes - bytesUsed) {
                throw new ProtocolException(
                        "RESP frame exceeds maximum allowed size of " + maxBytes + " bytes");
            }
        }

        void consumeElements(int count) throws ProtocolException {
            if (count > maxElements - elementsUsed) {
                throw new ProtocolException(
                        "RESP frame exceeds maximum allowed total elements of " + maxElements);
            }
            elementsUsed += count;
        }

        void reset() {
            bytesUsed = 0;
            elementsUsed = 0;
        }
    }

    public static final class ProtocolException extends IOException {
        private static final long serialVersionUID = 1L;

        public ProtocolException(String message) {
            super(message);
        }
    }
}
