package com.tanay.jredis;

import com.tanay.jredis.command.CommandDispatcher;
import com.tanay.jredis.protocol.RespEncoder;
import com.tanay.jredis.protocol.RespParser;
import com.tanay.jredis.protocol.RespValue;
import com.tanay.jredis.server.RedisServer;
import com.tanay.jredis.store.KeyValueStore;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Self-contained unit and live concurrent TCP integration test suite for JRedis.
 * Zero external test framework dependencies.
 */
public final class JRedisTestSuite {

    @FunctionalInterface
    private interface TestCase {
        void run() throws Exception;
    }

    private record NamedTest(String name, TestCase body) {
    }

    private final List<NamedTest> tests = new ArrayList<>();
    private int passed = 0;
    private int failed = 0;

    public static void main(String[] args) {
        JRedisTestSuite suite = new JRedisTestSuite();
        suite.registerAll();
        boolean allPassed = suite.runAll();
        if (!allPassed) {
            System.exit(1);
        }
    }

    private void test(String name, TestCase body) {
        tests.add(new NamedTest(name, body));
    }

    private void registerAll() {
        // 1. RESP2 Protocol Tests
        test("RESP2: encode/parse round-trip for all types", this::testRespRoundTrip);
        test("RESP2: binary bulk string with CRLF and NUL bytes", this::testRespBinaryBulk);
        test("RESP2: streaming 1-byte chunked parser", this::testRespChunkedStream);
        test("RESP2: inline commands, quotes, escapes, and blank lines", this::testRespInlineCommands);
        test("RESP2: DoS bounds (bulk size, array length, line length, depth)", this::testRespDosBounds);
        test("RESP2: malformed frames throw ProtocolException", this::testRespMalformedFrames);

        // 2. Store & Command Tests — Strings
        test("Strings: SET/GET/NX/XX/EX/PX and syntax validation", this::testStringsSetOptions);
        test("Strings: MSET/MGET (including non-string nil)", this::testStringsMsetMget);
        test("Strings: INCR/DECR/INCRBY, TTL preservation, overflow & strict int", this::testStringsNumeric);
        test("Strings: APPEND and STRLEN with UTF-8", this::testStringsAppendStrlen);

        // 3. Keys, Glob Matching & Real TTL Expiry
        test("Keys: DEL, EXISTS, TYPE, DBSIZE, FLUSHDB", this::testKeysBasics);
        test("Keys: KEYS glob patterns and ReDoS resistance", this::testKeysGlobPatterns);
        test("TTL: real PX expiry, TTL/PTTL/PERSIST, EXPIRE <= 0", this::testRealPxExpiry);
        test("TTL: background active expiry sweeps unaccessed keys", this::testActiveBackgroundExpiry);

        // 4. Data Structures — Lists, Hashes, Sets
        test("Lists: LPUSH, RPUSH, LPOP/RPOP (single & count), LRANGE, LLEN, auto-delete", this::testLists);
        test("Hashes: HSET, HGET, HDEL, HGETALL, HEXISTS, HLEN, auto-delete", this::testHashes);
        test("Sets: SADD, SREM, SMEMBERS, SISMEMBER, SCARD, auto-delete", this::testSets);

        // 5. WRONGTYPE & Error Semantics
        test("Errors: WRONGTYPE enforcement across all data types", this::testWrongTypeEnforcement);
        test("Errors: arity validation, unknown commands, case insensitivity", this::testArityAndErrors);

        // 6. AOF Persistence & Recovery
        test("AOF: persistence replay across full server restart including TTLs", this::testAofReloadRecovery);

        // 7. Live TCP Integration Tests
        test("TCP: server commands PING, ECHO, INFO, COMMAND, QUIT & inline", this::testTcpServerCommands);
        test("TCP: pipelining 200 commands in a single flush", this::testTcpPipelining);
        test("TCP: protocol error isolates bad client without affecting others", this::testTcpErrorIsolation);
        test("TCP: 16 concurrent clients x 100 operations stress test", this::testTcpConcurrentClients);

        // 8. Review & Security Hardening Regression Tests (TAG-6)
        test("Regression: pipelining trailing blank lines & split TCP packet (no deadlock)", this::testTcpPipeliningEdgeCases);
        test("Regression: concurrent multi-client AOF ordering & restart verification", this::testConcurrentAofOrderingAndRestart);
        test("Regression: active expiry with >300 long-TTL keys + expired keys", this::testActiveExpiryNoStarvation);
        test("Regression: truncated trailing AOF recovery & symlink rejection", this::testAofTruncatedTailAndSecurity);
        test("Regression: KEYS unclosed '[' perf & 1024-char pattern length cap", this::testKeysUnclosedBracketAndCap);
        test("Regression: APPEND max string size cap", this::testAppendSizeCap);
        test("Regression: maxClients connection cap enforcement & permit release", this::testMaxClientsCap);
        test("Regression: ttl() near Long.MAX_VALUE has no rounding overflow", this::testTtlNearLongMaxValue);
        test("Regression: RespParser strict ints, cumulative frame limits & error truncation", this::testParserHardeningAndErrorTruncation);
    }

    private boolean runAll() {
        System.out.println("=== JRedis Test Suite (" + tests.size() + " tests) ===");
        long suiteStart = System.nanoTime();
        for (NamedTest t : tests) {
            long start = System.nanoTime();
            try {
                t.body().run();
                long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
                passed++;
                System.out.printf("  [PASS] %s (%d ms)%n", t.name(), elapsedMs);
            } catch (Throwable err) {
                failed++;
                System.out.printf("  [FAIL] %s: %s%n", t.name(), err);
                err.printStackTrace(System.out);
            }
        }
        long totalMs = (System.nanoTime() - suiteStart) / 1_000_000L;
        System.out.printf(
                "=== Results: %d passed, %d failed, %d total (%d ms) ===%n",
                passed, failed, tests.size(), totalMs);
        return failed == 0;
    }

    // ==================== 1. RESP2 Protocol Tests ====================

    private void testRespRoundTrip() throws Exception {
        List<RespValue> samples = List.of(
                RespValue.OK,
                RespValue.PONG,
                new RespValue.Error("ERR something went wrong"),
                RespValue.IntegerValue.of(0),
                RespValue.IntegerValue.of(1),
                RespValue.IntegerValue.of(-42),
                RespValue.IntegerValue.of(Long.MAX_VALUE),
                RespValue.IntegerValue.of(Long.MIN_VALUE),
                RespValue.BulkString.of(""),
                RespValue.BulkString.of("hello world"),
                RespValue.BulkString.of("unicode: café 日本語 🚀"),
                RespValue.NULL_BULK,
                RespValue.EMPTY_ARRAY,
                RespValue.NULL_ARRAY,
                RespValue.Array.of(
                        RespValue.BulkString.of("SET"),
                        RespValue.BulkString.of("k"),
                        RespValue.IntegerValue.of(123),
                        RespValue.Array.of(RespValue.OK, RespValue.NULL_BULK)));

        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        for (RespValue sample : samples) {
            RespEncoder.encode(sample, wire);
        }

        RespParser parser = new RespParser(new ByteArrayInputStream(wire.toByteArray()));
        for (RespValue expected : samples) {
            RespValue actual = parser.readValue();
            assertEquals(expected, actual, "RESP round-trip mismatch");
        }
        assertNull(parser.readValue(), "Expected clean EOF after all values");
    }

    private void testRespBinaryBulk() throws Exception {
        byte[] binary = {0x00, 0x01, '\r', '\n', '$', '*', (byte) 0xFF, 0x7F, '\n', '\r'};
        RespValue.BulkString original = RespValue.BulkString.of(binary);
        byte[] encoded = RespEncoder.encodeToBytes(original);

        RespParser parser = new RespParser(new ByteArrayInputStream(encoded));
        RespValue decoded = parser.readValue();
        assertEquals(original, decoded, "Binary bulk string round-trip mismatch");
        assertTrue(Arrays.equals(binary, ((RespValue.BulkString) decoded).bytes()), "Bytes differ");
    }

    private void testRespChunkedStream() throws Exception {
        RespValue expected = RespValue.Array.of(
                RespValue.BulkString.of("MSET"),
                RespValue.BulkString.of("alpha"),
                RespValue.BulkString.of("value\r\nwith\r\ncrlf"));
        byte[] encoded = RespEncoder.encodeToBytes(expected);

        InputStream oneByteAtATime = new InputStream() {
            private int pos = 0;

            @Override
            public int read() {
                return pos < encoded.length ? (encoded[pos++] & 0xFF) : -1;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (pos >= encoded.length) {
                    return -1;
                }
                b[off] = encoded[pos++];
                return 1;
            }
        };

        RespParser parser = new RespParser(oneByteAtATime);
        assertEquals(expected, parser.readValue(), "Chunked parse failed");
        assertNull(parser.readValue(), "Expected EOF");
    }

    private void testRespInlineCommands() throws Exception {
        String raw = "\r\n   \r\nPING\r\nSET \"my key\" \"line1\\nline2\"\nECHO 'single quoted'\r\n";
        RespParser parser = new RespParser(new ByteArrayInputStream(raw.getBytes(StandardCharsets.UTF_8)));

        assertEquals(
                RespValue.Array.of(RespValue.BulkString.of("PING")),
                parser.readValue(),
                "Inline PING");
        assertEquals(
                RespValue.Array.of(
                        RespValue.BulkString.of("SET"),
                        RespValue.BulkString.of("my key"),
                        RespValue.BulkString.of("line1\nline2")),
                parser.readValue(),
                "Inline SET with double quotes and escape");
        assertEquals(
                RespValue.Array.of(
                        RespValue.BulkString.of("ECHO"),
                        RespValue.BulkString.of("single quoted")),
                parser.readValue(),
                "Inline ECHO with single quotes");
        assertNull(parser.readValue(), "EOF after inline commands");

        // Unbalanced quotes must fail
        RespParser badQuote = new RespParser(
                new ByteArrayInputStream("SET key \"unclosed\r\n".getBytes(StandardCharsets.UTF_8)));
        assertThrows(RespParser.ProtocolException.class, badQuote::readValue, "Unbalanced quote");
    }

    private void testRespDosBounds() {
        // Oversized bulk string
        RespParser pBulk = new RespParser(
                new ByteArrayInputStream("$1025\r\n".getBytes(StandardCharsets.US_ASCII)),
                1024, 100, 1024, 8);
        assertThrows(RespParser.ProtocolException.class, pBulk::readValue, "Bulk size bound");

        // Oversized array length
        RespParser pArr = new RespParser(
                new ByteArrayInputStream("*101\r\n".getBytes(StandardCharsets.US_ASCII)),
                1024, 100, 1024, 8);
        assertThrows(RespParser.ProtocolException.class, pArr::readValue, "Array length bound");

        // Oversized line length
        String longLine = "+" + "a".repeat(200) + "\r\n";
        RespParser pLine = new RespParser(
                new ByteArrayInputStream(longLine.getBytes(StandardCharsets.US_ASCII)),
                1024, 100, 64, 8);
        assertThrows(RespParser.ProtocolException.class, pLine::readValue, "Line length bound");

        // Deep array nesting
        String deep = "*1\r\n".repeat(10) + ":1\r\n";
        RespParser pDepth = new RespParser(
                new ByteArrayInputStream(deep.getBytes(StandardCharsets.US_ASCII)),
                1024, 100, 1024, 5);
        assertThrows(RespParser.ProtocolException.class, pDepth::readValue, "Nesting depth bound");
    }

    private void testRespMalformedFrames() {
        List<String> malformed = List.of(
                "$-2\r\n",
                "*-5\r\n",
                ":notanumber\r\n",
                "$5\r\nhelloXX", // missing CRLF
                "$5\r\nhi", // truncated bulk
                "*2\r\n$3\r\nfoo\r\n", // truncated array
                "+no-crlf\n");
        for (String payload : malformed) {
            RespParser parser = new RespParser(
                    new ByteArrayInputStream(payload.getBytes(StandardCharsets.US_ASCII)));
            assertThrows(
                    RespParser.ProtocolException.class,
                    parser::readValue,
                    "Expected ProtocolException for: " + payload.replace("\r", "\\r").replace("\n", "\\n"));
        }
    }

    // ==================== 2. Strings Tests ====================

    private void testStringsSetOptions() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.OK, exec(d, "SET", "k1", "v1"), "SET basic");
            assertEquals(RespValue.BulkString.of("v1"), exec(d, "GET", "k1"), "GET basic");
            assertEquals(RespValue.NULL_BULK, exec(d, "GET", "missing"), "GET missing");

            // NX / XX
            assertEquals(RespValue.NULL_BULK, exec(d, "SET", "k1", "v2", "NX"), "SET NX on existing");
            assertEquals(RespValue.BulkString.of("v1"), exec(d, "GET", "k1"), "NX left original");
            assertEquals(RespValue.OK, exec(d, "SET", "k2", "v2", "NX"), "SET NX on missing");
            assertEquals(RespValue.NULL_BULK, exec(d, "SET", "k3", "v3", "XX"), "SET XX on missing");
            assertEquals(RespValue.OK, exec(d, "SET", "k1", "v1-updated", "XX"), "SET XX on existing");
            assertEquals(RespValue.BulkString.of("v1-updated"), exec(d, "GET", "k1"), "XX updated");

            // EX / PX + syntax errors
            assertEquals(RespValue.OK, exec(d, "SET", "exp1", "val", "EX", "30"), "SET EX");
            assertTrue(((RespValue.IntegerValue) exec(d, "TTL", "exp1")).value() > 0, "TTL positive");
            assertEquals(RespValue.OK, exec(d, "SET", "exp2", "val", "PX", "5000", "NX"), "SET PX NX");
            assertTrue(((RespValue.IntegerValue) exec(d, "PTTL", "exp2")).value() > 0, "PTTL positive");

            assertIsError(exec(d, "SET", "bad", "v", "EX", "10", "PX", "100"), "ERR syntax error");
            assertIsError(exec(d, "SET", "bad", "v", "NX", "XX"), "ERR syntax error");
            assertIsError(exec(d, "SET", "bad", "v", "EX", "0"), "ERR invalid expire time");
            assertIsError(exec(d, "SET", "bad", "v", "PX", "-5"), "ERR invalid expire time");
            assertIsError(exec(d, "SET", "bad", "v", "BOGUS"), "ERR syntax error");
        }
    }

    private void testStringsMsetMget() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.OK, exec(d, "MSET", "a", "1", "b", "2", "c", "3"), "MSET");
            exec(d, "LPUSH", "mylist", "item");

            RespValue mget = exec(d, "MGET", "a", "missing", "mylist", "c");
            assertEquals(
                    RespValue.Array.of(
                            RespValue.BulkString.of("1"),
                            RespValue.NULL_BULK,
                            RespValue.NULL_BULK,
                            RespValue.BulkString.of("3")),
                    mget,
                    "MGET returns nil for missing and non-string keys");

            assertIsError(exec(d, "MSET", "onlykey"), "ERR wrong number of arguments");
            assertIsError(exec(d, "MSET", "k1", "v1", "k2"), "ERR wrong number of arguments");
        }
    }

    private void testStringsNumeric() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.IntegerValue.of(1), exec(d, "INCR", "cnt"), "INCR missing");
            assertEquals(RespValue.IntegerValue.of(2), exec(d, "INCR", "cnt"), "INCR existing");
            assertEquals(RespValue.IntegerValue.of(1), exec(d, "DECR", "cnt"), "DECR");
            assertEquals(RespValue.IntegerValue.of(11), exec(d, "INCRBY", "cnt", "10"), "INCRBY +10");
            assertEquals(RespValue.IntegerValue.of(-4), exec(d, "INCRBY", "cnt", "-15"), "INCRBY -15");

            // Preserve TTL across INCR
            exec(d, "EXPIRE", "cnt", "60");
            assertEquals(RespValue.IntegerValue.of(-3), exec(d, "INCR", "cnt"), "INCR with TTL");
            assertTrue(((RespValue.IntegerValue) exec(d, "TTL", "cnt")).value() > 0, "TTL preserved");

            // Strict integer parsing
            exec(d, "SET", "bad1", "abc");
            exec(d, "SET", "bad2", " 42");
            exec(d, "SET", "bad3", "+42");
            exec(d, "SET", "bad4", "01");
            assertIsError(exec(d, "INCR", "bad1"), "ERR value is not an integer");
            assertIsError(exec(d, "INCR", "bad2"), "ERR value is not an integer");
            assertIsError(exec(d, "INCR", "bad3"), "ERR value is not an integer");
            assertIsError(exec(d, "INCR", "bad4"), "ERR value is not an integer");

            // Overflow detection
            exec(d, "SET", "max", Long.toString(Long.MAX_VALUE));
            assertIsError(exec(d, "INCR", "max"), "ERR increment or decrement would overflow");
        }
    }

    private void testStringsAppendStrlen() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.IntegerValue.of(0), exec(d, "STRLEN", "greeting"), "STRLEN missing");
            assertEquals(RespValue.IntegerValue.of(5), exec(d, "APPEND", "greeting", "Hello"), "APPEND new");
            assertEquals(RespValue.IntegerValue.of(11), exec(d, "APPEND", "greeting", " World"), "APPEND more");
            assertEquals(RespValue.BulkString.of("Hello World"), exec(d, "GET", "greeting"), "GET appended");
            assertEquals(RespValue.IntegerValue.of(11), exec(d, "STRLEN", "greeting"), "STRLEN ASCII");

            // UTF-8 byte length (🚀 is 4 UTF-8 bytes)
            exec(d, "SET", "emoji", "🚀");
            assertEquals(RespValue.IntegerValue.of(4), exec(d, "STRLEN", "emoji"), "STRLEN UTF-8 bytes");
        }
    }

    // ==================== 3. Keys, Glob & TTL Tests ====================

    private void testKeysBasics() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            exec(d, "SET", "s", "1");
            exec(d, "LPUSH", "l", "a");
            exec(d, "HSET", "h", "f", "v");
            exec(d, "SADD", "set", "m");

            assertEquals(RespValue.IntegerValue.of(4), exec(d, "DBSIZE"), "DBSIZE");
            assertEquals(new RespValue.SimpleString("string"), exec(d, "TYPE", "s"), "TYPE string");
            assertEquals(new RespValue.SimpleString("list"), exec(d, "TYPE", "l"), "TYPE list");
            assertEquals(new RespValue.SimpleString("hash"), exec(d, "TYPE", "h"), "TYPE hash");
            assertEquals(new RespValue.SimpleString("set"), exec(d, "TYPE", "set"), "TYPE set");
            assertEquals(new RespValue.SimpleString("none"), exec(d, "TYPE", "nope"), "TYPE none");

            assertEquals(RespValue.IntegerValue.of(3), exec(d, "EXISTS", "s", "s", "l", "nope"), "EXISTS counts duplicates");
            assertEquals(RespValue.IntegerValue.of(2), exec(d, "DEL", "s", "l", "nope"), "DEL count");
            assertEquals(RespValue.IntegerValue.of(2), exec(d, "DBSIZE"), "DBSIZE after DEL");

            assertEquals(RespValue.OK, exec(d, "FLUSHDB"), "FLUSHDB");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "DBSIZE"), "DBSIZE after FLUSHDB");
        }
    }

    private void testKeysGlobPatterns() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            exec(d, "MSET", "hello", "1", "hallo", "2", "hxllo", "3", "hbllo", "4", "user:1", "5", "user:22", "6");

            assertEquals(
                    Set.of("hello", "hallo", "hxllo", "hbllo"),
                    toStringSet(exec(d, "KEYS", "h?llo")),
                    "KEYS ?");
            assertEquals(
                    Set.of("hello", "hallo"),
                    toStringSet(exec(d, "KEYS", "h[ae]llo")),
                    "KEYS [ae]");
            assertEquals(
                    Set.of("hxllo", "hbllo"),
                    toStringSet(exec(d, "KEYS", "h[^ae]llo")),
                    "KEYS [^ae]");
            assertEquals(
                    Set.of("hallo", "hbllo"),
                    toStringSet(exec(d, "KEYS", "h[a-c]llo")),
                    "KEYS [a-c]");
            assertEquals(
                    Set.of("user:1", "user:22"),
                    toStringSet(exec(d, "KEYS", "user:*")),
                    "KEYS user:*");

            // ReDoS stress check: must complete rapidly in polynomial time
            String evilText = "a".repeat(200);
            String evilPattern = "*a*a*a*a*a*a*a*a*a*a*b";
            long start = System.nanoTime();
            assertFalse(KeyValueStore.globMatch(evilPattern, evilText), "Evil pattern should not match");
            long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
            assertTrue(elapsedMs < 200, "Glob matcher took too long: " + elapsedMs + " ms");
        }
    }

    private void testRealPxExpiry() throws Exception {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.IntegerValue.of(-2), exec(d, "TTL", "absent"), "TTL absent");
            assertEquals(RespValue.IntegerValue.of(-2), exec(d, "PTTL", "absent"), "PTTL absent");

            exec(d, "SET", "noexp", "v");
            assertEquals(RespValue.IntegerValue.of(-1), exec(d, "TTL", "noexp"), "TTL no expiry");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "PERSIST", "noexp"), "PERSIST no expiry");

            // SET with real PX 80ms
            assertEquals(RespValue.OK, exec(d, "SET", "short", "ephemeral", "PX", "80"), "SET PX 80");
            assertEquals(RespValue.BulkString.of("ephemeral"), exec(d, "GET", "short"), "Alive before expiry");
            long pttl = ((RespValue.IntegerValue) exec(d, "PTTL", "short")).value();
            assertTrue(pttl > 0 && pttl <= 80, "PTTL in range, got " + pttl);

            // PERSIST test on another key
            exec(d, "SET", "keep", "forever", "PX", "120");
            assertEquals(RespValue.IntegerValue.of(1), exec(d, "PERSIST", "keep"), "PERSIST removes TTL");
            assertEquals(RespValue.IntegerValue.of(-1), exec(d, "PTTL", "keep"), "PTTL after PERSIST");

            // Wait past 80ms
            Thread.sleep(160);
            assertEquals(RespValue.NULL_BULK, exec(d, "GET", "short"), "Expired key returns nil");
            assertEquals(RespValue.IntegerValue.of(-2), exec(d, "TTL", "short"), "Expired key TTL is -2");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "EXISTS", "short"), "Expired key EXISTS is 0");
            assertEquals(RespValue.BulkString.of("forever"), exec(d, "GET", "keep"), "Persisted key survives");

            // EXPIRE <= 0 deletes immediately
            assertEquals(RespValue.IntegerValue.of(1), exec(d, "EXPIRE", "keep", "0"), "EXPIRE 0 deletes");
            assertEquals(RespValue.NULL_BULK, exec(d, "GET", "keep"), "Deleted by EXPIRE 0");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "PEXPIRE", "missing", "100"), "PEXPIRE missing");
        }
    }

    private void testActiveBackgroundExpiry() throws Exception {
        try (KeyValueStore store = new KeyValueStore(java.time.Clock.systemUTC(), 30L)) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            for (int i = 0; i < 20; i++) {
                exec(d, "SET", "temp:" + i, "val", "PX", "50");
            }
            assertEquals(RespValue.IntegerValue.of(20), exec(d, "DBSIZE"), "20 keys initially");

            Thread.sleep(180);
            // Active background expiry should have cleaned keys even without individual GETs
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "DBSIZE"), "Active expiry cleared keys");
        }
    }

    // ==================== 4. Lists, Hashes, Sets Tests ====================

    private void testLists() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.IntegerValue.of(3), exec(d, "LPUSH", "q", "a", "b", "c"), "LPUSH 3");
            assertEquals(RespValue.IntegerValue.of(5), exec(d, "RPUSH", "q", "d", "e"), "RPUSH 2");
            assertEquals(RespValue.IntegerValue.of(5), exec(d, "LLEN", "q"), "LLEN 5");

            // Order should be [c, b, a, d, e]
            assertEquals(
                    List.of("c", "b", "a", "d", "e"),
                    toStringList(exec(d, "LRANGE", "q", "0", "-1")),
                    "LRANGE 0 -1");
            assertEquals(
                    List.of("b", "a", "d"),
                    toStringList(exec(d, "LRANGE", "q", "1", "-2")),
                    "LRANGE 1 -2");
            assertEquals(
                    List.of(),
                    toStringList(exec(d, "LRANGE", "q", "10", "20")),
                    "LRANGE out of range");

            assertEquals(RespValue.BulkString.of("c"), exec(d, "LPOP", "q"), "LPOP single");
            assertEquals(RespValue.BulkString.of("e"), exec(d, "RPOP", "q"), "RPOP single");
            assertEquals(
                    List.of("b", "a"),
                    toStringList(exec(d, "LPOP", "q", "2")),
                    "LPOP count");
            assertEquals(
                    List.of("d"),
                    toStringList(exec(d, "RPOP", "q", "5")),
                    "RPOP count drains list");

            // Auto-delete on empty
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "EXISTS", "q"), "Empty list auto-deleted");
            assertEquals(RespValue.NULL_BULK, exec(d, "LPOP", "q"), "LPOP empty");
            assertEquals(RespValue.NULL_ARRAY, exec(d, "RPOP", "q", "2"), "RPOP count missing");
        }
    }

    private void testHashes() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(
                    RespValue.IntegerValue.of(2),
                    exec(d, "HSET", "user:1", "name", "Tanay", "role", "Engineer"),
                    "HSET 2 new");
            assertEquals(
                    RespValue.IntegerValue.of(1),
                    exec(d, "HSET", "user:1", "role", "Staff", "city", "Hyderabad"),
                    "HSET 1 update + 1 new");
            assertEquals(RespValue.BulkString.of("Staff"), exec(d, "HGET", "user:1", "role"), "HGET updated");
            assertEquals(RespValue.NULL_BULK, exec(d, "HGET", "user:1", "missing"), "HGET missing");
            assertEquals(RespValue.IntegerValue.of(1), exec(d, "HEXISTS", "user:1", "name"), "HEXISTS true");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "HEXISTS", "user:1", "nope"), "HEXISTS false");
            assertEquals(RespValue.IntegerValue.of(3), exec(d, "HLEN", "user:1"), "HLEN 3");

            List<String> all = toStringList(exec(d, "HGETALL", "user:1"));
            assertEquals(6, all.size(), "HGETALL pairs");

            assertEquals(
                    RespValue.IntegerValue.of(2),
                    exec(d, "HDEL", "user:1", "name", "city", "nonexistent"),
                    "HDEL 2");
            assertEquals(RespValue.IntegerValue.of(1), exec(d, "HDEL", "user:1", "role"), "HDEL last");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "EXISTS", "user:1"), "Empty hash auto-deleted");
        }
    }

    private void testSets() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.IntegerValue.of(3), exec(d, "SADD", "tags", "java", "redis", "tcp", "java"), "SADD dedup");
            assertEquals(RespValue.IntegerValue.of(3), exec(d, "SCARD", "tags"), "SCARD");
            assertEquals(RespValue.IntegerValue.of(1), exec(d, "SISMEMBER", "tags", "redis"), "SISMEMBER true");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "SISMEMBER", "tags", "python"), "SISMEMBER false");
            assertEquals(Set.of("java", "redis", "tcp"), toStringSet(exec(d, "SMEMBERS", "tags")), "SMEMBERS");

            assertEquals(RespValue.IntegerValue.of(2), exec(d, "SREM", "tags", "java", "tcp", "missing"), "SREM 2");
            assertEquals(RespValue.IntegerValue.of(1), exec(d, "SREM", "tags", "redis"), "SREM last");
            assertEquals(RespValue.IntegerValue.of(0), exec(d, "EXISTS", "tags"), "Empty set auto-deleted");
        }
    }

    // ==================== 5. WRONGTYPE & Error Semantics ====================

    private void testWrongTypeEnforcement() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            exec(d, "SET", "str", "hello");
            exec(d, "LPUSH", "lst", "x");
            exec(d, "HSET", "hsh", "f", "v");
            exec(d, "SADD", "set", "m");

            // String ops on non-string
            assertIsError(exec(d, "GET", "lst"), "WRONGTYPE");
            assertIsError(exec(d, "INCR", "hsh"), "WRONGTYPE");
            assertIsError(exec(d, "APPEND", "set", "x"), "WRONGTYPE");
            assertIsError(exec(d, "STRLEN", "lst"), "WRONGTYPE");

            // List ops on non-list
            assertIsError(exec(d, "LPUSH", "str", "a"), "WRONGTYPE");
            assertIsError(exec(d, "RPUSH", "hsh", "a"), "WRONGTYPE");
            assertIsError(exec(d, "LPOP", "set"), "WRONGTYPE");
            assertIsError(exec(d, "LRANGE", "str", "0", "-1"), "WRONGTYPE");
            assertIsError(exec(d, "LLEN", "hsh"), "WRONGTYPE");

            // Hash ops on non-hash
            assertIsError(exec(d, "HSET", "str", "f", "v"), "WRONGTYPE");
            assertIsError(exec(d, "HGET", "lst", "f"), "WRONGTYPE");
            assertIsError(exec(d, "HDEL", "set", "f"), "WRONGTYPE");
            assertIsError(exec(d, "HGETALL", "str"), "WRONGTYPE");
            assertIsError(exec(d, "HLEN", "lst"), "WRONGTYPE");

            // Set ops on non-set
            assertIsError(exec(d, "SADD", "str", "m"), "WRONGTYPE");
            assertIsError(exec(d, "SREM", "lst", "m"), "WRONGTYPE");
            assertIsError(exec(d, "SMEMBERS", "hsh"), "WRONGTYPE");
            assertIsError(exec(d, "SISMEMBER", "str", "m"), "WRONGTYPE");
            assertIsError(exec(d, "SCARD", "lst"), "WRONGTYPE");
        }
    }

    private void testArityAndErrors() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.PONG, exec(d, "pInG"), "Case-insensitive PING");
            assertEquals(RespValue.OK, exec(d, "sEt", "ci", "ok"), "Case-insensitive SET");
            assertEquals(RespValue.BulkString.of("ok"), exec(d, "GeT", "ci"), "Case-insensitive GET");

            assertIsError(exec(d, "GET"), "ERR wrong number of arguments");
            assertIsError(exec(d, "GET", "a", "b"), "ERR wrong number of arguments");
            assertIsError(exec(d, "PING", "a", "b"), "ERR wrong number of arguments");
            assertIsError(exec(d, "ECHO"), "ERR wrong number of arguments");
            assertIsError(exec(d, "HSET", "h", "f"), "ERR wrong number of arguments");
            assertIsError(exec(d, "LRANGE", "l", "0"), "ERR wrong number of arguments");
            assertIsError(exec(d, "DOESNOTEXIST", "arg1"), "ERR unknown command");
        }
    }

    // ==================== 6. AOF Persistence & Recovery ====================

    private void testAofReloadRecovery() throws Exception {
        Path tempDir = Files.createTempDirectory("jredis-aof-test-");
        Path aofPath = tempDir.resolve("appendonly.aof");
        try {
            // Phase 1: Write diverse state and close server
            try (RedisServer server1 = new RedisServer("127.0.0.1", 0, aofPath)) {
                server1.start();
                try (TestClient client = new TestClient("127.0.0.1", server1.getPort())) {
                    assertEquals(RespValue.OK, client.command("SET", "persist_k", "hello"), "SET");
                    assertEquals(RespValue.NULL_BULK, client.command("SET", "persist_k", "nope", "NX"), "SET NX rejected");
                    assertEquals(RespValue.IntegerValue.of(5), client.command("INCRBY", "counter", "5"), "INCRBY");
                    assertEquals(RespValue.OK, client.command("SET", "to_delete", "bye"), "SET to_delete");
                    assertEquals(RespValue.IntegerValue.of(1), client.command("DEL", "to_delete"), "DEL");
                    assertEquals(RespValue.IntegerValue.of(2), client.command("RPUSH", "list_k", "one", "two"), "RPUSH");
                    assertEquals(RespValue.IntegerValue.of(2), client.command("HSET", "hash_k", "a", "1", "b", "2"), "HSET");
                    assertEquals(RespValue.IntegerValue.of(2), client.command("SADD", "set_k", "x", "y"), "SADD");
                    assertEquals(RespValue.OK, client.command("SET", "short_ttl", "gone", "PX", "80"), "SET short PX");
                    assertEquals(RespValue.OK, client.command("SET", "long_ttl", "alive", "EX", "60"), "SET long EX");
                }
            }

            // Let short_ttl expire while server is offline
            Thread.sleep(150);

            // Phase 2: Restart a brand new server from the same AOF
            try (RedisServer server2 = new RedisServer("127.0.0.1", 0, aofPath)) {
                server2.start();
                assertTrue(server2.getReplayedAofCommands() >= 9, "Expected replayed AOF commands");
                try (TestClient client = new TestClient("127.0.0.1", server2.getPort())) {
                    assertEquals(RespValue.BulkString.of("hello"), client.command("GET", "persist_k"), "String recovered");
                    assertEquals(RespValue.BulkString.of("5"), client.command("GET", "counter"), "Counter recovered");
                    assertEquals(RespValue.NULL_BULK, client.command("GET", "to_delete"), "Deleted key stays deleted");
                    assertEquals(List.of("one", "two"), toStringList(client.command("LRANGE", "list_k", "0", "-1")), "List recovered");
                    assertEquals(RespValue.BulkString.of("2"), client.command("HGET", "hash_k", "b"), "Hash recovered");
                    assertEquals(Set.of("x", "y"), toStringSet(client.command("SMEMBERS", "set_k")), "Set recovered");
                    assertEquals(RespValue.NULL_BULK, client.command("GET", "short_ttl"), "Expired TTL key did not resurrect");
                    assertEquals(RespValue.BulkString.of("alive"), client.command("GET", "long_ttl"), "Long TTL key survived");
                    long ttl = ((RespValue.IntegerValue) client.command("TTL", "long_ttl")).value();
                    assertTrue(ttl > 0 && ttl <= 60, "Recovered TTL valid: " + ttl);
                }
            }
        } finally {
            Files.deleteIfExists(aofPath);
            Files.deleteIfExists(tempDir);
        }
    }

    // ==================== 7. Live TCP Integration Tests ====================

    private void testTcpServerCommands() throws Exception {
        try (RedisServer server = new RedisServer("127.0.0.1", 0)) {
            server.start();
            assertTrue(server.getPort() > 0, "Ephemeral port assigned");

            try (TestClient client = new TestClient("127.0.0.1", server.getPort())) {
                assertEquals(RespValue.PONG, client.command("PING"), "PING");
                assertEquals(RespValue.BulkString.of("hi"), client.command("PING", "hi"), "PING msg");
                assertEquals(RespValue.BulkString.of("echoed"), client.command("ECHO", "echoed"), "ECHO");

                RespValue info = client.command("INFO");
                String infoStr = ((RespValue.BulkString) info).asString();
                assertTrue(infoStr.contains("jredis_version:"), "INFO includes jredis_version");
                assertTrue(infoStr.contains("connected_clients:"), "INFO includes connected_clients");
                assertFalse(infoStr.contains("java_version:"), "INFO must omit java_version");

                assertEquals(RespValue.EMPTY_ARRAY, client.command("COMMAND"), "COMMAND");
                assertTrue(((RespValue.IntegerValue) client.command("COMMAND", "COUNT")).value() >= 30, "COMMAND COUNT");

                // Raw inline commands over live TCP
                client.writeRaw("SET inline_k \"hello tcp\"\r\n");
                assertEquals(RespValue.OK, client.readResponse(), "Inline SET");
                client.writeRaw("GET inline_k\r\n");
                assertEquals(RespValue.BulkString.of("hello tcp"), client.readResponse(), "Inline GET");

                // QUIT returns OK and closes connection
                assertEquals(RespValue.OK, client.command("QUIT"), "QUIT returns OK");
                assertNull(client.readResponse(), "Server closed socket after QUIT");
            }
        }
    }

    private void testTcpPipelining() throws Exception {
        try (RedisServer server = new RedisServer("127.0.0.1", 0)) {
            server.start();
            try (TestClient client = new TestClient("127.0.0.1", server.getPort())) {
                int batchSize = 200;
                ByteArrayOutputStream pipeline = new ByteArrayOutputStream();
                for (int i = 0; i < batchSize; i++) {
                    RespEncoder.encode(
                            RespValue.Array.of(
                                    RespValue.BulkString.of("INCR"),
                                    RespValue.BulkString.of("pipe_counter")),
                            pipeline);
                }

                // Send all 200 commands in a single write + flush
                client.writeRawBytes(pipeline.toByteArray());

                for (int i = 1; i <= batchSize; i++) {
                    RespValue resp = client.readResponse();
                    assertEquals(RespValue.IntegerValue.of(i), resp, "Pipelined response #" + i);
                }
            }
        }
    }

    private void testTcpErrorIsolation() throws Exception {
        try (RedisServer server = new RedisServer("127.0.0.1", 0)) {
            server.start();
            try (TestClient bad = new TestClient("127.0.0.1", server.getPort());
                    TestClient good = new TestClient("127.0.0.1", server.getPort())) {
                // Bad client sends oversized bulk header
                bad.writeRaw("$999999999\r\n");
                RespValue err = bad.readResponse();
                assertIsError(err, "ERR Protocol error");
                assertNull(bad.readResponse(), "Bad client disconnected");

                // Good client remains completely unaffected
                assertEquals(RespValue.PONG, good.command("PING"), "Good client still works");
                assertEquals(RespValue.OK, good.command("SET", "healthy", "yes"), "Good client SET");
                assertEquals(RespValue.BulkString.of("yes"), good.command("GET", "healthy"), "Good client GET");
            }
        }
    }

    private void testTcpConcurrentClients() throws Exception {
        int clientCount = 16;
        int opsPerClient = 100;

        try (RedisServer server = new RedisServer("127.0.0.1", 0);
                ExecutorService pool = Executors.newFixedThreadPool(clientCount)) {
            server.start();
            int port = server.getPort();

            List<Callable<Void>> tasks = new ArrayList<>();
            for (int c = 0; c < clientCount; c++) {
                final int clientId = c;
                tasks.add(() -> {
                    try (TestClient client = new TestClient("127.0.0.1", port)) {
                        for (int i = 0; i < opsPerClient; i++) {
                            RespValue inc = client.command("INCR", "shared_counter");
                            assertTrue(inc instanceof RespValue.IntegerValue, "INCR returned integer");

                            String key = "c" + clientId + ":" + i;
                            String val = "v" + i;
                            assertEquals(RespValue.OK, client.command("SET", key, val), "Concurrent SET");
                            assertEquals(RespValue.BulkString.of(val), client.command("GET", key), "Concurrent GET");
                            client.command("RPUSH", "shared_list", key);
                            client.command("SADD", "shared_set", key);
                            client.command("HSET", "shared_hash", key, val);
                        }
                    }
                    return null;
                });
            }

            List<Future<Void>> futures = pool.invokeAll(tasks);
            for (Future<Void> f : futures) {
                f.get(); // Re-throws any worker assertion/IO failure
            }

            long expectedTotal = (long) clientCount * opsPerClient;
            try (TestClient verify = new TestClient("127.0.0.1", port)) {
                assertEquals(
                        RespValue.BulkString.of(Long.toString(expectedTotal)),
                        verify.command("GET", "shared_counter"),
                        "Atomic shared_counter mismatch");
                assertEquals(
                        RespValue.IntegerValue.of(expectedTotal),
                        verify.command("LLEN", "shared_list"),
                        "Atomic shared_list length mismatch");
                assertEquals(
                        RespValue.IntegerValue.of(expectedTotal),
                        verify.command("SCARD", "shared_set"),
                        "Atomic shared_set cardinality mismatch");
                assertEquals(
                        RespValue.IntegerValue.of(expectedTotal),
                        verify.command("HLEN", "shared_hash"),
                        "Atomic shared_hash length mismatch");
            }
        }
    }

    // ==================== 8. Hardening Regression Tests ====================

    private void testTcpPipeliningEdgeCases() throws Exception {
        try (RedisServer server = new RedisServer("127.0.0.1", 0)) {
            server.start();
            try (TestClient client = new TestClient("127.0.0.1", server.getPort())) {
                // Case A: PING followed by trailing blank line must flush +PONG without deadlocking.
                client.writeRaw("PING\r\n\r\n");
                assertEquals(RespValue.PONG, client.readResponse(), "PING + trailing CRLF must not deadlock");

                // Case B: Complete first command + partial second command in one TCP write.
                // First command's reply must flush before server blocks waiting for remainder of second frame.
                client.writeRaw("*1\r\n$4\r\nPING\r\n*3\r\n$3\r\nSET\r\n$4\r\nsplt\r\n$5\r\nhe");
                assertEquals(RespValue.PONG, client.readResponse(), "First pipelined frame must flush immediately");

                // Now send the remainder of the second frame.
                client.writeRaw("llo\r\n");
                assertEquals(RespValue.OK, client.readResponse(), "Split frame completes cleanly");
                assertEquals(RespValue.BulkString.of("hello"), client.command("GET", "splt"), "Split SET persisted");
            }
        }
    }

    private void testConcurrentAofOrderingAndRestart() throws Exception {
        Path tempDir = Files.createTempDirectory("jredis-concurrent-aof-");
        Path aofPath = tempDir.resolve("appendonly.aof");
        int clients = 8;
        int opsPerClient = 50;

        List<String> expectedListOrder;
        String expectedFinalWinner;
        try {
            try (RedisServer server1 = new RedisServer("127.0.0.1", 0, aofPath);
                    ExecutorService pool = Executors.newFixedThreadPool(clients)) {
                server1.start();
                int port = server1.getPort();

                List<Callable<Void>> tasks = new ArrayList<>();
                for (int c = 0; c < clients; c++) {
                    final int cid = c;
                    tasks.add(() -> {
                        try (TestClient client = new TestClient("127.0.0.1", port)) {
                            for (int i = 0; i < opsPerClient; i++) {
                                String tag = "c" + cid + "-" + i;
                                assertEquals(RespValue.OK, client.command("SET", "last_writer", tag, "EX", "120"), "SET EX");
                                client.command("INCR", "aof_counter");
                                client.command("RPUSH", "ordered_list", tag);
                            }
                        }
                        return null;
                    });
                }
                for (Future<Void> f : pool.invokeAll(tasks)) {
                    f.get();
                }

                // Capture authoritative in-memory state before shutdown.
                try (TestClient snap = new TestClient("127.0.0.1", port)) {
                    expectedListOrder = toStringList(snap.command("LRANGE", "ordered_list", "0", "-1"));
                    expectedFinalWinner = ((RespValue.BulkString) snap.command("GET", "last_writer")).asString();
                    assertEquals(clients * opsPerClient, expectedListOrder.size(), "List size before restart");
                }
            }

            // Restart from AOF and assert exact state & exact list order match in-memory execution order.
            try (RedisServer server2 = new RedisServer("127.0.0.1", 0, aofPath)) {
                server2.start();
                try (TestClient verify = new TestClient("127.0.0.1", server2.getPort())) {
                    assertEquals(
                            RespValue.BulkString.of(Integer.toString(clients * opsPerClient)),
                            verify.command("GET", "aof_counter"),
                            "Counter matches after AOF replay");
                    assertEquals(
                            expectedListOrder,
                            toStringList(verify.command("LRANGE", "ordered_list", "0", "-1")),
                            "Concurrent RPUSH order in AOF must match in-memory order exactly");
                    assertEquals(
                            RespValue.BulkString.of(expectedFinalWinner),
                            verify.command("GET", "last_writer"),
                            "Final concurrent SET winner in AOF must match in-memory state");
                    long ttl = ((RespValue.IntegerValue) verify.command("TTL", "last_writer")).value();
                    assertTrue(ttl > 0 && ttl <= 120, "Atomic SET+PEXPIREAT TTL recovered: " + ttl);
                }
            }
        } finally {
            Files.deleteIfExists(aofPath);
            Files.deleteIfExists(tempDir);
        }
    }

    private void testActiveExpiryNoStarvation() throws Exception {
        try (KeyValueStore store = new KeyValueStore(Clock.systemUTC(), 20L)) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            // Insert 350 long-TTL keys (>256) plus 25 short-TTL keys.
            for (int i = 0; i < 350; i++) {
                exec(d, "SET", "long:" + i, "keep", "EX", "60");
            }
            for (int i = 0; i < 25; i++) {
                exec(d, "SET", "short:" + i, "expire", "PX", "50");
            }
            assertEquals(RespValue.IntegerValue.of(375), exec(d, "DBSIZE"), "375 keys initially");

            // Wait for short keys to expire and active cursor to rotate across all expiring keys.
            Thread.sleep(300);

            // Verify all 25 short keys were actively swept while all 350 long keys remain.
            assertEquals(RespValue.IntegerValue.of(350), exec(d, "DBSIZE"), "All 25 expired keys swept");
            for (int i = 0; i < 25; i++) {
                assertEquals(RespValue.NULL_BULK, exec(d, "GET", "short:" + i), "short:" + i + " expired");
            }
            assertEquals(RespValue.BulkString.of("keep"), exec(d, "GET", "long:0"), "Long TTL key kept");
            assertEquals(RespValue.BulkString.of("keep"), exec(d, "GET", "long:349"), "Last long TTL key kept");
        }
    }

    private void testAofTruncatedTailAndSecurity() throws Exception {
        Path tempDir = Files.createTempDirectory("jredis-aof-trunc-");
        Path aofPath = tempDir.resolve("appendonly.aof");
        Path symlinkPath = tempDir.resolve("evil-link.aof");
        try {
            long validSize;
            try (RedisServer server1 = new RedisServer("127.0.0.1", 0, aofPath)) {
                server1.start();
                try (TestClient client = new TestClient("127.0.0.1", server1.getPort())) {
                    assertEquals(RespValue.OK, client.command("SET", "good1", "val1"), "SET good1");
                    assertEquals(RespValue.OK, client.command("SET", "good2", "val2"), "SET good2");
                }
            }
            validSize = Files.size(aofPath);

            // Append a simulated crash-truncated trailing RESP frame.
            byte[] partialFrame = "*3\r\n$3\r\nSET\r\n$7\r\npartial\r\n$10\r\nincomp".getBytes(StandardCharsets.US_ASCII);
            Files.write(aofPath, partialFrame, java.nio.file.StandardOpenOption.APPEND);
            assertTrue(Files.size(aofPath) > validSize, "Truncated tail appended");

            // Server 2 must replay good1 & good2, truncate file cleanly to validSize, and accept new writes.
            try (RedisServer server2 = new RedisServer("127.0.0.1", 0, aofPath)) {
                server2.start();
                assertEquals(2L, server2.getReplayedAofCommands(), "Replayed 2 valid commands");
                assertEquals(validSize, Files.size(aofPath), "AOF file truncated to last valid offset");

                try (TestClient client = new TestClient("127.0.0.1", server2.getPort())) {
                    assertEquals(RespValue.BulkString.of("val1"), client.command("GET", "good1"), "good1 recovered");
                    assertEquals(RespValue.BulkString.of("val2"), client.command("GET", "good2"), "good2 recovered");
                    assertEquals(RespValue.NULL_BULK, client.command("GET", "partial"), "partial discarded");
                    assertEquals(RespValue.OK, client.command("SET", "after_recovery", "ok"), "post-recovery write");
                }
            }

            // Server 3 verifies post-recovery write persisted cleanly on top of truncated AOF.
            try (RedisServer server3 = new RedisServer("127.0.0.1", 0, aofPath)) {
                server3.start();
                assertEquals(3L, server3.getReplayedAofCommands(), "Replayed 3 commands on third boot");
                try (TestClient client = new TestClient("127.0.0.1", server3.getPort())) {
                    assertEquals(RespValue.BulkString.of("ok"), client.command("GET", "after_recovery"), "after_recovery persisted");
                }
            }

            // Symlink AOF target must be rejected.
            Files.createSymbolicLink(symlinkPath, aofPath);
            assertThrows(IOException.class, () -> new RedisServer("127.0.0.1", 0, symlinkPath), "Symlink AOF rejected");
        } finally {
            Files.deleteIfExists(symlinkPath);
            Files.deleteIfExists(aofPath);
            Files.deleteIfExists(tempDir);
        }
    }

    private void testKeysUnclosedBracketAndCap() {
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);
            exec(d, "SET", "abc", "1");
            exec(d, "SET", "[[[", "2");

            // Unclosed '[' sequence at max allowed length must run quickly without O(|P|^2) blowup.
            String manyOpenBrackets = "[".repeat(KeyValueStore.MAX_GLOB_PATTERN_LENGTH);
            long start = System.nanoTime();
            assertEquals(RespValue.EMPTY_ARRAY, exec(d, "KEYS", manyOpenBrackets), "1024 unclosed '[' returns empty");
            long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
            assertTrue(elapsedMs < 200, "Unclosed '[' scan took too long: " + elapsedMs + " ms");

            // Pattern exceeding MAX_GLOB_PATTERN_LENGTH must return a clean RESP error.
            String tooLongPattern = "*".repeat(KeyValueStore.MAX_GLOB_PATTERN_LENGTH + 1);
            assertIsError(exec(d, "KEYS", tooLongPattern), "ERR pattern exceeds maximum allowed length");
        }
    }

    private void testAppendSizeCap() {
        // Test with a small custom cap so the test runs instantaneously while exercising exact cap logic.
        try (KeyValueStore store = new KeyValueStore(Clock.systemUTC(), 0L, 16)) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            assertEquals(RespValue.IntegerValue.of(10), exec(d, "APPEND", "k", "0123456789"), "APPEND within cap");
            assertEquals(RespValue.IntegerValue.of(16), exec(d, "APPEND", "k", "abcdef"), "APPEND exact cap");
            assertIsError(exec(d, "APPEND", "k", "X"), "ERR string exceeds maximum allowed size");
            assertEquals(RespValue.BulkString.of("0123456789abcdef"), exec(d, "GET", "k"), "Value unchanged after cap error");
            assertIsError(exec(d, "APPEND", "newkey", "0123456789abcdefX"), "ERR string exceeds maximum allowed size");
        }
    }

    private void testMaxClientsCap() throws Exception {
        try (RedisServer server = new RedisServer("127.0.0.1", 0, null, 2, 5000)) {
            server.start();
            int port = server.getPort();

            TestClient c1 = new TestClient("127.0.0.1", port);
            TestClient c2 = new TestClient("127.0.0.1", port);
            try {
                assertEquals(RespValue.PONG, c1.command("PING"), "Client 1 active");
                assertEquals(RespValue.PONG, c2.command("PING"), "Client 2 active");

                // 3rd simultaneous client must receive max clients error and be closed.
                try (TestClient c3 = new TestClient("127.0.0.1", port)) {
                    RespValue err = c3.readResponse();
                    assertIsError(err, "ERR max number of clients reached");
                    assertNull(c3.readResponse(), "Rejected client disconnected");
                }

                // Close client 1 so permit is released, then verify a new client succeeds.
                c1.close();
                Thread.sleep(50);
                try (TestClient c4 = new TestClient("127.0.0.1", port)) {
                    assertEquals(RespValue.PONG, c4.command("PING"), "Client 4 accepted after slot freed");
                }
            } finally {
                c1.close();
                c2.close();
            }
        }
    }

    private void testTtlNearLongMaxValue() {
        Clock fixedClock = Clock.fixed(Instant.ofEpochMilli(1000L), ZoneOffset.UTC);
        try (KeyValueStore store = new KeyValueStore(fixedClock, 0L)) {
            CommandDispatcher d = new CommandDispatcher(store, null);

            exec(d, "SET", "far_future", "v");
            // Set absolute expiry to Long.MAX_VALUE (remaining pttl = Long.MAX_VALUE - 1000).
            assertEquals(
                    RespValue.ONE,
                    exec(d, "PEXPIREAT", "far_future", Long.toString(Long.MAX_VALUE)),
                    "PEXPIREAT Long.MAX_VALUE");

            long pttl = ((RespValue.IntegerValue) exec(d, "PTTL", "far_future")).value();
            long ttl = ((RespValue.IntegerValue) exec(d, "TTL", "far_future")).value();
            assertEquals(Long.MAX_VALUE - 1000L, pttl, "PTTL exact near Long.MAX_VALUE");
            assertTrue(ttl > 0, "TTL must not overflow negative, got " + ttl);
            assertEquals((pttl / 1000L) + (pttl % 1000L >= 500L ? 1L : 0L), ttl, "TTL rounded without overflow");
        }
    }

    private void testParserHardeningAndErrorTruncation() {
        // Strict parseLongStrict rejects +5, -0, 01
        for (String badInt : List.of(":+5\r\n", ":-0\r\n", ":01\r\n", "$+3\r\n", "*-0\r\n")) {
            RespParser p = new RespParser(new ByteArrayInputStream(badInt.getBytes(StandardCharsets.US_ASCII)));
            assertThrows(RespParser.ProtocolException.class, p::readValue, "Strict int reject: " + badInt.trim());
        }

        // Cumulative maxFrameBytes bound across multiple small bulk strings
        String multiBulk = "*4\r\n$10\r\n0123456789\r\n$10\r\n0123456789\r\n$10\r\n0123456789\r\n$10\r\n0123456789\r\n";
        RespParser pFrameBytes = new RespParser(
                new ByteArrayInputStream(multiBulk.getBytes(StandardCharsets.US_ASCII)),
                1024, 100, 1024, 8, 32L, 100, true);
        assertThrows(RespParser.ProtocolException.class, pFrameBytes::readValue, "Cumulative maxFrameBytes");

        // Cumulative maxTotalElements bound across nested arrays
        String nested = "*2\r\n*3\r\n:1\r\n:2\r\n:3\r\n*3\r\n:4\r\n:5\r\n:6\r\n";
        RespParser pTotalElems = new RespParser(
                new ByteArrayInputStream(nested.getBytes(StandardCharsets.US_ASCII)),
                1024, 100, 1024, 8, 4096L, 5, true);
        assertThrows(RespParser.ProtocolException.class, pTotalElems::readValue, "Cumulative maxTotalElements");

        // Strict RESP mode rejects inline commands
        RespParser pStrict = RespParser.strictResp(
                new ByteArrayInputStream("PING\r\n".getBytes(StandardCharsets.US_ASCII)));
        assertThrows(RespParser.ProtocolException.class, pStrict::readValue, "Strict RESP rejects inline");

        // Unknown command error truncates long reflected input
        try (KeyValueStore store = new KeyValueStore()) {
            CommandDispatcher d = new CommandDispatcher(store, null);
            String hugeCmd = "X".repeat(200);
            String hugeArg = "Y".repeat(200);
            RespValue err = exec(d, hugeCmd, hugeArg);
            assertIsError(err, "ERR unknown command");
            String msg = ((RespValue.Error) err).message();
            assertTrue(msg.length() < 220, "Error reflection truncated, length=" + msg.length());
            assertTrue(msg.contains("..."), "Truncated snippet includes ellipsis");
        }
    }

    // ==================== Test Helpers ====================

    private static RespValue exec(CommandDispatcher dispatcher, String... tokens) {
        List<RespValue> elems = new ArrayList<>(tokens.length);
        for (String t : tokens) {
            elems.add(RespValue.BulkString.of(t));
        }
        return dispatcher.dispatch(RespValue.Array.of(elems)).response();
    }

    private static List<String> toStringList(RespValue value) {
        assertTrue(value instanceof RespValue.Array, "Expected RESP Array, got " + value);
        RespValue.Array arr = (RespValue.Array) value;
        List<String> out = new ArrayList<>(arr.elements().size());
        for (RespValue elem : arr.elements()) {
            out.add(((RespValue.BulkString) elem).asString());
        }
        return out;
    }

    private static Set<String> toStringSet(RespValue value) {
        return new HashSet<>(toStringList(value));
    }

    private static void assertIsError(RespValue actual, String expectedPrefix) {
        if (!(actual instanceof RespValue.Error err)) {
            throw new AssertionError("Expected RespValue.Error starting with '" + expectedPrefix
                    + "', got: " + actual);
        }
        if (!err.message().startsWith(expectedPrefix)) {
            throw new AssertionError("Expected error starting with '" + expectedPrefix
                    + "', got: '" + err.message() + "'");
        }
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(message + " — expected: <" + expected + ">, actual: <" + actual + ">");
        }
    }

    private static void assertNull(Object actual, String message) {
        if (actual != null) {
            throw new AssertionError(message + " — expected null, actual: <" + actual + ">");
        }
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("Assertion failed: " + message);
        }
    }

    private static void assertFalse(boolean condition, String message) {
        if (condition) {
            throw new AssertionError("Expected false: " + message);
        }
    }

    private static <T extends Throwable> void assertThrows(
            Class<T> expectedType, ThrowingRunnable action, String message) {
        try {
            action.run();
        } catch (Throwable thrown) {
            if (expectedType.isInstance(thrown)) {
                return;
            }
            throw new AssertionError(
                    message + " — expected " + expectedType.getSimpleName() + ", got " + thrown, thrown);
        }
        throw new AssertionError(message + " — expected " + expectedType.getSimpleName() + " to be thrown");
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Throwable;
    }

    /**
     * Minimal RESP2 TCP client used by integration tests.
     */
    private static final class TestClient implements AutoCloseable {
        private final Socket socket;
        private final RespParser parser;
        private final BufferedOutputStream out;

        TestClient(String host, int port) throws IOException {
            this.socket = new Socket(host, port);
            this.socket.setSoTimeout(5000);
            this.socket.setTcpNoDelay(true);
            this.parser = new RespParser(new BufferedInputStream(socket.getInputStream()));
            this.out = new BufferedOutputStream(socket.getOutputStream());
        }

        RespValue command(String... args) throws IOException {
            List<RespValue> elems = new ArrayList<>(args.length);
            for (String a : args) {
                elems.add(RespValue.BulkString.of(a));
            }
            RespEncoder.encode(RespValue.Array.of(elems), out);
            out.flush();
            return parser.readValue();
        }

        void writeRaw(String data) throws IOException {
            writeRawBytes(data.getBytes(StandardCharsets.UTF_8));
        }

        void writeRawBytes(byte[] bytes) throws IOException {
            out.write(bytes);
            out.flush();
        }

        RespValue readResponse() throws IOException {
            return parser.readValue();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
