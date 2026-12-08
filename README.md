# JRedis — Redis Server in Pure Java 21

A clean, production-grade, RESP2-compatible in-memory Redis server written in pure **Java 21** with **zero external dependencies**.

## Features

- **RESP2 Wire Protocol & Inline Commands**: Streaming binary-safe parser and encoder supporting Simple Strings, Errors, 64-bit Integers, Bulk Strings (including null & binary payloads), Arrays (including nested & null), and Redis inline commands.
- **Multi-Client Virtual-Thread TCP Server**: Built on Java 21 virtual threads (`Executors.newVirtualThreadPerTaskExecutor()`) with deadlock-free pipelining flush semantics, configurable host/port (including port `0` for ephemeral test binding), connection cap (`maxClients`, default `1024`), idle client timeout (`SO_TIMEOUT`, default `300s`), protocol-error isolation, and graceful `AutoCloseable` shutdown.
- **Thread-Safe In-Memory Store**: `ReentrantReadWriteLock` + `ConcurrentHashMap` for concurrent reads and atomic mutations, strict `WRONGTYPE` enforcement, lazy + fair rotating active background TTL expiration over a dedicated expiring-keys index, and polynomial-time ReDoS-safe `KEYS` glob matching.
- **Optional AOF Persistence**: Strict-RESP2 Append-Only File logging serialized under the store's write lock so concurrent mutations and multi-frame records (`SET` + `PEXPIREAT`) persist in exact execution order, with crash-safe truncated trailing-frame recovery on startup.

## Data Model & Encoding Semantics

- **Keys, Hash fields, and Set members** are decoded as **UTF-8 strings**.
- **String values, List elements, and Hash values** are stored as **binary-safe `byte[]` payloads** (up to 16 MiB per string value).

## Security & Persistence Design

- **Parser DoS Protection**: Incremental 8 KiB chunked bulk reads (no pre-allocation heap amplification), 16 MiB max bulk size, 32 MiB max cumulative frame bytes, 100,000 max total elements per frame, 64 KiB max line length, and max nesting depth of 32.
- **Server Protection**: Defaults to `127.0.0.1` loopback (logs a prominent security warning on non-loopback bind, since JRedis does not implement AUTH or TLS), enforces a `Semaphore`-backed `maxClients` cap, applies client `SO_TIMEOUT`, and truncates reflected untrusted snippets in error replies.
- **AOF Hardening**: Rejects symlinks and non-regular files, enforces owner-only POSIX permissions (`0600` file / `0700` newly created parent directory), replays in strict RESP2-only mode restricted to an explicit mutating-command allowlist, truncates incomplete trailing frames at EOF cleanly, and returns generic `ERR persistence failure` to clients without leaking local paths.
- **ReDoS-Safe `KEYS`**: Caps glob pattern length at 1,024 characters and uses an iterative DP matcher with early exit and `O(1)` unclosed-bracket handling.

## Supported Commands

| Category | Commands |
| --- | --- |
| **Connection / Server** | `PING [message]`, `ECHO`, `INFO [section]`, `COMMAND [COUNT]`, `QUIT` |
| **Strings** | `SET [EX\|PX\|NX\|XX]`, `GET`, `MGET`, `MSET`, `INCR`, `DECR`, `INCRBY`, `APPEND`, `STRLEN` |
| **Keys & TTL** | `DEL`, `EXISTS`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`, `TYPE`, `KEYS`, `DBSIZE`, `FLUSHDB` |
| **Lists** | `LPUSH`, `RPUSH`, `LPOP [count]`, `RPOP [count]`, `LRANGE`, `LLEN` |
| **Hashes** | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HEXISTS`, `HLEN` |
| **Sets** | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` |

## Project Layout

```text
src/main/java/com/tanay/jredis/
├── protocol/      RespValue.java, RespParser.java, RespEncoder.java
├── store/         ValueType.java, DataEntry.java, KeyValueStore.java
├── persistence/   AofPersistence.java
├── command/       CommandDispatcher.java
└── server/        RedisServer.java, Main.java
src/test/java/com/tanay/jredis/
└── JRedisTestSuite.java
scripts/
├── build.sh
└── test.sh
```

## Quick Start

Requires **JDK 21+**. Build and test scripts resolve JDK 21+ in order: `JREDIS_JDK_HOME` → `JAVA_HOME` → `PATH`.

### Build

```bash
./scripts/build.sh
# or with an explicit JDK 21 path:
JREDIS_JDK_HOME=/path/to/jdk21 ./scripts/build.sh
```

### Run Full Test Suite

```bash
./scripts/test.sh
```

### Start the Server

```bash
java -cp build/main com.tanay.jredis.server.Main --host 127.0.0.1 --port 6379
```

Enable Append-Only File persistence:

```bash
java -cp build/main com.tanay.jredis.server.Main --host 127.0.0.1 --port 6379 --aof ./data/appendonly.aof
```

Connect with `redis-cli` or `nc`:

```bash
redis-cli -p 6379 PING
# PONG
```
