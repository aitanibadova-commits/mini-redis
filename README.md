# ⚡ mini-redis

**A Redis-compatible in-memory database written from scratch in Python, on asyncio.**
It speaks the real Redis protocol, so `redis-cli`, `redis-py` and other clients work with it unchanged.

![Python](https://img.shields.io/badge/python-3.11%2B-3776AB?logo=python&logoColor=white)
![Tests](https://github.com/aitanibadova-commits/mini-redis/actions/workflows/ci.yml/badge.svg)
![Dependencies](https://img.shields.io/badge/runtime%20deps-0-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

```text
$ python -m miniredis --aof appendonly.aof
11 Dec 12:07:48 * mini-redis 0.4.0 ready on 127.0.0.1:6379

$ redis-cli
127.0.0.1:6379> SET session:42 maga EX 3600
OK
127.0.0.1:6379> TTL session:42
(integer) 3600
127.0.0.1:6379> RPUSH queue job1 job2
(integer) 2
```

I built it to understand how Redis works inside: the wire protocol, the event loop,
how keys expire, and how an append-only file keeps data safe across restarts.

## Features

| Area | What is implemented |
|---|---|
| **Protocol** | RESP2, incremental parser (split packets, pipelining), inline commands for `telnet`/`nc`, binary-safe values |
| **Strings** | `GET SET (EX PX NX XX KEEPTTL GET) SETNX MGET MSET APPEND STRLEN INCR DECR INCRBY DECRBY INCRBYFLOAT` |
| **Lists** | `LPUSH RPUSH LPOP RPOP (count) LLEN LRANGE LINDEX LTRIM` |
| **Hashes** | `HSET HGET HMGET HDEL HGETALL HKEYS HVALS HLEN HEXISTS HINCRBY` |
| **Sets** | `SADD SREM SMEMBERS SISMEMBER SCARD SINTER SUNION` |
| **Keys** | `DEL EXISTS TYPE KEYS (glob) RENAME EXPIRE PEXPIRE PEXPIREAT TTL PTTL PERSIST DBSIZE FLUSHALL` |
| **Transactions** | `MULTI EXEC DISCARD`, with `EXECABORT` when a queued command is invalid |
| **Pub/Sub** | `SUBSCRIBE PSUBSCRIBE UNSUBSCRIBE PUNSUBSCRIBE PUBLISH` |
| **Persistence** | append-only file, `appendfsync always / everysec / no`, replay on start, `BGREWRITEAOF` compaction |
| **Server** | `AUTH` (`--requirepass`), `INFO`, `CLIENT SETNAME/GETNAME/ID/LIST`, `HELLO 2`, `PING`, `QUIT` |

## Quick start

```bash
git clone https://github.com/aitanibadova-commits/mini-redis && cd mini-redis
python -m miniredis --port 6379 --aof appendonly.aof
```

```python
import redis
r = redis.Redis(port=6379, protocol=2)   # mini-redis speaks RESP2
r.set("visits", 0)
r.incr("visits")
```

Docker:

```bash
docker build -t mini-redis .
docker run -p 6379:6379 -v redis-data:/data mini-redis
```

## How it works

```mermaid
flowchart LR
    C1[redis-cli] & C2[redis-py] & C3[telnet] -->|TCP| S[asyncio server<br/>one coroutine per client]
    S --> P[RESP parser<br/>incremental]
    P --> D{dispatch}
    D -->|MULTI| Q[transaction queue]
    D -->|SUBSCRIBE / PUBLISH| PS[pub/sub registry]
    D --> CMD[command table<br/>arity + write flag]
    CMD --> KS[(keyspace<br/>dict + expires)]
    CMD -->|write commands| AOF[append-only file]
    CRON[cron every 100 ms] -->|sample keys with TTL| KS
    CRON -->|fsync everysec| AOF
```

**Single-threaded, like Redis.** Every command runs on the event loop thread, so each one is
atomic without locks. 20 threads doing 50 `INCR`s each always end at exactly 1000
([test](tests/test_commands.py)).

**Expiration in two ways**, the same way Redis does it:
- *lazy*: every access checks the key's deadline first;
- *active*: 10 times per second the server samples 20 keys that have a TTL and deletes the
  expired ones; if more than 25% of the sample was expired, it samples again right away.
  Keys that are never read again still free their memory.

**Durability.** Write commands are appended to the AOF in RESP format. Relative TTLs (`EXPIRE`,
`SET … EX`) are rewritten as absolute `PEXPIREAT`, so replaying the file after downtime does not
bring back keys that should be gone. `BGREWRITEAOF` writes the current dataset as the minimal
set of commands to a temp file and swaps it in atomically with `os.replace`.

```
miniredis/
  protocol.py   RESP parser and encoder
  store.py      keyspace, types, lazy + active expiration
  commands.py   command table (50+ data commands)
  aof.py        append-only file: logging, replay, rewrite
  server.py     asyncio server, transactions, pub/sub, AUTH, INFO
```

## Benchmark

`python bench.py` on a single core of a cloud VM, client and server on the same machine:

| mode | SET ops/s | GET ops/s |
|---|---:|---:|
| no pipelining | ~12 000 | ~13 000 |
| pipeline of 16 | ~71 000 | ~67 000 |
| pipeline of 128 | ~98 000 | ~117 000 |

Real Redis is written in C and is much faster. The point here is to show how much pipelining
matters: most of the time is spent on round trips, not on the commands.

## Tests

38 tests: protocol edge cases, every command through the official `redis-py` client,
transactions, pub/sub, concurrency, AOF restart / TTL / rewrite, and authentication.

```bash
pip install redis pytest
pytest
```

## Not implemented (yet)

RESP3, sorted sets, streams, Lua scripting, replication, RDB snapshots, cluster mode.

## License

MIT
