# bredis

A Redis 7.0.0 server written in Blood. It speaks the same protocol, runs 230 of Redis's 240
commands, and reads and writes the same snapshot (RDB) and append-only (AOF) files.

## Run

```bash
blood build -o bredis
./bredis --port 6400
```

It listens on 127.0.0.1 only. Settings are given as flags, as for `redis-server` (`--appendonly yes`,
`--save ""`, `--requirepass ...`, `--dir ...`); there is no config file. By default it saves
snapshots to the folder it is started in, as Redis does.

## Test

Each compares against real Redis, and clears the servers it is pointed at.

| | |
|---|---|
| `blood test` | unit tests |
| `python3 tests/compare.py REDIS_PORT BREDIS_PORT 30000 1` | 947 scripted replies, then random commands (count, seed) |
| `python3 tests/network.py REDIS_PORT BREDIS_PORT` | split packets, auth, RESP3, blocking, kills, limits |
| `python3 tests/persist.py REDIS_SERVER BREDIS` | each reads the other's files; crashes and torn logs |
| `python3 tests/crash.py BREDIS_PORT` | extreme arguments and damaged data; it must survive |
| `python3 tests/bench.py REDIS_BIN_FOLDER BREDIS PART` | `plain`, `pipelined`, `sizes`, `log` or `memory` |

## Speed against Redis 7.0.0

Apple M5 Pro, macOS 26.7, `redis-benchmark`, 50 clients, 100,000 random keys, no persistence,
medians of 3 to 5 alternating rounds on a machine with other apps open. Single rounds varied by
10 to 30%, so read anything within that as a tie.

| requests/s | Redis | bredis | |
|---|---:|---:|---:|
| SET, 16 pipelined | 1,264k | 2,174k | 1.72x |
| GET, 16 pipelined | 1,338k | 2,036k | 1.52x |
| INCR, 16 pipelined | 1,301k | 1,806k | 1.39x |
| LPUSH, 16 pipelined | 1,465k | 2,005k | 1.37x |
| RPUSH, 16 pipelined | 1,544k | 2,073k | 1.34x |
| LPOP, 16 pipelined | 1,363k | 2,041k | 1.50x |
| RPOP, 16 pipelined | 1,408k | 1,848k | 1.31x |
| SADD, 16 pipelined | 1,282k | 1,923k | 1.50x |
| HSET, 16 pipelined | 1,026k | 1,914k | 1.87x |
| SPOP, 16 pipelined | 1,501k | 1,923k | 1.28x |
| ZADD, 16 pipelined | 491k | 959k | 1.95x |
| ZPOPMIN, 16 pipelined | 1,590k | 1,932k | 1.21x |
| MSET, 16 pipelined | 225k | 660k | 2.93x |
| LRANGE_100, 16 pipelined | 115k | 123k | 1.07x |
| LRANGE_300, 16 pipelined | 36k | 41k | 1.14x |

One request at a time, the two are level (0.93x to 1.17x, `MSET` 1.33x): nearly all the time goes to
the operating system's network calls. Small collections are searched from end to end, as in Redis. At
their largest, `HGET` and `ZADD` ran at 1.2x to 2x Redis's speed and `ZRANK` at 0.85x.

Memory for the same data, the whole process:

| | Redis | bredis | |
|---|---:|---:|---:|
| 1M strings | 109 MB | 78 MB | 0.7x |
| 1M hash fields | 76 MB | 78 MB | 1.0x |
| 1M set members | 60 MB | 58 MB | 1.0x |
| 1M sorted members | 113 MB | 107 MB | 0.9x |
| 1M list items | 14 MB | 15 MB | 1.0x |
| 100k small hashes | 33 MB | 50 MB | 1.5x |

Small collections are packed in Redis's own listpack and intset layouts, up to the same limits
(`hash-max-listpack-entries` and the like). In larger ones, and for keys, each name and value share one
record on a page of records of that size.

## What is missing

- Replication, cluster mode, Sentinel, `FUNCTION`/`FCALL`, modules, `MIGRATE`, TLS, Unix sockets.
- `maxmemory` and eviction: memory is not limited.
- ACL users: there is one user, `default`, with an optional password.
- `CLIENT PAUSE`, `CLIENT TRACKING`, `COMMAND DOCS`, key specifications in `COMMAND INFO`.
- Snapshots and log rewrites run on the serving thread, so clients wait meanwhile: about
  0.1 s for a million small keys.
- Scripts: no `cmsgpack`, `struct`, `loadstring` or RESP3. One that runs about five seconds is ended,
  keeping what it wrote so far; Redis would let it go on.
- RDB files from Redis versions before 7.0 that hold ziplists are refused.

Unsupported commands and settings answer with an error, except `COMMAND DOCS`, which answers empty.
