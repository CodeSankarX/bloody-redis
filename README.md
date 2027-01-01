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
| SET, 16 pipelined | 749k | 1,379k | 1.84x |
| GET, 16 pipelined | 1,019k | 1,325k | 1.30x |
| INCR, 16 pipelined | 1,111k | 1,320k | 1.19x |
| LPUSH, 16 pipelined | 1,236k | 1,556k | 1.26x |
| RPUSH, 16 pipelined | 1,384k | 1,831k | 1.32x |
| LPOP, 16 pipelined | 1,309k | 1,843k | 1.41x |
| RPOP, 16 pipelined | 1,340k | 1,751k | 1.31x |
| SADD, 16 pipelined | 1,083k | 1,501k | 1.39x |
| HSET, 16 pipelined | 860k | 1,354k | 1.57x |
| SPOP, 16 pipelined | 1,358k | 1,843k | 1.36x |
| ZADD, 16 pipelined | 380k | 784k | 2.06x |
| ZPOPMIN, 16 pipelined | 1,244k | 1,702k | 1.37x |
| MSET, 16 pipelined | 160k | 376k | 2.35x |
| LRANGE_100, 16 pipelined | 92k | 94k | 1.03x |
| LRANGE_300, 16 pipelined | 29k | 34k | 1.18x |

One request at a time, the two are level (0.93x to 1.08x, `MSET` 1.27x): nearly all the time goes to
the operating system's network calls. Small collections are searched from end to end, as in Redis. At
their largest, `HGET` and `ZADD` ran at 1.3x to 2x Redis's speed and `ZRANK` at about 0.8x.

Memory for the same data, the whole process:

| | Redis | bredis | |
|---|---:|---:|---:|
| 1M strings | 108 MB | 66 MB | 0.6x |
| 1M hash fields | 76 MB | 66 MB | 0.9x |
| 1M set members | 60 MB | 50 MB | 0.8x |
| 1M sorted members | 113 MB | 97 MB | 0.9x |
| 1M list items | 15 MB | 15 MB | 1.0x |
| 100k small hashes | 33 MB | 30 MB | 0.9x |

Small collections are packed in Redis's own listpack and intset layouts, up to the same limits
(`hash-max-listpack-entries` and the like). Keys, and the entries of larger collections, keep name and
value together in one record, on a page of records of that size; a collection of up to about 1 kB is in
its key's record too. Memory freed by deleting goes back to the system within about
20 seconds on macOS.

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
