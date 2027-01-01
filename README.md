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
| `python3 tests/compare.py REDIS_PORT BREDIS_PORT 30000 1` | 945 scripted replies, then random commands (count, seed) |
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
| SET, 16 pipelined | 933k | 1,674k | 1.79x |
| GET, 16 pipelined | 775k | 1,490k | 1.92x |
| INCR, 16 pipelined | 941k | 1,322k | 1.40x |
| LPUSH, 16 pipelined | 1,105k | 1,720k | 1.56x |
| RPUSH, 16 pipelined | 1,345k | 1,724k | 1.28x |
| LPOP, 16 pipelined | 1,203k | 1,633k | 1.36x |
| RPOP, 16 pipelined | 1,286k | 1,839k | 1.43x |
| SADD, 16 pipelined | 1,048k | 1,504k | 1.43x |
| HSET, 16 pipelined | 854k | 1,524k | 1.78x |
| SPOP, 16 pipelined | 1,196k | 1,900k | 1.59x |
| ZADD, 16 pipelined | 305k | 786k | 2.58x |
| ZPOPMIN, 16 pipelined | 1,282k | 1,839k | 1.43x |
| MSET, 16 pipelined | 183k | 558k | 3.05x |
| LRANGE_100, 16 pipelined | 120k | 121k | 1.01x |
| LRANGE_300, 16 pipelined | 31k | 41k | 1.33x |

One request at a time, the two are level (0.87x to 1.09x, `MSET` 1.39x): nearly all the time goes to
the operating system's network calls.

bredis needs more memory. It has none of Redis's compact encodings for small collections:

| | Redis | bredis | |
|---|---:|---:|---:|
| 1M strings | 108 MB | 213 MB | 2.0x |
| 1M hash fields | 76 MB | 197 MB | 2.6x |
| 1M set members | 58 MB | 116 MB | 2.0x |
| 1M sorted members | 114 MB | 170 MB | 1.5x |
| 1M list items | 15 MB | 77 MB | 5.3x |
| 100k small hashes | 34 MB | 354 MB | 10.5x |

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
