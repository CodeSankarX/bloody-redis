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
| `python3 tests/release.py BREDIS_PORT` | memory freed by deletes goes back to the system |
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
20 seconds on macOS and 10 seconds on Linux, where `MEMORY PURGE` returns it at once.

## On Linux

Ubuntu 24.04 on a 4-core cloud machine (Intel Xeon, 2.3 GHz) against Redis 7.0.15, with the same
settings as above: medians of 3 rounds pipelined, 5 one at a time. Single rounds varied by up to 20%.

| requests/s | Redis, 16 pipelined | bredis | | Redis, one at a time | bredis | |
|---|---:|---:|---:|---:|---:|---:|
| SET | 1,057k | 1,995k | 1.89x | 173k | 148k | 0.85x |
| GET | 1,146k | 2,046k | 1.79x | 166k | 147k | 0.89x |
| INCR | 1,070k | 1,581k | 1.48x | 175k | 153k | 0.87x |
| LPUSH | 1,649k | 2,162k | 1.31x | 154k | 155k | 1.01x |
| RPUSH | 1,896k | 2,266k | 1.20x | 153k | 147k | 0.96x |
| LPOP | 1,603k | 2,500k | 1.56x | 155k | 144k | 0.92x |
| RPOP | 1,751k | 2,899k | 1.66x | 156k | 141k | 0.91x |
| SADD | 1,028k | 1,778k | 1.73x | 173k | 149k | 0.86x |
| HSET | 1,010k | 1,778k | 1.76x | 175k | 152k | 0.86x |
| SPOP | 1,695k | 2,116k | 1.25x | 177k | 157k | 0.89x |
| ZADD | 396k | 684k | 1.73x | 192k | 162k | 0.85x |
| ZPOPMIN | 1,790k | 1,937k | 1.08x | 178k | 163k | 0.92x |
| MSET | 239k | 412k | 1.73x | 106k | 192k | 1.81x |
| LRANGE_100 | 209k | 273k | 1.30x | 126k | 87k | 0.69x |
| LRANGE_300 | 52k | 86k | 1.66x | 62k | 43k | 0.68x |

Pipelined, bredis is ahead throughout. One request at a time it is mostly behind here, unlike on
macOS, and most of all on `LRANGE`.

Memory for the same data (resident size):

| | Redis | bredis | |
|---|---:|---:|---:|
| 1M strings | 113 MB | 65 MB | 0.6x |
| 1M hash fields | 83 MB | 65 MB | 0.8x |
| 1M set members | 66 MB | 49 MB | 0.7x |
| 1M sorted members | 117 MB | 84 MB | 0.7x |
| 1M list items | 15 MB | 15 MB | 1.0x |
| 100k small hashes | 35 MB | 29 MB | 0.8x |

One large data set, a single run: 5M strings, a hash, sorted set, set and list of 2M entries each,
200k small hashes and 100 values of 5 MB.

| | Redis | bredis |
|---|---:|---:|
| Memory when loaded | 1,734 MB | 1,285 MB |
| Loading the 5M strings | 5.0 s | 1.8 s |
| Longest wait for a client during a save | 18 ms | 3,120 ms |
| Highest memory, saving included | 1,796 MB | 2,171 MB |
| Snapshot file (bredis doesn't compress) | 335 MB | 850 MB |
| Memory 10 s after deleting everything | 46 MB | 9 MB |

On x86, `INCRBYFLOAT` and `HINCRBYFLOAT` can differ from Redis in the last digits, as Redis counts in
80-bit numbers there: 0.1 added to a new key reads `0.10000000000000001`, not `0.1`.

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
