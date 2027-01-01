# bloody-redis 🩸

A Redis 7.0.0 server written in Blood — formerly **bredis**, renamed after a LinkedIn commenter
pointed out the better name. The binary is still built as `bredis`. It speaks the same protocol, runs all 240 of Redis's 240 top-level commands (counted as `COMMAND COUNT` counts them),
 and reads and writes the same snapshot (RDB) and append-only (AOF) files.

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

## Controlled re-benchmark (Linux VM, 1 Jan 2027)

Re-run with the controls stated explicitly, after a fair challenge on whether the comparison
above was controlled: persistence off for both (`--save "" --appendonly no`), `maxmemory 0` /
no eviction for both (verified via `CONFIG GET`), same dataset (`redis-benchmark`, 50 clients,
100,000 random keys), alternating rounds, medians. Machine: a shared 4-vCPU Linux VM, not the
M5 Pro above, against Redis 7.0.15 — absolute numbers differ, ratios and controls are the point.
Both servers are single-threaded event loops here (Redis `io-threads 1`, the default).

Pipelined 16 (two independent passes):

| | SET req/s | GET req/s | SET CPU µs/req | GET CPU µs/req |
|---|---:|---:|---:|---:|
| bredis | 824k / 806k | 768k / 800k | 0.90 | 0.91 / 0.89 |
| Redis (io-threads 1) | 651k / 679k | 671k / 715k | 1.32 / 1.25 | 1.20 / 1.14 |
| **ratio** | **1.26x / 1.19x** | **1.15x / 1.12x** | **~30% less CPU** | **~23% less CPU** |

One request at a time the two are nearly level (SET 1.04x, GET 1.08x), as above. Smaller than
the M5 numbers — the 1.84x SET above still needs a re-run on the M5 with these controls stated
before leaning on it.

Profiling (user/kernel CPU split + `strace -c`; no `perf` in that VM): kernel/network cost per
request is identical for both (~0.35 µs, ~1 read + 1 write per 16-request batch). The whole gap
is user-space command handling (~0.57 µs vs ~0.96 µs per SET). This is not a better Redis
design — the design is deliberately copied; the gain is runtime / memory-layout / per-command
overhead. Redis `io-threads 2/3/4` got progressively *slower* on that 4-vCPU box (4 threads:
~143k SET req/s, ~4.5x slower than io-threads 1) — that does not settle io-threads on a
many-core machine, but it is not free on CPU-limited infra.

## OHLC market-data workload (1 Jan 2027)

600,000 synthetic seeded one-minute candles (80 symbols × 20 days × 375 candles, NSE session;
real data source was unreachable from that VM, so this is labelled synthetic), identical
pre-encoded command streams replayed to both servers, medians of 3, same VM and controls as
above. Two schemas: **hash** (sorted set of timestamps + per-candle hash) and **compact**
(OHLCV encoded in the sorted-set member).

Hash schema:

| phase | bredis ops/s | Redis ops/s | ratio | bredis CPU µs/op | Redis CPU µs/op |
|---|---:|---:|---:|---:|---:|
| ingest (candles/s) | 418,585 | 185,609 | **2.26x** | 2.22 | 5.20 |
| latest candle | 772,947 | 329,727 | **2.34x** | 1.25 | 2.97 |
| range 375 (day chart) | 2,904 | 1,221 | **2.38x** | 333 | 788 |
| range 1,875 (5-day) | 591 | 249 | **2.37x** | 1,667 | 3,896 |
| update forming candle | 926,462 | 572,246 | **1.62x** | 1.00 | 1.62 |

Compact schema:

| phase | bredis ops/s | Redis ops/s | ratio | bredis CPU µs/op | Redis CPU µs/op |
|---|---:|---:|---:|---:|---:|
| ingest (candles/s) | 1,057,828 | 596,303 | **1.77x** | 0.90 | 1.63 |
| latest candle | 1,588,089 | 677,966 | **2.34x** | 0.47 | 1.41 |
| range 375 (day chart) | 18,377 | 4,727 | **3.89x** | 50 | 208 |
| range 1,875 (5-day) | 3,558 | 1,076 | **3.31x** | 250 | 896 |
| update forming candle | 264,901 | 291,651 | **0.91x** | 3.69 | 3.37 |

Memory for 600k candles: hash schema 217 vs 257 B/candle (bredis less); compact 125 vs
121 B/candle (bredis slightly more). Plain one-at-a-time latest-candle latency is a tie
(~0.020 vs ~0.023 ms p50); range latency is ~2x (hash) to ~3–4x (compact) better.

The OHLC gap is wider than SET/GET because ingestion is many small commands and chart queries
are big replies: per-command overhead and IO batching dominate. `strace` shows bredis
reading/writing in far larger chunks than Redis under flood (261 recv + 252 send vs 2,993 read
+ 2,967 write for the same compact ingest + 300 range queries), so part of the win is batching,
not just the language. Honest loss: updating the forming candle in compact form is 0.91x —
Redis wins that path. Schema choice mattered as much as server choice.

## Production gaps: filled and remaining

Filled (1 Jan 2027, tested in `tests/gaps.py`, `tests/replication.py` and `tests/remaining.py` against real Redis 7.0.15):

- `maxmemory` + eviction: `--maxmemory`, `--maxmemory-policy`, `--maxmemory-samples`,
  `CONFIG GET/SET`, all eight policies (`noeviction`, `allkeys-lru`, `volatile-lru`,
  `allkeys-random`, `volatile-random`, `volatile-ttl`, `allkeys-lfu`, `volatile-lfu`),
  sampled victims like Redis, `evicted_keys` and maxmemory fields in `INFO`.
  Accounting is an estimated dataset size (key + value + overhead), not RSS, so a small
  limit works on a small dataset; it will not match Redis's allocator accounting byte for
  byte. LFU counters increment probabilistically and do not decay.
- ACL users: `--user name rules...` at startup, `ACL SETUSER/GETUSER/DELUSER/USERS/LIST/
  WHOAMI/CAT/LOG/GENPASS/DRYRUN`, `AUTH user pass`, command/category/subcommand rules,
  key patterns (`~`, `%R~`, `%W~`), channel patterns, `NOPERM` errors, `ACL LOG`.
  No selectors, no ACL file (`ACL LOAD/SAVE` answer with an error).
- Unix sockets: `--unixsocket path --unixsocketperm 770`, alongside TCP (or `--port 0`
  for socket-only); the socket file is removed on shutdown.
- `CLIENT PAUSE timeout [WRITE|ALL]` / `CLIENT UNPAUSE`: held commands queue per client
  and replay in order when the pause ends.
- `CLIENT TRACKING ON [REDIRECT id] [PREFIX p] [BCAST] [OPTIN|OPTOUT] [NOLOOP]`,
  `CLIENT CACHING`, `CLIENT TRACKINGINFO`: invalidation pushes for keys the client read
  (or under a tracked prefix). `OPTIN/OPTOUT` are honoured via `CLIENT CACHING`.
- `COMMAND DOCS` returns a generated summary/since/group/complexity per command (not
  Redis's full prose or argument trees), and `COMMAND INFO` carries real key
  specifications (begin_search/find_keys) derived from each command's key layout.
- `MIGRATE host port key db timeout [COPY] [REPLACE] [AUTH pass] [AUTH2 user pass]`:
  single key, via DUMP/RESTORE to the target, `NOKEY`/`BUSYKEY` handled. Host must be
  an IPv4 literal or `localhost` (no DNS), and multi-key `KEYS ...` is refused.

- Replication: `REPLICAOF host port` / `REPLICAOF NO ONE`, `--replicaof`, `--masterauth`
  (and `--masteruser`), `CONFIG SET replicaof`, read-only replicas
  (`--replica-read-only`, `READONLY` errors), `PSYNC` full sync (snapshot transfer) and
  partial resync from a replication backlog (`--repl-backlog-size`), automatic reconnect
  with partial resync first, `REPLCONF ACK`/`GETACK`, `WAIT`, `ROLE`, and a full
  `INFO replication` section. Write propagation uses the same deterministic form as the
  AOF (SPOP becomes SREM, expiry becomes PEXPIREAT/DEL, transactions are wrapped in
  MULTI/EXEC, script effects propagate command by command); expiry and eviction
  deletions propagate too. Replica chaining works (applied bytes are forwarded raw).
  Interoperates with real Redis 7.0.15 in both directions, including partial resync
  both ways. Honest limits: no diskless replication, no Sentinel or cluster failover (coordinated `FAILOVER` between a primary and its replica works, including against real Redis in both directions),
  snapshot generation and RDB loading block the serving thread (as SAVE/startup do),
  the primary dial is blocking with a five-second connect timeout, hostnames other
  than `localhost` are not resolved, `min-replicas-to-write` is not implemented, and
  the replication offset counts from process start (Redis starts counting when the
  first replica creates the backlog).

- Function libraries: `FUNCTION LOAD [REPLACE]`, `LIST [LIBRARYNAME pattern] [WITHCODE]`,
  `DELETE`, `FLUSH`, `STATS`, `KILL`, `DUMP`/`RESTORE` (payloads restore on real Redis and
  vice versa), and `FCALL`/`FCALL_RO` running Lua callbacks through the script engine, with
  function flags (`no-writes`, `allow-oom`, `allow-stale`, `no-cluster`,
  `allow-cross-slot-keys`) and descriptions. Libraries persist in RDB (opcode 245, read and
  written) and AOF, replicate, and survive full sync. `FUNCTION KILL` answers `NOTBUSY` when
  idle, as Redis does; a function running past the script step limit is ended the same way
  scripts are. Error wording for Lua compile errors and the `@user_function` line suffix
  differ in detail from Redis's Lua.
- Coordinated failover: `FAILOVER [TO host port [FORCE]] [TIMEOUT ms]`, `FAILOVER ABORT`,
  write pause while waiting, `master_failover_state` in `INFO replication`, and the
  `PSYNC ... FAILOVER` handover — verified bredis-to-bredis and against real Redis in both
  directions.
- `PFDEBUG GETREG|DECODE|ENCODING|TODENSE` and `PFSELFTEST` (register packing round-trip,
  sparse/dense agreement, and a 100,000-element cardinality check within 5%; Redis runs its
  count check to ten million elements).

Still missing:

- Cluster mode, Sentinel, modules, TLS. (`CLUSTER` and `MODULE` answer as Redis does with
  cluster support disabled / no modules loaded, but there is no cluster mode or module API.)
- Snapshots and log rewrites run on the serving thread, so clients wait meanwhile: about
  0.1 s for a million small keys.
- Scripts: no `cmsgpack`, `struct`, `loadstring` or RESP3. One that runs about five seconds is ended,
  keeping what it wrote so far; Redis would let it go on.
- RDB files from Redis versions before 7.0 that hold ziplists are refused.

Unsupported commands and settings answer with an error.
