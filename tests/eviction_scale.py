#!/usr/bin/env python3
"""Regression test: eviction at scale must not hang.

Bug (found by large-dataset test, 1 Jan 2027): dataset_bytes() scanned
every key and evict_if_needed() called it per eviction iteration, so
evicting from a large dataset was O(n^2) — a single SET over a 60% cap
at 3M keys did not complete in 60s. Fix: running dataset counter
maintained by per-command touched-key deltas + bounded eviction passes.

This loads 300k keys, caps maxmemory at 60%, and asserts the first write
and 50k further writes complete well inside a time budget, memory lands
on the cap, and the counter stays accurate across mixed mutations
(collections, expiry, delete, flush) checked against INFO after a
maxmemory toggle forces a reseed.

Usage: python3 tests/eviction_scale.py [path-to-bredis]
"""
import socket, subprocess, sys, tempfile, time, signal

BIN = sys.argv[1] if len(sys.argv) > 1 else "./bredis"
PORT = 16501
N = 300_000
fails = []

def check(name, cond, extra=""):
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "")
    if not cond:
        fails.append(name)

d = tempfile.mkdtemp()
p = subprocess.Popen([BIN, "--port", str(PORT), "--save", "",
                      "--appendonly", "no", "--dir", d],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    s = None
    for _ in range(100):
        try:
            s = socket.create_connection(("127.0.0.1", PORT), timeout=30)
            break
        except OSError:
            time.sleep(0.1)
    f = s.makefile("rb")

    def read():
        line = f.readline(); t, rest = line[:1], line[1:-2]
        if t == b"+": return rest.decode()
        if t == b"-": return Exception(rest.decode())
        if t == b":": return int(rest)
        if t == b"$":
            n = int(rest)
            if n < 0: return None
            return f.read(n + 2)[:n]
        if t in b"*%~>":
            n = int(rest)
            return [read() for _ in range(n * 2 if t == b"%" else n)]
        return rest

    def cmd(*a):
        out = b"*%d\r\n" % len(a)
        for x in a:
            x = x if isinstance(x, bytes) else str(x).encode()
            out += b"$%d\r\n%s\r\n" % (len(x), x)
        s.sendall(out)
        return read()

    def pipeline(cmds):
        s.sendall(b"".join(cmds))
        return [read() for _ in cmds]

    def info_val(section, key):
        info = cmd("INFO", section).decode()
        return int([l for l in info.splitlines()
                    if l.startswith(key + ":")][0].split(":")[1])

    val = b"x" * 100
    batch = []
    for i in range(N):
        batch.append(b"*3\r\n$3\r\nSET\r\n$16\r\nkey:%012d\r\n$100\r\n%s\r\n" % (i, val))
        if len(batch) >= 2000:
            pipeline(batch); batch = []
    if batch:
        pipeline(batch)
    used = info_val("memory", "used_memory_dataset")
    cap = int(used * 0.6)
    cmd("CONFIG", "SET", "maxmemory", str(cap))
    cmd("CONFIG", "SET", "maxmemory-policy", "allkeys-lru")

    t0 = time.time()
    r = cmd("SET", "newkey", val)
    dt = time.time() - t0
    check("single SET over cap fast", r == "OK" and dt < 2.0, f"{r} {dt:.2f}s")

    t0 = time.time()
    batch = []
    for i in range(50_000):
        batch.append(b"*3\r\n$3\r\nSET\r\n$16\r\nnew:%012d\r\n$100\r\n%s\r\n" % (i, val))
        if len(batch) >= 2000:
            pipeline(batch); batch = []
    if batch:
        pipeline(batch)
    dt = time.time() - t0
    check("50k writes over cap fast", dt < 10.0, f"{dt:.2f}s")

    # Let cron passes converge, then memory must sit on the cap.
    deadline = time.time() + 15
    while time.time() < deadline:
        if info_val("memory", "used_memory_dataset") <= cap + 200_000:
            break
        time.sleep(0.2)
    used = info_val("memory", "used_memory_dataset")
    check("memory lands on cap", used <= cap + 200_000, f"used={used} cap={cap}")
    check("evicted_keys sane", info_val("stats", "evicted_keys") > 100_000)

    # Counter accuracy across mutation kinds: raise cap so nothing
    # evicts, mutate, then toggle maxmemory off/on to force a reseed
    # and compare the maintained counter against the fresh measure.
    cmd("CONFIG", "SET", "maxmemory", str(cap * 4))
    before = info_val("memory", "used_memory_dataset")
    for i in range(200):
        cmd("HSET", f"h{i}", "f1", "v" * 50, "f2", "w" * 50)
        cmd("ZADD", f"z{i}", "1.5", "m" * 30)
        cmd("RPUSH", f"l{i}", "a" * 40, "b" * 40)
        cmd("SADD", f"s{i}", "m1", "m2", "m3")
        cmd("SET", f"e{i}", "x" * 80, "EX", "1000")
    for i in range(0, 200, 2):
        cmd("DEL", f"h{i}", f"z{i}")
        cmd("HDEL", f"h{i+1}", "f1")
        cmd("PERSIST", f"e{i}")
    cmd("EVAL", "redis.call('SET','scriptkey',string.rep('y',500)) return 1", "0")
    cmd("MOVE", "scriptkey", "1")
    cmd("SELECT", "1"); cmd("DEL", "scriptkey"); cmd("SELECT", "0")
    maintained = info_val("memory", "used_memory_dataset")
    cmd("CONFIG", "SET", "maxmemory", "0")
    reseeded = info_val("memory", "used_memory_dataset")
    drift = abs(maintained - reseeded)
    check("counter accurate after mixed mutations",
          drift <= max(4096, reseeded // 1000),
          f"maintained={maintained} reseeded={reseeded} drift={drift}")
    check("mutations grew dataset", maintained > before)

    # noeviction still OOMs; volatile with nothing volatile still OOMs.
    cmd("FLUSHALL")
    cmd("CONFIG", "SET", "maxmemory", "2000", "maxmemory-policy", "noeviction")
    for i in range(30):
        cmd("SET", f"k{i}", "x" * 100)
    e = cmd("SET", "big", "y" * 500)
    check("noeviction OOM", isinstance(e, Exception) and "OOM" in str(e), repr(e))
    cmd("CONFIG", "SET", "maxmemory-policy", "volatile-lru")
    e = cmd("SET", "big", "y" * 500)
    check("volatile-lru nothing volatile OOM",
          isinstance(e, Exception) and "OOM" in str(e), repr(e))
    cmd("CONFIG", "SET", "maxmemory-policy", "allkeys-lru")
    check("allkeys-lru write ok", cmd("SET", "big", "y" * 500) == "OK")
finally:
    p.send_signal(signal.SIGKILL)
    p.wait()

print("FAILURES:", fails if fails else "none")
sys.exit(1 if fails else 0)
