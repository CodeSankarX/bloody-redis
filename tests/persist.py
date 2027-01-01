"""Checks that bredis and real Redis read each other's data files, and that data survives a crash.

    python3 tests/persist.py REDIS_SERVER_BINARY BREDIS_BINARY

Starts its own servers on ports 6392 and 6393, in temporary folders.
"""
import glob, os, random, shutil, signal, subprocess, sys, tempfile, time
from compare import Conn, Err, Pair, fuzz

REAL, OURS = sys.argv[1], sys.argv[2]
NAMES = {REAL: "redis", OURS: "bredis"}
bad = 0


class Server:
    def __init__(self, binary, folder, port=6392, *flags):
        self.log = open(os.path.join(folder, "log"), "a")
        self.p = subprocess.Popen([binary, "--port", str(port), "--dir", folder, *flags], cwd=folder, stdout=self.log, stderr=self.log)
        for _ in range(100):
            time.sleep(0.05)
            try:
                self.c = Conn(port)
                if self.c.do(["ping"]) == "+PONG":
                    return
            except OSError:
                pass
            if self.p.poll() is not None:
                break
        self.stop(signal.SIGKILL)
        raise RuntimeError("%s did not start: %s" % (NAMES[binary], open(self.log.name).read()[-600:]))

    def stop(self, how=signal.SIGTERM):
        self.p.send_signal(how)
        self.p.wait(20)


def contents(c, counted=True):
    """Everything in the first four databases, in a form that compares equal for equal data."""
    out = {}
    for db in range(4):
        c.do(["select", db])
        for k in c.do(["keys", "*"]):
            t = c.do(["type", k])
            pairs = lambda r: sorted(zip(r[::2], r[1::2]))
            v = {
                "+string": lambda: c.do(["get", k]),
                "+list": lambda: c.do(["lrange", k, 0, -1]),
                "+set": lambda: sorted(c.do(["smembers", k])),
                "+hash": lambda: pairs(c.do(["hgetall", k])),
                "+zset": lambda: c.do(["zrange", k, 0, -1, "withscores"]),
                "+stream": lambda: [c.do(["xrange", k, "-", "+"]), stream(c, k, counted)],
            }[t]()
            out[db, k] = (t, c.do(["pexpiretime", k]), v)
    return out


def stream(c, k, counted):
    d = c.do(["xinfo", "stream", k])
    d = dict(zip(d[::2], d[1::2]))
    groups = []
    for g in c.do(["xinfo", "groups", k]):
        g = dict(zip(g[::2], g[1::2]))
        pend = c.do(["xpending", k, g[b"name"], "-", "+", 100])
        groups.append((g[b"name"], g[b"last-delivered-id"], g[b"entries-read"] if counted else None, [(p[0], p[1], p[3]) for p in pend]))
    return [d[b"length"], d[b"last-generated-id"], d[b"max-deleted-entry-id"], d[b"entries-added"], groups]


def fill(c, seed):
    """Every type in both its small and its large form, with expiry times and odd values."""
    r = random.Random(seed)
    blob = lambda n: bytes(r.randrange(256) for _ in range(n))
    c.do(["flushall"])
    for db in (0, 2):
        c.do(["select", db])
        for i, v in enumerate([0, -1, 127, 128, -32768, 2**31, 2**63 - 1, "007", "", "x" * 20000, blob(70), blob(20000), "1.5"]):
            c.do(["set", "s%d" % i, v])
        c.do(["set", "later", "v", "pxat", int(time.time() * 1000) + 9876543])
        c.do(["set", "gone", "v", "px", 1])
        for name, n, size in (("small", 20, 8), ("many", 1500, 8), ("wide", 20, 300)):
            val = lambda: blob(size) if r.random() < 0.5 else str(r.randrange(-10**9, 10**9)) if r.random() < 0.5 else "ab" * (size // 2)
            for _ in range(n):
                c.do(["rpush", "l" + name, val()])
                c.do(["sadd", "t" + name, val()])
                c.do(["hset", "h" + name, val(), val()])
                c.do(["zadd", "z" + name, r.choice([r.random() * 1e6, r.randrange(-5, 5), "inf", "-inf", 1e300]), val()])
                c.do(["xadd", "x" + name, "*", "f", val(), val(), "const"])
        for i in range(40):
            c.do(["sadd", "ints", i * 3]); c.do(["sadd", "ints64", i - 2**40]); c.do(["sadd", "manyints", *range(i * 50, i * 50 + 50)])
        for i in range(300):
            c.do(["xadd", "log", "%d-%d" % (1000 + i // 7, i % 7 + 1), "n", i, "odd" if i % 9 == 0 else "k", "v"])
        c.do(["xdel", "log", "1000-3", "1005-1"])
        c.do(["xtrim", "log", "maxlen", 250])
        c.do(["xgroup", "create", "log", "g", "0"])
        c.do(["xgroup", "create", "log", "idle", "$"])
        c.do(["xreadgroup", "group", "g", "c1", "count", 30, "streams", "log", ">"])
        c.do(["xreadgroup", "group", "g", "c2", "count", 10, "streams", "log", ">"])
        c.do(["xack", "log", "g", "1020-1"])
        c.do(["pfadd", "hll", *range(3000)])
        c.do(["expire", "zsmall", 5000])
        c.do(["geoadd", "geo", 13.361389, 38.115556, "Palermo"])
    time.sleep(0.01)


def expect(what, want, got):
    global bad
    if want == got:
        print("ok    %s (%d keys)" % (what, len(got)))
        return
    bad += 1
    keys = [k for k in sorted(set(want) | set(got), key=repr) if want.get(k) != got.get(k)]
    print("WRONG %s: %d of %d keys differ" % (what, len(keys), len(want)))
    for k in keys[:3]:
        print("   ", k, "\n      want %.300r\n      got  %.300r" % (want.get(k), got.get(k)))


def folder():
    return tempfile.mkdtemp(prefix="bredis-")


SNAP = ("--save", "3600", "1", "--appendonly", "no")
LOG = ("--save", "", "--appendonly", "yes")


def snapshots():
    for writer, reader in ((REAL, OURS), (OURS, REAL), (OURS, OURS)):
        d = folder()
        s = Server(writer, d, 6392, *SNAP)
        fill(s.c, 1)
        want = contents(s.c)
        s.stop()  # a stop with save points set writes the snapshot
        s = Server(reader, d, 6392, *SNAP)
        expect("snapshot by %s read by %s" % (NAMES[writer], NAMES[reader]), want, contents(s.c))
        s.stop()
        shutil.rmtree(d)


def logs():
    for writer, reader in ((REAL, OURS), (OURS, REAL), (OURS, OURS)):
        d = folder()
        s = Server(writer, d, 6393, *LOG)
        fill(s.c, 2)
        s.c.do(["select", 1]); s.c.do(["multi"]); s.c.do(["incr", "m"]); s.c.do(["lpush", "ml", 1, 2]); s.c.do(["exec"])
        s.c.do(["eval", "redis.call('set', 'e1', 1) redis.call('set', 'e2', ARGV[1])", 0, "x"])
        for when in ("", " after a rewrite"):
            if when:
                print("     ", s.c.do(["bgrewriteaof"]))
                time.sleep(1.5)
                s.c.do(["select", 3]); s.c.do(["set", "since", "rewrite"]); s.c.do(["rpoplpush", "nolist", "x"])
            # A plain log doesn't carry how many entries a group has read: real Redis loses it as well.
            want = contents(s.c, counted=bool(when))
            time.sleep(1.2 if writer == REAL else 0)
            s.stop(signal.SIGKILL)
            s = Server(reader, d, 6393, *LOG)
            expect("log by %s read by %s%s" % (NAMES[writer], NAMES[reader], when), want, contents(s.c, counted=bool(when)))
            s.stop(signal.SIGKILL)
            s = Server(writer, d, 6393, *LOG)
        s.stop(signal.SIGKILL)
        shutil.rmtree(d)


def random_log():
    """Random commands, then a crash: what is in the log must rebuild exactly what was there."""
    for seed in (11, 12, 13):
        d, e = folder(), folder()
        s, other = Server(OURS, d, 6393, *LOG), Server(REAL, e, 6392, "--save", "", "--appendonly", "no")
        p = Pair(6392, 6393)
        fuzz(p, 6000, seed)
        want = contents(s.c)
        s.stop(signal.SIGKILL)
        for reader in (OURS, REAL):
            s = Server(reader, d, 6393, *LOG)
            expect("random log %d read by %s" % (seed, NAMES[reader]), want, contents(s.c))
            s.stop(signal.SIGKILL)
        other.stop()
        shutil.rmtree(d); shutil.rmtree(e)


def torn():
    """A log cut off mid-command loses that command only."""
    d = folder()
    s = Server(OURS, d, 6393, *LOG)
    s.c.do(["set", "a", 1])
    want = contents(s.c)
    s.c.do(["select", 0]); s.c.do(["set", "b", "x" * 100])
    s.stop(signal.SIGKILL)
    f = glob.glob(d + "/appendonlydir/*.incr.aof")[0]
    os.truncate(f, os.path.getsize(f) - 30)
    s = Server(OURS, d, 6393, *LOG)
    expect("torn log", want, contents(s.c))
    s.c.do(["select", 0]); s.c.do(["set", "c", 3])
    want = contents(s.c)
    s.stop(signal.SIGKILL)
    s = Server(OURS, d, 6393, *LOG)
    expect("torn log, written to again", want, contents(s.c))
    s.stop(signal.SIGKILL)
    # Damage in the middle must stop the start instead of dropping data.
    data = bytearray(open(f, "rb").read())
    data[len(data) // 3] = 0xFF
    data[len(data) // 3 + 1] = 0xFF
    open(f, "wb").write(data)
    global bad
    try:
        Server(OURS, d, 6393, *LOG).stop()
        print("WRONG damaged log was accepted"); bad += 1
    except RuntimeError as err:
        print("ok    damaged log refused:", str(err).strip().splitlines()[-1][:150])
    shutil.rmtree(d)


if __name__ == "__main__":
    start = time.time()
    for part in (snapshots, logs, random_log, torn):
        part()
    print("%d wrong, %.0f s" % (bad, time.time() - start))
    sys.exit(bad > 0)
