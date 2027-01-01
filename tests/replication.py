#!/usr/bin/env python3
"""Replication tests: bredis primary/replica, partial resync, WAIT,
promotion, and interop with real Redis both directions.
Usage: python3 tests/replication.py [path-to-bredis] [path-to-redis-server]
Starts servers on scratch ports/dirs, kills them after. Non-zero on failure.
"""
import os, socket, subprocess, sys, tempfile, time

BREDIS = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.abspath("./bredis")
REDIS = os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 else "redis-server"
fails = []
procs = []

def check(name, cond, extra=""):
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "")
    if not cond:
        fails.append(name)

class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.sock.settimeout(5)
        self.buf = b""
    def cmd(self, *args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.sock.sendall(out)
        return self.read()
    def read(self):
        line = self.readline()
        t, rest = line[:1], line[1:]
        if t == b"+": return rest.decode()
        if t == b"-": return Exception(rest.decode())
        if t == b":": return int(rest)
        if t == b"$":
            n = int(rest)
            if n < 0: return None
            data = self.readn(n + 2)
            return data[:n]
        if t in b"*%~>":
            n = int(rest)
            if n < 0: return None
            if t == b"%": n *= 2
            return [self.read() for _ in range(n)]
        if t == b"_": return None
        raise ValueError(line)
    def readline(self):
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk: raise EOFError(self.buf)
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line
    def readn(self, n):
        while len(self.buf) < n:
            self.buf += self.sock.recv(65536)
        data, self.buf = self.buf[:n], self.buf[n:]
        return data
    def close(self):
        try: self.sock.close()
        except OSError: pass

def start(argv, cwd):
    p = subprocess.Popen(argv, cwd=cwd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    procs.append(p)
    return p

def wait_port(port):
    for _ in range(100):
        try:
            c = Client(port); c.close(); return True
        except OSError:
            time.sleep(0.05)
    return False

def info(port, section="replication"):
    c = Client(port)
    try:
        raw = c.cmd("INFO", section)
        out = {}
        for line in raw.decode(errors="replace").splitlines():
            if ":" in line and not line.startswith("#"):
                k, v = line.split(":", 1)
                out[k] = v.strip()
        return out
    finally:
        c.close()

def eventually(fn, timeout=5.0):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        try:
            last = fn()
            if last:
                return last
        except Exception as e:
            last = e
        time.sleep(0.05)
    return last

def get(port, key):
    c = Client(port)
    try: return c.cmd("GET", key)
    finally: c.close()

tmp = tempfile.mkdtemp(prefix="repl-")
def dirfor(name):
    d = os.path.join(tmp, name); os.makedirs(d, exist_ok=True); return d

try:
    # ---- bredis primary -> bredis replica ----
    start([BREDIS, "--port", "16401", "--dir", dirfor("p"), "--save", "",
           "--repl-ping-replica-period", "1"], tmp)
    check("primary up", wait_port(16401))
    p = Client(16401)
    p.cmd("SET", "k1", "v1")
    p.cmd("HSET", "h", "f1", "a", "f2", "b")
    p.cmd("ZADD", "z", "1.5", "m1", "2.5", "m2")
    p.cmd("SET", "exp", "soon", "PX", "60000")
    p.cmd("SELECT", "3"); p.cmd("SET", "db3key", "db3val"); p.cmd("SELECT", "0")

    start([BREDIS, "--port", "16402", "--dir", dirfor("r"), "--save", "",
           "--replicaof", "127.0.0.1", "16401"], tmp)
    check("replica up", wait_port(16402))
    check("full sync string", eventually(lambda: get(16402, "k1") == b"v1"))
    r = Client(16402)
    check("full sync hash", r.cmd("HGETALL", "h") == [b"f1", b"a", b"f2", b"b"])
    check("full sync zset", r.cmd("ZRANGE", "z", "0", "-1", "WITHSCORES") == [b"m1", b"1.5", b"m2", b"2.5"])
    check("full sync expiry kept", 0 < r.cmd("PTTL", "exp") <= 60000)
    r.cmd("SELECT", "3")
    check("full sync db3", r.cmd("GET", "db3key") == b"db3val")
    r.cmd("SELECT", "0")
    ri = info(16402)
    check("replica INFO role/link", ri.get("role") == "slave" and ri.get("master_link_status") == "up", str(ri))
    pi = info(16401)
    check("primary INFO slaves", pi.get("connected_slaves") == "1", str(pi))

    # live propagation, incl. deterministic rewrites
    p.cmd("SET", "live", "1")
    p.cmd("INCR", "counter"); p.cmd("INCR", "counter")
    p.cmd("SADD", "s", "a", "b", "c")
    popped = p.cmd("SPOP", "s")
    p.cmd("MULTI"); p.cmd("SET", "tx1", "1"); p.cmd("SET", "tx2", "2"); p.cmd("EXEC")
    p.cmd("SET", "short", "x", "PX", "300")
    check("live write", eventually(lambda: get(16402, "live") == b"1"))
    check("live incr", eventually(lambda: get(16402, "counter") == b"2"))
    check("spop deterministic", eventually(lambda: r.cmd("SMEMBERS", "s") is not None and popped not in r.cmd("SMEMBERS", "s") and len(r.cmd("SMEMBERS", "s")) == 2))
    check("multi propagated", eventually(lambda: get(16402, "tx1") == b"1" and get(16402, "tx2") == b"2"))
    check("expiry propagates", eventually(lambda: get(16402, "short") is None, timeout=3))

    # read-only replica
    w = r.cmd("SET", "nope", "x")
    check("replica read-only", isinstance(w, Exception) and "READONLY" in str(w), repr(w))

    # WAIT
    p.cmd("SET", "waitkey", "v")
    check("WAIT 1", p.cmd("WAIT", "1", "3000") == 1)
    check("WAIT 2 times out with 1", p.cmd("WAIT", "2", "300") == 1)

    # partial resync: drop the replica link from the primary side, write
    # during the outage, replica reconnects and should partial-resync.
    before_partial = int(info(16401).get("sync_partial_ok", "0")) if "sync_partial_ok" in info(16401, "stats") else 0
    stats_before = info(16401, "stats")
    before_partial = int(stats_before.get("sync_partial_ok", "0"))
    killed = p.cmd("CLIENT", "KILL", "TYPE", "replica")
    check("killed replica link", killed == 1, repr(killed))
    p.cmd("SET", "during", "outage")
    check("data converges after reconnect", eventually(lambda: get(16402, "during") == b"outage"))
    stats_after = info(16401, "stats")
    check("partial resync used", int(stats_after.get("sync_partial_ok", "0")) > before_partial,
          f"{before_partial} -> {stats_after.get('sync_partial_ok')}")

    # FLUSHALL propagates
    p.cmd("FLUSHALL")
    check("flushall propagates", eventually(lambda: get(16402, "k1") is None))
    p.cmd("SET", "after-flush", "1")
    check("write after flush", eventually(lambda: get(16402, "after-flush") == b"1"))

    # promotion
    check("REPLICAOF NO ONE", r.cmd("REPLICAOF", "NO", "ONE") == "OK")
    check("promoted role", info(16402).get("role") == "master")
    check("promoted accepts writes", r.cmd("SET", "promoted", "yes") == "OK")
    check("promoted keeps data", r.cmd("GET", "after-flush") == b"1")
    p.close(); r.close()

    # ---- interop: Redis primary -> bredis replica ----
    start([REDIS, "--port", "16411", "--dir", dirfor("rp"), "--save", "",
           "--appendonly", "no", "--protected-mode", "no", "--daemonize", "no"], tmp)
    check("redis primary up", wait_port(16411))
    rp = Client(16411)
    rp.cmd("SET", "rk", "rv"); rp.cmd("HSET", "rh", "f", "v")
    start([BREDIS, "--port", "16412", "--dir", dirfor("br"), "--save", "",
           "--replicaof", "127.0.0.1", "16411"], tmp)
    check("bredis replica of redis up", wait_port(16412))
    check("redis->bredis full sync", eventually(lambda: get(16412, "rk") == b"rv"))
    rp.cmd("SET", "rlive", "2"); rp.cmd("INCR", "rcount")
    check("redis->bredis live", eventually(lambda: get(16412, "rlive") == b"2" and get(16412, "rcount") == b"1"))
    check("redis WAIT sees bredis replica", rp.cmd("WAIT", "1", "3000") == 1)
    ri2 = info(16412)
    check("bredis replica of redis INFO", ri2.get("master_link_status") == "up", str(ri2))
    rp.close()

    # ---- interop: bredis primary -> Redis replica ----
    start([BREDIS, "--port", "16421", "--dir", dirfor("bp"), "--save", "",
           "--repl-ping-replica-period", "1"], tmp)
    check("bredis primary up", wait_port(16421))
    bp = Client(16421)
    bp.cmd("SET", "bk", "bv"); bp.cmd("ZADD", "bz", "3", "m")
    start([REDIS, "--port", "16422", "--dir", dirfor("rr"), "--save", "",
           "--appendonly", "no", "--protected-mode", "no", "--daemonize", "no",
           "--replicaof", "127.0.0.1", "16421"], tmp)
    check("redis replica of bredis up", wait_port(16422))
    check("bredis->redis full sync", eventually(lambda: get(16422, "bk") == b"bv"))
    bp.cmd("SET", "blive", "3")
    check("bredis->redis live", eventually(lambda: get(16422, "blive") == b"3"))
    check("bredis WAIT sees redis replica", bp.cmd("WAIT", "1", "3000") == 1)
    rri = info(16422)
    check("redis replica INFO link up", rri.get("master_link_status") == "up", str(rri))
    bp.close()

    # ---- masterauth ----
    start([BREDIS, "--port", "16431", "--dir", dirfor("ap"), "--save", "",
           "--requirepass", "secret"], tmp)
    check("auth primary up", wait_port(16431))
    ap = Client(16431); ap.cmd("AUTH", "secret"); ap.cmd("SET", "ak", "av"); ap.close()
    start([BREDIS, "--port", "16432", "--dir", dirfor("ar"), "--save", "",
           "--replicaof", "127.0.0.1", "16431", "--masterauth", "secret"], tmp)
    check("auth replica up", wait_port(16432))
    check("masterauth sync", eventually(lambda: get(16432, "ak") == b"av"))
    # ---- chaining + CONFIG SET replicaof ----
    start([BREDIS, "--port", "16451", "--dir", dirfor("cp"), "--save", ""], tmp)
    check("chain primary up", wait_port(16451))
    cp = Client(16451); cp.cmd("SET", "ck", "cv")
    start([BREDIS, "--port", "16452", "--dir", dirfor("cr1"), "--save", "",
           "--replicaof", "127.0.0.1", "16451"], tmp)
    check("chain r1 up", wait_port(16452))
    check("chain r1 sync", eventually(lambda: get(16452, "ck") == b"cv"))
    start([BREDIS, "--port", "16453", "--dir", dirfor("cr2"), "--save", ""], tmp)
    check("chain r2 up", wait_port(16453))
    cr2 = Client(16453)
    check("CONFIG SET replicaof", cr2.cmd("CONFIG", "SET", "replicaof", "127.0.0.1 16452") == "OK")
    check("chain r2 sync via r1", eventually(lambda: get(16453, "ck") == b"cv"))
    cp.cmd("SET", "ck2", "cv2")
    check("chain live through r1", eventually(lambda: get(16453, "ck2") == b"cv2"))
    cp.close(); cr2.close()

    # ---- backlog overflow falls back to full resync ----
    start([BREDIS, "--port", "16461", "--dir", dirfor("bp2"), "--save", "",
           "--repl-backlog-size", "1024", "--repl-ping-replica-period", "1"], tmp)
    check("small-backlog primary up", wait_port(16461))
    bp2 = Client(16461); bp2.cmd("SET", "bk", "bv")
    start([BREDIS, "--port", "16462", "--dir", dirfor("br2"), "--save", "",
           "--replicaof", "127.0.0.1", "16461"], tmp)
    check("small-backlog replica up", wait_port(16462))
    check("small-backlog sync", eventually(lambda: get(16462, "bk") == b"bv"))
    bp2.cmd("CLIENT", "KILL", "TYPE", "replica")
    for i in range(50):
        bp2.cmd("SET", f"fill{i}", "x" * 200)
    check("overflow converges via full resync", eventually(lambda: get(16462, "fill49") == b"x" * 200))
    bp2.close()

    # ---- interop partial resync: Redis primary, bredis replica ----
    start([REDIS, "--port", "16471", "--dir", dirfor("rp2"), "--save", "",
           "--appendonly", "no", "--protected-mode", "no", "--daemonize", "no"], tmp)
    check("redis primary2 up", wait_port(16471))
    rp2 = Client(16471); rp2.cmd("SET", "pk", "pv")
    start([BREDIS, "--port", "16472", "--dir", dirfor("br3"), "--save", "",
           "--replicaof", "127.0.0.1", "16471"], tmp)
    check("bredis replica2 up", wait_port(16472))
    check("redis->bredis sync2", eventually(lambda: get(16472, "pk") == b"pv"))
    rp2.cmd("CLIENT", "KILL", "TYPE", "replica")
    rp2.cmd("SET", "pk2", "pv2")
    check("redis->bredis partial converges", eventually(lambda: get(16472, "pk2") == b"pv2"))
    check("redis->bredis partial counted", int(info(16472, "stats").get("sync_partial_ok", "0")) >= 1)
    rp2.close()

    # ---- interop partial resync: bredis primary, Redis replica ----
    start([BREDIS, "--port", "16481", "--dir", dirfor("bp3"), "--save", "",
           "--repl-ping-replica-period", "1"], tmp)
    check("bredis primary3 up", wait_port(16481))
    bp3 = Client(16481); bp3.cmd("SET", "qk", "qv")
    start([REDIS, "--port", "16482", "--dir", dirfor("rr2"), "--save", "",
           "--appendonly", "no", "--protected-mode", "no", "--daemonize", "no",
           "--replicaof", "127.0.0.1", "16481"], tmp)
    check("redis replica2 up", wait_port(16482))
    check("bredis->redis sync2", eventually(lambda: get(16482, "qk") == b"qv"))
    bp3.cmd("CLIENT", "KILL", "TYPE", "replica")
    bp3.cmd("SET", "qk2", "qv2")
    check("bredis->redis partial converges", eventually(lambda: get(16482, "qk2") == b"qv2"))
    check("bredis->redis partial counted", int(info(16481, "stats").get("sync_partial_ok", "0")) >= 1)
    bp3.close()

finally:
    for p in procs:
        try: p.terminate()
        except Exception: pass
    for p in procs:
        try: p.wait(timeout=5)
        except Exception:
            try: p.kill()
            except Exception: pass

print()
if fails:
    print(f"{len(fails)} FAILURES:", ", ".join(fails))
    sys.exit(1)
print("all replication checks passed")
