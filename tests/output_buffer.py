#!/usr/bin/env python3
"""client-output-buffer-limit tests: config syntax vs Redis, hard/soft
disconnects for pubsub and normal clients, replica limit + resync,
snapshot exemption, INFO/CLIENT LIST fields. Usage:
  python3 tests/output_buffer.py [path-to-bredis] [path-to-redis-server]
"""
import os, signal, socket, subprocess, sys, tempfile, time

BREDIS = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else "./bredis")
REDIS = os.path.abspath(sys.argv[2] if len(sys.argv) > 2 else "redis-server")
fails = []

def check(name, cond, extra=""):
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "")
    if not cond:
        fails.append(name)

class Client:
    def __init__(self, port, rcvbuf=None):
        self.sock = socket.socket()
        if rcvbuf:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.sock.settimeout(10)
        self.sock.connect(("127.0.0.1", port))
        self.buf = b""
    def send(self, *args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.sock.sendall(out)
    def cmd(self, *args):
        self.send(*args)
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
            return self.readn(n + 2)[:n]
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
            chunk = self.sock.recv(262144)
            if not chunk: raise EOFError(self.buf)
            self.buf += chunk
        data, self.buf = self.buf[:n], self.buf[n:]
        return data
    def close(self):
        try: self.sock.close()
        except OSError: pass

_logn = [0]
def start(argv, cwd):
    _logn[0] += 1
    log = open(os.path.join(cwd, "srv%d.log" % _logn[0]), "wb")
    return subprocess.Popen(argv, cwd=cwd, stdout=subprocess.DEVNULL,
                            stderr=log)

def wait_port(port):
    for _ in range(200):
        try:
            c = Client(port); c.close(); return True
        except OSError:
            time.sleep(0.05)
    return False

def config_get(c, name):
    r = c.cmd("CONFIG", "GET", name)
    return r[1].decode() if len(r) > 1 else None

def client_lines(c):
    return c.cmd("CLIENT", "LIST").decode().strip().splitlines()

def wait_until(fn, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        if fn(): return True
        time.sleep(0.1)
    return fn()

tmp = tempfile.mkdtemp(prefix="outbuf-")
procs = []
BP, RP, PP = 16510, 16511, 16512  # bredis, redis, replica
try:
    procs.append(start([BREDIS, "--port", str(BP), "--save", "",
                        "--appendonly", "no"], tmp))
    procs.append(start([REDIS, "--port", str(RP), "--save", "",
                        "--appendonly", "no", "--protected-mode", "no"], tmp))
    assert wait_port(BP) and wait_port(RP), "servers did not start"
    b, r = Client(BP), Client(RP)

    # ---- config syntax, compared with Redis ----
    check("default limits match redis",
          config_get(b, "client-output-buffer-limit") ==
          config_get(r, "client-output-buffer-limit"),
          config_get(b, "client-output-buffer-limit"))
    for val in ["pubsub 1mb 512kb 5", "replica 2mb 1mb 10",
                "normal 0 0 0 pubsub 32mb 8mb 60 slave 256mb 64mb 60", ""]:
        rb = b.cmd("CONFIG", "SET", "client-output-buffer-limit", val)
        rr = r.cmd("CONFIG", "SET", "client-output-buffer-limit", val)
        check("set %r" % val, rb == rr == "OK", "%r vs %r" % (rb, rr))
        check("get after %r" % val,
              config_get(b, "client-output-buffer-limit") ==
              config_get(r, "client-output-buffer-limit"))
    for val in ["normal 0 0", "bogus 1 1 1", "pubsub -1 0 0",
                "pubsub 1xb 0 0", "pubsub 100 50 -1"]:
        rb = b.cmd("CONFIG", "SET", "client-output-buffer-limit", val)
        rr = r.cmd("CONFIG", "SET", "client-output-buffer-limit", val)
        check("error %r" % val,
              isinstance(rb, Exception) and str(rb) == str(rr),
              "%r vs %r" % (rb, rr))
    rb = b.cmd("CONFIG", "SET", "client-query-buffer-limit", "1024")
    rr = r.cmd("CONFIG", "SET", "client-query-buffer-limit", "1024")
    check("query-buffer min error", str(rb) == str(rr), "%r vs %r" % (rb, rr))
    check("query-buffer settable",
          b.cmd("CONFIG", "SET", "client-query-buffer-limit", "2mb") == "OK"
          and config_get(b, "client-query-buffer-limit") == "2097152")
    b.cmd("CONFIG", "SET", "client-query-buffer-limit", "1073741824")
    b.cmd("CONFIG", "SET", "client-output-buffer-limit",
          "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60")

    # ---- INFO / CLIENT LIST fields ----
    info = b.cmd("INFO", "clients").decode()
    check("info recent max fields",
          "client_recent_max_input_buffer:" in info
          and "client_recent_max_output_buffer:" in info, info)
    check("client list omem", " omem=" in client_lines(b)[0])

    # ---- pubsub hard limit ----
    b.cmd("CONFIG", "SET", "client-output-buffer-limit", "pubsub 1mb 512kb 60")
    sub = Client(BP, rcvbuf=4096)
    sub.cmd("SUBSCRIBE", "chan")
    msg = b"x" * 1024
    for _ in range(4000):
        b.cmd("PUBLISH", "chan", msg)
    gone = wait_until(lambda: not any("sub=1" in ln for ln in client_lines(b)))
    check("slow subscriber disconnected at hard limit", gone)
    check("publisher unaffected", b.cmd("PING") == "PONG")
    sub.close()

    # ---- pubsub soft limit timing ----
    b.cmd("CONFIG", "SET", "client-output-buffer-limit", "pubsub 0 256kb 2")
    sub = Client(BP, rcvbuf=4096)
    sub.cmd("SUBSCRIBE", "chan2")
    for _ in range(3000):
        b.cmd("PUBLISH", "chan2", msg)
    time.sleep(0.3)
    still = any("sub=1" in ln for ln in client_lines(b))
    check("soft limit not instant", still)
    gone = wait_until(lambda: not any("sub=1" in ln for ln in client_lines(b)),
                      timeout=8)
    check("slow subscriber disconnected after soft seconds", gone)
    sub.close()
    b.cmd("CONFIG", "SET", "client-output-buffer-limit",
          "pubsub 33554432 8388608 60")

    # ---- normal hard limit: pipelined slow reader ----
    b.cmd("CONFIG", "SET", "client-output-buffer-limit", "normal 1mb 0 0")
    b.cmd("SET", "big", b"y" * 524288)
    slow = Client(BP, rcvbuf=4096)
    for _ in range(20):
        slow.send("GET", "big")
    gone = wait_until(lambda: len(client_lines(b)) == 1)
    check("slow reader disconnected at normal hard limit", gone,
          str(client_lines(b)))
    check("other clients unaffected", b.cmd("PING") == "PONG")
    slow.close()
    b.cmd("CONFIG", "SET", "client-output-buffer-limit", "normal 0 0 0")
    b.cmd("DEL", "big")

    # ---- replica: snapshot exempt, stream enforced, resync ----
    b.cmd("CONFIG", "SET", "client-output-buffer-limit", "slave 2mb 1mb 60")
    val = b"z" * 100000
    for i in range(50):  # ~5MB dataset, snapshot >> replica hard limit
        b.cmd("SET", "k%d" % i, val)
    replica = start([BREDIS, "--port", str(PP), "--save", "",
                     "--appendonly", "no",
                     "--replicaof", "127.0.0.1", str(BP)], tmp)
    procs.append(replica)
    assert wait_port(PP)
    rc = Client(PP)
    synced = wait_until(lambda: rc.cmd("DBSIZE") == 50, timeout=15)
    check("replica syncs snapshot larger than hard limit", synced)
    # Stall the replica; stream bytes must hit the limit and cut it off.
    replica.send_signal(signal.SIGSTOP)
    try:
        for i in range(1500):
            b.cmd("SET", "s%d" % i, b"w" * 10000)
        cut = wait_until(
            lambda: b"connected_slaves:0" in b.cmd("INFO", "replication"),
            timeout=15)
        check("stalled replica disconnected at limit", cut)
    finally:
        replica.send_signal(signal.SIGCONT)
    back = wait_until(lambda: rc.cmd("DBSIZE") == 1550, timeout=30)
    check("replica reconnects and resyncs", back,
          "dbsize=%r replica=%r primary=%r" % (
              rc.cmd("DBSIZE"),
              [l for l in rc.cmd("INFO", "replication").decode().splitlines()
               if "master_link" in l or "offset" in l],
              [l for l in b.cmd("INFO", "replication").decode().splitlines()
               if "connected" in l or "slave0" in l]))
    rc.close(); b.close(); r.close()
finally:
    for p in procs:
        try:
            p.send_signal(signal.SIGCONT)
        except Exception:
            pass
        p.terminate()
    for p in procs:
        try: p.wait(timeout=5)
        except Exception: p.kill()

print("FAILURES:", fails if fails else "none")
sys.exit(1 if fails else 0)
