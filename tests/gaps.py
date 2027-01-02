#!/usr/bin/env python3
"""Smoke tests for production gaps: eviction, ACL, unix socket, CLIENT PAUSE/
TRACKING, COMMAND DOCS/keyspecs, MIGRATE. Usage:
  python3 tests/gaps.py [path-to-bredis] [path-to-redis-server]
Starts both on scratch ports/dirs, kills them after. Exits non-zero on failure.
"""
import os, socket, subprocess, sys, tempfile, time

BREDIS = sys.argv[1] if len(sys.argv) > 1 else "./bredis"
REDIS = sys.argv[2] if len(sys.argv) > 2 else "redis-server"
fails = []

def check(name, cond, extra=""):
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "")
    if not cond:
        fails.append(name)

class Client:
    def __init__(self, port=None, path=None):
        self.sock = socket.socket(socket.AF_UNIX if path else socket.AF_INET)
        self.sock.settimeout(5)
        self.sock.connect(path or ("127.0.0.1", port))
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
        self.sock.close()

def start(argv, cwd):
    p = subprocess.Popen(argv, cwd=cwd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    return p

def wait_port(port):
    for _ in range(100):
        try:
            c = Client(port); c.close(); return True
        except OSError:
            time.sleep(0.05)
    return False

tmp = tempfile.mkdtemp(prefix="gaps-")
sock_path = os.path.join(tmp, "bredis.sock")
procs = []
try:
    # bredis with unix socket + an ACL user from flags; redis as MIGRATE target
    procs.append(start([os.path.abspath(BREDIS), "--port", "16499", "--save", "",
                        "--unixsocket", sock_path, "--unixsocketperm", "770",
                        "--user", "alice", "on", ">secret", "~cache:*", "+@read", "+set"],
                       tmp))
    procs.append(start([os.path.abspath(REDIS), "--port", "16498", "--save", "",
                        "--appendonly", "no", "--protected-mode", "no",
                        "--daemonize", "no", "--dir", tmp], tmp))
    check("servers start", wait_port(16499) and wait_port(16498))
    b, r = Client(16499), Client(16498)

    # unix socket
    check("unix socket file + perm", os.path.exists(sock_path) and oct(os.stat(sock_path).st_mode)[-3:] == "770")
    u = Client(path=sock_path)
    check("unix socket PING/SET/GET", u.cmd("PING") == "PONG" and u.cmd("SET", "uk", "uv") == "OK" and u.cmd("GET", "uk") == b"uv")
    u.close()

    # ACL via --user
    a = Client(16499)
    check("ACL AUTH alice", a.cmd("AUTH", "alice", "secret") == "OK")
    check("ACL WHOAMI", a.cmd("WHOAMI") if False else a.cmd("ACL", "WHOAMI") == b"alice")
    check("ACL allowed key", a.cmd("SET", "cache:x", "1") == "OK" and a.cmd("GET", "cache:x") == b"1")
    e = a.cmd("SET", "other", "1")
    check("ACL key denied", isinstance(e, Exception) and "NOPERM" in str(e), repr(e))
    e = a.cmd("FLUSHALL")
    check("ACL command denied", isinstance(e, Exception) and "NOPERM" in str(e), repr(e))
    check("ACL DRYRUN", b.cmd("ACL", "DRYRUN", "alice", "get", "cache:x") == "OK")
    check("ACL GETUSER", b"cache:*" in str(b.cmd("ACL", "GETUSER", "alice")).encode())
    check("ACL SETUSER/DELUSER", b.cmd("ACL", "SETUSER", "bob", "on", ">pw", "allkeys", "+@all") == "OK"
          and b"bob" in b.cmd("ACL", "USERS") and b.cmd("ACL", "DELUSER", "bob") == 1)
    check("ACL LOG records denial", len(b.cmd("ACL", "LOG")) >= 1)
    a.close()

    # The password: who gets in as it is set, changed through the ACL and removed, as real Redis has it
    def who(port, *auth):
        c = Client(port)
        got = str(c.cmd("AUTH", *auth) if auth else c.cmd("PING"))
        c.close()
        return got.split()[0]
    def password(c, port):
        out = []
        for words in (["CONFIG", "SET", "requirepass", "one"], ["ACL", "SETUSER", "default", ">two"],
                      ["CONFIG", "SET", "timeout", "0"], ["CONFIG", "SET", "requirepass", ""],
                      ["ACL", "SETUSER", "default", ">three"], ["CONFIG", "SET", "timeout", "0"],
                      ["ACL", "SETUSER", "default", "nopass"]):
            out.append((words, str(c.cmd(*words)), who(port), [who(port, w) for w in ("one", "two", "three")]))
        return out
    ours, real = password(b, 16499), password(r, 16498)
    check("requirepass and ACL passwords as in Redis", ours == real, [p for p in zip(ours, real) if p[0] != p[1]])

    # COMMAND DOCS / key specs
    docs = b.cmd("COMMAND", "DOCS", "get", "set")
    check("COMMAND DOCS", isinstance(docs, list) and b"summary" in str(docs).encode())
    info = b.cmd("COMMAND", "INFO", "get")
    check("COMMAND INFO keyspecs", b"begin_search" in str(info).encode() and b"find_keys" in str(info).encode())

    # eviction: noeviction OOM, then allkeys-lru evicts
    b.cmd("FLUSHALL")
    b.cmd("CONFIG", "SET", "maxmemory", "2000", "maxmemory-policy", "noeviction")
    for i in range(30):
        b.cmd("SET", f"k{i}", "x" * 100)
    e = b.cmd("SET", "big", "y" * 500)
    check("noeviction OOM", isinstance(e, Exception) and "OOM" in str(e), repr(e))
    check("CONFIG GET maxmemory", b.cmd("CONFIG", "GET", "maxmemory")[1] == b"2000")
    b.cmd("CONFIG", "SET", "maxmemory-policy", "allkeys-lru")
    check("allkeys-lru write ok", b.cmd("SET", "big", "y" * 500) == "OK")
    info = b.cmd("INFO", "stats").decode()
    evicted = int([l for l in info.splitlines() if l.startswith("evicted_keys")][0].split(":")[1])
    check("evicted_keys > 0", evicted > 0, info)
    minfo = b.cmd("INFO", "memory").decode()
    check("INFO memory maxmemory", "maxmemory:2000" in minfo and "maxmemory_policy:allkeys-lru" in minfo)
    for policy in ["volatile-lru", "allkeys-random", "volatile-random", "volatile-ttl", "allkeys-lfu", "volatile-lfu"]:
        b.cmd("FLUSHALL")
        b.cmd("CONFIG", "SET", "maxmemory-policy", policy)
        for i in range(30):
            b.cmd("SET", f"v{i}", "x" * 100, "EX", "1000")
        ok = b.cmd("SET", "new", "y" * 500) == "OK"
        check(f"policy {policy} evicts", ok)
    check("OBJECT FREQ under lfu", isinstance(b.cmd("OBJECT", "FREQ", "new"), int))
    b.cmd("CONFIG", "SET", "maxmemory", "0", "maxmemory-policy", "noeviction")

    # CLIENT PAUSE: write held, read passes in WRITE mode
    b.cmd("SET", "pk", "before")
    p2 = Client(16499)
    check("CLIENT PAUSE WRITE", b.cmd("CLIENT", "PAUSE", "600", "WRITE") == "OK")
    p2.sock.sendall(b"*3\r\n$3\r\nSET\r\n$2\r\npk\r\n$5\r\nafter\r\n")
    p2.sock.settimeout(0.2)
    try:
        p2.read(); held = False
    except (socket.timeout, TimeoutError):
        held = True
    check("paused write held", held and b.cmd("GET", "pk") == b"before")
    p2.sock.settimeout(5)
    check("paused write lands after timeout", p2.read() == "OK" and b.cmd("GET", "pk") == b"after")
    check("CLIENT UNPAUSE", b.cmd("CLIENT", "PAUSE", "5000") == "OK" and b.cmd("CLIENT", "UNPAUSE") == "OK")
    p2.close()

    # CLIENT TRACKING invalidation
    t = Client(16499)
    t.cmd("HELLO", "3")
    check("CLIENT TRACKING ON", t.cmd("CLIENT", "TRACKING", "ON") == "OK")
    b.cmd("SET", "tk", "1")
    check("tracking read", t.cmd("GET", "tk") == b"1")
    b.cmd("SET", "tk", "2")
    push = t.read()
    check("invalidation push", push[0] == b"invalidate" and push[1] == [b"tk"], repr(push))
    check("TRACKINGINFO", b"on" in str(t.cmd("CLIENT", "TRACKINGINFO")).encode())
    t.cmd("CLIENT", "TRACKING", "OFF"); t.close()

    # MIGRATE to real Redis, and back
    b.cmd("FLUSHALL"); r.cmd("FLUSHALL")
    b.cmd("HSET", "mig", "f", "v")
    check("MIGRATE to redis", b.cmd("MIGRATE", "127.0.0.1", "16498", "mig", "0", "5000") == "OK")
    check("migrated value in redis", r.cmd("HGET", "mig", "f") == b"v")
    check("source key gone", b.cmd("EXISTS", "mig") == 0)
    check("MIGRATE NOKEY", b.cmd("MIGRATE", "127.0.0.1", "16498", "nope", "0", "5000") == "NOKEY")
    b.cmd("SET", "dup", "src"); r.cmd("SET", "dup", "dst")
    e = b.cmd("MIGRATE", "127.0.0.1", "16498", "dup", "0", "5000")
    check("MIGRATE BUSYKEY", isinstance(e, Exception) and "BUSYKEY" in str(e), repr(e))
    check("MIGRATE REPLACE+COPY", b.cmd("MIGRATE", "127.0.0.1", "16498", "dup", "0", "5000", "COPY", "REPLACE") == "OK"
          and r.cmd("GET", "dup") == b"src" and b.cmd("GET", "dup") == b"src")
    b.close(); r.close()
finally:
    for p in procs:
        p.terminate()
    for p in procs:
        try: p.wait(timeout=5)
        except subprocess.TimeoutExpired: p.kill()
    check("unix socket cleaned up", not os.path.exists(sock_path))

print("FAILURES:", fails if fails else "none")
sys.exit(1 if fails else 0)
