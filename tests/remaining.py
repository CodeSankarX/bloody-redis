#!/usr/bin/env python3
"""Tests for the last six top-level commands: FAILOVER, FCALL, FCALL_RO,
FUNCTION, PFDEBUG, PFSELFTEST. Usage:
  python3 tests/remaining.py [path-to-bredis] [path-to-redis-server]
Deterministic replies are compared reply-for-reply against real Redis;
failover is exercised between two bredis instances. Exits non-zero on failure.
"""
import os, signal, socket, subprocess, sys, tempfile, threading, time

BREDIS = sys.argv[1] if len(sys.argv) > 1 else "./bredis"
REDIS = sys.argv[2] if len(sys.argv) > 2 else "redis-server"
fails = []

def check(name, cond, extra=""):
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "")
    if not cond:
        fails.append(name)

class Client:
    def __init__(self, port):
        self.sock = socket.socket()
        self.sock.settimeout(10)
        self.sock.connect(("127.0.0.1", port))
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
        if t == b"+": return ("+", rest.decode())
        if t == b"-": return ("-", rest.decode())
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
            self.buf += self.sock.recv(65536)
        data, self.buf = self.buf[:n], self.buf[n:]
        return data
    def close(self):
        self.sock.close()

def start(argv, cwd):
    return subprocess.Popen(argv, cwd=cwd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def wait_port(port):
    for _ in range(100):
        try:
            c = Client(port); c.close(); return True
        except OSError:
            time.sleep(0.05)
    return False

LIB = ("#!lua name=mylib\n"
       "redis.register_function('myfunc', function(keys, args) return redis.call('SET', keys[1], args[1]) end)\n"
       "redis.register_function{function_name='rofunc', callback=function(keys,args) return redis.call('GET', keys[1]) end, flags={'no-writes'}, description='reads'}\n"
       "redis.register_function('argfunc', function(keys,args) return {keys[1], args[1], #keys, #args} end)")

# Same inputs to both servers; replies must match exactly. FUNCTION LIST is
# checked separately because Redis does not promise an order.
SCRIPT = [
    ["FLUSHALL"], ["FUNCTION", "FLUSH"],
    ["COMMAND", "COUNT"],
    ["FAILOVER"], ["FAILOVER", "ABORT"], ["FAILOVER", "TO", "127.0.0.1", "9999"],
    ["FAILOVER", "TIMEOUT", "abc"], ["FAILOVER", "TIMEOUT", "0"], ["FAILOVER", "foo"],
    ["FAILOVER", "TO", "127.0.0.1"], ["FAILOVER", "FORCE"],
    ["FCALL", "nosuch", "0"], ["FCALL", "nosuch", "-1"], ["FCALL_RO", "nosuch", "0"],
    ["FUNCTION"], ["FUNCTION", "LIST"], ["FUNCTION", "STATS"], ["FUNCTION", "KILL"],
    ["FUNCTION", "DELETE", "nosuch"], ["FUNCTION", "FLUSH", "foo"],
    ["FUNCTION", "RESTORE", "garbage"], ["FUNCTION", "LOAD", "garbage"],
    ["FUNCTION", "LOAD"], ["FUNCTION", "LOAD", "REPLACE"],
    ["FUNCTION", "LOAD", "REPLACE", "x", "y"], ["FUNCTION", "foo"],
    ["FUNCTION", "LOAD", LIB], ["FUNCTION", "LOAD", LIB],
    ["FUNCTION", "LOAD", "REPLACE", LIB],
    ["FUNCTION", "LIST", "LIBRARYNAME", "my*"], ["FUNCTION", "LIST", "LIBRARYNAME", "no*"],
    ["FUNCTION", "LIST", "WITHCODE", "LIBRARYNAME", "mylib"],
    ["FUNCTION", "LIST", "BOGUS"], ["FUNCTION", "LIST", "LIBRARYNAME"],
    ["FUNCTION", "STATS"],
    ["FCALL", "myfunc", "1", "k1", "v1"], ["GET", "k1"],
    ["FCALL", "rofunc", "1", "k1"], ["FCALL_RO", "rofunc", "1", "k1"],
    ["FCALL_RO", "myfunc", "1", "k1", "v2"],
    ["FCALL", "argfunc", "2", "a", "b", "x", "y"], ["FCALL", "argfunc", "0"],
    ["FCALL", "argfunc", "abc"], ["FCALL", "argfunc", "-1"], ["FCALL", "argfunc", "2", "a"],
    ["FUNCTION", "LOAD", "#!lua name=other\nredis.register_function('myfunc', function() return 1 end)"],
    ["FUNCTION", "LOAD", "#!python name=x\npass"],
    ["FUNCTION", "LOAD", "#!lua\nredis.register_function('x', function() return 1 end)"],
    ["FUNCTION", "LOAD", "#!lua name=bad-name\nredis.register_function('x', function() return 1 end)"],
    ["FUNCTION", "LOAD", "#!lua name=empty\n"],
    ["FUNCTION", "DELETE", "mylib"], ["FCALL", "myfunc", "1", "k1", "v"],
    ["FUNCTION", "FLUSH"], ["FUNCTION", "LIST"],
    ["PFSELFTEST"], ["PFDEBUG", "getreg", "missing"], ["PFDEBUG", "foo", "missing"],
    ["PFADD", "h", "a", "b", "c"], ["PFDEBUG", "encoding", "h"],
    ["PFDEBUG", "decode", "h"], ["PFDEBUG", "todense", "h"],
    ["PFDEBUG", "encoding", "h"], ["PFDEBUG", "todense", "h"],
    ["PFDEBUG", "decode", "h"], ["PFCOUNT", "h"],
    ["SET", "s", "v"], ["PFDEBUG", "getreg", "s"], ["PFDEBUG", "foo", "h"],
    ["COMMAND", "GETKEYS", "PFDEBUG", "getreg", "h"],
    ["COMMAND", "GETKEYS", "FCALL", "f", "2", "k1", "k2", "x"],
]

tmp = tempfile.mkdtemp(prefix="remaining-")
procs = []
try:
    procs.append(start([os.path.abspath(BREDIS), "--port", "16501", "--save", "",
                        "--appendonly", "no", "--dir", tmp], tmp))
    procs.append(start([REDIS, "--port", "16502", "--save", "", "--appendonly", "no",
                        "--dir", tmp, "--protected-mode", "no"], tmp))
    check("servers start", wait_port(16501) and wait_port(16502))
    b, r = Client(16501), Client(16502)
    def norm(reply):
        # Redis does not promise the order of functions inside a library.
        if isinstance(reply, list):
            for lib in reply:
                if isinstance(lib, list) and b"functions" in lib:
                    at = lib.index(b"functions") + 1
                    lib[at] = sorted(lib[at], key=lambda f: f[1])
        return reply
    for args in SCRIPT:
        got, want = norm(b.cmd(*args)), norm(r.cmd(*args))
        # FUNCTION LIST order of functions inside a library is not promised.
        check(" ".join(args[:3]), got == want, f"bredis={got!r} redis={want!r}")
    # DUMP payloads need not be byte-identical, but each must restore on both.
    for src, dst, name in [(b, r, "bredis dump -> redis"), (r, b, "redis dump -> bredis")]:
        src.cmd("FUNCTION", "FLUSH"); src.cmd("FUNCTION", "LOAD", LIB)
        dump = src.cmd("FUNCTION", "DUMP")
        dst.cmd("FUNCTION", "FLUSH")
        check(name, dst.cmd("FUNCTION", "RESTORE", dump) == ("+", "OK")
              and dst.cmd("FCALL", "argfunc", "1", "k", "v") == [b"k", b"v", 1, 1])
        check(name + " append collision",
              dst.cmd("FUNCTION", "RESTORE", dump) == ("-", "ERR Library mylib already exists"))
        check(name + " replace", dst.cmd("FUNCTION", "RESTORE", dump, "REPLACE") == ("+", "OK"))
        check(name + " flush", dst.cmd("FUNCTION", "RESTORE", dump, "FLUSH") == ("+", "OK"))
        check(name + " bad policy",
              dst.cmd("FUNCTION", "RESTORE", dump, "BOGUS")
              == ("-", "ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE."))
    # ACL: a user allowed only FUNCTION LIST + FCALL may not load.
    b.cmd("ACL", "SETUSER", "fnuser", "on", ">pw", "+function|list", "+fcall", "+ping", "~*")
    u = Client(16501)
    u.cmd("AUTH", "fnuser", "pw")
    check("acl function|list allowed", isinstance(u.cmd("FUNCTION", "LIST"), list))
    denied = u.cmd("FUNCTION", "LOAD", LIB)
    check("acl function load denied", isinstance(denied, tuple) and denied[0] == "-"
          and "NOPERM" in denied[1], repr(denied))
    u.close(); b.close(); r.close()

    # Coordinated failover between two bredis instances, and back.
    procs.append(start([os.path.abspath(BREDIS), "--port", "16503", "--save", "",
                        "--appendonly", "no", "--dir", tmp], tmp))
    replica = start([os.path.abspath(BREDIS), "--port", "16504", "--save", "",
                     "--appendonly", "no", "--dir", tmp,
                     "--replicaof", "127.0.0.1", "16503"], tmp)
    procs.append(replica)
    check("failover pair starts", wait_port(16503) and wait_port(16504))
    p, q = Client(16503), Client(16504)
    p.cmd("SET", "k", "v1")
    p.cmd("FUNCTION", "LOAD", LIB)
    for _ in range(50):
        if q.cmd("GET", "k") == b"v1":
            break
        time.sleep(0.1)
    check("function replicated", q.cmd("FCALL", "rofunc", "1", "k") == b"v1")
    check("failover bad target",
          p.cmd("FAILOVER", "TO", "127.0.0.1", "9999")
          == ("-", "ERR FAILOVER target HOST and PORT is not a replica."))
    # Writes are held while the replica cannot ack, until ABORT.
    replica.send_signal(signal.SIGSTOP)
    try:
        check("failover starts", p.cmd("FAILOVER", "TIMEOUT", "60000") == ("+", "OK"))
        info = p.cmd("INFO", "replication").decode()
        check("waiting-for-sync", "master_failover_state:waiting-for-sync" in info, info)
        held = {}
        def writer():
            c = Client(16503)
            held["reply"] = c.cmd("SET", "held", "yes")
            c.close()
        th = threading.Thread(target=writer); th.start()
        time.sleep(1.0)
        check("write held during failover", th.is_alive())
        check("replicaof refused during failover",
              p.cmd("REPLICAOF", "NO", "ONE")
              == ("-", "ERR REPLICAOF not allowed while failing over."))
        check("abort", p.cmd("FAILOVER", "ABORT") == ("+", "OK"))
        th.join(5)
        check("held write lands after abort", held.get("reply") == ("+", "OK"))
    finally:
        replica.send_signal(signal.SIGCONT)
    time.sleep(1.5)
    check("failover to replica", p.cmd("FAILOVER", "TO", "127.0.0.1", "16504",
                                        "TIMEOUT", "5000") == ("+", "OK"))
    for _ in range(50):
        if b"role:master" in q.cmd("INFO", "replication"):
            break
        time.sleep(0.1)
    check("replica promoted", b"role:master" in q.cmd("INFO", "replication"))
    check("old primary is replica", b"role:slave" in p.cmd("INFO", "replication"))
    q.cmd("SET", "k2", "v2")
    for _ in range(50):
        if p.cmd("GET", "k2") == b"v2":
            break
        time.sleep(0.1)
    check("stream flows from new primary", p.cmd("GET", "k2") == b"v2")
    check("failover back", q.cmd("FAILOVER", "TIMEOUT", "5000") == ("+", "OK"))
    for _ in range(50):
        if b"role:master" in p.cmd("INFO", "replication"):
            break
        time.sleep(0.1)
    check("primary restored", b"role:master" in p.cmd("INFO", "replication"))
    p.close(); q.close()
finally:
    for proc in procs:
        proc.kill()
    for proc in procs:
        proc.wait()

print(f"{'FAILED: ' + ', '.join(fails) if fails else 'all ok'}")
sys.exit(1 if fails else 0)
