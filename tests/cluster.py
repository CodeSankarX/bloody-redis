#!/usr/bin/env python3
"""Cluster tests: 3 primaries + replica, slot assignment, MOVED/ASK,
hash tags, CROSSSLOT, manual reshard, nodes.conf restart, READONLY
replica reads, manual + automatic failover, old primary rejoin,
CLUSTERDOWN coverage rules, RESET, TLS cluster bus, and interop with
real Redis (mixed cluster via redis-cli --cluster create/check, and a
bredis replica failing over a real Redis primary).

Usage: python3 tests/cluster.py [path-to-bredis] [path-to-redis-server]
Starts servers on scratch ports/dirs, kills them after. Non-zero on failure.
"""
import os, socket, ssl, subprocess, sys, tempfile, time

BREDIS = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else "./bredis")
REDIS = os.path.abspath(sys.argv[2] if len(sys.argv) > 2 else "redis-server")
REDIS_CLI = os.path.join(os.path.dirname(REDIS), "redis-cli")
fails = []
checks = 0
procs = []

def check(name, cond, extra=""):
    global checks
    checks += 1
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "", flush=True)
    if not cond:
        fails.append(name)

class Client:
    def __init__(self, port, ctx=None):
        raw = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.sock = ctx.wrap_socket(raw, server_hostname="127.0.0.1") if ctx else raw
        self.sock.settimeout(10)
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
        if t == b"=":
            n = int(rest)
            return self.readn(n + 2)[:n]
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

def shutdown(c):
    try: c.cmd("SHUTDOWN", "NOSAVE")
    except Exception: pass
    c.close()

def err(reply, prefix):
    return isinstance(reply, Exception) and str(reply).startswith(prefix)

def info_dict(c):
    out = {}
    for line in c.cmd("CLUSTER", "INFO").decode().split("\r\n"):
        if ":" in line:
            k, v = line.split(":", 1)
            out[k] = v
    return out

def wait_for(name, fn, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return True
        except Exception as e:
            last = e
        time.sleep(0.2)
    print("timeout waiting:", name, "last:", last, flush=True)
    return False

tmp = tempfile.mkdtemp(prefix="cluster-")
def dirfor(name):
    d = os.path.join(tmp, name); os.makedirs(d, exist_ok=True); return d

def start(argv, cwd):
    p = subprocess.Popen(argv, cwd=cwd, stdout=subprocess.DEVNULL,
                         stderr=open(os.path.join(cwd, "log"), "ab"))
    procs.append(p)
    return p

def start_bredis(name, port, extra=()):
    d = dirfor(name)
    p = start([BREDIS, "--port", str(port), "--cluster-enabled", "yes",
               "--cluster-node-timeout", "3000", "--save", ""] + list(extra), d)
    return p, d

def start_redis(name, port):
    d = dirfor(name)
    p = start([REDIS, "--port", str(port), "--cluster-enabled", "yes",
               "--cluster-config-file", "nodes.conf", "--cluster-node-timeout", "3000",
               "--dir", d, "--save", "", "--appendonly", "no",
               "--protected-mode", "no"], d)
    return p, d

def cli(*args):
    return subprocess.run([REDIS_CLI] + [str(a) for a in args],
                          capture_output=True, text=True, timeout=60)

# ---------- standalone behaviour ----------
d = dirfor("solo")
start([BREDIS, "--port", "17600", "--save", ""], d)
time.sleep(0.7)
c = Client(17600)
check("standalone CLUSTER disabled", err(c.cmd("CLUSTER", "INFO"),
      "ERR This instance has cluster support disabled"))
check("standalone ASKING disabled", err(c.cmd("ASKING"), "ERR This instance has cluster support disabled"))
check("standalone READONLY disabled", err(c.cmd("READONLY"), "ERR This instance has cluster support disabled"))
check("standalone READWRITE disabled", err(c.cmd("READWRITE"), "ERR This instance has cluster support disabled"))
check("config cluster-enabled no", c.cmd("CONFIG", "GET", "cluster-enabled") == [b"cluster-enabled", b"no"])
check("config cluster-node-timeout default", c.cmd("CONFIG", "GET", "cluster-node-timeout")[1] == b"15000")
shutdown(c)

# ---------- 3 primaries ----------
ports = [17601, 17602, 17603]
nodes = []
for i, p in enumerate(ports):
    proc, d = start_bredis(f"n{i+1}", p)
    nodes.append((proc, d))
time.sleep(1)
cs = [Client(p) for p in ports]
ids = [c.cmd("CLUSTER", "MYID").decode() for c in cs]
check("myid 40 hex", all(len(i) == 40 for i in ids), ids)
check("keyslot foo", cs[0].cmd("CLUSTER", "KEYSLOT", "foo") == 12182)
check("keyslot hash tag", cs[0].cmd("CLUSTER", "KEYSLOT", "{user1000}.followers") == 3443)
check("myshardid unknown in 7.0", err(cs[0].cmd("CLUSTER", "MYSHARDID"), "ERR unknown subcommand"))
check("help lists subcommands", any(b"ADDSLOTS" in x for x in cs[0].cmd("CLUSTER", "HELP") if isinstance(x, bytes)) or
      any("ADDSLOTS" in str(x) for x in cs[0].cmd("CLUSTER", "HELP")))
check("select 1 refused", err(cs[0].cmd("SELECT", "1"), "ERR SELECT is not allowed in cluster mode"))
check("select 0 ok", cs[0].cmd("SELECT", "0") == "OK")
check("swapdb refused", err(cs[0].cmd("SWAPDB", "0", "1"), "ERR SWAPDB is not allowed in cluster mode"))
check("clusterdown unbound", err(cs[0].cmd("GET", "foo"), "CLUSTERDOWN Hash slot not served"))
for i, c in enumerate(cs):
    check(f"set-config-epoch {i+1}", c.cmd("CLUSTER", "SET-CONFIG-EPOCH", str(i + 1)) == "OK")
check("addslotsrange n1", cs[0].cmd("CLUSTER", "ADDSLOTSRANGE", "0", "5460") == "OK")
check("addslotsrange n2", cs[1].cmd("CLUSTER", "ADDSLOTSRANGE", "5461", "10922") == "OK")
check("addslotsrange n3", cs[2].cmd("CLUSTER", "ADDSLOTSRANGE", "10923", "16383") == "OK")
check("addslots busy", err(cs[0].cmd("CLUSTER", "ADDSLOTS", "0"), "ERR Slot 0 is already busy"))
check("addslots invalid", err(cs[0].cmd("CLUSTER", "ADDSLOTS", "99999"), "ERR Invalid or out of range slot"))
check("meet n2", cs[0].cmd("CLUSTER", "MEET", "127.0.0.1", "17602") == "OK")
check("meet n3", cs[0].cmd("CLUSTER", "MEET", "127.0.0.1", "17603") == "OK")
check("meet invalid ip", err(cs[0].cmd("CLUSTER", "MEET", "999.1.1.1", "1234"), "ERR Invalid node address"))
check("meet invalid port", err(cs[0].cmd("CLUSTER", "MEET", "127.0.0.1", "nope"), "ERR Invalid TCP base port"))
ok = wait_for("cluster ok", lambda: all(info_dict(c).get("cluster_state") == "ok" for c in cs))
check("cluster_state ok on all", ok)
info = info_dict(cs[0])
check("info assigned", info.get("cluster_slots_assigned") == "16384", info)
check("info known nodes", info.get("cluster_known_nodes") == "3", info)
check("info size", info.get("cluster_size") == "3", info)
check("info epochs", info.get("cluster_current_epoch") == "3" and info.get("cluster_my_epoch") == "1", info)
check("info stats", int(info.get("cluster_stats_messages_sent", "0")) > 0, info)
nodes_text = cs[0].cmd("CLUSTER", "NODES").decode()
check("nodes 3 lines", len([l for l in nodes_text.splitlines() if l]) == 3, nodes_text)
check("nodes myself line", "myself,master" in nodes_text and "0-5460" in nodes_text, nodes_text)
slots = cs[0].cmd("CLUSTER", "SLOTS")
check("slots 3 ranges", len(slots) == 3 and slots[0][0] == 0 and slots[0][2][1] == 17601, slots)
shards = cs[0].cmd("CLUSTER", "SHARDS")
check("shards shape", len(shards) == 3 and b"slots" in shards[0] and b"nodes" in shards[0], shards)
links = cs[0].cmd("CLUSTER", "LINKS")
check("links present", len(links) >= 2, links)
check("hello mode cluster", b"cluster" in cs[0].cmd("HELLO", "3"))
check("info redis_mode cluster", b"redis_mode:cluster" in cs[0].cmd("INFO", "server"))

# routing
check("moved reply", err(cs[0].cmd("GET", "foo"), "MOVED 12182 127.0.0.1:17603"))
r = cli("-c", "-p", "17601", "SET", "foo", "bar")
check("redis-cli -c set", r.stdout.strip() == "OK", r.stdout + r.stderr)
r = cli("-c", "-p", "17602", "GET", "foo")
check("redis-cli -c get", r.stdout.strip() == "bar", r.stdout + r.stderr)
check("countkeysinslot", cs[2].cmd("CLUSTER", "COUNTKEYSINSLOT", "12182") == 1)
check("getkeysinslot", cs[2].cmd("CLUSTER", "GETKEYSINSLOT", "12182", "10") == [b"foo"])
check("countkeysinslot invalid", err(cs[2].cmd("CLUSTER", "COUNTKEYSINSLOT", "99999"), "ERR Invalid slot"))
# hash tags: same slot multi-key on its owner
slot = cs[0].cmd("CLUSTER", "KEYSLOT", "{u1}.a")
owner = cs[0] if slot <= 5460 else cs[1] if slot <= 10922 else cs[2]
check("hash-tag mset", owner.cmd("MSET", "{u1}.a", "1", "{u1}.b", "2") == "OK")
check("hash-tag mget", owner.cmd("MGET", "{u1}.a", "{u1}.b") == [b"1", b"2"])
check("crossslot mget", err(cs[0].cmd("MGET", "a", "b"), "CROSSSLOT"))
check("crossslot eval", err(owner.cmd("EVAL", "return 1", "2", "a", "b"), "CROSSSLOT"))
check("eval same slot", owner.cmd("EVAL", "return redis.call('get',KEYS[1])", "1", "{u1}.a") == b"1")
check("script non-local key", err(owner.cmd("EVAL", "return redis.call('get','foo')", "1", "{u1}.a"),
      "ERR") if slot != 12182 else True)
# MULTI cross-slot / moved
mc = Client(17601)
mc.cmd("MULTI"); mc.cmd("SET", "{u1}.a", "x"); mc.cmd("SET", "foo", "y")
check("multi crossslot exec", err(mc.cmd("EXEC"), "CROSSSLOT"))
mc.cmd("MULTI"); mc.cmd("SET", "foo", "y")
check("multi moved exec", err(mc.cmd("EXEC"), "MOVED 12182"))
mc.close()
# pub/sub: shard channel on owner, regular publish across bus
sub = Client(17603)
sub.cmd("SSUBSCRIBE", "foo")
check("spublish wrong node moved", err(cs[0].cmd("SPUBLISH", "foo", "hi"), "MOVED 12182"))
check("spublish owner count", cs[2].cmd("SPUBLISH", "foo", "hi") == 1)
msg = sub.read()
check("ssubscribe message", msg[0] == b"smessage" and msg[2] == b"hi", msg)
sub.close()
sub = Client(17602)
sub.cmd("SUBSCRIBE", "news")
cs[0].cmd("PUBLISH", "news", "hello")
msg = sub.read()
check("publish across bus", msg[0] == b"message" and msg[2] == b"hello", msg)
sub.close()

# ---------- manual reshard of slot 12182 (n3 -> n1) ----------
check("setslot importing", cs[0].cmd("CLUSTER", "SETSLOT", "12182", "IMPORTING", ids[2]) == "OK")
check("setslot migrating", cs[2].cmd("CLUSTER", "SETSLOT", "12182", "MIGRATING", ids[0]) == "OK")
check("migrating existing key served", cs[2].cmd("GET", "foo") == b"bar")
# a missing key in the same slot: ASK to the importing node
missing = "{foo}missing"  # hash tag "foo" -> slot 12182
assert cs[0].cmd("CLUSTER", "KEYSLOT", missing) == 12182
check("migrating missing key ASK", err(cs[2].cmd("GET", missing), "ASK 12182 127.0.0.1:17601"), missing)
ac = Client(17601)
ac.cmd("ASKING")
check("asking importing served", ac.cmd("GET", missing) is None)
check("asking cleared after command", err(ac.cmd("GET", "foo"), "MOVED 12182"))
ac.close()
check("migrate key", cs[2].cmd("MIGRATE", "127.0.0.1", "17601", "foo", "0", "5000") == "OK")
for c in cs:
    check("setslot node n1", c.cmd("CLUSTER", "SETSLOT", "12182", "NODE", ids[0]) == "OK")
check("resharded key on n1", cs[0].cmd("GET", "foo") == b"bar")
check("resharded moved from n3", err(cs[2].cmd("GET", "foo"), "MOVED 12182 127.0.0.1:17601"))
check("setslot stable", cs[0].cmd("CLUSTER", "SETSLOT", "12182", "STABLE") == "OK")
ok = wait_for("state ok after reshard", lambda: all(info_dict(c).get("cluster_state") == "ok" for c in cs))
check("state ok after reshard", ok)

# ---------- nodes.conf restart persistence (n2) ----------
r = cli("-c", "-p", "17601", "SET", "{n2key}", "persisted")
# find a key owned by n2 deterministically
n2key = None
for i in range(10000):
    k = f"n2probe{i}"
    s = cs[0].cmd("CLUSTER", "KEYSLOT", k)
    if 5461 <= s <= 10922:
        n2key = k; break
cs[1].cmd("SET", n2key, "persisted")
cs[1].cmd("BGSAVE")
time.sleep(0.5)
old_id = ids[1]
shutdown(cs[1])
nodes[1][0].wait(timeout=10)
proc, d = start_bredis("n2", 17602)
nodes[1] = (proc, d)
time.sleep(1)
cs[1] = Client(17602)
check("restart same id", cs[1].cmd("CLUSTER", "MYID").decode() == old_id)
ok = wait_for("state ok after restart", lambda: info_dict(cs[1]).get("cluster_state") == "ok")
check("restart rejoins, state ok", ok)
check("restart data from rdb", cs[1].cmd("GET", n2key) == b"persisted")
check("saveconfig", cs[1].cmd("CLUSTER", "SAVECONFIG") == "OK")
check("nodes.conf exists", os.path.exists(os.path.join(nodes[1][1], "nodes.conf")))
check("forget unknown", err(cs[0].cmd("CLUSTER", "FORGET", "deadbeef"), "ERR Unknown node"))
check("forget myself", err(cs[0].cmd("CLUSTER", "FORGET", ids[0]), "ERR I tried hard"))
check("count-failure-reports", cs[0].cmd("CLUSTER", "COUNT-FAILURE-REPORTS", ids[1]) == 0)
check("bumpepoch reply", str(cs[0].cmd("CLUSTER", "BUMPEPOCH")).startswith(("BUMPED", "STILL")))

# ---------- replica of n2 + READONLY ----------
proc4, d4 = start_bredis("n4", 17604)
time.sleep(1)
c4 = Client(17604)
id4 = c4.cmd("CLUSTER", "MYID").decode()
check("meet replica", cs[0].cmd("CLUSTER", "MEET", "127.0.0.1", "17604") == "OK")
ok = wait_for("replica known", lambda: info_dict(c4).get("cluster_known_nodes") == "4")
check("replica knows cluster", ok)
check("replicate n2", c4.cmd("CLUSTER", "REPLICATE", ids[1]) == "OK")
ok = wait_for("replica sync", lambda: (c4.cmd("READONLY"), c4.cmd("GET", n2key) == b"persisted")[1])
check("replica synced + readonly read", ok)
c4.cmd("READWRITE")
check("replica read without readonly moved", err(c4.cmd("GET", n2key), "MOVED"))
check("replica write moved", err(c4.cmd("SET", n2key, "x"), "MOVED"))
reps = cs[1].cmd("CLUSTER", "REPLICAS", ids[1])
check("cluster replicas lists n4", len(reps) == 1 and id4.encode() in reps[0], reps)
check("replicaof refused in cluster", err(c4.cmd("REPLICAOF", "NO", "ONE"), "ERR REPLICAOF not allowed in cluster mode"))

# ---------- manual failover n2 -> n4, then back ----------
check("cluster failover", c4.cmd("CLUSTER", "FAILOVER") == "OK")
ok = wait_for("n4 promoted", lambda: b"myself,master" in c4.cmd("CLUSTER", "NODES"))
check("manual failover promotes replica", ok)
ok = wait_for("n2 demoted", lambda: b"myself,slave" in cs[1].cmd("CLUSTER", "NODES"))
check("old primary demotes to replica", ok)
check("write on new primary", c4.cmd("SET", n2key, "after-fo") == "OK")
ok = wait_for("demoted replica syncs", lambda: (cs[1].cmd("READONLY"), cs[1].cmd("GET", n2key) == b"after-fo")[1])
check("demoted replica receives writes", ok)
check("failover back", cs[1].cmd("CLUSTER", "FAILOVER") == "OK")
ok = wait_for("n2 primary again", lambda: b"myself,master" in cs[1].cmd("CLUSTER", "NODES"))
check("failover back", ok)
ok = wait_for("state ok after failovers", lambda: all(info_dict(c).get("cluster_state") == "ok" for c in cs + [c4]))
check("state ok after failovers", ok)

# ---------- kill primary n2 -> automatic promotion of n4 ----------
nodes[1][0].kill()
nodes[1][0].wait(timeout=10)
ok = wait_for("n4 auto-promoted", lambda: b"myself,master" in c4.cmd("CLUSTER", "NODES"), timeout=40)
check("kill primary: replica promoted", ok)
ok = wait_for("state ok after kill", lambda: info_dict(c4).get("cluster_state") == "ok"
              and info_dict(cs[0]).get("cluster_state") == "ok", timeout=40)
check("state ok after kill", ok)
check("slots served after promotion", c4.cmd("GET", n2key) == b"after-fo")
check("write after promotion", c4.cmd("SET", n2key, "post-kill") == "OK")

# old primary rejoins as replica
proc, d = start_bredis("n2", 17602)
nodes[1] = (proc, d)
time.sleep(1)
cs[1] = Client(17602)
ok = wait_for("old primary rejoins as replica",
              lambda: b"myself,slave" in cs[1].cmd("CLUSTER", "NODES"), timeout=40)
check("old primary rejoins as replica", ok)
ok = wait_for("rejoined replica syncs",
              lambda: (cs[1].cmd("READONLY"), cs[1].cmd("GET", n2key) == b"post-kill")[1], timeout=40)
check("rejoined replica syncs", ok)

for c in cs + [c4]:
    shutdown(c)

# ---------- CLUSTERDOWN / coverage / RESET (single node) ----------
proc, d = start_bredis("single", 17605)
time.sleep(1)
c = Client(17605)
c.cmd("CLUSTER", "ADDSLOTSRANGE", "0", "100")
time.sleep(2.5)  # writable delay
own = None
for i in range(10000):
    k = f"own{i}"
    if c.cmd("CLUSTER", "KEYSLOT", k) <= 100:
        own = k; break
check("partial coverage state fail", info_dict(c).get("cluster_state") == "fail")
check("clusterdown when down", err(c.cmd("SET", own, "v"), "CLUSTERDOWN The cluster is down"))
c.cmd("CONFIG", "SET", "cluster-allow-reads-when-down", "yes")
check("allow-reads-when-down read", c.cmd("GET", own) is None)
check("allow-reads-when-down write refused",
      err(c.cmd("SET", own, "v"), "CLUSTERDOWN The cluster is down and only accepts read commands"))
c.cmd("CONFIG", "SET", "cluster-require-full-coverage", "no")
time.sleep(0.3)
check("require-full-coverage no: state ok", info_dict(c).get("cluster_state") == "ok")
check("require-full-coverage no: write own slot", c.cmd("SET", own, "v") == "OK")
check("unassigned slot still clusterdown", err(c.cmd("GET", "foo"), "CLUSTERDOWN Hash slot not served"))
check("flushslots with keys refused", err(c.cmd("CLUSTER", "FLUSHSLOTS"), "ERR DB must be empty"))
check("reset master with keys refused",
      err(c.cmd("CLUSTER", "RESET", "HARD"), "ERR CLUSTER RESET can't be called"))
c.cmd("FLUSHALL")
check("flushslots ok when empty", c.cmd("CLUSTER", "FLUSHSLOTS") == "OK")
old = c.cmd("CLUSTER", "MYID").decode()
check("reset soft ok", c.cmd("CLUSTER", "RESET", "SOFT") == "OK")
check("reset soft keeps id", c.cmd("CLUSTER", "MYID").decode() == old)
check("reset hard ok", c.cmd("CLUSTER", "RESET", "HARD") == "OK")
check("reset hard new id", c.cmd("CLUSTER", "MYID").decode() != old)
check("reset hard epoch 0", info_dict(c).get("cluster_my_epoch") == "0")
check("reset bogus syntax", err(c.cmd("CLUSTER", "RESET", "BOGUS"), "ERR syntax error"))
shutdown(c)

# ---------- mixed interop: 2 bredis + 1 Redis ----------
mports = [17701, 17702, 17703]
start_bredis("m1", mports[0]); start_bredis("m2", mports[1]); start_redis("m3", mports[2])
time.sleep(1.5)
r = cli("--cluster", "create", *[f"127.0.0.1:{p}" for p in mports], "--cluster-yes")
check("redis-cli --cluster create mixed", "[OK] All 16384 slots covered." in r.stdout, r.stdout + r.stderr)
time.sleep(2)
r = cli("--cluster", "check", "127.0.0.1:17703")
check("redis-cli --cluster check mixed", "[OK] All nodes agree" in r.stdout, r.stdout + r.stderr)
r = cli("-c", "-p", "17701", "SET", "foo", "mixed")
check("mixed set via bredis", r.stdout.strip() == "OK", r.stdout)
r = cli("-c", "-p", "17702", "GET", "foo")
check("mixed get", r.stdout.strip() == "mixed", r.stdout)
# bredis replica of the Redis primary, manual failover (votes include Redis)
start_bredis("m4", 17704)
time.sleep(1)
mc1, mc3, mc4 = Client(17701), Client(17703), Client(17704)
redis_id = mc3.cmd("CLUSTER", "MYID").decode()
mc1.cmd("CLUSTER", "MEET", "127.0.0.1", "17704")
ok = wait_for("m4 knows cluster", lambda: info_dict(mc4).get("cluster_known_nodes") == "4")
check("mixed replica knows cluster", ok)
check("mixed replicate redis primary", mc4.cmd("CLUSTER", "REPLICATE", redis_id) == "OK")
ok = wait_for("mixed replica sync", lambda: (mc4.cmd("READONLY"), mc4.cmd("GET", "foo") == b"mixed")[1])
check("bredis replica syncs from Redis primary", ok)
check("mixed manual failover", mc4.cmd("CLUSTER", "FAILOVER") == "OK")
ok = wait_for("m4 promoted over redis", lambda: b"myself,master" in mc4.cmd("CLUSTER", "NODES"), timeout=40)
check("bredis replica promoted over Redis primary", ok)
ok = wait_for("redis demoted", lambda: b"myself,slave" in mc3.cmd("CLUSTER", "NODES"), timeout=40)
check("real Redis old primary demotes", ok)
check("mixed write after failover", mc4.cmd("SET", "foo", "after") == "OK")
ok = wait_for("redis replica syncs", lambda: (mc3.cmd("READONLY"), mc3.cmd("GET", "foo") == b"after")[1], timeout=40)
check("real Redis replica syncs from bredis", ok)
for p in mports + [17704]:
    cli("-p", str(p), "shutdown", "nosave")

# ---------- TLS cluster ----------
tlsdir = dirfor("tls")
subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", f"{tlsdir}/key.pem",
                "-out", f"{tlsdir}/cert.pem", "-days", "2", "-nodes",
                "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"],
               capture_output=True, check=True)
tports = [17801, 17802, 17803]
for i, p in enumerate(tports):
    d = dirfor(f"t{i+1}")
    start([BREDIS, "--port", "0", "--tls-port", str(p), "--cluster-enabled", "yes",
           "--cluster-node-timeout", "3000", "--save", "",
           "--tls-cluster", "yes", "--tls-replication", "yes",
           "--tls-cert-file", f"{tlsdir}/cert.pem", "--tls-key-file", f"{tlsdir}/key.pem",
           "--tls-ca-cert-file", f"{tlsdir}/cert.pem", "--tls-auth-clients", "no"], d)
time.sleep(1.5)
ctx = ssl.create_default_context(cafile=f"{tlsdir}/cert.pem")
tcs = [Client(p, ctx) for p in tports]
tcs[0].cmd("CLUSTER", "ADDSLOTSRANGE", "0", "5460")
tcs[1].cmd("CLUSTER", "ADDSLOTSRANGE", "5461", "10922")
tcs[2].cmd("CLUSTER", "ADDSLOTSRANGE", "10923", "16383")
tcs[0].cmd("CLUSTER", "MEET", "127.0.0.1", str(tports[1]))
tcs[0].cmd("CLUSTER", "MEET", "127.0.0.1", str(tports[2]))
ok = wait_for("tls cluster ok", lambda: all(info_dict(c).get("cluster_state") == "ok" for c in tcs), timeout=40)
check("tls cluster_state ok (TLS bus)", ok)
r = cli("-c", "--tls", "--cacert", f"{tlsdir}/cert.pem", "-p", str(tports[0]), "SET", "foo", "tlsbar")
check("tls redis-cli -c set", r.stdout.strip() == "OK", r.stdout + r.stderr)
r = cli("-c", "--tls", "--cacert", f"{tlsdir}/cert.pem", "-p", str(tports[1]), "GET", "foo")
check("tls redis-cli -c get", r.stdout.strip() == "tlsbar", r.stdout + r.stderr)
for c in tcs:
    shutdown(c)

for p in procs:
    if p.poll() is None:
        p.kill()
print(f"\n{checks - len(fails)}/{checks} checks passed; tmp={tmp}")
if fails:
    print("FAILURES:", fails)
    sys.exit(1)
