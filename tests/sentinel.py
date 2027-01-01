#!/usr/bin/env python3
"""Sentinel tests: monitoring shapes, manual + automatic failover,
3-Sentinel quorum election, auth, scripts, config file, TLS to nodes,
and interop with real Redis in both directions (bredis Sentinel with
Redis nodes, and Redis Sentinel with bredis nodes).

Usage: python3 tests/sentinel.py [path-to-bredis] [path-to-redis-server]
Starts servers on scratch ports/dirs, kills them after. Non-zero on failure.
"""
import os, socket, ssl, subprocess, sys, tempfile, time

BREDIS = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else "./bredis")
REDIS = os.path.abspath(sys.argv[2] if len(sys.argv) > 2 else "redis-server")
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

def flat(reply):
    """Flat key/value array -> dict with str keys/values."""
    out = {}
    for i in range(0, len(reply) - 1, 2):
        k = reply[i].decode() if isinstance(reply[i], bytes) else reply[i]
        v = reply[i + 1]
        out[k] = v.decode() if isinstance(v, bytes) else v
    return out

tmp = tempfile.mkdtemp(prefix="sentinel-")
def dirfor(name):
    d = os.path.join(tmp, name); os.makedirs(d, exist_ok=True); return d

def start(argv, cwd=None):
    p = subprocess.Popen(argv, cwd=cwd or tmp, stdout=subprocess.DEVNULL,
                         stderr=subprocess.PIPE)
    procs.append(p)
    return p

def wait_port(port, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = Client(port); c.close(); return True
        except OSError:
            time.sleep(0.05)
    return False

def eventually(fn, timeout=15):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        try:
            last = fn()
            if last:
                return last
        except Exception as e:
            last = e
        time.sleep(0.1)
    return last

def cmd(port, *args):
    c = Client(port)
    try: return c.cmd(*args)
    finally: c.close()

def master_addr(sport, name="mymaster"):
    r = cmd(sport, "SENTINEL", "get-master-addr-by-name", name)
    if not r: return None
    return (r[0].decode(), int(r[1]))

def info(port, section="replication", auth=None):
    c = Client(port)
    try:
        if auth: c.cmd("AUTH", auth)
        raw = c.cmd("INFO", section)
        out = {}
        for line in raw.decode(errors="replace").splitlines():
            if ":" in line and not line.startswith("#"):
                k, v = line.split(":", 1)
                out[k] = v.strip()
        return out
    finally:
        c.close()

def sentinel_args(port, primary_port, quorum=1, extra=()):
    return [BREDIS, "--sentinel", "--port", str(port),
            "--sentinel-monitor", f"mymaster 127.0.0.1 {primary_port} {quorum}",
            "--sentinel-down-after-milliseconds", "2000",
            "--sentinel-failover-timeout", "10000"] + list(extra)

try:
    # ---------- A: shapes, set/reset, manual failover, kill failover ----------
    script_log = os.path.join(tmp, "notify.log")
    reconfig_log = os.path.join(tmp, "reconfig.log")
    notify = os.path.join(tmp, "notify.sh")
    reconfig = os.path.join(tmp, "reconfig.sh")
    for path, log in ((notify, script_log), (reconfig, reconfig_log)):
        with open(path, "w") as f:
            f.write(f"#!/bin/sh\necho \"$@\" >> {log}\n")
        os.chmod(path, 0o755)
    p = start([BREDIS, "--port", "17301", "--dir", dirfor("a-p"), "--save", ""])
    r = start([BREDIS, "--port", "17302", "--dir", dirfor("a-r"), "--save", "",
               "--replicaof", "127.0.0.1", "17301", "--replica-priority", "50"])
    check("A nodes up", wait_port(17301) and wait_port(17302))
    cmd(17301, "SET", "k", "v1")
    check("A replica synced", eventually(lambda: cmd(17302, "GET", "k") == b"v1"))
    start(sentinel_args(17303, 17301, extra=[
        "--sentinel-notification-script", notify,
        "--sentinel-client-reconfig-script", reconfig]))
    check("A sentinel up", wait_port(17303))
    check("A replica discovered", eventually(
        lambda: len(cmd(17303, "SENTINEL", "replicas", "mymaster")) == 1))
    m = flat(cmd(17303, "SENTINEL", "master", "mymaster"))
    check("A master shape", m.get("name") == "mymaster" and m.get("ip") == "127.0.0.1"
          and m.get("port") == "17301" and m.get("flags") == "master"
          and m.get("num-slaves") == "1" and m.get("num-other-sentinels") == "0"
          and m.get("quorum") == "1" and m.get("down-after-milliseconds") == "2000"
          and m.get("failover-timeout") == "10000" and m.get("parallel-syncs") == "1"
          and len(m.get("runid", "")) == 40 and m.get("role-reported") == "master", str(m))
    eventually(lambda: flat(cmd(17303, "SENTINEL", "replicas", "mymaster")[0]).get("slave-priority") == "50")
    rep = flat(cmd(17303, "SENTINEL", "replicas", "mymaster")[0])
    check("A replica shape", rep.get("name") == "127.0.0.1:17302"
          and rep.get("flags") == "slave" and rep.get("slave-priority") == "50"
          and rep.get("master-host") == "127.0.0.1" and rep.get("master-port") == "17301"
          and rep.get("master-link-status") == "ok"
          and int(rep.get("slave-repl-offset", "0")) > 0, str(rep))
    check("A slaves alias", len(cmd(17303, "SENTINEL", "slaves", "mymaster")) == 1)
    check("A masters list", len(cmd(17303, "SENTINEL", "masters")) == 1)
    check("A sentinels empty", cmd(17303, "SENTINEL", "sentinels", "mymaster") == [])
    check("A get-master-addr", master_addr(17303) == ("127.0.0.1", 17301))
    check("A get-master-addr unknown", cmd(17303, "SENTINEL", "get-master-addr-by-name", "nope") is None)
    ck = cmd(17303, "SENTINEL", "ckquorum", "mymaster")
    check("A ckquorum", isinstance(ck, str) and ck.startswith("OK 1 usable"), str(ck))
    check("A ckquorum unknown", isinstance(cmd(17303, "SENTINEL", "ckquorum", "nope"), Exception))
    role = cmd(17303, "ROLE")
    check("A ROLE sentinel", role[0] == b"sentinel" and role[1] == [b"mymaster"], str(role))
    sinfo = cmd(17303, "INFO", "sentinel").decode()
    check("A INFO sentinel", "sentinel_masters:1" in sinfo
          and "master0:name=mymaster,status=ok,address=127.0.0.1:17301,slaves=1,sentinels=1" in sinfo)
    full = cmd(17303, "INFO").decode()
    check("A INFO mode sentinel", "redis_mode:sentinel" in full and "# Sentinel" in full
          and "# Keyspace" not in full)
    check("A data command rejected", "unknown command 'SET'" in str(cmd(17303, "SET", "k", "v")))
    check("A SELECT rejected", isinstance(cmd(17303, "SELECT", "1"), Exception))
    check("A COMMAND COUNT 15", cmd(17303, "COMMAND", "COUNT") == 15)
    check("A SENTINEL unknown subcommand",
          "unknown subcommand 'bogus'" in str(cmd(17303, "SENTINEL", "bogus")))
    check("A SENTINEL master unknown",
          "No such master" in str(cmd(17303, "SENTINEL", "master", "nope")))
    down = cmd(17303, "SENTINEL", "is-master-down-by-addr", "127.0.0.1", "17301", "0", "*")
    check("A is-master-down healthy", down[0] == 0 and down[1] == b"*", str(down))
    check("A pending-scripts empty", eventually(lambda: cmd(17303, "SENTINEL", "pending-scripts") == []))
    check("A flushconfig", cmd(17303, "SENTINEL", "flushconfig") == "OK")
    check("A SENTINEL info", b"sentinel_masters:1" in cmd(17303, "SENTINEL", "info"))
    check("A SENTINEL myid", len(cmd(17303, "SENTINEL", "myid")) == 40)
    # SENTINEL SET family
    check("A set down-after", cmd(17303, "SENTINEL", "set", "mymaster",
          "down-after-milliseconds", "2500") == "OK")
    check("A set applied", flat(cmd(17303, "SENTINEL", "master", "mymaster"))["down-after-milliseconds"] == "2500")
    check("A set back", cmd(17303, "SENTINEL", "set", "mymaster",
          "down-after-milliseconds", "2000", "failover-timeout", "10000",
          "parallel-syncs", "1", "quorum", "1") == "OK")
    check("A set bogus option", "Unknown option" in str(
        cmd(17303, "SENTINEL", "set", "mymaster", "bogus", "1")))
    check("A set script denied by default", "denied" in str(
        cmd(17303, "SENTINEL", "set", "mymaster", "notification-script", notify)))
    check("A set deny-scripts-reconfig no", cmd(17303, "SENTINEL", "set", "mymaster",
          "deny-scripts-reconfig", "no") == "OK")
    check("A set script after allow", cmd(17303, "SENTINEL", "set", "mymaster",
          "notification-script", notify) == "OK")
    check("A set deny back to yes", cmd(17303, "SENTINEL", "set", "mymaster",
          "deny-scripts-reconfig", "yes") == "OK")
    # reset rediscovers
    check("A reset", cmd(17303, "SENTINEL", "reset", "mymaster") == 1)
    check("A reset rediscovers replica", eventually(
        lambda: len(cmd(17303, "SENTINEL", "replicas", "mymaster")) == 1))
    check("A reset pattern none", cmd(17303, "SENTINEL", "reset", "nomatch*") == 0)
    # manual failover on healthy primary, watching switch event
    sub = Client(17303)
    sub.cmd("SUBSCRIBE", "+switch-master")
    check("A manual failover accepted", cmd(17303, "SENTINEL", "failover", "mymaster") == "OK")
    check("A manual failover addr", eventually(lambda: master_addr(17303) == ("127.0.0.1", 17302)))
    sub.sock.settimeout(10)
    ev = sub.read()
    check("A +switch-master event", ev[1] == b"+switch-master"
          and ev[2] == b"mymaster 127.0.0.1 17301 127.0.0.1 17302", str(ev))
    sub.close()
    check("A writes on new primary", cmd(17302, "SET", "k2", "v2") == "OK"
          and cmd(17302, "GET", "k") == b"v1")
    check("A old primary rejoins as replica", eventually(
        lambda: info(17301).get("role") == "slave"
        and info(17301).get("master_port") == "17302"))
    check("A old primary gets new writes", eventually(lambda: cmd(17301, "GET", "k2") == b"v2"))
    check("A notification script ran", eventually(
        lambda: os.path.exists(script_log) and "+switch-master" in open(script_log).read()))
    check("A reconfig script ran", eventually(
        lambda: os.path.exists(reconfig_log) and "mymaster leader start" in open(reconfig_log).read()))
    # kill new primary -> automatic failover back
    r.kill()
    check("A kill failover addr", eventually(lambda: master_addr(17303) == ("127.0.0.1", 17301), 20))
    check("A writes after kill failover", eventually(lambda: cmd(17301, "SET", "k3", "v3") == "OK"))
    m = flat(cmd(17303, "SENTINEL", "master", "mymaster"))
    check("A config-epoch advanced", int(m.get("config-epoch", "0")) >= 2, str(m.get("config-epoch")))

    # ---------- B: 3 sentinels, quorum 2, single promotion ----------
    start([BREDIS, "--port", "17311", "--dir", dirfor("b-p"), "--save", ""])
    start([BREDIS, "--port", "17312", "--dir", dirfor("b-r"), "--save", "",
           "--replicaof", "127.0.0.1", "17311"])
    check("B nodes up", wait_port(17311) and wait_port(17312))
    cmd(17311, "SET", "k", "vb")
    eventually(lambda: cmd(17312, "GET", "k") == b"vb")
    bp = procs[-2]
    for sport in (17313, 17314, 17315):
        start(sentinel_args(sport, 17311, quorum=2))
    check("B sentinels up", all(wait_port(s) for s in (17313, 17314, 17315)))
    check("B peers discovered", eventually(lambda: all(
        len(cmd(s, "SENTINEL", "sentinels", "mymaster")) == 2 for s in (17313, 17314, 17315)), 20))
    check("B ckquorum 3 usable", all(
        str(cmd(s, "SENTINEL", "ckquorum", "mymaster")).startswith("OK 3 usable")
        for s in (17313, 17314, 17315)))
    peer = flat(cmd(17313, "SENTINEL", "sentinels", "mymaster")[0])
    check("B peer shape", peer.get("flags", "").startswith("sentinel")
          and "voted-leader" in peer and "last-hello-message" in peer, str(peer))
    subs = []
    for sport in (17313, 17314, 17315):
        c = Client(sport); c.cmd("SUBSCRIBE", "+promoted-slave"); subs.append(c)
    bp.kill()
    check("B failover addr all agree", eventually(lambda: all(
        master_addr(s) == ("127.0.0.1", 17312) for s in (17313, 17314, 17315)), 25))
    check("B writes on new primary", eventually(
        lambda: cmd(17312, "SET", "k2", "vb2") == "OK" and cmd(17312, "GET", "k") == b"vb"))
    promoted = 0
    for c in subs:
        c.sock.settimeout(1.5)
        try:
            while True:
                ev = c.read()
                if ev[1] == b"+promoted-slave":
                    promoted += 1
        except (socket.timeout, TimeoutError):
            pass
        c.close()
    check("B single promotion", promoted == 1, f"promoted events={promoted}")

    # ---------- C: auth to nodes + requirepass on sentinel ----------
    start([BREDIS, "--port", "17321", "--dir", dirfor("c-p"), "--save", "",
           "--requirepass", "nodepass", "--masterauth", "nodepass"])
    start([BREDIS, "--port", "17322", "--dir", dirfor("c-r"), "--save", "",
           "--requirepass", "nodepass", "--masterauth", "nodepass",
           "--replicaof", "127.0.0.1", "17321"])
    check("C nodes up", wait_port(17321) and wait_port(17322))
    cp = procs[-2]
    c = Client(17321); c.cmd("AUTH", "nodepass"); c.cmd("SET", "k", "vc"); c.close()
    start(sentinel_args(17323, 17321, extra=[
        "--sentinel-auth-pass", "nodepass", "--requirepass", "sentpass"]))
    check("C sentinel up", wait_port(17323))
    check("C sentinel NOAUTH", "NOAUTH" in str(cmd(17323, "SENTINEL", "masters")))
    c = Client(17323)
    check("C sentinel AUTH", c.cmd("AUTH", "sentpass") == "OK")
    check("C replica discovered with auth", eventually(
        lambda: len(c.cmd("SENTINEL", "replicas", "mymaster")) == 1))
    cp.kill()
    def c_addr():
        cc = Client(17323); cc.cmd("AUTH", "sentpass")
        r = cc.cmd("SENTINEL", "get-master-addr-by-name", "mymaster"); cc.close()
        return (r[0].decode(), int(r[1]))
    check("C failover with auth", eventually(lambda: c_addr() == ("127.0.0.1", 17322), 20))
    c.close()
    c = Client(17322); c.cmd("AUTH", "nodepass")
    check("C writes on new primary", c.cmd("SET", "k2", "vc2") == "OK" and c.cmd("GET", "k") == b"vc")
    c.close()

    # ---------- D: interop, bredis sentinel + Redis nodes ----------
    if os.path.exists(REDIS):
        start([REDIS, "--port", "17331", "--save", "", "--appendonly", "no",
               "--protected-mode", "no", "--dir", dirfor("d-p")])
        start([REDIS, "--port", "17332", "--save", "", "--appendonly", "no",
               "--protected-mode", "no", "--dir", dirfor("d-r"),
               "--replicaof", "127.0.0.1", "17331", "--replica-priority", "50"])
        check("D redis nodes up", wait_port(17331) and wait_port(17332))
        dp = procs[-2]
        cmd(17331, "SET", "k", "vd")
        eventually(lambda: cmd(17332, "GET", "k") == b"vd")
        start(sentinel_args(17333, 17331))
        check("D sentinel up", wait_port(17333))
        check("D redis replica discovered", eventually(
            lambda: len(cmd(17333, "SENTINEL", "replicas", "mymaster")) == 1))
        dp.kill()
        check("D failover promotes redis replica", eventually(
            lambda: master_addr(17333) == ("127.0.0.1", 17332), 20))
        check("D writes on redis primary", cmd(17332, "SET", "k2", "vd2") == "OK"
              and cmd(17332, "GET", "k") == b"vd")

        # ---------- E: interop, Redis sentinel + bredis nodes ----------
        start([BREDIS, "--port", "17341", "--dir", dirfor("e-p"), "--save", ""])
        start([BREDIS, "--port", "17342", "--dir", dirfor("e-r"), "--save", "",
               "--replicaof", "127.0.0.1", "17341"])
        check("E bredis nodes up", wait_port(17341) and wait_port(17342))
        ep = procs[-2]
        cmd(17341, "SET", "k", "ve")
        eventually(lambda: cmd(17342, "GET", "k") == b"ve")
        conf = os.path.join(dirfor("e-s"), "sentinel.conf")
        with open(conf, "w") as f:
            f.write("port 17343\nprotected-mode no\ndaemonize no\n"
                    "sentinel monitor mymaster 127.0.0.1 17341 1\n"
                    "sentinel down-after-milliseconds mymaster 2000\n"
                    "sentinel failover-timeout mymaster 10000\n")
        start([REDIS, conf, "--sentinel"], cwd=dirfor("e-s"))
        check("E redis sentinel up", wait_port(17343))
        check("E bredis replica discovered by redis sentinel", eventually(
            lambda: len(cmd(17343, "SENTINEL", "replicas", "mymaster")) == 1))
        ep.kill()
        check("E redis sentinel promotes bredis replica", eventually(
            lambda: master_addr(17343) == ("127.0.0.1", 17342), 25))
        check("E writes on bredis primary", cmd(17342, "SET", "k2", "ve2") == "OK"
              and cmd(17342, "GET", "k") == b"ve")
    else:
        print("skip interop - no redis binary at", REDIS)

    # ---------- F: sentinel.conf ----------
    start([BREDIS, "--port", "17351", "--dir", dirfor("f-p"), "--save", ""])
    start([BREDIS, "--port", "17352", "--dir", dirfor("f-r"), "--save", "",
           "--replicaof", "127.0.0.1", "17351"])
    check("F nodes up", wait_port(17351) and wait_port(17352))
    cmd(17351, "SET", "k", "vf")
    eventually(lambda: cmd(17352, "GET", "k") == b"vf")
    conf = os.path.join(dirfor("f-s"), "sentinel.conf")
    with open(conf, "w") as f:
        f.write("port 17353\nprotected-mode no\n"
                "sentinel monitor mymaster 127.0.0.1 17351 1\n"
                "sentinel down-after-milliseconds mymaster 2000\n"
                "sentinel failover-timeout mymaster 10000\n"
                "sentinel parallel-syncs mymaster 1\n"
                "sentinel deny-scripts-reconfig yes\n")
    start([BREDIS, conf, "--sentinel"], cwd=dirfor("f-s"))
    check("F sentinel.conf up", wait_port(17353))
    check("F addr from conf", eventually(lambda: master_addr(17353) == ("127.0.0.1", 17351)))
    check("F manual failover from conf", eventually(
        lambda: cmd(17353, "SENTINEL", "failover", "mymaster") == "OK"
        or master_addr(17353) == ("127.0.0.1", 17352))
        and eventually(lambda: master_addr(17353) == ("127.0.0.1", 17352)))
    # remove + monitor round trip
    check("F remove", cmd(17353, "SENTINEL", "remove", "mymaster") == "OK")
    check("F masters empty after remove", cmd(17353, "SENTINEL", "masters") == [])
    check("F monitor again", cmd(17353, "SENTINEL", "monitor", "m2", "127.0.0.1", "17352", "1") == "OK")
    check("F monitor duplicate", isinstance(
        cmd(17353, "SENTINEL", "monitor", "m2", "127.0.0.1", "17352", "1"), Exception))

    # ---------- G: TLS to nodes ----------
    certdir = dirfor("certs")
    def openssl(*a):
        subprocess.run(a, cwd=certdir, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    openssl("openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", "ca.key",
            "-out", "ca.crt", "-days", "2", "-nodes", "-subj", "/CN=sentinel-test-ca")
    with open(os.path.join(certdir, "san.cnf"), "w") as f:
        f.write("subjectAltName=IP:127.0.0.1,DNS:localhost\n")
    for name in ("server", "client"):
        openssl("openssl", "req", "-newkey", "rsa:2048", "-keyout", f"{name}.key",
                "-out", f"{name}.csr", "-nodes", "-subj", f"/CN={name}")
        openssl("openssl", "x509", "-req", "-in", f"{name}.csr", "-CA", "ca.crt",
                "-CAkey", "ca.key", "-CAcreateserial", "-out", f"{name}.crt",
                "-days", "2", "-extfile", "san.cnf")
    tls_node = ["--tls-cert-file", f"{certdir}/server.crt",
                "--tls-key-file", f"{certdir}/server.key",
                "--tls-ca-cert-file", f"{certdir}/ca.crt",
                "--tls-client-cert-file", f"{certdir}/client.crt",
                "--tls-client-key-file", f"{certdir}/client.key",
                "--tls-replication", "yes"]
    start([BREDIS, "--port", "0", "--tls-port", "17361", "--dir", dirfor("g-p"),
           "--save", ""] + tls_node)
    start([BREDIS, "--port", "0", "--tls-port", "17362", "--dir", dirfor("g-r"),
           "--save", "", "--replicaof", "127.0.0.1", "17361"] + tls_node)
    ctx = ssl.create_default_context(cafile=f"{certdir}/ca.crt")
    ctx.load_cert_chain(f"{certdir}/client.crt", f"{certdir}/client.key")
    def tls_cmd(port, *args):
        c = Client(port, ctx)
        try: return c.cmd(*args)
        finally: c.close()
    check("G tls primary up", eventually(lambda: tls_cmd(17361, "PING") == "PONG"))
    gp = procs[-2]
    tls_cmd(17361, "SET", "k", "vg")
    check("G tls replica synced", eventually(lambda: tls_cmd(17362, "GET", "k") == b"vg"))
    start([BREDIS, "--sentinel", "--port", "17363",
           "--sentinel-monitor", "mymaster 127.0.0.1 17361 1",
           "--sentinel-down-after-milliseconds", "2000",
           "--sentinel-failover-timeout", "10000",
           "--tls-port", "17364"] + tls_node)
    check("G sentinel up", wait_port(17363))
    check("G tls replica discovered", eventually(
        lambda: len(cmd(17363, "SENTINEL", "replicas", "mymaster")) == 1))
    gp.kill()
    check("G tls failover", eventually(lambda: master_addr(17363) == ("127.0.0.1", 17362), 20))
    check("G writes on tls primary", tls_cmd(17362, "SET", "k2", "vg2") == "OK"
          and tls_cmd(17362, "GET", "k") == b"vg")
finally:
    for p in procs:
        try: p.kill()
        except OSError: pass

print(f"\n{checks - len(fails)}/{checks} checks passed")
if fails:
    print("FAILURES:", ", ".join(fails))
    sys.exit(1)
