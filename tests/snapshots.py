#!/usr/bin/env python3
"""Non-blocking snapshots: fork-based BGSAVE / BGREWRITEAOF / full sync.

Usage: python3 tests/snapshots.py [path-to-bredis] [path-to-redis-server]
Starts servers on scratch ports/dirs, kills them after. Exits non-zero
on failure. Prints the BGSAVE-vs-SAVE latency measurement at the end.
"""
import os, shutil, signal, socket, subprocess, sys, tempfile, time

BREDIS = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else "./bredis")
REDIS = os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 else "redis-server"
fails = []
checks = 0

def check(name, cond, extra=""):
    global checks
    checks += 1
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "", flush=True)
    if not cond:
        fails.append(name)

class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.sock.settimeout(30)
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
    def info(self, section="persistence"):
        out = {}
        for line in self.cmd("INFO", section).decode().splitlines():
            if ":" in line and not line.startswith("#"):
                k, v = line.split(":", 1)
                out[k] = v
        return out
    def close(self):
        try: self.sock.close()
        except OSError: pass

procs = []
port_seq = [16501]
def next_port():
    port_seq[0] += 1
    return port_seq[0]

def start_bredis(cwd, *args):
    port = next_port()
    p = subprocess.Popen([BREDIS, "--port", str(port)] + list(args), cwd=cwd,
                         stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    procs.append(p)
    for _ in range(200):
        try:
            c = Client(port); c.close(); return p, port
        except OSError:
            if p.poll() is not None:
                raise RuntimeError("bredis died: " + p.stderr.read().decode())
            time.sleep(0.05)
    raise RuntimeError("bredis did not start")

def stop(p, port, save=False):
    try:
        c = Client(port)
        c.send("SHUTDOWN", "SAVE" if save else "NOSAVE")
        c.close()
    except OSError:
        pass
    try:
        p.wait(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill(); p.wait()

def wait_info(c, pred, timeout=30):
    """Poll INFO persistence until pred(info) or timeout; return last info."""
    deadline = time.time() + timeout
    info = c.info()
    while not pred(info) and time.time() < deadline:
        time.sleep(0.05)
        info = c.info()
    return info

def load_big(c, n, size, prefix="k"):
    val = b"x" * size
    for base in range(0, n, 250):
        for i in range(base, min(base + 250, n)):
            c.send("SET", f"{prefix}{i}", val)
        for _ in range(base, min(base + 250, n)):
            assert c.read() == "OK"

# Datasets are tens of MB; /tmp may be a small tmpfs, so work in cwd.
tmp = tempfile.mkdtemp(prefix=".snapshots-test-", dir=os.getcwd())
def subdir(name):
    d = os.path.join(tmp, name)
    os.makedirs(d)
    return d

try:
    # ---- 1. basic BGSAVE + INFO + restart from RDB ----
    d = subdir("basic")
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes")
    c = Client(port)
    t0 = int(time.time())
    check("basic SET", c.cmd("SET", "a", "1") == "OK")
    check("BGSAVE reply", c.cmd("BGSAVE") == "Background saving started")
    info = wait_info(c, lambda i: i["rdb_bgsave_in_progress"] == "0" and int(i["rdb_saves"]) >= 1)
    check("BGSAVE completes, saves>=1", int(info["rdb_saves"]) >= 1, str(info))
    check("INFO bgsave status ok", info["rdb_last_bgsave_status"] == "ok")
    check("INFO last_bgsave_time_sec >= 0", int(info["rdb_last_bgsave_time_sec"]) >= 0)
    check("INFO current_bgsave_time_sec -1 idle", info["rdb_current_bgsave_time_sec"] == "-1")
    check("INFO changes_since_last_save 0", info["rdb_changes_since_last_save"] == "0")
    check("INFO cow present", int(info["rdb_last_cow_size"]) >= 0)
    check("LASTSAVE advanced", c.cmd("LASTSAVE") >= t0)
    stats = c.info("stats")
    check("total_forks >= 1", int(stats["total_forks"]) >= 1, str(stats.get("total_forks")))
    check("dump.rdb exists", os.path.exists(os.path.join(d, "dump.rdb")))
    check("BGSAVE syntax error", isinstance(c.cmd("BGSAVE", "foo"), Exception))
    check("CONFIG stop-writes default yes",
          c.cmd("CONFIG", "GET", "stop-writes-on-bgsave-error")[1] == b"yes")
    check("CONFIG rdb-save-incremental-fsync",
          c.cmd("CONFIG", "GET", "rdb-save-incremental-fsync")[1] == b"yes")
    check("CONFIG aof-rewrite-incremental-fsync",
          c.cmd("CONFIG", "GET", "aof-rewrite-incremental-fsync")[1] == b"yes")
    c.close(); stop(p, port)
    p, port = start_bredis(d, "--save", "", "--appendonly", "no")
    c = Client(port)
    check("restart from RDB", c.cmd("GET", "a") == b"1")
    c.close(); stop(p, port)

    # ---- 2. big dataset: non-blocking, errors, scheduled rewrite, latency ----
    d = subdir("big")
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes", "--auto-aof-rewrite-percentage", "0")
    c = Client(port)
    load_big(c, 4000, 16384)  # ~64 MB of values
    check("big DBSIZE", c.cmd("DBSIZE") == 4000)
    # SAVE blocks: a PING on another connection waits for it.
    c2 = Client(port)
    c.send("SAVE")
    t = time.time(); pong = c2.cmd("PING"); save_ping = time.time() - t
    check("SAVE reply", c.read() == "OK")
    check("PING during SAVE answered", pong == "PONG")
    # BGSAVE does not block.
    check("big BGSAVE started", c.cmd("BGSAVE") == "Background saving started")
    info = c.info()
    check("bgsave in progress", info["rdb_bgsave_in_progress"] == "1", str(info))
    check("current_bgsave_time_sec >= 0", int(info["rdb_current_bgsave_time_sec"]) >= 0)
    lat = []
    for _ in range(20):
        t = time.time(); assert c2.cmd("PING") == "PONG"; lat.append(time.time() - t)
    t = time.time(); assert c2.cmd("SET", "during_bgsave", "yes") == "OK"; set_lat = time.time() - t
    e = c.cmd("BGSAVE")
    check("BGSAVE during BGSAVE error", isinstance(e, Exception) and "already in progress" in str(e), repr(e))
    e = c.cmd("SAVE")
    check("SAVE during BGSAVE error", isinstance(e, Exception) and "already in progress" in str(e), repr(e))
    r = c.cmd("BGREWRITEAOF")
    check("BGREWRITEAOF during BGSAVE scheduled",
          r == "Background append only file rewriting scheduled", repr(r))
    info = wait_info(c, lambda i: i["rdb_bgsave_in_progress"] == "0", timeout=60)
    check("big BGSAVE done ok", info["rdb_last_bgsave_status"] == "ok", str(info))
    check("changes since save counts during-write",
          int(info["rdb_changes_since_last_save"]) >= 1, info["rdb_changes_since_last_save"])
    # The snapshot must not contain the write made after the fork.
    d2 = subdir("bigcopy")
    shutil.copy(os.path.join(d, "dump.rdb"), os.path.join(d2, "dump.rdb"))
    p2, port2 = start_bredis(d2, "--save", "", "--appendonly", "no")
    cc = Client(port2)
    check("snapshot has old key", cc.cmd("GET", "k0") == b"x" * 16384)
    check("snapshot lacks during-write", cc.cmd("GET", "during_bgsave") is None)
    cc.close(); stop(p2, port2)
    # Scheduled rewrite runs after the save.
    info = wait_info(c, lambda i: int(i["aof_rewrites"]) >= 1 and i["aof_rewrite_in_progress"] == "0",
                     timeout=60)
    check("scheduled rewrite ran", int(info["aof_rewrites"]) >= 1, str(info))
    check("aof sizes sane", int(info["aof_base_size"]) > 0 and int(info["aof_current_size"]) >= int(info["aof_base_size"]))
    print(f"latency: dataset 4000x16KiB (~64MiB values); "
          f"PING during SAVE {save_ping*1000:.1f}ms; "
          f"PING during BGSAVE max {max(lat)*1000:.2f}ms avg {sum(lat)/len(lat)*1000:.2f}ms; "
          f"SET during BGSAVE {set_lat*1000:.2f}ms")
    check("BGSAVE ping much faster than SAVE ping", max(lat) < save_ping / 2,
          f"{max(lat)*1000:.1f}ms vs {save_ping*1000:.1f}ms")
    c2.close(); c.close(); stop(p, port)

    # ---- 3. writes during BGREWRITEAOF survive restart; schedule semantics ----
    d = subdir("rewrite")
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes", "--auto-aof-rewrite-percentage", "0")
    c = Client(port)
    load_big(c, 3000, 16384)
    c.cmd("SET", "marker", "before")
    check("BGREWRITEAOF started",
          c.cmd("BGREWRITEAOF") == "Background append only file rewriting started")
    info = c.info()
    check("rewrite in progress", info["aof_rewrite_in_progress"] == "1", str(info))
    check("current_rewrite_time_sec >= 0", int(info["aof_current_rewrite_time_sec"]) >= 0)
    c.cmd("SET", "during_rewrite", "yes")
    for _ in range(3):
        c.cmd("INCR", "ctr")
    e = c.cmd("BGREWRITEAOF")
    check("BGREWRITEAOF during rewrite error",
          isinstance(e, Exception) and "already in progress" in str(e), repr(e))
    e = c.cmd("BGSAVE")
    check("BGSAVE during rewrite error",
          isinstance(e, Exception) and "SCHEDULE" in str(e), repr(e))
    check("BGSAVE SCHEDULE during rewrite",
          c.cmd("BGSAVE", "SCHEDULE") == "Background saving scheduled")
    info = wait_info(c, lambda i: i["aof_rewrite_in_progress"] == "0" and int(i["aof_rewrites"]) >= 1,
                     timeout=60)
    check("rewrite done ok", info["aof_last_bgrewrite_status"] == "ok", str(info))
    check("last_rewrite_time_sec >= 0", int(info["aof_last_rewrite_time_sec"]) >= 0)
    info = wait_info(c, lambda i: int(i["rdb_saves"]) >= 1 and i["rdb_bgsave_in_progress"] == "0",
                     timeout=60)
    check("scheduled BGSAVE ran after rewrite", int(info["rdb_saves"]) >= 1, str(info))
    manifest = open(os.path.join(d, "appendonlydir", "appendonly.aof.manifest")).read()
    lines = [l for l in manifest.splitlines() if l.strip()]
    check("manifest is base+incr", len(lines) == 2 and "type b" in lines[0] and "type i" in lines[1],
          manifest)
    c.close(); stop(p, port)
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes")
    c = Client(port)
    check("during-rewrite write survives restart", c.cmd("GET", "during_rewrite") == b"yes")
    check("during-rewrite INCRs survive", c.cmd("GET", "ctr") == b"3")
    check("pre-rewrite marker survives", c.cmd("GET", "marker") == b"before")
    c.close(); stop(p, port)

    # ---- 4. crash (kill -9) during rewrite: 3-file manifest replays ----
    d = subdir("crash")
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes", "--auto-aof-rewrite-percentage", "0")
    c = Client(port)
    load_big(c, 3000, 16384)
    c.cmd("BGREWRITEAOF")
    info = c.info()
    assert info["aof_rewrite_in_progress"] == "1", info
    c.cmd("SET", "crashkey", "survived")
    kids = subprocess.run(["pgrep", "-P", str(p.pid)], capture_output=True, text=True).stdout.split()
    for k in kids:
        os.kill(int(k), signal.SIGKILL)
    p.kill(); p.wait()
    c.close()
    manifest = open(os.path.join(d, "appendonlydir", "appendonly.aof.manifest")).read()
    check("crash manifest has 3 files", len([l for l in manifest.splitlines() if l.strip()]) == 3,
          manifest)
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes")
    c = Client(port)
    check("crash during rewrite keeps writes", c.cmd("GET", "crashkey") == b"survived")
    check("crash dataset intact", c.cmd("DBSIZE") == 3001)
    # What the cut-short rewrite left, whole or in part, goes with the next one; other files stay.
    logs = os.path.join(d, "appendonlydir")
    seq = int(manifest.split(" seq ")[-1].split()[0])
    lost = os.path.join(logs, f"appendonly.aof.{seq}.base.rdb")
    for f in (lost, lost + ".tmp-1", lost + ".bak"):
        open(f, "w").close()
    c.cmd("BGREWRITEAOF")
    wait_info(c, lambda i: i["aof_rewrite_in_progress"] == "0" and int(i["aof_rewrites"]) >= 1, timeout=60)
    want = sorted(["appendonly.aof.manifest", f"appendonly.aof.{seq + 1}.base.rdb",
                   f"appendonly.aof.{seq + 1}.incr.aof", os.path.basename(lost) + ".bak"])
    check("rewrite after a crash clears its leftovers", sorted(os.listdir(logs)) == want, str(os.listdir(logs)))
    c.close(); stop(p, port)

    # ---- 5. failed BGSAVE + stop-writes-on-bgsave-error ----
    d = subdir("fail")
    p, port = start_bredis(d, "--save", "3600 1", "--appendonly", "no")
    c = Client(port)
    c.cmd("SET", "a", "1")
    os.mkdir(os.path.join(d, "dump.rdb"))  # rename target is a directory: child fails
    check("doomed BGSAVE started", c.cmd("BGSAVE") == "Background saving started")
    info = wait_info(c, lambda i: i["rdb_last_bgsave_status"] == "err" and i["rdb_bgsave_in_progress"] == "0")
    check("failed BGSAVE status err", info["rdb_last_bgsave_status"] == "err", str(info))
    e = c.cmd("SET", "b", "2")
    check("writes refused after failed BGSAVE",
          isinstance(e, Exception) and "MISCONF" in str(e), repr(e))
    check("CONFIG SET stop-writes no", c.cmd("CONFIG", "SET", "stop-writes-on-bgsave-error", "no") == "OK")
    check("writes allowed with stop-writes no", c.cmd("SET", "b", "2") == "OK")
    c.cmd("CONFIG", "SET", "stop-writes-on-bgsave-error", "yes")
    e = c.cmd("SET", "c", "3")
    check("writes refused again with stop-writes yes",
          isinstance(e, Exception) and "MISCONF" in str(e), repr(e))
    check("no temp file left", not [f for f in os.listdir(d) if f.startswith("temp-")],
          str(os.listdir(d)))
    os.rmdir(os.path.join(d, "dump.rdb"))
    c.cmd("BGSAVE")
    info = wait_info(c, lambda i: i["rdb_last_bgsave_status"] == "ok" and i["rdb_bgsave_in_progress"] == "0")
    check("BGSAVE recovers", info["rdb_last_bgsave_status"] == "ok")
    check("writes allowed after recovery", c.cmd("SET", "c", "3") == "OK")
    c.close(); stop(p, port)

    # ---- 6. save point + auto AOF rewrite use background paths ----
    d = subdir("savepoint")
    p, port = start_bredis(d, "--save", "1 1", "--appendonly", "no")
    c = Client(port)
    c.cmd("SET", "sp", "1")
    info = wait_info(c, lambda i: int(i["rdb_saves"]) >= 1, timeout=10)
    check("save point forked a BGSAVE", int(info["rdb_saves"]) >= 1, str(info))
    check("save point dump exists", os.path.exists(os.path.join(d, "dump.rdb")))
    c.close(); stop(p, port)

    d = subdir("autorewrite")
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes",
                           "--auto-aof-rewrite-percentage", "10",
                           "--auto-aof-rewrite-min-size", "1024")
    c = Client(port)
    c.cmd("SET", "a", "1")
    c.cmd("BGREWRITEAOF")
    info = wait_info(c, lambda i: int(i["aof_rewrites"]) >= 1 and i["aof_rewrite_in_progress"] == "0")
    base_rewrites = int(info["aof_rewrites"])
    for i in range(50):
        c.cmd("SET", f"g{i}", "y" * 200)
    info = wait_info(c, lambda i: int(i["aof_rewrites"]) > base_rewrites, timeout=15)
    check("auto AOF rewrite forked", int(info["aof_rewrites"]) > base_rewrites, str(info))
    c.close(); stop(p, port)

    # ---- 7. BGREWRITEAOF with appendonly off (Redis runs it anyway) ----
    d = subdir("aoff")
    p, port = start_bredis(d, "--save", "", "--appendonly", "no")
    c = Client(port)
    c.cmd("SET", "offkey", "v")
    check("BGREWRITEAOF appendonly off started",
          c.cmd("BGREWRITEAOF") == "Background append only file rewriting started")
    info = wait_info(c, lambda i: int(i["aof_rewrites"]) >= 1 and i["aof_rewrite_in_progress"] == "0")
    check("appendonly-off rewrite done, still off",
          int(info["aof_rewrites"]) >= 1 and info["aof_enabled"] == "0", str(info))
    c.close(); stop(p, port)
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes")
    c = Client(port)
    check("appendonly-off rewrite base loads", c.cmd("GET", "offkey") == b"v")
    c.close(); stop(p, port)

    # ---- 8. SHUTDOWN SAVE during BGSAVE; SIGTERM during rewrite ----
    d = subdir("shutdown")
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes", "--auto-aof-rewrite-percentage", "0")
    c = Client(port)
    load_big(c, 2000, 16384)
    c.cmd("SET", "sd", "1")
    c.cmd("BGSAVE")
    assert c.info()["rdb_bgsave_in_progress"] == "1"
    c.close(); stop(p, port, save=True)
    check("shutdown during BGSAVE exits", p.poll() is not None)
    check("no temp file after shutdown",
          not [f for f in os.listdir(d) if f.startswith("temp-")], str(os.listdir(d)))
    p, port = start_bredis(d, "--save", "", "--appendonly", "no")
    c = Client(port)
    check("shutdown save landed", c.cmd("GET", "sd") == b"1" and c.cmd("DBSIZE") == 2001)
    c.close(); stop(p, port)

    d = subdir("sigterm")
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes", "--auto-aof-rewrite-percentage", "0")
    c = Client(port)
    load_big(c, 2000, 16384)
    c.cmd("SET", "termkey", "v")
    c.cmd("BGREWRITEAOF")
    assert c.info()["aof_rewrite_in_progress"] == "1"
    c.cmd("SET", "termkey2", "v2")
    p.send_signal(signal.SIGTERM)
    try:
        p.wait(timeout=10)
        exited = True
    except subprocess.TimeoutExpired:
        exited = False
    check("SIGTERM during rewrite exits", exited)
    c.close()
    p, port = start_bredis(d, "--save", "", "--appendonly", "yes")
    c = Client(port)
    check("SIGTERM during rewrite keeps data",
          c.cmd("GET", "termkey") == b"v" and c.cmd("GET", "termkey2") == b"v2")
    c.close(); stop(p, port)

    # ---- 9. replication full sync from child; writes during sync ----
    d = subdir("primary")
    p, port = start_bredis(d, "--save", "", "--appendonly", "no")
    c = Client(port)
    load_big(c, 2000, 16384)
    d2 = subdir("replica")
    p2, port2 = start_bredis(d2, "--save", "", "--appendonly", "no",
                             "--replicaof", f"127.0.0.1 {port}")
    c.cmd("SET", "during_sync", "yes")
    for i in range(20):
        c.cmd("INCR", "sync_ctr")
    rc = Client(port2)
    deadline = time.time() + 30
    got = None
    while time.time() < deadline:
        try:
            got = rc.cmd("GET", "during_sync")
        except Exception:
            got = None
        if got == b"yes":
            break
        time.sleep(0.1)
    check("replica full sync + during writes", got == b"yes", repr(got))
    check("replica counter exact", rc.cmd("GET", "sync_ctr") == b"20")
    check("replica dataset size", rc.cmd("DBSIZE") == 2002)
    t = time.time(); assert c.cmd("PING") == "PONG"
    check("primary responsive after sync", time.time() - t < 1)
    rc.close(); c.close(); stop(p2, port2); stop(p, port)

    # ---- 10. real Redis replica of bredis primary (interop framing) ----
    if os.path.exists(REDIS):
        d = subdir("primary2")
        p, port = start_bredis(d, "--save", "", "--appendonly", "no")
        c = Client(port)
        load_big(c, 1500, 16384)
        d2 = subdir("redisreplica")
        rport = next_port()
        rp = subprocess.Popen([REDIS, "--port", str(rport), "--save", "",
                               "--appendonly", "no", "--protected-mode", "no",
                               "--daemonize", "no", "--dir", d2,
                               "--replicaof", "127.0.0.1", str(port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        procs.append(rp)
        c.cmd("SET", "during_sync", "redis")
        for i in range(10):
            c.cmd("INCR", "sync_ctr")
        deadline = time.time() + 30
        got = None
        rc = None
        while time.time() < deadline:
            try:
                if rc is None: rc = Client(rport)
                got = rc.cmd("GET", "during_sync")
                if got == b"redis": break
            except OSError:
                rc = None
            time.sleep(0.1)
        check("redis replica full sync + during writes", got == b"redis", repr(got))
        if rc:
            check("redis replica counter exact", rc.cmd("GET", "sync_ctr") == b"10")
            rc.close()
        try:
            cc = Client(rport); cc.send("SHUTDOWN", "NOSAVE"); cc.close()
        except OSError:
            pass
        rp.wait(timeout=10)
        c.close(); stop(p, port)
    else:
        print("skip redis interop: no redis-server at", REDIS)
finally:
    for p in procs:
        if p.poll() is None:
            p.kill()
    shutil.rmtree(tmp, ignore_errors=True)

print(f"\n{checks - len(fails)}/{checks} checks passed")
if fails:
    print("FAILURES:", fails)
    sys.exit(1)
