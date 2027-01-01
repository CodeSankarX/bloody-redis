#!/usr/bin/env python3
"""TLS: tls-port listener, client-certificate auth modes, TLS-only,
replication over TLS, pipelining/large values, garbage handshakes.

Usage: python3 tests/tls.py [path-to-bredis] [path-to-redis-server]
Certificates are generated with openssl into a temp dir. The Redis
binary is used for interop only when it was built with BUILD_TLS=yes
(redis-cli --tls in its help); otherwise those checks are skipped and
say so. Exits non-zero on failure.
"""
import os, shutil, signal, socket, ssl, subprocess, sys, tempfile, time

BREDIS = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else "./bredis")
REDIS = os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 else "redis-server"
fails = []
checks = 0
skips = 0

def check(name, cond, extra=""):
    global checks
    checks += 1
    print(("ok  " if cond else "FAIL"), name, extra if not cond else "", flush=True)
    if not cond:
        fails.append(name)

def skip(name, why):
    global skips
    skips += 1
    print("skip", name, "-", why, flush=True)

class Client:
    """RESP client over a plain or TLS socket."""
    def __init__(self, port, ctx=None, server_hostname="127.0.0.1"):
        raw = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.sock = ctx.wrap_socket(raw, server_hostname=server_hostname) if ctx else raw
        self.sock.settimeout(15)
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
    def info(self, section="replication"):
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
port_seq = [16701]
def next_port():
    port_seq[0] += 2
    return port_seq[0]

def start(args, cwd, binary=None):
    p = subprocess.Popen([binary or BREDIS] + args, cwd=cwd,
                         stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    procs.append(p)
    return p

def wait_ping(port, ctx=None, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = Client(port, ctx)
            if c.cmd("PING") == "PONG":
                return c
            c.close()
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"no PING on {port}")

def wait_for(fn, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if fn():
                return True
        except Exception:
            pass
        time.sleep(0.1)
    return False

def gen_certs(d):
    def run(*a):
        subprocess.run(a, cwd=d, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    # CA
    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", "ca.key",
        "-out", "ca.crt", "-days", "2", "-nodes", "-subj", "/CN=bredis-test-ca")
    # Wrong CA
    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", "badca.key",
        "-out", "badca.crt", "-days", "2", "-nodes", "-subj", "/CN=other-ca")
    san = os.path.join(d, "san.cnf")
    with open(san, "w") as f:
        f.write("subjectAltName=IP:127.0.0.1,DNS:localhost\n")
    for name in ("server", "client", "replica"):
        run("openssl", "req", "-newkey", "rsa:2048", "-keyout", f"{name}.key",
            "-out", f"{name}.csr", "-nodes", "-subj", f"/CN={name}")
        run("openssl", "x509", "-req", "-in", f"{name}.csr", "-CA", "ca.crt",
            "-CAkey", "ca.key", "-CAcreateserial", "-out", f"{name}.crt",
            "-days", "2", "-extfile", san)
    # Certificate signed by the wrong CA
    run("openssl", "req", "-newkey", "rsa:2048", "-keyout", "badclient.key",
        "-out", "badclient.csr", "-nodes", "-subj", "/CN=badclient")
    run("openssl", "x509", "-req", "-in", "badclient.csr", "-CA", "badca.crt",
        "-CAkey", "badca.key", "-CAcreateserial", "-out", "badclient.crt", "-days", "2")
    # Encrypted server key (tls-key-file-pass)
    run("openssl", "rsa", "-in", "server.key", "-des3", "-passout", "pass:secretpw",
        "-out", "server-enc.key")
    # DH params (2048: smaller is refused by OpenSSL's security level)
    run("openssl", "dhparam", "-out", "dh.pem", "2048")

def tls_args(d, cert="server", auth="yes", extra=()):
    return ["--tls-cert-file", f"{d}/{cert}.crt", "--tls-key-file", f"{d}/{cert}.key",
            "--tls-ca-cert-file", f"{d}/ca.crt", "--tls-auth-clients", auth] + list(extra)

def client_ctx(d, cert=None, ca="ca.crt"):
    ctx = ssl.create_default_context(cafile=os.path.join(d, ca))
    if cert:
        ctx.load_cert_chain(os.path.join(d, f"{cert}.crt"), os.path.join(d, f"{cert}.key"))
    return ctx

def handshake_fails(port, ctx):
    try:
        c = Client(port, ctx)
    except (ssl.SSLError, OSError):
        return True
    # TLS 1.3 client-cert rejection can surface on first read instead.
    try:
        c.sock.settimeout(5)
        c.send("PING")
        return c.read() != "PONG"
    except (ssl.SSLError, OSError, EOFError):
        return True
    finally:
        c.close()

def main():
    d = tempfile.mkdtemp(prefix="bredis-tls-")
    try:
        gen_certs(d)
        work = os.path.join(d, "work"); os.mkdir(work)

        # --- plain + TLS coexist, auth-clients yes (default) ---
        port, tport = next_port(), next_port()
        start(["--port", str(port), "--tls-port", str(tport), "--save", "",
               "--dir", work] + tls_args(d), work)
        plain = wait_ping(port)
        check("plain port still serves", plain.cmd("SET", "k", "v") == "OK")
        ctx = client_ctx(d, "client")
        c = wait_ping(tport, ctx)
        check("TLS PING/SET/GET with client cert",
              c.cmd("SET", "tk", "tv") == "OK" and c.cmd("GET", "tk") == b"tv"
              and c.cmd("GET", "k") == b"v")
        got = c.cmd("CONFIG", "GET", "tls-*")
        cfg = {k.decode(): v.decode() for k, v in zip(got[::2], got[1::2])}
        check("CONFIG GET tls-* shows settings",
              cfg.get("tls-port") == str(tport) and cfg.get("tls-auth-clients") == "yes"
              and cfg.get("tls-replication") == "no" and cfg.get("tls-session-cache-size") == "20480",
              str(cfg))
        lst = c.cmd("CLIENT", "LIST").decode()
        check("CLIENT LIST laddr is the tls port", f"laddr=127.0.0.1:{tport}" in lst, lst)
        check("no client cert rejected (auth yes)", handshake_fails(tport, client_ctx(d)))
        check("wrong-CA client cert rejected", handshake_fails(tport, client_ctx(d, "badclient")))
        check("wrong CA for server rejected", handshake_fails(tport, client_ctx(d, "client", "badca.crt")))
        # Plain RESP to the TLS port: no PONG, connection dies, server fine.
        raw = socket.create_connection(("127.0.0.1", tport), timeout=5)
        raw.sendall(b"PING\r\n")
        raw.settimeout(5)
        try:
            data = raw.recv(4096)
            plain_to_tls = b"PONG" not in data
        except OSError:
            plain_to_tls = True
        raw.close()
        check("plain client to tls-port fails", plain_to_tls)
        check("server unharmed after plain garbage", c.cmd("PING") == "PONG")
        # Garbage handshake does not wedge the loop or leak the slot.
        for _ in range(5):
            g = socket.create_connection(("127.0.0.1", tport), timeout=5)
            g.sendall(os.urandom(200))
            g.close()
        idle = socket.create_connection(("127.0.0.1", tport), timeout=5)  # silent peer
        check("garbage/silent handshakes don't wedge loop", c.cmd("PING") == "PONG")
        idle.close()
        # Pipelining + large value over TLS.
        big = os.urandom(2 * 1024 * 1024)
        c.send("SET", "big", big)
        for i in range(200):
            c.send("INCR", "counter")
        check("pipelined replies over TLS",
              c.read() == "OK" and [c.read() for _ in range(200)][-1] == 200)
        check("large value round-trip over TLS", c.cmd("GET", "big") == big)
        # Pub/sub + blocking over TLS.
        sub = Client(tport, ctx)
        check("SUBSCRIBE over TLS", sub.cmd("SUBSCRIBE", "chan")[0] == b"subscribe")
        c.cmd("PUBLISH", "chan", "hello")
        msg = sub.read()
        check("pub/sub message over TLS", msg[0] == b"message" and msg[2] == b"hello", str(msg))
        sub.close()
        check("BLPOP timeout over TLS", c.cmd("BLPOP", "nope", "0.2") is None)
        c.send("BLPOP", "list", "5")
        plain.cmd("RPUSH", "list", "item")
        check("blocked client woken over TLS", c.read() == [b"list", b"item"])
        # CONFIG SET: bad cert refused and reverted, good change applies.
        r = c.cmd("CONFIG", "SET", "tls-cert-file", "/nonexistent.crt")
        check("CONFIG SET bad tls-cert-file refused", isinstance(r, Exception), str(r))
        got = c.cmd("CONFIG", "GET", "tls-cert-file")
        check("failed CONFIG SET reverted", got[1].decode() == f"{d}/server.crt", str(got))
        check("CONFIG SET tls-auth-clients optional",
              c.cmd("CONFIG", "SET", "tls-auth-clients", "optional") == "OK")
        nocert = Client(tport, client_ctx(d))
        check("optional: no cert accepted", nocert.cmd("PING") == "PONG")
        nocert.close()
        check("optional: wrong-CA cert still rejected",
              handshake_fails(tport, client_ctx(d, "badclient")))
        check("CONFIG SET tls-auth-clients no",
              c.cmd("CONFIG", "SET", "tls-auth-clients", "no") == "OK")
        nocert = Client(tport, client_ctx(d))
        check("auth no: no cert accepted", nocert.cmd("PING") == "PONG")
        nocert.close()
        c.cmd("CONFIG", "SET", "tls-auth-clients", "yes")
        check("auth back to yes rejects no cert", handshake_fails(tport, client_ctx(d)))
        # QUIT gets +OK then a clean close (close_notify).
        q = Client(tport, ctx)
        check("QUIT over TLS", q.cmd("QUIT") == "OK")
        try:
            q.sock.settimeout(5)
            clean = q.sock.recv(1024) == b""
        except ssl.SSLError:
            clean = False
        except OSError:
            clean = True
        check("close_notify on QUIT (clean EOF)", clean)
        # Slow reader: replies larger than the socket buffers must
        # drain through SSL_write WANT_WRITE without loss.
        slow = Client(tport, ctx)
        payload = os.urandom(4 * 1024 * 1024)
        slow.cmd("SET", "slowkey", payload)
        for _ in range(4):
            slow.send("GET", "slowkey")
        time.sleep(1)  # let the server fill its outbox and stall
        check("slow reader drains large TLS replies",
              all(slow.read() == payload for _ in range(4)))
        slow.close()
        # No slot leak from failed handshakes.
        before = int(c.info("clients")["connected_clients"])
        for _ in range(10):
            g = socket.create_connection(("127.0.0.1", tport), timeout=5)
            g.sendall(os.urandom(100)); g.close()
        time.sleep(0.5)
        after = int(c.info("clients")["connected_clients"])
        check("failed handshakes leak no slots", after <= before, f"{before}->{after}")
        q.close(); c.close(); plain.close()

        # --- CONFIG SET enables/moves/disables the TLS listener live ---
        lport, ltport = next_port(), next_port()
        start(["--port", str(lport), "--save", "", "--dir", work], work)
        live = wait_ping(lport)
        r = live.cmd("CONFIG", "SET", "tls-port", str(ltport))
        check("CONFIG SET tls-port without cert refused", isinstance(r, Exception), str(r))
        r = live.cmd("CONFIG", "SET", "tls-cert-file", f"{d}/server.crt",
                     "tls-key-file", f"{d}/server.key",
                     "tls-ca-cert-file", f"{d}/ca.crt",
                     "tls-port", str(ltport))
        check("CONFIG SET enables TLS live", r == "OK", str(r))
        lc = wait_ping(ltport, ctx)
        check("live-enabled TLS serves", lc.cmd("PING") == "PONG")
        lc.close()
        check("CONFIG SET tls-port 0 disables listener",
              live.cmd("CONFIG", "SET", "tls-port", "0") == "OK")
        time.sleep(0.3)
        try:
            socket.create_connection(("127.0.0.1", ltport), timeout=2).close()
            disabled = False
        except OSError:
            disabled = True
        check("TLS listener gone after tls-port 0", disabled)
        check("plain port unaffected", live.cmd("PING") == "PONG")
        live.close()

        # --- TLS-only: --port 0 --tls-port N ---
        tport2 = next_port()
        start(["--port", "0", "--tls-port", str(tport2), "--save", "", "--dir", work]
              + tls_args(d), work)
        c2 = wait_ping(tport2, ctx)
        check("TLS-only server serves", c2.cmd("SET", "a", "1") == "OK")
        c2.close()

        # --- encrypted key + DH params + protocols/ciphers ---
        tport3 = next_port()
        start(["--port", "0", "--tls-port", str(tport3), "--save", "", "--dir", work,
               "--tls-cert-file", f"{d}/server.crt", "--tls-key-file", f"{d}/server-enc.key",
               "--tls-key-file-pass", "secretpw", "--tls-ca-cert-file", f"{d}/ca.crt",
               "--tls-dh-params-file", f"{d}/dh.pem",
               "--tls-protocols", "TLSv1.2", "--tls-ciphers", "HIGH",
               "--tls-prefer-server-ciphers", "yes",
               "--tls-session-caching", "no"], work)
        ctx12 = client_ctx(d, "client")
        ctx12.maximum_version = ssl.TLSVersion.TLSv1_2
        c3 = wait_ping(tport3, ctx12)
        check("encrypted key + DH + TLSv1.2-only serves", c3.cmd("PING") == "PONG")
        check("negotiated TLSv1.2", c3.sock.version() == "TLSv1.2", str(c3.sock.version()))
        c3.close()
        ctx13 = client_ctx(d, "client")
        ctx13.minimum_version = ssl.TLSVersion.TLSv1_3
        check("TLSv1.3-only client refused by TLSv1.2 server", handshake_fails(tport3, ctx13))

        # --- bad startup config exits ---
        p = start(["--port", "0", "--tls-port", str(next_port()), "--save", "", "--dir", work,
                   "--tls-cert-file", f"{d}/server.crt", "--tls-key-file", f"{d}/server.key"],
                  work)  # auth yes but no CA
        rc = p.wait(timeout=10)
        check("startup without CA (auth yes) exits", rc != 0, f"rc={rc}")

        # --- replication over TLS (bredis -> bredis) ---
        pport, ptport = next_port(), next_port()
        start(["--port", str(pport), "--tls-port", str(ptport), "--save", "", "--dir", work,
               "--tls-replication", "yes"] + tls_args(d), work)
        prim = wait_ping(ptport, ctx)
        prim.cmd("SET", "before", "sync")
        rport, rtport = next_port(), next_port()
        rwork = os.path.join(d, "rwork"); os.mkdir(rwork)
        start(["--port", str(rport), "--tls-port", str(rtport), "--save", "", "--dir", rwork,
               "--tls-replication", "yes",
               "--replicaof", "127.0.0.1", str(ptport)] + tls_args(d, cert="replica"), rwork)
        repl = wait_ping(rport)
        check("replica full-syncs over TLS",
              wait_for(lambda: repl.cmd("GET", "before") == b"sync"))
        prim.cmd("SET", "after", "live")
        check("live propagation over TLS",
              wait_for(lambda: repl.cmd("GET", "after") == b"live"))
        info = repl.info()
        check("replica link up", info.get("master_link_status") == "up", str(info))
        check("WAIT over TLS primary", prim.cmd("WAIT", "1", "5000") == 1)
        # Replica with wrong CA cannot sync.
        wport = next_port()
        wwork = os.path.join(d, "wwork"); os.mkdir(wwork)
        start(["--port", str(wport), "--save", "", "--dir", wwork,
               "--tls-replication", "yes", "--replicaof", "127.0.0.1", str(ptport),
               "--tls-cert-file", f"{d}/replica.crt", "--tls-key-file", f"{d}/replica.key",
               "--tls-ca-cert-file", f"{d}/badca.crt"], wwork)
        wrong = wait_ping(wport)
        time.sleep(2)
        check("wrong-CA replica does not sync", wrong.cmd("GET", "before") is None
              and wrong.info().get("master_link_status") == "down")
        wrong.close()
        # Coordinated failover over the TLS link: the old primary dials
        # the replica's announced TLS port and hands over.
        check("FAILOVER over TLS accepted", prim.cmd("FAILOVER") == "OK")
        def promoted():
            return repl.info().get("role") == "master"
        check("replica promoted via TLS failover", wait_for(promoted))
        repl.cmd("SET", "after", "failover")
        check("old primary follows as TLS replica",
              wait_for(lambda: prim.cmd("GET", "after") == b"failover"))
        repl.close(); prim.close()

        # --- Redis interop, when the Redis build has TLS ---
        redis_cli = os.path.join(os.path.dirname(REDIS), "redis-cli")
        have_tls = False
        if os.path.exists(redis_cli):
            h = subprocess.run([redis_cli, "--help"], capture_output=True, text=True)
            have_tls = "--tls" in (h.stdout + h.stderr)
        if not have_tls:
            skip("redis-cli --tls against bredis", "redis build has no TLS (BUILD_TLS unset)")
            skip("bredis replica of Redis TLS primary", "redis build has no TLS")
            skip("Redis replica of bredis TLS primary", "redis build has no TLS")
        else:
            iport, itport = next_port(), next_port()
            start(["--port", str(iport), "--tls-port", str(itport), "--save", "", "--dir", work]
                  + tls_args(d), work)
            wait_ping(itport, ctx).close()
            out = subprocess.run([redis_cli, "-p", str(itport), "--tls",
                                  "--cacert", f"{d}/ca.crt",
                                  "--cert", f"{d}/client.crt", "--key", f"{d}/client.key",
                                  "PING"], capture_output=True, text=True, timeout=15)
            check("redis-cli --tls against bredis", "PONG" in out.stdout, out.stdout + out.stderr)
            # Redis TLS primary, bredis replica.
            rp, rtp = next_port(), next_port()
            start(["--port", str(rp), "--tls-port", str(rtp), "--save", "", "--dir", work,
                   "--tls-replication", "yes", "--protected-mode", "no",
                   "--tls-cert-file", f"{d}/server.crt", "--tls-key-file", f"{d}/server.key",
                   "--tls-ca-cert-file", f"{d}/ca.crt", "--tls-auth-clients", "yes"],
                  work, binary=REDIS)
            rprim = wait_ping(rtp, ctx)
            rprim.cmd("SET", "from", "redis")
            bp = next_port()
            bwork = os.path.join(d, "bwork"); os.mkdir(bwork)
            start(["--port", str(bp), "--save", "", "--dir", bwork,
                   "--tls-replication", "yes", "--replicaof", "127.0.0.1", str(rtp)]
                  + tls_args(d, cert="replica"), bwork)
            brepl = wait_ping(bp)
            check("bredis replica of Redis TLS primary",
                  wait_for(lambda: brepl.cmd("GET", "from") == b"redis"))
            rprim.cmd("SET", "live", "1")
            check("live Redis->bredis over TLS",
                  wait_for(lambda: brepl.cmd("GET", "live") == b"1"))
            brepl.close(); rprim.close()
            # bredis TLS primary, Redis replica.
            bp2, btp2 = next_port(), next_port()
            start(["--port", str(bp2), "--tls-port", str(btp2), "--save", "", "--dir", work,
                   "--tls-replication", "yes"] + tls_args(d), work)
            bprim = wait_ping(btp2, ctx)
            bprim.cmd("SET", "from", "bredis")
            rp2 = next_port()
            start(["--port", str(rp2), "--save", "", "--dir", work,
                   "--tls-replication", "yes", "--protected-mode", "no",
                   "--replicaof", "127.0.0.1", str(btp2),
                   "--tls-cert-file", f"{d}/replica.crt", "--tls-key-file", f"{d}/replica.key",
                   "--tls-ca-cert-file", f"{d}/ca.crt", "--tls-auth-clients", "yes"],
                  work, binary=REDIS)
            rrepl = wait_ping(rp2)
            check("Redis replica of bredis TLS primary",
                  wait_for(lambda: rrepl.cmd("GET", "from") == b"bredis"))
            bprim.cmd("SET", "live2", "2")
            check("live bredis->Redis over TLS",
                  wait_for(lambda: rrepl.cmd("GET", "live2") == b"2"))
            rrepl.close(); bprim.close()
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs:
            try: p.wait(timeout=5)
            except subprocess.TimeoutExpired: p.kill()
        shutil.rmtree(d, ignore_errors=True)
    print(f"\n{checks - len(fails)}/{checks} checks passed, {skips} skipped")
    if fails:
        print("FAILURES:", ", ".join(fails))
        sys.exit(1)

if __name__ == "__main__":
    main()
