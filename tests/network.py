"""Connection-level behaviour, checked the same way against both servers.

    python3 tests/network.py REDIS_PORT BREDIS_PORT

Both servers are FLUSHED, so point it only at throwaway ones.
"""
import re, socket, sys, threading, time
from compare import Conn

results = []


def enc(*words):
    words = [w if isinstance(w, bytes) else str(w).encode() for w in words]
    return b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words)


def run(port):
    out = []
    say = lambda what, v: out.append((what, v))
    c = Conn(port)
    c.do(["flushall"]); c.do(["config", "resetstat"])

    # Requests cut at every possible byte, and many requests in one packet.
    d = Conn(port)
    d.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    for b in enc("set", "split", "a\r\nb") + b"GET split\r\n" + b"  \r\n" + b'echo "q\\x41 z"\r\n':
        d.s.sendall(bytes([b])); time.sleep(0.0005)
    say("byte by byte", [d.read() for _ in range(3)])
    d.s.sendall(b"".join(enc("incr", "many") for _ in range(50000)))
    say("50,000 in one go", [d.read() for _ in range(50000)][-1])

    # Large values, and a reader that is slow to take its replies.
    big = b"0123456789abcdef" * (1 << 20)
    say("16 MB value", (c.do(["set", "big", big]), c.do(["get", "big"]) == big, c.do(["strlen", "big"])))
    d.s.sendall(enc("get", "big") * 8)
    time.sleep(0.3)
    say("others served meanwhile", c.do(["ping"]))
    say("slow reader", all(d.read() == big for _ in range(8)))

    # Broken requests end the connection with the same words.
    for bad in (b"*1\r\n+a\r\n", b"*-5\r\n*1\r\n$4\r\nPING\r\n", b"*99999999999\r\n", b"*1\r\n$-7\r\n", b"*2\r\n$3\r\nget\r\n$600000000\r\n", b'get "a\r\n', b"x" * 70000, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"):
        e = Conn(port)
        e.s.sendall(bad)
        e.s.shutdown(socket.SHUT_WR)
        try:
            say("bad request %r" % bad[:25], [e.read(), e.read()])
        except OSError as err:
            say("bad request %r" % bad[:25], type(err).__name__)

    # Passwords.
    say("auth without one", c.do(["auth", "x"]))
    c.do(["config", "set", "requirepass", "pw"])
    e = Conn(port)
    say("words before login", [e.do(["set"] + ["x"] * 10)])
    e = Conn(port); e.s.sendall(b"*2\r\n$3\r\nget\r\n$16385\r\n")
    say("bytes before login", e.read())
    e = Conn(port)
    say("auth", [e.do(w) for w in (["get", "a"], ["nosuch"], ["hello", 3], ["auth", "no"], ["auth", "default", "no"], ["auth", "bob", "pw"], ["auth", "pw"], ["get", "a"])])
    e = Conn(port)
    say("hello auth", [e.do(["hello", 2, "auth", "default", "pw"])[1::2][:1], e.do(["ping"])])
    c.do(["config", "set", "requirepass", ""])

    # RESP3 shapes.
    e = Conn(port)
    e.do(["hello", 3])
    for w in (["hset", "h", "f", "1"], ["zadd", "z", 1.5, "a", 2, "b"], ["sadd", "s", "x"], ["xadd", "x", "1-1", "a", "b"], ["geoadd", "g", 13.36, 38.11, "p"]):
        e.do(w)
    for w in ("hgetall h", "zrange z 0 -1 withscores", "zscore z a", "zmscore z a q", "smembers s", "get none", "lrange none 0 -1", "blpop none 0.01", "zpopmin z", "zpopmax z 1",
              "config get maxclients", "xread streams x 0", "geopos g p q", "hrandfield h 1 withvalues", "zrandmember z 1 withscores", "incrbyfloat n 1.5", "zincrby z 2 a", "spop s 1",
              "xinfo stream x", "debug nosuch", "object help", "exists h", "lpos none a", "zrank z none", "memory usage none", "client info x", "subscribe ch", "ping", "get n", "unsubscribe ch", "reset", "hgetall h"):
        say("resp3 " + w, e.do(w.split()))

    # MONITOR.
    e = Conn(port)
    say("monitor", e.do(["monitor"]))
    c.do(["set", "k", 'a"\n\x01']); c.do(["auth", "secret"]); c.do(["eval", "return redis.call('get','k')", 0])
    c.do(["multi"]); c.do(["incr", "m"]); c.do(["exec"])
    say("monitored", [re.sub(r"[\d.]+ \[0 (lua)?[^\]]*\]", r"T\1", e.read()) for _ in range(7)])

    # Killing clients, from outside and oneself.
    e = Conn(port); i = e.do(["client", "id"]); e.do(["client", "setname", "victim"])
    say("kill", (c.do(["client", "kill", "id", i]), c.do(["client", "kill", "id", i]), e.read()))
    e = Conn(port); a = "%s:%d" % e.s.getsockname()
    say("kill by address", (c.do(["client", "kill", a]), e.read(), c.do(["client", "kill", a])))
    e = Conn(port); i = e.do(["client", "id"])
    say("kill oneself", (e.do(["client", "kill", "id", i, "skipme", "no"]), e.read()))
    e = Conn(port)
    say("quit", (e.do(["quit"]), e.read()))

    # Many blocked clients are served in the order they came; one that left is skipped.
    waiting = [Conn(port) for _ in range(200)]
    for w in waiting:
        w.send(["blpop", "queue", 0]); time.sleep(0.0005)
    time.sleep(0.1)
    say("blocked", [l for l in c.do(["info", "clients"]).decode().split() if l.startswith("blocked")])
    waiting[0].close()
    time.sleep(0.05)
    say("pushed", c.do(["rpush", "queue", *range(199)]))
    say("served in order", [int(w.read()[1]) for w in waiting[1:]] == list(range(199)))
    e = Conn(port); t = time.time(); got = e.do(["blpop", "queue", "0.3"])
    say("times out", (got, 0.25 < time.time() - t < 0.55))
    e = Conn(port); i = e.do(["client", "id"]); e.send(["blpop", "queue", 0]); time.sleep(0.05)
    say("unblock", (c.do(["client", "unblock", i, "error"]), e.read(), c.do(["client", "unblock", i])))
    f = Conn(port); f.send(["brpop", "queue", 0]); time.sleep(0.05); f.s.sendall(enc("ping")); time.sleep(0.05)
    say("sent while blocked", (c.do(["lpush", "queue", "v"]), f.read(), f.read()))
    for w in waiting[1:]:
        w.close()

    # Messages to many subscribers, and a limit on connections.
    subs = [Conn(port) for _ in range(100)]
    for s in subs:
        s.do(["subscribe", "news"])
    say("publish", c.do(["publish", "news", "hi"]))
    say("all told", all(s.read() == [b"message", b"news", b"hi"] for s in subs))
    slow = Conn(port); slow.do(["subscribe", "flood"])
    told = [c.do(["publish", "flood", "x" * 1000000]) for _ in range(60)]
    say("slow subscriber dropped", (told[0], told[-1]))
    c.do(["config", "set", "maxclients", 105])
    extra = [Conn(port) for _ in range(20)]
    time.sleep(0.1)
    refused = 0
    for x in extra:
        try:
            x.send(["ping"]); r = x.read()
            refused += r != "+PONG"
        except OSError:
            refused += 1
    say("turned away", refused > 0)
    c.do(["config", "set", "maxclients", 10000])
    for s in subs + extra:
        s.close()

    # Clients hammering one counter at once.
    def work():
        w = Conn(port)
        for _ in range(1000):
            w.do(["incr", "shared"])
    ts = [threading.Thread(target=work) for _ in range(8)]
    [t.start() for t in ts]; [t.join() for t in ts]
    say("8 clients counting", c.do(["get", "shared"]))

    # Expiry on its own, without anyone asking for the keys.
    before = c.do(["dbsize"])
    for n in range(500):
        c.do(["set", "t%d" % n, 1, "px", 50])
    time.sleep(1)
    say("left after expiring unasked", c.do(["dbsize"]) - before)
    return out


a, b = run(int(sys.argv[1])), run(int(sys.argv[2]))
bad = 0
for (what, x), (_, y) in zip(a, b):
    if x != y:
        bad += 1
        print("DIFF %s\n   redis  %.500r\n   bredis %.500r" % (what, x, y))
print("%d checks, %d differ" % (len(a), bad))
sys.exit(bad > 0)
