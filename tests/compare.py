"""Sends the same commands to real Redis and to bredis and compares every reply.

    python3 tests/compare.py REDIS_PORT BREDIS_PORT [random-command-count] [seed]

Both servers are FLUSHED, so point it only at throwaway ones.
"""
import random, shlex, socket, sys, time


class Err(str):
    pass


class Conn:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.f = self.s.makefile("rb")

    def send(self, words):
        words = [w if isinstance(w, bytes) else str(w).encode() for w in words]
        self.s.sendall(b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words))

    def read(self):
        try:
            line = self.f.readline()
        except ConnectionResetError:
            # How a close looks when it crosses a command on its way.
            line = b""
        if not line:
            return "<closed>"
        k, rest = line[:1], line[1:-2]
        if k == b"+":
            return "+" + rest.decode("latin1")
        if k == b"-":
            return Err(rest.decode("latin1"))
        if k in b":(":
            return int(rest)
        if k in b",":
            return ("double", rest.decode())
        if k == b"#":
            return rest == b"t"
        if k == b"_":
            return None
        if k in b"$=":
            n = int(rest)
            return None if n < 0 else self.f.read(n + 2)[:-2]
        n = int(rest)
        if n < 0:
            return "<null array>"
        if k == b"%":
            return ("map", [(self.read(), self.read()) for _ in range(n)])
        return [k.decode()] * (k != b"*") + [self.read() for _ in range(n)]

    def close(self):
        self.f.close()
        self.s.close()

    def do(self, words):
        self.send(words)
        return self.read()


UNORDERED = {"smembers", "sunion", "sinter", "sdiff", "keys", "hkeys", "hvals", "spop"}
# Parts of a reply that differ by design: key specifications are left out of COMMAND INFO.
WAIVED = [["command", "info", "get"]]
# Snapshot types whose bytes must match: intset, packed hash, packed sorted set, list.
PACKED = {11, 16, 17, 18}
# The two Lua compilers word a syntax error differently.
WAIVED_ERRORS = "ERR Error compiling script"
PAIRS = {"hgetall"}


def norm(words, r):
    name = words[0].lower() if isinstance(words[0], str) else words[0]
    if isinstance(r, list):
        if name in UNORDERED:
            return sorted(r, key=repr)
        if name in PAIRS:
            return sorted(zip(r[::2], r[1::2]), key=repr)
        if name in ("sscan", "hscan", "zscan", "scan") and len(r) == 2:
            items = r[1]
            return [r[0], sorted(items if name in ("sscan", "scan") else zip(items[::2], items[1::2]), key=repr)]
    if words[0] == "hello" and isinstance(r, tuple):
        return [x for x in r[1] if x[0] != b"id"]
    if words[:2] in (["command", "list"], ["pubsub", "channels"]):
        return sorted(r)
    if words[:2] == ["config", "get"] and isinstance(r, list):
        return sorted(zip(r[::2], r[1::2]))
    if name == "dump" and isinstance(r, bytes) and r[0] not in PACKED:
        # Hash tables keep their own order.
        return r[:1]
    if words[:2] == ["object", "encoding"] and r in (b"raw", b"embstr", b"int"):
        # Strings have one form in bredis, and the name is worked out from the text.
        return b"string"
    if words in WAIVED:
        return [x[:7] for x in r]
    if isinstance(r, Err) and r.startswith(WAIVED_ERRORS):
        return WAIVED_ERRORS
    if isinstance(r, tuple) and r[0] == "map" and name in PAIRS:
        return sorted(r[1], key=repr)
    return r


class Pair:
    def __init__(self, a, b):
        self.ports = (a, b)
        self.names = {}
        self.ran = self.bad = 0
        self.last = []
        self.reset()

    def reset(self):
        self.names = {"": (Conn(self.ports[0]), Conn(self.ports[1]))}
        self.both(["flushall"])
        self.both(["config", "resetstat"])
        self.both(["slowlog", "reset"])

    def get(self, who):
        if who not in self.names:
            self.names[who] = (Conn(self.ports[0]), Conn(self.ports[1]))
        return self.names[who]

    def both(self, words, who=""):
        a, b = self.get(who)
        a.send(words)
        b.send(words)
        return self.check(words, a.read(), b.read())

    def check(self, words, x, y):
        self.ran += 1
        self.last.append(words)
        if norm(words, x) != norm(words, y):
            self.bad += 1
            if self.bad <= 60:
                print("DIFF %s\n   redis  %.300r\n   bredis %.300r" % (" ".join(map(str, words))[:200], x, y))
            return False
        return True


# Lines run in order on fresh databases, section by section. `name>` picks a connection,
# `name> !cmd` sends without reading, and `name> ?` reads one reply.
SCRIPT = open(__file__.replace("compare.py", "commands.txt")).read()


def scripted(p):
    for line in SCRIPT.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            if line.startswith("##"):
                p.reset()
            continue
        who = ""
        if line.split(" ")[0].endswith(">") and len(line.split(" ")[0]) < 4:
            who, line = line.split(" ", 1)
        if line.startswith("sleep "):
            time.sleep(float(line.split()[1]))
        elif line == "?":
            a, b = p.get(who)
            p.check(["(reply on %s)" % who], a.read(), b.read())
        else:
            send = line.startswith("!")
            words = [w.encode().decode("unicode_escape").encode("latin1") if "\\" in w else w for w in shlex.split(line.lstrip("!"), posix=True)] if "\\" not in line else [
                w.encode("latin1").decode("unicode_escape").encode("latin1") for w in shlex.split(line.lstrip("!").replace("\\", "\\\\"))]
            if isinstance(words[0], bytes):
                words[0] = words[0].decode()
            if send:
                a, b = p.get(who)
                a.send(words)
                b.send(words)
                time.sleep(0.03)
            else:
                p.both(words, who)


LIMITS = [("hash-max-listpack-entries", 512, 4), ("hash-max-listpack-value", 64, 9), ("set-max-intset-entries", 512, 3), ("zset-max-listpack-entries", 128, 4),
          ("zset-max-listpack-value", 64, 64), ("list-max-listpack-size", -2, 3)]


def fuzz(p, n, seed):
    """Random commands over a few keys of every type, so type errors and edge cases come up too."""
    r = random.Random(seed)
    p.reset()
    # Odd seeds use the usual limits for packed collections; even ones tiny limits, so that
    # collections outgrow their packs all the time.
    tiny = seed % 2 == 0
    for name, usual, small in LIMITS:
        for c in p.get(""):
            c.do(["config", "set", name, small if tiny else usual])
    # bredis never compresses.
    was = p.get("")[0].do(["config", "get", "rdbcompression"])[1]
    p.get("")[0].do(["config", "set", "rdbcompression", "no"])
    K = ["k%d" % i for i in range(12)]
    k = lambda: r.choice(K)
    # HyperLogLogs keep to their own keys: the two servers lay the same counts out differently.
    h = lambda: r.choice(["h1", "h2", "h3"])
    V = ["a", "b", "c", "d", "e", "foo", "10", "-5", "3.5", "", "x" * 70, "0", "hello world", "1e3", "9223372036854775807"]
    v = lambda: r.choice(V)
    # Redis 7.0.0 itself crashes on ZRANGESTORE of a member over 64 bytes.
    m = lambda: r.choice([x for x in V if len(x) < 64])
    # Ranges by member only mean something when every score is equal.
    x = lambda: r.choice(["x1", "x2"])
    # HINCRBYFLOAT by inf fails in both, but leaves an empty hash behind in Redis 7.0.0: not copied.
    i = lambda: r.choice([0, 1, 2, 3, 5, -1, -2, -3, -100, 100, 7])
    f = lambda: r.choice(["1", "2", "2.5", "-1", "0", "inf", "-inf", "1e10", "3.14159", "0.1", "1e-7"])
    sb = lambda: r.choice(["-inf", "+inf", "(1", "1", "2.5", "(2.5", "0", "3"])
    lb = lambda: r.choice(["-", "+", "[a", "(a", "[c", "(c", "[foo"])
    some = lambda g, a=1, b=4: [g() for _ in range(r.randint(a, b))]
    sid = lambda: r.choice(["0", "1", "1-1", "2-3", "5", "3-2", "7-0"])
    make = [
        lambda: ["set", k(), v()] + r.choice([[], [], ["nx"], ["xx"], ["get"], ["xx", "get"], ["keepttl"], ["ex", "100"]]),
        lambda: ["object", "encoding", k()], lambda: ["dump", k()], lambda: ["dump", k()],
        lambda: ["get", k()], lambda: ["getdel", k()], lambda: ["getset", k(), v()], lambda: ["append", k(), v()], lambda: ["strlen", k()],
        lambda: ["incr", k()], lambda: ["decrby", k(), i()], lambda: ["incrbyfloat", k(), f()],
        lambda: ["getrange", k(), i(), i()], lambda: ["setrange", k(), r.choice([0, 1, 5, 20]), v()], lambda: ["mget"] + some(k), lambda: ["mset", k(), v(), k(), v()], lambda: ["msetnx", k(), v(), k(), v()],
        lambda: ["lcs", k(), k()] + r.choice([[], ["len"], ["idx"], ["idx", "withmatchlen", "minmatchlen", "2"]]),
        lambda: ["del", k()], lambda: ["exists"] + some(k), lambda: ["type", k()], lambda: ["rename", k(), k()], lambda: ["renamenx", k(), k()], lambda: ["copy", k(), k()] + r.choice([[], ["replace"]]),
        lambda: ["persist", k()], lambda: ["expire", k(), 1000] + r.choice([[], ["nx"], ["xx"], ["gt"], ["lt"]]), lambda: ["ttl", k()], lambda: ["dbsize"],
        lambda: ["lpush", k()] + some(v), lambda: ["rpush", k()] + some(v), lambda: ["lpushx", k(), v()], lambda: ["lpop", k()] + r.choice([[], [2], [0]]), lambda: ["rpop", k()] + r.choice([[], [3]]),
        lambda: ["lrange", k(), i(), i()], lambda: ["llen", k()], lambda: ["lindex", k(), i()], lambda: ["lset", k(), i(), v()], lambda: ["linsert", k(), r.choice(["before", "after"]), v(), v()], lambda: ["lrem", k(), i(), v()],
        lambda: ["ltrim", k(), i(), i()], lambda: ["lpos", k(), v()] + r.choice([[], ["rank", r.choice([1, -1, 2])], ["count", 0]]), lambda: ["lmove", k(), k(), r.choice(["left", "right"]), r.choice(["left", "right"])], lambda: ["rpoplpush", k(), k()],
        lambda: ["lmpop", 2, k(), k(), r.choice(["left", "right"]), "count", 2],
        lambda: ["hset", k()] + sum([[v(), v()] for _ in range(r.randint(1, 3))], []), lambda: ["hget", k(), v()], lambda: ["hmget", k()] + some(v), lambda: ["hdel", k()] + some(v), lambda: ["hgetall", k()], lambda: ["hlen", k()], lambda: ["hkeys", k()], lambda: ["hvals", k()],
        lambda: ["hexists", k(), v()], lambda: ["hincrby", k(), v(), i()], lambda: ["hincrbyfloat", k(), v(), r.choice(["1.5", "-2", "1e-3"])], lambda: ["hsetnx", k(), v(), v()], lambda: ["hstrlen", k(), v()], lambda: ["hscan", k(), 0],
        lambda: ["sadd", k()] + some(v), lambda: ["srem", k()] + some(v), lambda: ["smembers", k()], lambda: ["sismember", k(), v()], lambda: ["smismember", k()] + some(v), lambda: ["scard", k()], lambda: ["smove", k(), k(), v()],
        lambda: [r.choice(["sunion", "sinter", "sdiff"])] + some(k), lambda: [r.choice(["sunionstore", "sinterstore", "sdiffstore"]), k()] + some(k), lambda: ["sintercard", 2, k(), k()] + r.choice([[], ["limit", 1]]), lambda: ["sscan", k(), 0],
        lambda: ["zadd", k()] + r.choice([[], [], ["nx"], ["xx"], ["gt"], ["lt"], ["ch"], ["gt", "ch"], ["xx", "ch"]]) + sum([[f(), m()] for _ in range(r.randint(1, 4))], []),
        lambda: ["zincrby", k(), r.choice(["1", "2.5", "-1"]), m()], lambda: ["zscore", k(), v()], lambda: ["zmscore", k()] + some(v), lambda: ["zrank", k(), v()], lambda: ["zrevrank", k(), v()], lambda: ["zcard", k()], lambda: ["zrem", k()] + some(v),
        lambda: ["zrange", k(), i(), i()] + r.choice([[], ["withscores"], ["rev"], ["rev", "withscores"]]), lambda: ["zrange", k(), sb(), sb(), "byscore"] + r.choice([[], ["withscores"], ["rev"], ["limit", i(), i()]]),
        lambda: ["zrange", x(), lb(), lb(), "bylex"] + r.choice([[], ["rev"], ["limit", 1, 2]]), lambda: ["zrangebyscore", k(), sb(), sb()] + r.choice([[], ["withscores"], ["limit", 0, 2]]), lambda: ["zrevrangebyscore", k(), sb(), sb()],
        lambda: ["zcount", k(), sb(), sb()], lambda: ["zlexcount", x(), lb(), lb()], lambda: ["zadd", x(), 0, m()], lambda: ["zremrangebylex", x(), lb(), lb()], lambda: ["zrangestore", k(), k(), i(), i()], lambda: ["zremrangebyrank", k(), i(), i()], lambda: ["zremrangebyscore", k(), sb(), sb()],
        lambda: ["zpopmin", k()] + r.choice([[], [2]]), lambda: ["zpopmax", k()], lambda: ["zmpop", 2, k(), k(), "max", "count", 2],
        lambda: [r.choice(["zunion", "zinter"]), 2, k(), k()] + r.choice([[], ["weights", 2, "0.5"]]) + r.choice([[], ["aggregate", "min"], ["aggregate", "max"]]) + ["withscores"], lambda: ["zdiff", 2, k(), k(), "withscores"],
        lambda: [r.choice(["zunionstore", "zinterstore"]), k(), 2, k(), k()], lambda: ["zdiffstore", k(), 2, k(), k()], lambda: ["zintercard", 2, k(), k()],
        lambda: ["setbit", k(), r.choice([0, 1, 7, 8, 30]), r.choice([0, 1])], lambda: ["getbit", k(), 7], lambda: ["bitcount", k()] + r.choice([[], [0, -1], [1, 2], [3, 20, "bit"]]), lambda: ["bitpos", k(), r.choice([0, 1])] + r.choice([[], [1], [0, -1], [2, 20, "bit"]]),
        lambda: ["bitop", r.choice(["and", "or", "xor"]), k(), k(), k()], lambda: ["bitop", "not", k(), k()],
        lambda: ["bitfield", k(), r.choice(["incrby", "set"]), r.choice(["u8", "i8", "i5", "u13", "i64"]), r.choice([0, 3, "#1"]), r.choice([1, -1, 100, 300]), "get", "u4", 2] , lambda: ["bitfield", k(), "overflow", r.choice(["sat", "fail"]), "incrby", "i8", 0, 100],
        lambda: ["pfadd", h()] + some(v), lambda: ["pfcount"] + some(h, 1, 2), lambda: ["pfmerge", h(), h()],
        lambda: ["xadd", k(), sid(), v(), v()], lambda: ["xlen", k()], lambda: ["xrange", k(), r.choice(["-", sid(), "(" + sid()]), r.choice(["+", sid()])], lambda: ["xrevrange", k(), "+", "-", "count", 2], lambda: ["xdel", k(), sid()], lambda: ["xtrim", k(), "maxlen", 3],
        lambda: ["xgroup", "create", k(), "g", r.choice(["0", "$", sid()])], lambda: ["xreadgroup", "group", "g", r.choice(["c1", "c2"]), "count", 2, "streams", k(), ">"], lambda: ["xack", k(), "g", sid()], lambda: ["xpending", k(), "g"], lambda: ["xread", "count", 2, "streams", k(), k(), sid(), sid()],
        lambda: ["xinfo", "groups", k()], lambda: ["sort", k(), "alpha"] + r.choice([[], ["desc"], ["limit", 1, 2]]), lambda: ["sort", k()],
        lambda: ["geoadd", k(), r.choice(["13.361389", "15.087269", "2.349"]), r.choice(["38.115556", "37.502669", "48.853"]), m()], lambda: ["geopos", k(), v()], lambda: ["geohash", k(), v()], lambda: ["geodist", k(), v(), v(), "km"],
        lambda: ["geosearch", k(), "fromlonlat", 15, 37, "byradius", r.choice([100, 500, 2000]), "km", "asc", "withdist"],
    ]
    for _ in range(n):
        p.both(r.choice(make)())
    # Every value, however it was reached, must read the same.
    for key in K:
        for c in (["type"], ["get"], ["lrange", 0, -1], ["hgetall"], ["smembers"], ["zrange", 0, -1, "withscores"], ["xrange", "-", "+"]):
            p.both([c[0], key] + c[1:])
    for name, usual, _ in LIMITS:
        for c in p.get(""):
            c.do(["config", "set", name, usual])
    p.get("")[0].do(["config", "set", "rdbcompression", was])


if __name__ == "__main__":
    p = Pair(int(sys.argv[1]), int(sys.argv[2]))
    scripted(p)
    print("scripted: %d replies compared, %d differ" % (p.ran, p.bad))
    n = int(sys.argv[3]) if len(sys.argv) > 3 else 20000
    was, ran = p.bad, p.ran
    fuzz(p, n, int(sys.argv[4]) if len(sys.argv) > 4 else 1)
    print("random: %d replies compared, %d differ" % (p.ran - ran, p.bad - was))
    sys.exit(p.bad > 0)
