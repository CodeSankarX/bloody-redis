"""Throws extreme and senseless arguments at every command: no reply is checked, only survival.

    python3 tests/crash.py BREDIS_PORT [count] [seed]

The server is FLUSHED, so point it only at a throwaway one.
"""
import random, sys
from compare import Conn

port, n, seed = int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 40000, int(sys.argv[3]) if len(sys.argv) > 3 else 1
r = random.Random(seed)
c = Conn(port)
c.do(["flushall"])
SKIP = {b"sync", b"psync", b"failover", b"migrate", b"shutdown", b"monitor", b"subscribe", b"psubscribe", b"ssubscribe", b"unsubscribe", b"punsubscribe", b"sunsubscribe", b"quit", b"auth", b"replicaof", b"slaveof", b"save", b"bgsave", b"client", b"multi", b"wait"}
names = [(x[0], x[1]) for x in c.do(["command"]) if x[0] not in SKIP]
SUBS = {b"config": ["get", "resetstat"], b"xgroup": ["create", "setid", "destroy", "createconsumer", "delconsumer"], b"xinfo": ["stream", "groups", "consumers"],
        b"object": ["encoding", "freq", "idletime", "refcount"], b"script": ["load", "exists", "flush"], b"memory": ["usage"], b"debug": ["object"]}
keys = ["s", "n", "l", "set", "h", "z", "x", "g", "hll", "none", "ints", "big"]
BIG = [0, 1, -1, 2**31 - 1, -2**31, 2**32, 2**53, 2**62, 2**63 - 1, -2**63, 2**63, 2**64 - 1, 2**64, -2**63 + 1, 536870912, 536870911, 4294967295 * 8, "1e308", "-1e308", "nan", "inf", "-inf", "1e-320",
       "", "-", "+", "$", ">", "*", "(1", "[a", "(", "[", "0-0", "1-1", "18446744073709551615-18446744073709551615", "99999999999999999999", "0x10", " 1", "1 ", "\x00", "\xff\xfe", "a" * 300, "é"]
WORDS = ["limit", "withscores", "count", "match", "ex", "px", "exat", "pxat", "keepttl", "nx", "xx", "gt", "lt", "ch", "incr", "get", "byscore", "bylex", "rev", "store", "storedist", "by", "asc", "desc", "alpha",
         "left", "right", "before", "after", "weights", "aggregate", "sum", "maxlen", "minid", "~", "=", "mkstream", "entriesread", "streams", "group", "block", "noack", "force", "justid", "lastid", "retrycount", "idle", "time",
         "and", "or", "xor", "not", "u8", "i64", "u63", "#1", "#9223372036854775807", "overflow", "sat", "wrap", "fail", "set", "incrby", "bit", "byte", "m", "km", "byradius", "bybox", "fromlonlat", "frommember", "withdist",
         "withhash", "withcoord", "rank", "maxlen", "idx", "len", "minmatchlen", "withmatchlen", "withvalues", "replace", "absttl", "async", "sync", "db", "type", "full"]


def setup():
    c.do(["flushall"])
    for w in (["set", "s", "hello"], ["set", "n", 2**63 - 1], ["rpush", "l", *range(5)], ["sadd", "set", "a", "b"], ["hset", "h", "f", 2**63 - 1, "g", "1e308"], ["zadd", "z", "inf", "a", "-inf", "b", 1, "c"],
              ["xadd", "x", "18446744073709551615-5", "a", "b"], ["xgroup", "create", "x", "grp", 0], ["geoadd", "g", 179.9, 85, "a", -179.9, -85, "b"], ["pfadd", "hll", 1, 2], ["sadd", "ints", 1, 2**63 - 1, -2**63],
              ["setrange", "big", 100000, "x"]):
        c.do(w)


recent = []
for i in range(n):
    if i % 400 == 0:
        setup()
    name, arity = r.choice(names)
    size = max(abs(arity) - 1, 0) + (r.randrange(5) if arity < 0 else 0)
    words = [name]
    if name in SUBS and size:
        words.append(r.choice(SUBS[name]))
    while len(words) <= size:
        p = r.random()
        words.append(r.choice(keys) if len(words) == 1 or p < 0.25 else r.choice(BIG) if p < 0.65 else r.choice(WORDS) if p < 0.9 else r.randrange(-5, 50))
    # Blocking commands end in a timeout: a short one.
    if name in (b"blpop", b"brpop", b"bzpopmin", b"bzpopmax", b"blmove", b"brpoplpush"):
        words[-1] = "0.001"
    elif name in (b"blmpop", b"bzmpop"):
        words[1] = "0.001"
    elif name in (b"xread", b"xreadgroup") and "block" in words:
        continue
    words = [w.encode("utf8", "surrogateescape") if isinstance(w, str) else w for w in words]
    recent = recent[-4:] + [words]
    try:
        c.send(words)
        if c.read() == "<closed>":
            raise OSError("closed")
    except OSError as err:
        print("DIED after", err)
        for w in recent:
            print("   ", b" ".join(x if isinstance(x, bytes) else str(x).encode() for x in w)[:300])
        sys.exit(1)
print("survived %d commands" % n)

# Damaged RESTORE payloads whose checksum is right, so that only the reader's own checks stand.
TABLE = []
for b in range(256):
    for _ in range(8):
        b = b >> 1 ^ (0x95AC9329AC4BC9B5 if b & 1 else 0)
    TABLE.append(b)


def crc(data):
    x = 0
    for b in data:
        x = TABLE[(x ^ b) & 255] ^ x >> 8
    return x.to_bytes(8, "little")


setup()
c.do(["rpush", "lz", "ab" * 500, *range(50)])
dumps = [c.do(["dump", k]) for k in keys[:-1] + ["lz"] if k != "none"]
assert all(d[-8:] == crc(d[:-8]) for d in dumps)
taken = 0
for i in range(n // 4):
    d = bytearray(r.choice(dumps)[:-10])
    for _ in range(r.randrange(1, 4)):
        d[r.randrange(len(d))] = r.choice([0, 1, 127, 128, 192, 254, 255, r.randrange(256)])
    if r.random() < 0.2:
        del d[r.randrange(1, len(d)):]
    d += b"\x0a\x00"
    try:
        ok = c.do(["restore", "r", 0, bytes(d) + crc(d), "replace"]) == "+OK"
        taken += ok
        if ok:
            t = c.do(["type", "r"])
            for w in {"+list": [["lrange", "r", 0, -1], ["lpop", "r"]], "+set": [["smembers", "r"], ["sadd", "r", 5, "q"]], "+hash": [["hgetall", "r"], ["hset", "r", "q", 1]], "+zset": [["zrange", "r", 0, -1], ["zadd", "r", 1, "q"]],
                      "+stream": [["xinfo", "stream", "r", "full"], ["xadd", "r", "*", "a", "b"]], "+string": [["get", "r"], ["pfcount", "r"]]}.get(t, []) + [["dump", "r"]]:
                if c.do(w) == "<closed>":
                    raise OSError("closed by %s" % w)
    except OSError as err:
        print("DIED on a damaged payload:", err, bytes(d).hex())
        sys.exit(1)
print("survived %d damaged payloads, %d of them readable" % (n // 4, taken))
