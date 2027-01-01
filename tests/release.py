"""Checks that memory freed by deletes goes back to the system.

    python3 tests/release.py BREDIS_PORT

The server is FLUSHED, so point it only at a throwaway one.
"""
import sys, time
from compare import Conn

# macOS takes freed memory back in its own time, whatever the server asks for.
MAC = sys.platform == "darwin"
WAIT = 20 if MAC else 11

c = Conn(int(sys.argv[1]))
bad = 0


def used():
    time.sleep(0.3)  # refreshed ten times a second
    return int(c.do(["info", "memory"]).split(b"used_memory_rss:")[1].split()[0]) / 1e6


def many(commands):
    n = 0
    b = bytearray()
    for words in commands:
        words = [str(w).encode() for w in words]
        b += b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words)
        n += 1
        if n % 1000 == 0:
            c.s.sendall(b); b.clear()
            for _ in range(1000):
                c.read()
    assert n % 1000 == 0


def check(what, delete, wait):
    global bad
    c.do(["flushall"])
    many(["set", "key:%07d" % i, "value:%07d" % i] for i in range(1000000))
    for i in range(40):
        c.do(["set", "big:%d" % i, "x" * 5000000])
    full = used()
    delete()
    wait()
    left = used()
    ok = left - empty < (full - empty) / 10
    bad += not ok
    print("%s %s: %.0f MB empty, %.0f MB full, %.0f MB after" % ("ok   " if ok else "WRONG", what, empty, full, left))


def one_by_one():
    many(["del", "key:%07d" % i] for i in range(1000000))
    for i in range(40):
        c.do(["del", "big:%d" % i])


def purge():
    c.do(["memory", "purge"])
    if MAC:
        time.sleep(WAIT)


c.do(["flushall"])
empty = used()
check("deletes, then MEMORY PURGE", one_by_one, purge)
check("deletes, then waiting", one_by_one, lambda: time.sleep(WAIT))
check("FLUSHALL, then waiting", lambda: c.do(["flushall"]), lambda: time.sleep(WAIT))
sys.exit(bad > 0)
