"""Benchmarks bredis against real Redis with redis-benchmark.

    python3 tests/bench.py REDIS_BIN_FOLDER BREDIS_BINARY [plain|pipelined|sizes|log|memory] [rounds]

Starts both servers on ports 6392 and 6393 with the same settings and loads one at a time, swapping
who goes first each round. Prints the median of the rounds, with the lowest and highest.
"""
import csv, json, os, re, shutil, statistics, subprocess, sys, tempfile, time
from compare import Conn

folder, ours, part = sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else "plain"
rounds = int(sys.argv[4]) if len(sys.argv) > 4 else 5
PORTS = {"redis": 6392, "bredis": 6393}
ALL = "set,get,incr,lpush,rpush,lpop,rpop,sadd,hset,spop,zadd,zpopmin,mset"
LISTS = "lrange_100,lrange_300"
# Each run: a label, the options, and the tests.
RUNS = {
    "plain": [("", "-n 60000", ALL), ("", "-n 30000", LISTS)],
    "pipelined": [("", "-n 800000 -P 16", ALL), ("", "-n 60000 -P 16", LISTS)],
    "sizes": [("1 KB ", "-n 400000 -P 16 -d 1024", "set,get"), ("16 KB ", "-n 100000 -P 4 -d 16384", "set,get"), ("500 clients ", "-n 100000 -c 500", "set,get")],
    "log": [("log on ", "-n 60000", "set,incr,lpush"), ("log on, P16 ", "-n 800000 -P 16", "set,incr,lpush")],
}


def start(name, *flags):
    binary = ours if name == "bredis" else folder + "/redis-server"
    d = tempfile.mkdtemp(prefix="bench-")
    p = subprocess.Popen([binary, "--port", str(PORTS[name]), "--dir", d, "--save", "", *flags], cwd=d, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        time.sleep(0.05)
        try:
            return p, Conn(PORTS[name]), d
        except OSError:
            pass
    sys.exit(name + " did not start")


def bench(port, options, tests):
    cmd = [folder + "/redis-benchmark", "-p", str(port), "-r", "100000", "--csv", "-t", tests] + options.split()
    rows = list(csv.DictReader(subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.splitlines()))
    return {r["test"]: (float(r["rps"]), float(r["p50_latency_ms"]), float(r["p99_latency_ms"])) for r in rows}


def speed():
    flags = ("--appendonly", "yes" if part == "log" else "no")
    servers = {n: start(n, *flags) for n in PORTS}
    got = {}
    for i in range(rounds):
        for label, options, tests in RUNS[part]:
            for name in sorted(PORTS, reverse=i % 2 == 0):
                servers[name][1].do(["flushall"])
                for test, r in bench(PORTS[name], options, tests).items():
                    if test.startswith("LPUSH (needed"):
                        continue
                    got.setdefault(label + test.split(" (")[0], {"redis": [], "bredis": []})[name].append(r)
    print("%-22s %28s %28s %7s %15s" % ("", "redis req/s (low-high)", "bredis req/s (low-high)", "ratio", "p99 ms r / b"))
    out = []
    for test, by in got.items():
        m = {n: [statistics.median(x[j] for x in by[n]) for j in range(3)] for n in by}
        span = lambda n: "%8d (%d-%dk)" % (m[n][0], min(x[0] for x in by[n]) / 1000, max(x[0] for x in by[n]) / 1000)
        print("%-22s %28s %28s %6.2fx %7.2f /%6.2f" % (test, span("redis"), span("bredis"), m["bredis"][0] / m["redis"][0], m["redis"][2], m["bredis"][2]))
        out.append([test, m["redis"], m["bredis"]])
    for p, c, d in servers.values():
        p.terminate(); p.wait(); shutil.rmtree(d)
    return out


def footprint(pid):
    """Megabytes in use. On macOS not the resident size: it compresses idle memory, which that leaves out."""
    if sys.platform == "linux":
        return int(re.search(r"Rss: +(\d+) kB", open("/proc/%d/smaps_rollup" % pid).read()).group(1)) * 1024 / 1e6
    text = subprocess.run(["footprint", "-f", "bytes", "-p", str(pid)], capture_output=True, text=True, check=True).stdout
    return int(re.search(r"Footprint: (\d+) B", text).group(1)) / 1e6


def memory():
    """Memory for a million items of each kind, on a fresh server each time."""
    KINDS = {
        "1M strings": lambda i: ["set", "key:%07d" % i, "value:%07d" % i],
        "1M hash fields": lambda i: ["hset", "h", "field:%07d" % i, "value:%07d" % i],
        "1M set members": lambda i: ["sadd", "s", "member:%07d" % i],
        "1M sorted members": lambda i: ["zadd", "z", i * 7919 % 1000003, "member:%07d" % i],
        "1M list items": lambda i: ["rpush", "l", "item:%07d" % i],
        "100k small hashes": lambda i: ["hset", "h:%06d" % (i // 10), "field%d" % (i % 10), "value:%07d" % i],
    }
    out = []
    for what, make in KINDS.items():
        row = []
        for name in PORTS:
            p, c, d = start(name, "--appendonly", "no")
            before = footprint(p.pid)
            for at in range(0, 1000000, 10000):
                b = bytearray()
                for i in range(at, at + 10000):
                    words = [str(w).encode() for w in make(i)]
                    b += b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words)
                c.s.sendall(b)
                for _ in range(10000):
                    c.read()
            row.append(footprint(p.pid) - before)
            p.terminate(); p.wait(); shutil.rmtree(d)
        print("%-20s redis %6.0f MB   bredis %6.0f MB   %.2fx" % (what, row[0], row[1], row[1] / row[0]))
        out.append([what, *row])
    return out


began = time.time()
result = memory() if part == "memory" else speed()
print("%.0f s" % (time.time() - began))
if os.environ.get("BENCH_JSON"):
    json.dump(result, open(os.environ["BENCH_JSON"], "w"))
