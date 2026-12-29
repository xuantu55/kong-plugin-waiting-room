# kinds: standalone cluster
"""The script on a real Redis against the Python model, number by number (T5.1, T5.2, T5.3, the restarts of T5.9).

The model runs as it is. Its class Redis is replaced by one that also sends every call to a real Redis; the two replies must be
equal, and so must the whole hash, every 20 calls, at every loss of data and at the end. No tolerance: both sides calculate
with doubles, and %.17g keeps every bit of a double. The reply of the script is never given to the model.

WR_CHAINS     chains of T5.1, shared by its three kinds (default 180; "Xong khi": 1200)
WR_FAILOVERS  chains of T5.2, one after the other on one pair of Redis (default 3; "Xong khi": 40)
WR_PROCS      processes for T5.1 and T5.3 (default 4)
WR_SEED       first seed (default 1), to repeat one chain that failed

What differs from the model, and how it is handled:
- time: the model starts near 0; both sides get BASE added, so the numbers are as large as real ones and never negative.
- generations: the model counts "g1", "g2"; Redis must take new_gen of the very call that made the queue. `names` keeps the pairs.
- run_id: T5.2 changes the primary for real. T5.1 has one server, so a loss of data puts back a copy of the hash (made by Redis)
  and overwrites its field `run`: to the script this is a hash written by another process.
- conflict and max_queue per call are not in the model: `cfg` rides along in its state, so it is lost and restored with it.
"""
import concurrent.futures as cf
import dataclasses
import itertools
import multiprocessing
import os
import pathlib
import random
import re
import secrets
import socket
import subprocess
import sys
import time
import traceback
import unittest

sys.dont_write_bytecode = True           # nothing may be written into sim/
ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "sim/waiting-room"))
import model  # noqa: E402
import test_model  # noqa: E402

KIND, ID = os.environ["WR_KIND"], os.environ["WR_ID"]
PORTS = {k: int(v) for k, v in (p.split("=") for p in os.environ["WR_PORTS"].split())}
CHAINS, FAILOVERS, PROCS, SEED = (int(os.environ.get(k, d)) for k, d in (
    ("WR_CHAINS", 180), ("WR_FAILOVERS", 3), ("WR_PROCS", 4), ("WR_SEED", 1)))
BASE = 1_800_000_000
CLOCK = "local t = redis.call('TIME'); local now = t[1] + t[2] / 1000000\n"
FIELDS = ("known", "tail", "late", "expired"), ("serving", "last", "wait", "up")      # whole numbers, doubles
ModelRedis = model.Redis


class Wrong(AssertionError):
    pass


class Wire:
    """RESP over a socket. `send` keeps a command and what to do with its answer; `flush` reads the answers, in order."""

    def __init__(self, port, password=None):
        for left in range(100, -1, -1):  # Docker opens a published port a little after the container starts
            try:
                self.sock = socket.create_connection(("127.0.0.1", port), 30)
                self.file, self.out, self.todo = self.sock.makefile("rb"), [], []
                if password:
                    self("AUTH", password)
                self("PING")
                break
            except (OSError, EOFError, RuntimeError):
                if not left:
                    raise
                time.sleep(0.1)
        self.run = re.search(r"run_id:(\w+)", self("INFO", "server")).group(1)

    def read(self):
        line = self.file.readline()
        if not line:
            raise EOFError("connection closed")
        kind, v = line[:1], line[1:-2]
        if kind == b"-":
            return RuntimeError(v.decode())
        if kind == b":":
            return int(v)
        if kind == b"+":
            return v.decode()
        n = int(v)
        if kind == b"*":
            return [self.read() for _ in range(n)]
        return None if n < 0 else self.file.read(n + 2)[:-2].decode("utf-8", "replace")

    def send(self, then, *args):
        parts = [str(x).encode() for x in args]
        self.out.append(b"*%d\r\n" % len(parts) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in parts))
        self.todo.append(then)
        if len(self.out) >= 100:
            self.flush()

    def flush(self):
        out, todo, self.out, self.todo = b"".join(self.out), self.todo, [], []
        if out:
            self.sock.sendall(out)
        answers = [self.read() for _ in todo]        # all of them first: a wrong one must not leave others unread
        for then, answer in zip(todo, answers):
            then(answer)

    def __call__(self, *args):
        got = []
        self.send(got.append, *args)
        self.flush()
        if isinstance(got[0], RuntimeError):
            raise got[0]
        return got[0]


def fine(answer):
    if isinstance(answer, Exception):
        raise Wrong("Redis: %s" % answer)


def place(wire, host):
    """A hash tag whose slot this server owns; every key of this process carries it."""
    for i in itertools.count():
        tag = "{wr:%s-%d-%d}" % (host, os.getpid(), i)
        try:
            wire("EXISTS", tag)
            return tag
        except RuntimeError as err:
            if not str(err).startswith("MOVED"):
                raise


class Both(ModelRedis):
    """The model, and next to it a real Redis that gets every call too."""
    source = wire = tag = None           # of this process
    made, limit, count, calls = [], 10**9, itertools.count(1), 0

    def __init__(self, p):
        super().__init__(p)
        self.real, self.names, self.trail, self.done, self.snaps = len(self.made) < self.limit, {}, "", 0, 0
        self.key = "wr:%s:%d" % (self.tag, next(self.count))
        if self.real:
            self.made.append(self)
            self.sha = self.wire("SCRIPT", "LOAD", self.source)

    @staticmethod
    def as_specified(p):
        """The script has constants of its own; the model can also run with others."""
        d = model.Params()
        return p.comp == "none" and all(getattr(p, k) == getattr(d, k) for k in (
            "headroom_s", "gap_max", "gap_recovers", "late_after", "recover", "count_max")) and not any(
            getattr(p, f.name) for f in dataclasses.fields(p) if f.name.startswith("bug_"))

    def other_process(self):
        """The hash comes from another process than the one that runs the script now."""
        self.wire.send(fine, "HSET", self.key, "run", "0" * 40)

    def script(self, now, r):
        if self.real and not self.as_specified(self.p):
            self.finish()
            self.real = False
        if not self.real:
            return super().script(now + BASE, r)
        if self.s is not None and self.s["run"] != self.run_id:
            self.other_process()
        p, new, before = self.p, secrets.token_urlsafe(16), self.s
        cfg = tuple(str(v) for v in (r.get("rate", p.rate), p.claim_window, p.max_queue, r.get("ticket_ttl", 14400)))
        numbers = tuple(map(float, cfg))
        gen = "" if r["gen"] is None else self.names.get(r["gen"], r["gen"])
        args = (gen, int(r.get("known", True)), r["serving"], r["tail"], r["late"], r["expired"], *cfg, r["take"], new,
                "%.17g" % (now + BASE + self.skew))
        res = super().script(now + BASE, r)
        if before is None and r["gen"] is None:
            self.names[res["gen"]] = new
        conflict = int(before is not None and before["cfg"] != numbers)
        self.s["cfg"] = numbers
        want = [self.names.get(res["gen"], res["gen"]), int(res["known"]), res["serving"], res["tail"], res["late"], res["expired"],
                int(res["recovering"]), conflict, res["first"], res["count"]]
        self.done += 1
        Both.calls += 1

        def then(got, no=self.done):
            if got != want or [type(v) for v in got] != [type(v) for v in want]:
                raise Wrong("call %d of %s\n  ARGV  %s\n  Redis %s\n  model %s\n  (gen known serving tail late expired recovering conflict "
                            "first count; all but gen are integer replies)" % (no, self.key, args, got, want))
        self.wire.send(then, "EVALSHA", self.sha, 1, self.key, *args)
        if self.done % 20 == 0:
            self.compare()
        return res

    def run_of(self, s):
        return self.wire.run

    def compare(self):
        """The whole hash, against the model as it is now."""
        s, want, no = self.s, {}, self.done
        if s is not None:
            want = {k: s[k] for group in FIELDS for k in group}
            want.update(gen=self.names.get(s["gen"], s["gen"]), run=self.run_of(s))
            want.update(("r:%d" % k, "%d:%d" % v) for k, v in s["ring"].items())
            want.update(("u:%d" % k, "%d:%d" % v) for k, v in s["seen"].items())

        def then(flat):
            fine(flat)
            got = dict(zip(flat[::2], flat[1::2]))
            if want and got.pop("cfg", None) is None:
                raise Wrong("no field cfg after call %d of %s" % (no, self.key))
            for group, form, turn in zip(FIELDS, (r"\d+", r"[-+.\de]+"), (int, float)):
                for k in group:
                    if k in got and re.fullmatch(form, got[k]):
                        got[k] = turn(got[k])
            if got != want:
                keys = [k for k in sorted(set(got) | set(want)) if got.get(k) != want.get(k)]
                raise Wrong("hash after call %d of %s: %s" % (no, self.key, "; ".join(
                    "%s is %r, model %r" % (k, got.get(k), want.get(k)) for k in keys[:12])))
        self.wire.send(then, "HGETALL", self.key)

    def snapshot(self, now, keep=3.0):
        if self.real and self.s is not None:
            self.snaps += 1
            self.s["copy"] = "%s:%d" % (self.key, self.snaps % 1000)      # far more than the model looks back
            self.wire.send(fine, "COPY", self.key, self.s["copy"], "REPLACE")
        super().snapshot(now, keep)

    def fail_over(self, now, lag, skew=0.0):
        if self.real:
            self.compare()
        super().fail_over(now, lag, skew)
        if self.real:
            self.wire.send(fine, *(("DEL", self.key) if self.s is None else ("COPY", self.s["copy"], self.key, "REPLACE")))
            self.compare()

    def wipe(self):
        super().wipe()
        if self.real:
            self.wire.send(fine, "DEL", self.key)

    def finish(self):
        if self.real:
            self.compare()
            self.wire.send(fine, "DEL", self.key, *("%s:%d" % (self.key, i) for i in range(min(self.snaps + 1, 1000))))
            self.wire.flush()


# -- T5.1 -----------------------------------------------------------------
def direct_calls(seed):
    """Calls made up one by one: several configs at once, numbers up to 10^15, steps of exactly 1.5 and 7.5 s, wild reports."""
    rng = random.Random(seed)
    rates = (0, .1, .3, 1, 7, 50, 333.3, 10000, round(rng.uniform(0, 10000), 3))
    configs = [dict(rate=rng.choice(rates), claim_window=rng.choice((30, 60, 120, 600, rng.randint(30, 600))),
                    max_queue=rng.choice((1, 10, 1000, 10**6))) for _ in range(rng.choice((1, 1, 2, 3)))]
    r = model.Redis(model.Params())
    exact = rng.random() < .5             # on this grid every difference of two times is exact
    now = float(rng.randint(0, 5000))
    base = rng.choice((0, 0, 10**6, 10**15))
    empty = dict(gen=None, known=False, serving=0, tail=0, late=0, expired=0)
    nodes = [dict(empty) for _ in range(rng.randint(1, 5))]
    if base:
        nodes[0].update(gen="S" * 22, known=True, serving=base, tail=base + rng.randint(0, 5000), late=base - 5, expired=base - 9)
    old, ttl = [dict(nodes[0])], rng.choice((600, 14400, 86400))
    sparse = rng.random() < .15
    for _ in range(rng.randint(100, 500)):
        x = rng.random()
        if x < .93:
            now += rng.choice((2, 4.75, 7.5) if sparse else (0, .25, .25, .25, .5, .5, .75, 1, 1.5)) if exact else \
                rng.random() * (6 if sparse else rng.choice((.05, .5, 1.5)))
        else:
            now += rng.choice((1.75, 5, 7.5, 7.75, 20, 45, 130, 710, -.25, -1, -1.5, -1.75, -20))
        now = max(now, 0.0)
        x = rng.random()
        if x < .01:
            r.wipe()
        elif x < .02:
            r.fail_over(now, rng.choice((0, .3, 1, 2)))
        elif x < .025:
            r.run_id += 1
        elif x < .03:
            nodes[rng.randrange(len(nodes))] = dict(empty)
        elif x < .2:
            r.snapshot(now)
        node = rng.choice(nodes)
        say, x = dict(node), rng.random()
        if x < .05:
            say = dict(rng.choice(old))
        elif x < .06:
            k = rng.choice(("tail", "serving"))
            say[k] += rng.choice((1, 40))
        elif x < .07:
            say["known"] = not say["known"]
        config = rng.choice(configs)
        r.p = dataclasses.replace(r.p, **config)
        res = r.script(now, dict(say, take=rng.choice((0, 0, 0, 1, 3, 40, 1000, 10**6)), claims={}, rate=config["rate"], ticket_ttl=ttl))
        if rng.random() < .8:
            same = node["gen"] == res["gen"]
            node.update((k, max(node[k], res[k]) if same else res[k]) for k in ("serving", "tail", "late", "expired"))
            node.update(gen=res["gen"], known=res["known"])
            old = (old + [dict(node)])[-40:]


KINDS = {"Chaos": lambda seed: test_model.Chaos.one(seed), "Storm": lambda seed: test_model.Storm.one(seed), "calls": direct_calls}


def setup(source):
    """Once in every process of the pool."""
    host = "locked" if KIND == "standalone" else random.SystemRandom().choice(sorted(PORTS))
    Both.source, Both.wire = source, Wire(PORTS[host], "test-only" if KIND == "standalone" else None)
    Both.tag = place(Both.wire, host)
    model.Redis = test_model.Redis = Both


def fresh(limit=10**9):
    """A broken chain leaves answers behind; the next one must not read them."""
    Both.made, Both.limit, Both.calls = [], limit, 0
    Both.wire.out, Both.wire.todo = [], []


def chain(kind, seed):
    fresh()
    try:
        KINDS[kind](seed)
        for r in Both.made:
            r.finish()
        return Both.calls, None
    except Exception as err:
        return Both.calls, "%s seed %d: %s" % (kind, seed, err if isinstance(err, Wrong) else traceback.format_exc())


# -- T5.3 -----------------------------------------------------------------
def single(name):
    """One case of the class Script. A case that makes thousands of equal queues has the first 25 checked on Redis."""
    fresh(limit=25)
    result = unittest.TestResult()
    try:
        test_model.Script(name).run(result)
        for _, text in result.errors + result.failures:
            return Both.calls, text
        for r in Both.made:
            r.finish()
        if not Both.calls or not result.testsRun:
            return 0, "no call reached Redis"
        # One case tries another F to show that it is too short: the script has no such setting.
        if sum(not r.real for r in Both.made) != (name == "test_a_step_of_the_clock_leaves_recovery_long_enough"):
            return Both.calls, "queues with other constants than the script: not the one that is known"
        return Both.calls, None
    except Exception as err:
        return Both.calls, str(err) if isinstance(err, Wrong) else traceback.format_exc()


# -- T5.2 -----------------------------------------------------------------
class Plan(ModelRedis):
    """First run, model only: when does each new primary stop hearing from the old one?"""
    last = None

    def __init__(self, p):
        super().__init__(p)
        Plan.last, self.cuts, self.same = self, [], False

    def fail_over(self, now, lag, skew=0.0):
        old = [t for t, _ in self.history if t <= now - lag]
        super().fail_over(now, lag, skew)
        self.cuts.append(old[-1] if old else None)
        # There are two servers and the model has a new process every time. A hash that went from A to B and back
        # to A without one call on B still has the run_id of A.
        self.same |= self.s is not None and (self.run_id - self.s["run"]) % 2 == 0


class Pair:
    """`plain` and `replica`, whichever is the primary now."""

    def __init__(self):
        self.hosts = ["plain", "replica"]
        self.wires = [Wire(PORTS[h]) for h in self.hosts]
        for w in self.wires:
            w("CONFIG", "SET", "repl-diskless-sync-delay", 0)

    def linked(self):
        """Until the replica has everything the primary has written up to now."""
        for _ in range(300):
            self.wires[0]("SET", "wr:pad", 1)
            if "state=online" in self.wires[0]("INFO", "replication") and self.wires[0]("WAIT", 1, 1000) == 1:
                return
            time.sleep(0.05)
        raise RuntimeError("the replica does not follow")

    def cut(self):
        self.linked()
        self.wires[1]("REPLICAOF", "NO", "ONE")

    def swap(self):
        self.hosts.reverse()
        self.wires.reverse()

    def follow(self):
        self.wires[1]("REPLICAOF", self.hosts[0], 6379)


class Failover(Both):
    pair = cuts = None

    def __init__(self, p):
        super().__init__(p)
        self.cuts, self.runs = list(Failover.cuts), {self.run_id: self.wire.run}

    def other_process(self):
        pass                              # it really is another one

    def run_of(self, s):
        return self.runs[s["run"]]

    def snapshot(self, now, keep=3.0):
        ModelRedis.snapshot(self, now, keep)
        if self.cuts and self.cuts[0] == now:
            self.compare()
            self.wire.flush()
            self.pair.cut()

    def fail_over(self, now, lag, skew=0.0):
        self.compare()                    # the old primary has worked on until now
        self.wire.flush()
        ModelRedis.fail_over(self, now, lag, skew)
        if self.cuts.pop(0) is None:      # nothing to keep: the new primary starts empty
            self.pair.cut()
            self.pair.wires[1]("DEL", self.key)
        self.pair.swap()
        Both.wire = self.pair.wires[0]
        self.runs[self.run_id] = self.wire.run
        self.compare()
        self.wire.flush()
        self.pair.follow()


def failovers(source, wanted):
    """Chains with at least one change of primary, one after the other. In a process of its own."""
    Both.source, pair, seed = source, Pair(), SEED - 1
    Both.tag, Failover.pair = place(pair.wires[0], "pair"), pair
    chains = calls = changes = passed = 0
    try:
        while chains < wanted:
            seed += 1
            model.Redis = Plan
            test_model.Chaos.one(seed)
            if not any(Plan.last.cuts) or Plan.last.same:
                passed += 1
                continue
            for w in pair.wires:
                w("SCRIPT", "LOAD", source)
            Both.wire, Failover.cuts, model.Redis = pair.wires[0], Plan.last.cuts, Failover
            fresh()
            test_model.Chaos.one(seed)
            for r in Both.made:
                r.finish()
            if Both.made[0].cuts:
                raise Wrong("%d changes of primary did not happen" % len(Both.made[0].cuts))
            chains, calls, changes = chains + 1, calls + Both.calls, changes + len(Failover.cuts)
        text = None
    except Exception as err:
        text = "Chaos seed %d: %s" % (seed, err if isinstance(err, Wrong) else traceback.format_exc())
    # The next file finds the rig as it was.
    plain, replica = (Wire(PORTS[h]) for h in ("plain", "replica"))
    plain("REPLICAOF", "NO", "ONE")
    replica("REPLICAOF", "plain", 6379)
    pair.hosts, pair.wires = ["plain", "replica"], [plain, replica]
    pair.linked()
    return "%d chains, %d changes of primary, %d calls, %d seeds passed over" % (chains, changes, calls, passed), text


# -- restarts -------------------------------------------------------------
def docker(*args):
    return subprocess.run(("docker",) + args, check=True, capture_output=True, text=True).stdout.strip()


def restarts(source):
    """A Redis of its own, because a restart gives a container another port. The runner removes it by its label."""
    name, out = ID + "-again", []
    image = docker("inspect", "-f", "{{.Config.Image}}", ID + "-plain")
    docker("run", "-d", "--label", "wr=" + ID, "--name", name, "-p", "127.0.0.1::6379", image, "redis-server", "--save", "")

    def wire():
        return Wire(int(docker("port", name, "6379").split("\n")[0].rsplit(":", 1)[1]))

    def call(w, now, gen="", known=0, tail=0, take=0, new=None):
        return w("EVAL", source, 1, "wr:{wr:again}", gen, known, 0, tail, 0, 0, 50, 120, 1000, 14400, take, new or secrets.token_urlsafe(16),
                 BASE + now)
    try:
        gens, runs = [], []
        for i in range(3):
            if i:
                docker("restart", "-t", "2", name)
            w, new = wire(), secrets.token_urlsafe(16)
            if w("DBSIZE"):
                raise Wrong("the restart kept the data")
            got = call(w, i, new=new)
            if got[0] != new:
                raise Wrong("start %d: gen is %r, new_gen was %r" % (i + 1, got[0], new))
            gens, runs = gens + [got[0]], runs + [w.run]
        if len(set(gens)) != 3 or len(set(runs)) != 3:
            raise Wrong("generations %s, processes %s" % (gens, runs))
        out.append(None)
    except Exception as err:
        out.append(str(err) if isinstance(err, Wrong) else traceback.format_exc())
    try:
        w = wire()
        w("FLUSHALL")
        for i in range(40):
            got = call(w, i / 4, gen="G" * 22, known=1, take=2)
        if got[6] != 0 or got[9] != 2:
            raise Wrong("the queue does not run before the restart: %s" % got)
        w("SAVE")
        docker("restart", "-t", "2", name)
        w = wire()
        after = call(w, 10, gen="G" * 22, known=1, tail=got[3], take=2)
        if after[0] != "G" * 22 or after[3] != got[3] or (after[6], after[9]) != (1, 0):
            raise Wrong("before %s, after %s: want the same queue, in recovery, no number given" % (got, after))
        if w("HGET", "wr:{wr:again}", "run") != w.run:
            raise Wrong("run is not the run_id of the new process")
        out.append(None)
    except Exception as err:
        out.append(str(err) if isinstance(err, Wrong) else traceback.format_exc())
    return out


# -- time of one call -----------------------------------------------------
def speed(source):
    """Time inside Redis, from its slow log, with both rings full."""
    host = "locked" if KIND == "standalone" else sorted(PORTS)[0]
    w = Wire(PORTS[host], "test-only" if KIND == "standalone" else None)
    key, sha = "wr:%s:speed" % place(w, host), w("SCRIPT", "LOAD", source)

    def call(now, take):
        w.send(fine, "EVALSHA", sha, 1, key, "G" * 22, 1, 0, 0, 0, 0, 50, 120, 100000, 14400, take, "N" * 22, "%.17g" % (BASE + now))
    for i in range(720):
        call(i, 60)
    w.flush()
    fields = w("HLEN", key)
    keep = [w("CONFIG", "GET", k)[1] for k in ("slowlog-log-slower-than", "slowlog-max-len")]
    w("CONFIG", "SET", "slowlog-max-len", 6000)
    w("CONFIG", "SET", "slowlog-log-slower-than", 20)       # at 0 it also logs every command inside the script
    w("SLOWLOG", "RESET")
    for i in range(5000):
        call(720 + i / 20, i % 4)
    w.flush()
    slow = sorted(e[2] for e in w("SLOWLOG", "GET", 6000) if e[3][0] == "EVALSHA")
    for k, v in zip(("slowlog-log-slower-than", "slowlog-max-len"), keep):
        w("CONFIG", "SET", k, v)
    w("SLOWLOG", "RESET")
    w("DEL", key)
    took = [0] * (5000 - len(slow)) + slow
    if fields != 731 or not took[4950]:
        return "", "%d fields, %d of 5000 calls took over 20 us: nothing measured" % (fields, len(slow))
    return "%d fields, 5000 calls: p50 %d us, p99 %d us, max %d us; 0 means under 20" % (fields, took[2500], took[4950], took[-1]), None


# -- all of it ------------------------------------------------------------
def load():
    """The string as Lua gives it, with the clock replaced."""
    image = os.environ.get("KONG_IMAGE") or "kong:3.9.1"
    lua = 'io.write("<<<" .. require("kong.plugins.waiting-room.script").source .. ">>>")'
    got = subprocess.run(("sh", "-c", '. "$1/spec/waiting-room/summary.sh"; root=$1; shift; in_kong "$root" "$@"', "sh", str(ROOT), "--label", "wr=" + ID,
                          image, "sh", "-c", 'tar -xf - -C /w && exec resty -I /w -e "$1"', "sh", lua), capture_output=True, text=True)
    found = re.search("<<<(.*)>>>", got.stdout, re.S)
    if not found:
        raise Wrong("no script: " + (got.stderr.strip().split("\n") or [""])[0])
    source = found.group(1)
    if source.count(CLOCK) != 1 or len(re.findall(r"""call\(\s*['"]time['"]""", source, re.I)) != 1:
        raise Wrong("the script must read the clock once, with exactly this line: " + CLOCK.strip())
    return source.replace(CLOCK, "local now = tonumber(ARGV[13])\n")


def main():
    began, ran, bad = time.time(), 0, 0

    def case(name, text, note=""):
        nonlocal ran, bad
        ran, bad = ran + 1, bad + bool(text)
        print("FAIL %s\n%s" % (name, text) if text else "ok   " + name + (" (%s)" % note if note else ""), flush=True)
    singles = unittest.TestLoader().getTestCaseNames(test_model.Script)
    try:
        source, broken = load(), None
    except Wrong as err:
        source, broken = None, str(err)
    case("T5.1 the script loads and has one clock line", broken)
    names = ["T5.1 " + k for k in KINDS] + ["T5.3 " + n for n in singles] + ["T5.1 speed"]
    if KIND == "standalone":
        names += ["T5.2 a real change of primary", "T5.9 a restart makes another generation", "T5.2 a restart that keeps the data opens recovery"]
    if broken:
        for name in names:
            case(name, "not run: " + broken)
    else:
        spawn = multiprocessing.get_context("spawn")
        with cf.ProcessPoolExecutor(PROCS, spawn, setup, (source,)) as pool, cf.ProcessPoolExecutor(1, spawn) as pair, \
                cf.ThreadPoolExecutor(1) as side:
            alone = KIND == "standalone"
            fails = pair.submit(failovers, source, FAILOVERS) if alone else None
            again = side.submit(restarts, source) if alone else None
            one = {n: pool.submit(single, n) for n in singles}
            each = max(1, -(-CHAINS // len(KINDS)))
            many = {k: [pool.submit(chain, k, SEED + i) for i in range(each)] for k in KINDS}
            for kind, jobs in many.items():
                got = [j.result() for j in jobs]
                wrong = [text for _, text in got if text]
                case("T5.1 " + kind, wrong and "%d of %d chains differ; the first:\n%s" % (len(wrong), each, wrong[0]),
                     "%d chains, %d calls" % (each, sum(n for n, _ in got)))
            for name, job in one.items():
                calls, text = job.result()
                case("T5.3 " + name, text, "%d calls" % calls)
            if alone:
                note, text = fails.result()
                case(names[-3], text, note)
                for name, text in zip(names[-2:], again.result()):
                    case(name, text)
        note, text = speed(source)        # last, when nothing else keeps Redis busy
        case("T5.1 speed", text, note)
    print("info %.0f s" % (time.time() - began))
    print("%d cases, %d failed, 0 pending" % (ran, bad))
    return bad > 0


if __name__ == "__main__":
    sys.exit(main())
