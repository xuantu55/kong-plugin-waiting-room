"""T6.1: every report and apply of the nodes in the model, done again by state.lua, number by number.

usage: run-workers.sh node_trace        WR_CHAINS=1000 for the full run (default 200): half Chaos, half Storm
Traces go straight from the model into node_replay.lua in the Kong image, through a pipe: nothing is stored.

Lines (time in whole microseconds, "-" for no generation):
  C chain                                     a new chain: all nodes are new
  B node t no | gen known serving tail late expired                               a call is made; what it reports
  A node t no | gen known serving tail late expired recovering first count | used
              | gen known recovering serving tail late expired sent heard since answered | redis_ok can_take
                                              a reply; is it used; what the node knows after it
  Q node t | redis_ok can_take                a guest asks for a number
  E lines                                     the end
"""
import base64
import collections
import functools
import hashlib
import multiprocessing
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(ROOT, "sim/waiting-room"))
import model  # noqa: E402
import test_model  # noqa: E402

SHARDS = 3
KINDS = {"Chaos": test_model.Chaos, "Storm": test_model.Storm}
# Kinds of events that the traces must contain, or they prove little.
WANTED = ("generation changed", "reply dropped", "recovery begins", "end of recovery not believed", "overtaken reply",
          "Redis lost", "number given")


def us(t):
    return round((t + 10) * 1e6)      # the model starts at -2.5 s


@functools.lru_cache(None)
def gen(name):
    return "-" if name is None else base64.urlsafe_b64encode(hashlib.md5(name.encode()).digest())[:22].decode()


class Recorder:
    """Wraps the methods of model.Node; the model itself stays as it is."""

    def __init__(self, out):
        self.out, self.lines, self.seen, self.ids = out, 0, collections.Counter(), {}
        self.real = {}
        for name in ("report", "apply", "can_take"):
            self.real[name] = getattr(model.Node, name)
            setattr(model.Node, name, self.method(name))

    def method(self, name):
        mine = getattr(self, name)
        return lambda node, *a, **k: mine(node, *a, **k)

    def write(self, *fields):
        self.lines += 1
        self.out.write(" ".join(map(str, fields)) + "\n")

    def chain(self, name):
        self.ids = {}
        self.write("C", name)

    def id(self, node):
        return self.ids.setdefault(node, len(self.ids) + 1)

    def flags(self, node):
        age = us(node.sim.now) - us(node.answered) if node.heard else None
        if age is not None and abs(age - 2_000_000) <= 1:
            self.seen["too close to 2 s"] += 1
            return "-", "-"
        ok = node.sim.now - node.answered <= node.sim.p.quiet
        self.seen["Redis there" if ok else "Redis lost"] += 1
        return int(ok), int(self.real["can_take"](node))

    def report(self, node, take=0):
        r = self.real["report"](node, take)
        self.write("B", self.id(node), us(node.sim.now), node.sent + 1, gen(r["gen"]), int(r["known"]),
                   r["serving"], r["tail"], r["late"], r["expired"])
        return r

    def apply(self, node, asked, res, done, no, made):
        if res is None:
            return self.real["apply"](node, asked, res, done, no, made)
        had, was, heard = node.gen, node.recovering, node.heard

        def applied(used):
            seen = self.seen
            seen["generation changed"] += node.gen != had and had is not None
            seen["reply dropped"] += used is None
            seen["recovery begins"] += node.recovering and not was
            seen["end of recovery not believed"] += used is not None and node.recovering and not res["recovering"]
            seen["overtaken reply"] += no < heard
            seen["number given"] += res["count"] > 0
            self.write("A", self.id(node), us(node.sim.now), no,
                       gen(res["gen"]), int(res["known"]), res["serving"], res["tail"], res["late"], res["expired"],
                       int(res["recovering"]), res["first"], res["count"], int(used is not None),
                       gen(node.gen), int(node.known), int(node.recovering), node.serving, node.tail, node.late, node.expired,
                       node.sent, node.heard, node.since, us(node.answered), *self.flags(node))
            done(used)
        self.real["apply"](node, asked, res, applied, no, made)

    def can_take(self, node):
        self.write("Q", self.id(node), us(node.sim.now), *self.flags(node))
        return self.real["can_take"](node)


def shard(job):
    """One generator and one container: (kind, seeds) -> events seen, lines, chains that differ, output."""
    kind, seeds = job
    box = subprocess.Popen(
        ["docker", "run", "--rm", "-i", "--label", "wr=" + os.environ["WR_ID"], "-v", os.environ["WR_FILES"] + ":/w:ro", os.environ["KONG_IMAGE"], "resty",
         "--shdict", "kong_waiting_room 10m", "-I", "/w", "/w/spec/waiting-room/script/node_replay.lua"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    rec = Recorder(box.stdin)
    try:
        for seed in seeds:
            rec.chain("%s-%d" % (kind, seed))
            KINDS[kind].one(seed)
        rec.write("E", rec.lines)
        box.stdin.close()
    except BrokenPipeError:
        pass                          # the replayer is gone; what it said tells why
    out = box.stdout.read()
    code = box.wait()
    last = out.strip().split("\n")[-1].split()
    good = code == 0 and last == ["replayed", str(rec.lines - 1), "0"]
    return kind, rec.seen, rec.lines, good, out


def main():
    each = max(SHARDS, int(os.environ.get("WR_CHAINS") or 200) // 2)
    # Chaos takes nearly all of the time, so every shard gets a part of both.
    jobs = [(kind, range(i, each, SHARDS)) for kind in KINDS for i in range(SHARDS)]
    with multiprocessing.get_context("spawn").Pool(SHARDS, maxtasksperchild=1) as pool:
        results = pool.map(shard, jobs, chunksize=1)
    bad, seen = 0, collections.Counter()
    for kind in KINDS:
        mine = [r for r in results if r[0] == kind]
        good = all(r[3] for r in mine)
        bad += not good
        print("%s T6.1 %d chains of %s, %d lines" % ("ok  " if good else "FAIL", each, kind, sum(r[2] for r in mine)))
        for r in mine:
            seen += r[1]
            if not r[3]:
                print(r[4].strip()[-2000:])
    missing = [w for w in WANTED if not seen[w]]
    bad += bool(missing)
    print("%s T6.1 the traces hold every kind of event%s" % ("FAIL" if missing else "ok  ", ": none of " + ", ".join(missing) if missing else ""))
    print("     " + ", ".join("%s %d" % (k, seen[k]) for k in sorted(seen)))
    print("%d cases, %d failed, 0 pending" % (len(KINDS) + 1, bad))
    sys.exit(bad > 0)


if __name__ == "__main__":
    main()
