"""The load tests W1 to W9, on 12 nodes of Kong.
usage: [KONG_IMAGE=kong:3.9.5] [WR_KEEP=<folder>] [WR_KUBE=<namespace>] load.py [case ...]
       load.py judge <case> <folder>     judges the raw lines kept in that folder once more, without a Kong

Judged by what the guests saw, one line for each request (crowd.lua). Three figures come from elsewhere: `serving` in W7 from the
metrics of the nodes, the count of numbers given out in W3 and W5 from Redis. A case runs alone: the machine carries 12 nodes and the crowd.
The rate is 100 people a second. The thresholds:
W1 95-105% of the rate in every window of 10 s while the queue is full.   W2 nobody is passed by someone who asked over 0.15 s later.
W3 10,000 people get in, no 5xx.   W4 1,000 people leave: nobody waits over 10 s longer.   W5 one user: at most one number on a node.
W6 40% leave and come back later, all in the same 10 s: at most 325% of the rate.   W7 Redis dies, is wiped, fails over: a pass still works, the
number served never goes back, and W1 holds afterwards.   W8 nodes come and go: no number twice.   W9 every false pass is refused.
"""
import base64
import bisect
import collections
import hashlib
import hmac
import http.client
import itertools
import json
import os
import pathlib
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "e2e"))
from claims import PROMETHEUS, open_queue  # noqa: E402
from crowd import Person, state  # noqa: E402
from faults import primary  # noqa: E402
from rig import KONG, Rig, claims, eq, main, until  # noqa: E402

if os.environ.get("WR_KUBE"):       # pods in that namespace instead of containers on this machine
    from kube import KubeRig as Rig  # noqa: E402,F811

RATE, NODES, PROCESSES = 100, ["k%d" % i for i in range(1, 13)], 4
ORDER = 0.15            # W2, from request to request of the people: a lot of 0.1 s, a trip to Redis, the way to Kong and its work
# A trip to Redis, only reported: one small script at Redis, from the network of the nodes, about every 10 ms while the people ask for their numbers.
TRIPS = """local red = require("resty.redis"):new(); red:set_timeouts(2000, 2000, 2000)
assert(red:connect(arg[1], 6379)); assert(red:auth(arg[2])); ngx.sleep(math.max(0, arg[3] - ngx.now()))
while ngx.now() < arg[4] + 0 do
  ngx.update_time(); local from = ngx.now(); assert(red:eval("return redis.call('TIME')", 0)); ngx.update_time(); print(ngx.now() - from); ngx.sleep(0.01)
end"""
Line = collections.namedtuple("Line", "sent done name node method path status reason g n nb after passed")


class Load:
    def __init__(self, rig, nodes):
        self.rig, self.version, self.jobs = rig, 0, []
        rig.run("clients", KONG, "tail", "-f", "/dev/null")
        self.balance(nodes)

    def balance(self, nodes):
        """The load balancer sends to these nodes from now on (within 0.25 s)."""
        self.version += 1
        self.rig.put("nodes-%d" % self.version, "".join("%s %s\n" % (n, self.rig.ip(n)) for n in nodes))

    def go(self, people):
        """people: dicts for crowd.lua, without the token. They live in PROCESSES processes."""
        names = [p["name"] for p in people]
        eq(len(set(names)), len(names), "names")
        self.people = {p["name"]: p["at"] for p in people}
        self.rig.put("people", "".join(json.dumps({**p, "token": self.rig.bearer(p["name"]).split()[1]}) + "\n" for p in people))
        for i in range(PROCESSES):
            self.jobs.append(self.rig.job("clients", i, "resty", "-c", "16384", "/w/spec/waiting-room/load/crowd.lua", "/rig/people", "/rig", str(i), str(PROCESSES)))

    def end(self, timeout, cut=False):
        """-> every request, by the time it was sent. cut: a worker is killed, so nginx may say that a connection was reset."""
        until = time.time() + timeout
        try:
            codes = [j.wait(max(0.1, until - time.time())) for j in self.jobs]
        except subprocess.TimeoutExpired:
            for j in self.jobs:
                j.kill()
            raise AssertionError("some guests were still at it after %d s" % timeout)
        said = [x for i in range(PROCESSES) for x in (self.rig.dir / ("err-%d" % i)).read_text().splitlines()
                if not (cut and "recv() failed (104: Connection reset by peer)" in x)]
        eq((codes, said), ([0] * PROCESSES, []), "the processes of the crowd")
        out = [self.rig.dir / ("out-%d" % i) for i in range(PROCESSES)]
        if os.environ.get("WR_KEEP"):       # a folder for the raw lines, to look into a figure afterwards
            for i, f in enumerate(out):
                shutil.copy(f, pathlib.Path(os.environ["WR_KEEP"]) / ("%s-%d.tsv" % (self.rig.id, i)))
        lines = read(out)
        began = {}
        for x in lines:
            began.setdefault(x.name, x.sent)
        eq(set(began), set(self.people), "people who asked")
        late = max(t - self.people[n] for n, t in began.items())
        eq(late < 0.5, True, "somebody asked for the first time %.1f s late" % late)
        return lines


def keep(rig, **facts):
    if os.environ.get("WR_KEEP"):
        (pathlib.Path(os.environ["WR_KEEP"]) / (rig.id + ".json")).write_text(json.dumps(facts))


def read(files):
    lines = [Line(*raw.split("\t")) for f in files for raw in f.read_text().splitlines()]
    return sorted(x._replace(sent=float(x.sent), done=float(x.done), status=int(x.status)) for x in lines)


def kongs(rig, nodes, redis=None, **queue):
    config = rig.config(redis or rig.redis(), queue={"admit_rate": RATE, "claim_window": 120, **queue}, everywhere=[PROMETHEUS])
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda n: rig.kong(n, config, workers=1), nodes))
    open_queue(rig, nodes)
    return config


def admitted(lines):
    """name -> when the pass came"""
    out = {}
    for x in lines:
        if x.passed == "pass":
            out.setdefault(x.name, x.done)
    return out


def holders(lines):
    """(g, n) -> names"""
    out = collections.defaultdict(set)
    for x in lines:
        if x.n != "-":
            out[x.g, x.n].add(x.name)
    return out


def check(lines, names, only_200=True):
    """What holds in every case: all in, no number held by two."""
    eq(sorted(set(names) - set(admitted(lines)))[:5], [], "people who never came in")
    held = holders(lines)
    eq([(k, sorted(v)) for k, v in held.items() if len(v) > 1][:5], [], "numbers held by two people")
    # A pass shows no number, so people who never wait prove nothing about numbers.
    seen = len({n for v in held.values() for n in v} & set(names))
    eq(seen > 0.9 * len(names), True, "people whose number was seen: %d of %d" % (seen, len(names)))
    if only_200:
        eq(dict(collections.Counter((x.method, x.path, x.status, x.reason) for x in lines if x.status != 200)), {}, "answers other than 200")


def windows(times, since, until, rate=RATE):
    """The fewest and the most people in any window of max(10 s, 200 / rate), in percent of the rate."""
    width = max(10, 200 / rate)
    eq(until - since > 2 * width, True, "time enough for windows: %.1f s" % (until - since))
    times = sorted(t for t in times if since <= t <= until)
    before, upto = lambda t: bisect.bisect_left(times, t), lambda t: bisect.bisect_right(times, t)
    # One end of every window is open. The count changes only where somebody enters or leaves, so these windows hold every extreme.
    inside = [t for t in times if t - width >= since]
    most = max([before(since + width)] + [upto(t) - upto(t - width) for t in inside])
    fewest = min([before(since + width), len(times) - upto(until - width)] + [before(t) - before(t - width) for t in inside])
    return fewest * 100 / width / rate, most * 100 / width / rate


def full_until(times):
    """The rate can be kept only while the queue is full. The last 100 people (1 s of the rate) ask again at random moments up to 1 s apart."""
    return times[-1 - RATE]


def speed(lines):
    took = sorted(x.done - x.sent for x in lines)
    return "%d requests, half within %.0f ms, 99%% within %.0f ms, slowest %.0f ms%s" % (
        len(lines), took[len(took) // 2] * 1000, took[len(took) * 99 // 100] * 1000, took[-1] * 1000, "" if os.environ.get("WR_KUBE") else "; load of the machine %.0f" % os.getloadavg()[0])


def full():
    """W1, W2, W3: 10,000 people within 2 s."""
    with Rig() as rig:
        kongs(rig, NODES)
        load, first = Load(rig, NODES), rig.now() + rig.lead + 15
        people = [{"name": "p%d" % i, "at": first + i / 5500, "act": "enter"} for i in range(10000)]     # 1.8 s: room for a late one
        load.go(people)
        rig.put("trips.lua", TRIPS)
        trips = [float(x) for x in rig.exec("clients", "resty", "/rig/trips.lua", rig.ip("redis"), rig.password, str(first), str(first + 2.2)).split()]
        lines = load.end(240)
        eq(int(state(rig)["tail"]), 10000, "numbers given out")
        keep(rig, trips=trips)
        return judge_full(lines, trips)


def judge_full(lines, trips):
    check(lines, ["p%d" % i for i in range(10000)])
    first, times = lines[0].sent, sorted(admitted(lines).values())
    _, high = windows(times, times[0], times[-1])
    low, _ = windows(times, times[0], full_until(times))
    # Order, by number: how long before this one somebody with a higher number had asked, and had been answered.
    # A pass at once comes without its number. Those are the lowest ones, before everybody who got a ticket; among them, the order is that of coming in, and nobody is passed in the same millisecond.
    wrong = last = 0
    asked = answered = float("inf")
    for x in sorted((x for x in lines if x.method == "POST"), key=lambda x: (1, -x.done, -x.sent) if x.n == "-" else (0, -int(x.n))):
        wrong, last = max(wrong, x.sent - asked), max(last, x.sent - answered)
        asked, answered = min(asked, x.sent), min(answered, x.done)
    eq(len(trips) > 50, True, "trips to Redis: %d" % len(trips))
    trip = max(trips)
    posts = [x.sent for x in lines if x.method == "POST"]
    note = "all 10,000 in after %.1f s (100 is perfect); windows of 10 s %.1f-%.1f%%; order: nobody passed by someone who asked more than %.3f s later, or more than %.2f s after the answer; a trip to Redis took %.3f s at most, %.3f s in the middle; all asked within %.3f s; %s" % (
        times[-1] - first, low, high, wrong, last, trip, sorted(trips)[len(trips) // 2], max(posts) - min(posts), speed(lines))
    eq(round(max(posts) - min(posts), 3) <= 2, True, "10,000 people within 2 s: " + note)
    eq(95 <= low and high <= 105, True, "W1: " + note)
    # The clock of the load gives whole milliseconds, so the limit is compared in those.
    eq(round(wrong, 3) <= ORDER and last < 0.005, True, "W2: " + note)
    return note


def no_shows():
    """W4: 1,000 people take a number and leave, 3,000 come after them."""
    with Rig() as rig:
        kongs(rig, NODES)
        load, first = Load(rig, NODES), rig.now() + rig.lead + 10
        people = [{"name": "ghost%d" % i, "at": first + i / 5000, "act": "ghost"} for i in range(1000)]
        real = [{"name": "p%d" % i, "at": first + 1.5 + i / 3000, "act": "enter"} for i in range(3000)]
        load.go(people + real)
        return judge_no_shows(load.end(150))


def judge_no_shows(lines):
    check(lines, ["p%d" % i for i in range(3000)])
    passed, first = admitted(lines), lines[0].sent
    unused = len({x.name for x in lines if x.name[0] == "g" and x.n != "-"} - set(passed))
    eq(unused > 900, True, "numbers nobody used: %d (the first few of the 1,000 come in at once, as the queue was empty)" % unused)
    times = sorted(at for name, at in admitted(lines).items() if name[0] == "p")
    gap = max(b - a for a, b in zip(times, times[1:]))
    # In an empty queue the first 50 (half a second of the rate) come in at once and the others at the rate.
    came = min(x.sent for x in lines if x.name[0] == "p")
    sent, number = {}, {}
    for x in lines:
        if x.name[0] == "p":
            sent.setdefault(x.name, x.sent)
            if x.n != "-":
                number[x.name] = int(x.n)
    order = sorted(sent, key=lambda name: number.get(name, 0))      # no number: in at once, so before the others
    extra = max(passed[name] - max(sent[name], came + max(0, k + 1 - RATE / 2) / RATE) for k, name in enumerate(order))
    note = "1,000 people gone, %d numbers nobody used: no real one waited more than %.2f s longer than in an empty queue (limit 10); the first in after %.1f s, the last after %.1f s, longest time with nobody coming in after that %.2f s; %s" % (
        unused, extra, times[0] - first, times[-1] - first, gap, speed(lines))
    eq(extra <= 1000 / RATE and gap < 1, True, "W4: " + note)
    return note


def one_user():
    """W5: one user asks for 1,000 numbers on 12 nodes."""
    with Rig() as rig:
        kongs(rig, NODES, admit_rate=0)
        load, first = Load(rig, NODES), rig.now() + rig.lead + 5
        token = rig.bearer("alone").split()[1]
        load.rig.bearer = lambda name: "Bearer " + token
        load.go([{"name": "try%d" % i, "at": first + i / 2000, "act": "ghost"} for i in range(1000)])
        lines = load.end(60)
        eq({x.status for x in lines} <= {200, 503}, True, "answers")
        held = {n: len({(x.g, x.n) for x in lines if x.node == n and x.n != "-"}) for n in NODES}
        eq(max(held.values()), 1, "numbers of one user on one node: %s" % held)
        eq(int(state(rig)["tail"]), 12, "numbers given out")
        return "%d POSTs of one user: %d numbers on 12 nodes, never two on one; %s" % (len(lines), sum(held.values()), speed(lines))


def come_back():
    """W6: 40% of 10,000 leave with their ticket and come back a minute later, all in the same 10 s."""
    with Rig() as rig:
        kongs(rig, NODES)
        load, first = Load(rig, NODES), rig.now() + rig.lead + 15
        people = [{"name": "p%d" % i, "at": first + i / 5000, "act": "leave" if i % 5 < 2 else "enter", "back": first + 60 + i % 1000 / 100} for i in range(10000)]
        load.go(people)
        return judge_come_back(load.end(400))


def judge_come_back(lines):
    check(lines, ["p%d" % i for i in range(10000)])
    first = lines[0].sent
    when = admitted(lines)
    _, high = windows(sorted(when.values()), first, max(when.values()))
    numbers = collections.defaultdict(set)
    for x in lines:
        if x.n != "-":
            numbers[x.name].add((x.g, x.n))
    eq([k for k, v in numbers.items() if len(v) > 1][:5], [], "people who lost their place")
    note = "4,000 of 10,000 came back in the same 10 s: all in with their first number, the last %.0f s after the first came; at most %.0f%% of the rate in 10 s (limit 325%%); %s" % (
        max(when.values()) - first, high, speed(lines))
    eq(high <= 325, True, "W6: " + note)
    return note


def workers(rig, node):
    return set(rig.exec(node, "pgrep", "-f", "^nginx: worker process", check=False).split())


def scale():
    """W8: 4 nodes, then 12, then 4 again; a worker killed and a reload on the way."""
    with Rig() as rig:
        config = kongs(rig, NODES[:4])
        load, first = Load(rig, NODES[:4]), rig.now() + rig.lead + 10
        # 1,000 at once and then as many as come in, for 90 s: there is always a queue, and numbers are given out during every change.
        people = [{"name": "p%d" % i, "at": first + max(0, i - 1000) / 100, "act": "enter"} for i in range(10000)]
        load.go(people)
        time.sleep(max(0, first + 10 - rig.now()))
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda n: rig.kong(n, config, workers=1), NODES[4:]))
        open_queue(rig, NODES[4:])
        load.balance(NODES)
        up = rig.now() - first
        time.sleep(10)
        killed, old = workers(rig, "k1"), workers(rig, "k2")
        eq((len(killed), len(old)), (1, 1), "workers of k1 and k2")
        rig.exec("k1", "kill", "-9", *killed)
        until("another worker on k1", lambda: workers(rig, "k1") and not workers(rig, "k1") & killed)
        rig.exec("k2", "kong", "reload")
        until("another worker on k2", lambda: workers(rig, "k2") - old)
        time.sleep(10)
        load.balance(NODES[:4])
        time.sleep(3)
        down = rig.now() - first
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(rig.quit, NODES[4:]))
        gone = rig.now() - first
        lines = load.end(240, cut=True)
        check(lines, [p["name"] for p in people], only_200=False)
        eq(down < 90, True, "people still came when the nodes left: %.0f s" % down)
        used = {n: sum(x.node == n for x in lines) for n in NODES}
        eq(min(used.values()) > 0, True, "requests by node: %s" % used)
        bad = collections.Counter((x.method, x.status, x.reason) for x in lines if x.status != 200)
        eq({x.status for x in lines} <= {200, 0}, True, "answers: %s" % dict(bad))      # 0: the killed worker had the request
        return "10,000 people, 12 nodes from %.0f s to %.0f s (gone at %.0f s), a worker killed, a reload: all in, no number held by two; other answers than 200: %s; %s" % (
            up, down, gone, dict(bad), speed(lines))


BUSY, COMING = 600, 330         # hpa: people with a pass who use the API for 150 s; seconds in which others come


def hpa():
    """W8 with the autoscaler of a cluster: 4 pods, 12 while people with a pass keep the API busy, 4 again; there is a queue all the time."""
    with Rig() as rig:
        rig.fleet(rig.config(rig.redis(), queue={"admit_rate": RATE, "claim_window": 120}), 4, 12, os.environ.get("WR_HPA_CPU", "100m"))
        load, first = Load(rig, ["kong"]), rig.now() + rig.lead + 15
        people = [{"name": "h%d" % i, "at": first, "act": "hold", "until": first + 150} for i in range(BUSY)]
        people += [{"name": "p%d" % i, "at": first + max(0, i - 1000) / RATE, "act": "enter"} for i in range(1000 + COMING * RATE)]
        load.go(people)
        counts, served = [], {}
        while rig.now() < first + COMING:
            began, ready, wanted = rig.now() - first, rig.ready(), rig.wanted()
            if not counts or counts[-1][1:] != (len(ready), wanted):
                if counts:
                    counts.append((look, *counts[-1][1:]))      # the last look before the change: it happened after that one began
                counts.append((round(rig.now() - first, 1), len(ready), wanted))
            look = round(began, 1)
            if len(ready) == 12 and not served and counts[-1][0] < rig.now() - first - 20:
                served = {p: sum(rig.served(p).values()) for p in ready}
            time.sleep(1)
        lines = load.end(240)
        keep(rig, counts=counts, served=served)
        return judge_hpa(lines, counts, served)


def judge_hpa(lines, counts, served):
    check(lines, ["h%d" % i for i in range(BUSY)] + ["p%d" % i for i in range(1000 + COMING * RATE)], only_200=False)
    times = sorted(admitted(lines).values())
    low, high = windows(times, times[0], full_until(times))
    # Who waits: from the answer with a ticket to the pass. The fewest of them from 2 s after the first person came until nobody else comes,
    # or until the last change was seen: every change of the number of pods is in that time, however late somebody looked.
    came, ticket = admitted(lines), {}
    for x in lines:
        if x.n != "-" and x.passed != "pass":
            ticket[x.name] = min(x.done, ticket.get(x.name, x.done))
    since, upto = lines[0].sent + 2, lines[0].sent + max(COMING, counts[-1][0] + 1)
    steady = [c[0] for c in itertools.takewhile(lambda c: c[1:] == counts[0][1:], counts)]
    # 10 s by the schedule of the crowd, and the first person came at most 0.5 s after it (Load.end): well after `since`.
    eq(steady[-1] > 10, True, "a look after 10 s that still saw the first pods: %s" % counts)
    now, waiting = 0, []
    for t, step in sorted([(t, 1) for t in ticket.values()] + [(came[n], -1) for n in ticket] + [(since, 0), (upto, 0)]):
        now += step
        if since <= t <= upto:
            waiting.append(now)
    waiting = min(waiting)
    note = "%d people; pods that were ready of those wanted, by second: %s; at least %d people waited all the time; windows of 10 s %.1f-%.1f%%; answers other than 200: %s; requests by pod at 12 pods: %s; %s" % (
        len(times), " ".join("%.0f:%d/%d" % tuple(c) for c in counts), waiting, low, high,
        dict(collections.Counter((x.method, x.status, x.reason) for x in lines if x.status != 200)), sorted(served.values()), speed(lines))
    sizes = [ready for _, ready, wanted in counts if ready == wanted]
    eq(waiting >= RATE and counts[-1][1] == counts[-1][2], True, "a full queue all the time, and the last change is over: " + note)
    eq(12 in sizes and sizes[0] == sizes[-1] == 4, True, "4, 12 and 4 pods while people came: " + note)
    eq(len(served) == 12 and min(served.values()) > 0, True, "every pod had requests: " + note)
    # A Kong that goes away gives this to those whose number was not yet asked for in Redis (batch.lua); they ask another one after 1 s.
    eq({(x.method, x.status, x.reason) for x in lines if x.status != 200} <= {("POST", 503, "unavailable")}, True, "answers: " + note)
    eq(95 <= low and high <= 105, True, "W1: " + note)
    return note


class Serving:
    """Reads the number being served on every node, about once a second: it must never go back."""

    def __init__(self, rig, nodes):
        self.rig, self.nodes, self.on, self.seen, self.back = rig, nodes, True, collections.defaultdict(list), []
        self.last = {}
        self.threads = [threading.Thread(target=self.read, args=(n,), daemon=True) for n in nodes]
        for t in self.threads:
            t.start()

    def read(self, node):
        while self.on:
            try:
                v = self.rig.metrics(node).get('serving{queue="loan"}')
            except (OSError, http.client.HTTPException):
                v = None
            if v is not None:
                if v < self.last.get(node, 0):
                    self.back.append((node, self.last[node], v))
                self.last[node] = v
                self.seen[node].append(self.rig.now())
            time.sleep(1)

    def end(self, there):
        """there: when Redis was back. What was read before proves nothing about the recovery."""
        self.on = False
        for t in self.threads:
            t.join(35)
        before, after = ({n: sum((t > there) == late for t in self.seen[n]) for n in self.nodes} for late in (False, True))
        eq(min(before.values()) > 5 and min(after.values()) > 20, True, "reads of serving before and after: %s %s" % (before, after))
        late = {n: min(t for t in self.seen[n] if t > there) - there for n in self.nodes}
        eq(max(late.values()) < 5, True, "seconds until serving was read again: %s" % late)
        eq(self.back[:5], [], "serving went back")


def away(kind, out, back):
    """W7: Redis is gone while 8,000 people wait and 100 with a pass use the API. out(rig), back(rig): takes it away, and is done when it is there again;
    back tells since when it may have been there."""
    with Rig() as rig:
        kongs(rig, NODES, rig.redis(kind))
        load, first = Load(rig, NODES), rig.now() + rig.lead + 15
        people = [{"name": "h%d" % i, "at": first - 5, "act": "hold", "until": first + 75} for i in range(100)]
        # 5,000 at once, then 75 a second for 40 s: numbers are asked for up to the moment Redis goes, while it is away, and after.
        people += [{"name": "p%d" % i, "at": first + (i / 4000 if i < 5000 else (i - 5000) / 75), "act": "enter"} for i in range(8000)]
        load.go(people)
        serving = Serving(rig, NODES)
        time.sleep(max(0, first + 20 - rig.now()))
        gone = rig.now()
        out(rig)
        there = back(rig)
        sure = rig.now()
        lines = load.end(300)
        serving.end(sure)
        keep(rig, gone=gone, there=there)
        return judge_away(lines, gone, there)


def judge_away(lines, gone, there):
    check(lines, ["h%d" % i for i in range(100)] + ["p%d" % i for i in range(8000)], only_200=False)
    api = [x for x in lines if x.path == "/api"]
    eq([x for x in api if x.status != 200][:5], [], "calls of the API with a good pass")
    eq(sum(gone < x.sent < there for x in api) > 100 * (there - gone), True, "calls of the API while Redis was away")
    eq({(x.status, x.reason) for x in lines if x.status != 200} <= {(503, "unavailable")}, True, "answers")
    times = sorted(admitted(lines).values())
    pause = max(b - a for a, b in zip(times, times[1:]) if b > gone)
    # Never too fast from the moment Redis went, so that no doubt about its return matters; as fast as before once the recovery is over (7.5 s, and 2 s to come back).
    _, high = windows(times, gone, times[-1])
    low, _ = windows(times, there + 9.5, full_until(times))
    note = "%s: Redis away for %.1f s, nobody came in for %.1f s, windows of 10 s: at least %.1f%% after the recovery, never over %.1f%%; 8,100 in, no number twice; %d calls with a pass, all 200; 503: %d; %s" % (
        KONG, there - gone, pause, low, high, len(api), sum(x.status == 503 for x in lines), speed(lines))
    eq(low >= 95 and high <= 105, True, "W7: " + note)
    return note


def alive(rig):
    until("redis", lambda: rig.cli("redis", "ping", password=rig.password) == "PONG")


def redis_dead():
    """The data is still there afterwards."""
    def back(rig):
        time.sleep(8)
        there = rig.now()
        rig.unpause("redis")
        alive(rig)
        return there
    return away("standalone", lambda rig: rig.pause("redis"), back)


def redis_empty():
    """All data is lost."""
    def back(rig):
        time.sleep(8)
        there = rig.now()
        rig.start("redis")
        alive(rig)
        return there
    return away("standalone", lambda rig: rig.kill("redis"), back)


def redis_failover():
    """The primary is killed, Sentinel takes another one."""
    old = []

    def out(rig):
        old.append(primary(rig))
        rig.kill(old[0], for_good=True)

    def back(rig):
        asked = []

        def new():
            asked.append(rig.now())
            return primary(rig) not in (None, old[0])
        until("a new primary", new, 30)
        return asked[-2] if len(asked) > 1 else asked[-1]       # it was not there yet when we asked before
    return away("sentinel", out, back)


STALLS = (0, 0.6, 1.2)


def stalls():
    """Not a threshold but a limit to know: after a silence of up to 1.5 s, Redis lets in at once those whose turn it was."""
    out = []
    for seconds in STALLS:
        with Rig() as rig:
            kongs(rig, NODES)
            load, first = Load(rig, NODES), rig.now() + rig.lead + 7
            people = [{"name": "p%d" % i, "at": first + i / 4000, "act": "enter"} for i in range(3600)]
            load.go(people)
            time.sleep(max(0, first + 12 - rig.now()))
            if seconds:
                rig.cli("redis", "client", "pause", str(int(seconds * 1000)), "ALL", password=rig.password)
            out.append(judge_stall(load.end(100), seconds))
    return "windows of 10 s when Redis stands still for " + ", ".join(out)


def judge_stall(lines, seconds):
    check(lines, ["p%d" % i for i in range(3600)])
    times = sorted(admitted(lines).values())
    _, high = windows(times, times[0], times[-1])
    low, _ = windows(times, times[0], full_until(times))
    eq(high <= 100 + 10 * seconds + 5, True, "Redis stood for %.1f s: %.1f%%" % (seconds, high))
    return "%.1f s: %.1f-%.1f%%" % (seconds, low, high)


def b64(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def sign(secret, body, **head):
    text = ".".join(b64(json.dumps(x).encode()) for x in ({"typ": "JWT", "alg": "HS256", "kid": "k1", **head}, body))
    return text + "." + b64(hmac.new(secret.encode(), text.encode(), hashlib.sha256).digest())


def false_passes():
    """W9: passes that are not good, at every node; the good one in between."""
    with Rig() as rig:
        kongs(rig, NODES)
        alice, bob = Person(rig, "alice", NODES), Person(rig, "bob", NODES)
        alice.enter()
        bob.enter()
        good, now = claims(alice.pass_token), int(time.time())
        head, body, mark = alice.pass_token.split(".")
        # Signed here with the real key: it is accepted, so what is refused below is refused for what it says.
        wrong = {
            "not a token": ("abc", "pass_invalid"),
            "another key": (sign("x" * 40, good), "pass_invalid"),
            "a changed signature": (".".join((head, body, ("B" if mark[0] == "A" else "A") + mark[1:])), "pass_invalid"),
            "a longer life under the old signature": (".".join((head, b64(json.dumps({**good, "exp": now + 9999}).encode()), mark)), "pass_invalid"),
            "no signature": (".".join((b64(b'{"typ":"JWT","alg":"none"}'), body, "")), "pass_invalid"),
            "over": (sign(rig.key, {**good, "iat": now - 1000, "exp": now - 60}), "pass_expired"),
            "of another user": (bob.pass_token, "pass_invalid"),
            "of another queue": (sign(rig.key, {**good, "q": "card"}), "pass_invalid"),
            "a ticket": (sign(rig.key, {**good, "typ": "wr-ticket", "g": "0" * 32, "n": 1}), "pass_invalid"),
        }

        def call(node, token):
            r = rig.ask(node, "GET", "/api", {**alice.login(), "X-Waiting-Room-Pass": token})
            return r.status, r.body.get("source"), r.body.get("reason")
        calls = [(what, n, *x) for _ in range(20) for n in NODES for what, x in wrong.items()]
        with ThreadPoolExecutor(24) as pool:
            eq({call(n, t)[0] for n in NODES for t in (alice.pass_token, sign(rig.key, good))}, {200}, "the good pass, and the same one signed here")
            got = list(pool.map(lambda c: call(c[1], c[2]), calls))
        bad = [(c[0], c[1], g) for c, g in zip(calls, got) if g != (403, "waiting-room", c[3])]
        eq(bad[:5], [], "passes that were not refused as they should")
        return "%d calls with %d kinds of false pass on 12 nodes: all 403 with the right reason" % (len(calls), len(wrong))


CASES = {f.__name__: f for f in (full, no_shows, one_user, come_back, scale, redis_dead, redis_empty, redis_failover, stalls, false_passes)}
if os.environ.get("WR_KUBE"):
    CASES["hpa"] = hpa


def judge(case, folder):
    runs = collections.defaultdict(list)
    for f in pathlib.Path(folder).glob("*.tsv"):
        runs[f.name.rsplit("-", 1)[0]].append(f)
    eq([len(v) for v in runs.values()], [PROCESSES] * (len(STALLS) if case == "stalls" else 1), "files of the crowd")
    kept = sorted((read(files), name) for name, files in runs.items())
    if case == "stalls":
        return ", ".join(judge_stall(lines, seconds) for (lines, _), seconds in zip(kept, STALLS))
    lines, name = kept[0]
    f = pathlib.Path(folder) / (name + ".json")
    facts = json.loads(f.read_text()) if f.exists() else {}
    return {"full": judge_full, "no_shows": judge_no_shows, "come_back": judge_come_back, "hpa": judge_hpa}.get(case, judge_away)(lines, **facts)


if __name__ == "__main__":
    if sys.argv[1:2] == ["judge"]:
        print(judge(*sys.argv[2:]))
    else:
        main(CASES, together=1)
