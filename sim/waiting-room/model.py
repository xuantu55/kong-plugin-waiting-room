"""Discrete-event model of the waiting-room v2 design (ticket number + now serving).

Virtual time only: nothing here measures real performance. It answers how numbers are
allocated, how `serving` moves, and what clients see, not how fast Kong or Redis is.
Python standard library only.
"""
import bisect
import copy
import hashlib
import heapq
import math
import random
from dataclasses import dataclass


@dataclass
class Params:
    rate: float = 50.0            # admit_rate, people per second
    nodes: int = 12
    workers: int = 4              # batchers per node (group commit runs per worker)
    headroom_s: float = 0.5       # serving may pass tail by max(1, rate * headroom_s)
    claim_window: float = 120.0   # s a turn stays valid
    max_queue: int = 1_000_000
    sync: float = 0.25            # s between timer syncs of one node
    gap_max: float = 1.5          # a longer silence is an outage: it gives this many s of turns, no more
    gap_recovers: bool = True     # and opens a recovery window
    late_after: float = 10.0      # s after which an unused turn is late: the longest poll gap; 0 = never
    late_hold: float = 10.0       # s a late guest's slot stays open
    recover: float = 7.5          # s without issuing after evidence of lost data: nodes reconnect within
                                  # 5 s, then one sync and one timed-out call may pass before they report,
                                  # and one step of the clock may take off count_max
    count_max: float = 0.5        # s of recovery one call may count down, however long the gap
    alloc: str = "group"          # group | block
    gap: float = 0.1              # group: min s between two takes of one worker
    block: int = 50               # block: numbers fetched ahead per node
    comp: str = "none"            # none | control | refund
    comp_max: float = 2.0         # serving speed is at most comp_max * rate
    redis_rtt: float = 0.002
    timeout: float = 1.5          # s after which a node gives up on a call and drops the connection
    quiet: float = 2.0            # s: Redis counts as lost once the newest answered call was made longer ago
    lose_reply: float = 0.0       # share of calls that run but whose reply never arrives
    slow_reply: float = 0.0       # share of calls whose reply takes up to `timeout`
    slow_call: float = 0.0        # share of calls that take up to `timeout`, part of it before the script runs
    # Deliberately broken variants, used to prove that the checks can fail.
    bug_node_advance: bool = False    # every call adds rate * sync, ignoring Redis time
    bug_no_max: bool = False          # nodes do not report what they have seen
    bug_no_tail_cap: bool = False     # serving runs on while nobody is queued
    bug_catch_up: bool = False       # an outage is caught up in one step
    bug_expire_unissued: bool = False # turns nobody holds yet grow old too
    bug_no_run_id: bool = False       # a change of primary goes unnoticed unless a node reports loss

    @property
    def headroom(self):
        return max(1.0, self.rate * self.headroom_s)


RING = 700    # slots of history: more than the longest claim_window, so the size never changes
SEEN = 20     # slots of the second ring, counted in seconds of handing out: more than late_after + LOOK
LOOK = 8      # slots searched back for a second without a call: more than `recover`


def slot(n, now, period):
    """When late number n may enter: one fixed moment per period, whenever and however often it asks."""
    k = math.floor(now / period)
    while True:
        h = int.from_bytes(hashlib.md5(b"%d:%d" % (n, k)).digest()[:4], "big") / 2**32
        if (k + h) * period >= now:
            return (k + h) * period
        k += 1


class Redis:
    """The state of one queue and the script that is the only writer."""

    def __init__(self, p):
        self.p, self.s, self.up, self.skew = p, None, True, 0.0
        self.history = []     # (time, state) for asynchronous replication
        self.gens = 0
        self.run_id = 1       # another process, another run_id: every promotion or restart changes it
        self.calls = 0
        self.recoveries = 0

    def snapshot(self, now, keep=3.0):
        self.history.append((now, copy.deepcopy(self.s)))
        while self.history and self.history[0][0] < now - keep:
            self.history.pop(0)

    def fail_over(self, now, lag, skew=0.0):
        old = [st for t, st in self.history if t <= now - lag]
        self.s = copy.deepcopy(old[-1]) if old else None
        self.skew = skew
        self.run_id += 1
        self.history.clear()

    def wipe(self):
        self.s = None

    def script(self, now, r):
        """r: gen, serving, late, expired, tail (highest seen by the node), take, claims {bin: n}, rate."""
        p = self.p
        self.calls += 1
        now += self.skew
        s = self.s
        rate = r.get("rate", p.rate)
        if p.bug_no_max:
            r = dict(r, gen=None, serving=0, late=0, expired=0, tail=0)
        # A generation is settled once a recovery has ended with it. A new one, made for a node that knew
        # nothing, is not: it never wins from a settled one, however often the data is lost.
        settled = r["gen"] is not None and r.get("known", True)
        if s is None:
            self.gens += 1
            s = self.s = dict(gen=r["gen"] or "g%d" % self.gens, known=settled,
                              serving=float(r["serving"]), expired=r["expired"], tail=r["tail"], late=r["late"],
                              last=now, wait=p.recover, up=0.0, ring={}, seen={}, claims={}, refund=0.0, run=self.run_id)
            self.recoveries += 1
        # What is left of a recovery is counted down by the time between calls, never by a deadline:
        # a step of the clock can then shorten it by count_max at most, and never cancel it.
        recovering = s["wait"] > 0
        if settled and recovering and not s["known"]:
            s.update(gen=r["gen"], known=True)
        gap = now - s["last"]
        reopen = False
        if r["gen"] == s["gen"] and (r["tail"] > s["tail"] or r["serving"] > math.floor(s["serving"])):
            for k in ("tail", "serving", "expired", "late"):
                s[k] = max(s[k], r[k])
            reopen = True
        elif s["run"] != self.run_id and not p.bug_no_run_id:
            reopen = True                    # a new primary: wait for every node to tell what it has seen
        elif gap < -p.gap_max:
            reopen = True                    # the clock stepped back: start counting from here
        elif gap > p.gap_max and p.gap_recovers and not p.bug_catch_up:
            # The calls of a recovery window may be further apart, or one slow node would never leave it.
            if not (recovering and gap <= p.recover):
                self.advance(s, now, rate, p.gap_max, r)
                reopen = True
        s["run"] = self.run_id
        if reopen:
            if not recovering:
                self.recoveries += 1
            s["last"], s["wait"] = now, p.recover
        elif recovering:
            s["wait"] -= min(p.count_max, max(0.0, gap))
        recovering = s["wait"] > 0
        for b, n in r["claims"].items():
            s["claims"][b] = s["claims"].get(b, 0) + n
        first = count = 0
        if recovering:
            s["last"] = max(s["last"], now)
        else:
            if not rate:                     # paused: nobody new may use the headroom of an idle queue
                s["tail"] = max(s["tail"], math.floor(s["serving"]))
            s["known"] = True                # from here on no other generation may take over
            dt = max(0.0, gap)
            if dt > p.gap_max and not p.bug_catch_up:
                dt = p.gap_max
            if p.bug_node_advance:
                dt = p.sync
            s["last"] = max(s["last"], now)  # a small step back must not be paid out twice
            self.advance(s, now, rate, dt, r)
            if r["take"]:
                count = min(r["take"], max(0, p.max_queue - (s["tail"] - math.floor(s["serving"]))))
                first = s["tail"] + 1
                s["tail"] += count
        self.expire(s, now, recovering)
        return dict(gen=s["gen"], known=s["known"], serving=math.floor(s["serving"]), expired=s["expired"],
                    late=s["late"], tail=s["tail"], recovering=recovering, first=first, count=count)

    def advance(self, s, now, rate, dt, r):
        p = self.p
        s["up"] += dt
        step = self.speed(s, now, rate) * dt
        if p.comp == "refund":
            extra = min(s["refund"], (p.comp_max - 1) * rate * dt)
            s["refund"] -= extra
            step += extra
        top = math.inf if p.bug_no_tail_cap else s["tail"] + max(1.0, rate * p.headroom_s)
        s["serving"] = max(s["serving"], min(s["serving"] + step, top))

    def expire(self, s, now, recovering):
        """`late` and `expired`: numbers issued AND served that long ago, from one entry per second.

        min() with tail matters: a number in the headroom is served before anybody holds it,
        so by serving alone it would be expired on the day it is issued.
        An entry holds the end of its second, so one more second back makes the age at least the
        limit. A second without a call has no entry, so the newest one up to LOOK s older counts.
        `expired` goes by the clock. `late` goes by `up`, the time for which turns were handed out:
        an outage or a recovery makes nobody late, however often it happens.
        """
        def ago(ring, size, sec, age):
            for k in range(sec - 1 - int(age), sec - 1 - int(age) - LOOK, -1):
                at, n = ring.get(k % size, (None, 0))
                if at == k:
                    return n
            return 0
        sec, up = math.floor(now), math.floor(s["up"])
        top = math.floor(s["serving"])
        old = s["expired"]
        s["ring"][sec % RING] = (sec, top if self.p.bug_expire_unissued else min(top, s["tail"]))
        s["seen"][up % SEEN] = (up, min(top, s["tail"]))
        if recovering:
            return
        s["expired"] = max(old, ago(s["ring"], RING, sec, self.p.claim_window))
        if self.p.late_after:
            s["late"] = max(s["late"], ago(s["seen"], SEEN, up, self.p.late_after))
        if self.p.comp != "none":
            # Bins are one second of numbers wide; drop the ones wholly expired.
            w = self.width()
            for b in range(old // w, s["expired"] // w):
                got = s["claims"].pop(b, 0)
                if self.p.comp == "refund":
                    s["refund"] += max(0, w - got)

    def width(self):
        return max(1, round(self.p.rate))

    def speed(self, s, now, rate):
        p = self.p
        if p.comp != "control":
            return rate
        w = self.width()
        # Share of turns that got claimed, from turns 3 to 13 s old: young ones are still coming in.
        sec = math.floor(now)
        (at_lo, lo), (at_hi, hi) = (s["ring"].get((sec - d) % RING, (None, 0)) for d in (13, 3))
        if at_lo != sec - 13 or at_hi != sec - 3 or hi // w - lo // w < 1:
            return p.rate
        bins = range(lo // w, hi // w)
        share = sum(min(w, s["claims"].get(b, 0)) for b in bins) / (len(bins) * w)
        v = p.rate * min(p.comp_max, 1 / max(share, 1e-9))
        return v


class Node:
    def __init__(self, sim, name):
        self.sim, self.name, self.alive = sim, name, True
        self.rate = sim.p.rate    # this node's config
        self.flying = {}          # batches whose reply is still out
        self.gen, self.serving, self.late, self.expired, self.tail = None, 0, 0, 0, 0
        self.cut_until = -math.inf  # this node cannot reach Redis before then
        self.known = False            # the generation is settled: see Redis.script
        self.recovering = True
        self.sent = self.heard = 0    # calls numbered as they were made; the last one answered
        self.answered = -math.inf     # when the newest call that got an answer was made
        self.since = 0                # calls up to this one were made before the news of a recovery or a
                                      # change of generation: they may have run before it, too
        self.claims = {}
        self.queue = [[] for _ in range(sim.p.workers)]
        self.busy = [False] * sim.p.workers
        self.next_take = [0.0] * sim.p.workers
        self.blocks, self.fetching = [], False
        self.back = 0             # times the serving seen by clients went backwards
        sim.at(sim.now + (sim.rng.random() * sim.p.sync if sim.now <= 0 else 0), self.tick)

    def report(self, take=0):
        claims, self.claims = self.claims, {}
        return dict(gen=self.gen, known=self.known, serving=self.serving, late=self.late, expired=self.expired, tail=self.tail,
                    take=take, claims=claims, rate=self.rate)

    def call(self, take, done):
        """The script runs half a round trip from now; the reply lands after the other half."""
        sim, half = self.sim, self.sim.p.redis_rtt / 2
        there = back_again = half
        if sim.p.slow_call and sim.rng.random() < sim.p.slow_call:
            whole = sim.rng.random() * sim.p.timeout
            there = sim.rng.random() * whole
            back_again = whole - there
        req = self.report(take)
        self.sent += 1
        no, made, waiting = self.sent, sim.now, [True]

        def land(res):
            if waiting:                           # answered or given up, whichever comes first
                waiting.clear()
                self.apply(req["gen"], res, done, no, made)
        sim.at(sim.now + sim.p.timeout + 1e-9, lambda: land(None))    # a reply right on the deadline still counts

        def run():
            res = sim.redis.script(sim.now, req) if sim.redis.up and sim.now >= self.cut_until else None
            back = back_again
            if res is None:
                for b, n in req["claims"].items():
                    self.claims[b] = self.claims.get(b, 0) + n
            elif sim.p.lose_reply and sim.rng.random() < sim.p.lose_reply:
                return                            # the script has run, but the node only sees its deadline pass
            elif sim.p.slow_reply and sim.rng.random() < sim.p.slow_reply:
                back = sim.rng.random() * sim.p.timeout
            sim.at(sim.now + back, lambda: land(res))
        sim.at(sim.now + there, run)

    def apply(self, asked_gen, res, done, no=math.inf, made=-math.inf):
        """asked_gen, made: the generation this node reported when it made the call, and the time it did."""
        if not self.alive:
            return
        broken = self.sim.p.bug_no_max
        if res is None:
            return done(None)
        # The time it was made, not the time it lands: a worker that froze may land an old answer much later.
        self.heard, self.answered = max(self.heard, no), max(self.answered, made)
        # A call made after the news ran after it. No order kept by Redis can replace this: Redis may lose it.
        after = no > self.since or broken
        if res["gen"] == self.gen and not broken:
            self.serving = max(self.serving, res["serving"])
            self.expired = max(self.expired, res["expired"])
            self.late = max(self.late, res["late"])
            self.tail = max(self.tail, res["tail"])
            if res["recovering"]:
                self.recovering, self.since = True, self.sent
            elif after:
                self.recovering = False
            self.known = self.known or res["known"]
        elif (res["known"] or not self.known) and after and no == self.heard and asked_gen == self.gen or broken:
            # A settled generation gives way to a settled one only: Redis would have taken this node's otherwise.
            if res["serving"] < self.serving:
                self.back += 1
            self.gen, self.serving, self.since = res["gen"], res["serving"], self.sent
            self.expired, self.late, self.tail = res["expired"], res["late"], res["tail"]
            self.known, self.recovering = res["known"], res["recovering"]
        else:
            res = None      # made before this node changed generation, or overtaken: about a queue that is gone
        done(res)

    def tick(self):
        if not self.alive:
            return
        self.call(0, lambda res: None)
        self.sim.at(self.sim.now + self.sim.p.sync, self.tick)

    def can_take(self):
        # Being wrong about Redis costs newcomers a wait or an early 503, never a number.
        return self.sim.now - self.answered <= self.sim.p.quiet and not self.recovering

    # -- requests ---------------------------------------------------------
    def enqueue(self, user):
        if not self.can_take():
            return user.refused()
        if self.sim.p.alloc == "block":
            return self.enqueue_block(user)
        w = user.rng.randrange(self.sim.p.workers)
        self.queue[w].append(user)
        self.kick(w)

    def kick(self, w):
        sim = self.sim
        if self.busy[w] or not self.queue[w]:
            return
        self.busy[w] = True
        sim.at(max(sim.now, self.next_take[w]), lambda: self.flush(w))

    def flush(self, w):
        sim = self.sim
        batch, self.queue[w] = self.queue[w], []
        self.next_take[w] = sim.now + sim.p.gap

        def done(res):
            self.busy[w] = False
            self.flying.pop(w, None)
            for i, u in enumerate(batch):
                if res and i < res["count"]:
                    u.ticket(self, res["gen"], res["first"] + i)
                else:
                    u.refused()
            self.kick(w)
        if self.alive:
            self.flying[w] = batch
            self.call(len(batch), done)
        else:
            for u in batch:
                u.refused()

    def enqueue_block(self, user):
        # Numbers whose turn is long over are thrown away, or the guest would be sent back at once.
        while self.blocks:
            b = self.blocks[0]
            b[1] = max(b[1], self.expired + 1)
            if b[0] == self.gen and b[1] <= b[2]:
                break
            self.blocks.pop(0)
        if sum(b[2] - b[1] + 1 for b in self.blocks) <= self.sim.p.block // 2 and not self.fetching:
            self.fetching = True

            def done(res):
                self.fetching = False
                if res and res["count"]:
                    self.blocks.append([res["gen"], res["first"], res["first"] + res["count"] - 1])
            self.call(self.sim.p.block, done)
        if not self.blocks:
            return self.sim.at(self.sim.now + 0.01, lambda: self.enqueue(user))
        b = self.blocks[0]
        b[1] += 1
        user.ticket(self, b[0], b[1] - 1)

    def poll(self, user):
        """Returns admitted | late | expired | waiting | unknown, and answers from memory only."""
        p, now = self.sim.p, self.sim.now
        if self.gen is None:
            return "unknown"
        if user.gen != self.gen:
            # While recovery is open the old generation may still come back.
            return "unknown" if self.recovering else "expired"
        if user.not_before is not None:
            # A re-signed ticket carries its own entry time and its own short window.
            if now < user.not_before:
                return "late"
            if now > user.not_before + p.late_hold:
                return "expired"
        elif user.n <= self.expired:
            return "expired"
        elif p.late_after and user.n <= self.late:
            user.not_before = slot(user.n, now, p.claim_window)
            return "late"
        if user.n <= self.serving or user.not_before is not None:
            if self.sim.p.comp != "none":
                b = user.n // self.sim.redis.width()
                self.claims[b] = self.claims.get(b, 0) + 1
            return "admitted"
        return "waiting"


class User:
    __slots__ = ("sim", "born", "arrived", "gen", "n", "first_n", "admitted", "fake", "away", "requeued",
                 "tries", "not_before", "polls", "direct", "asked", "rng")

    def __init__(self, sim, fake=False):
        self.sim, self.fake, self.born = sim, fake, sim.now
        self.arrived = self.gen = self.n = self.first_n = self.admitted = self.asked = None
        self.away, self.requeued, self.tries, self.polls, self.direct = None, 0, 0, 0, False
        self.not_before = None
        # Own random numbers, so that adding abandoned tickets does not change what real people do.
        sim.made[fake] += 1
        self.rng = random.Random(sim.seed * 100_000_007 + 2 * sim.made[fake] + fake)
        sim.users.append(self)
        self.ask()

    def ask(self):
        self.asked = self.sim.now
        self.sim.node(self.rng).enqueue(self)

    def refused(self):
        self.tries += 1
        self.sim.at(self.sim.now + self.rng.uniform(1, 2), self.ask)

    def ticket(self, node, gen, n):
        sim = self.sim
        self.gen, self.n = gen, n
        if self.first_n is None:
            self.first_n, self.arrived = n, self.asked
        sim.issued[(gen, n)] = sim.issued.get((gen, n), 0) + 1
        if self.fake:
            return
        self.look(node, True)

    def look(self, node=None, at_issue=False):
        sim = self.sim
        if self.away and sim.now >= self.away[0]:
            leave, back = self.away
            if sim.now < back:
                return sim.at(back, self.look)
        node = node or sim.node(self.rng)
        self.polls += 1
        sim.polls.append(sim.now)
        got = node.poll(self)
        if got == "admitted":
            self.admitted, self.direct = sim.now, at_issue
            sim.admissions.append(sim.now)
            return
        if got == "expired":
            self.requeued += 1
            self.not_before = None
            return sim.at(sim.now + 0.05, self.ask)
        if got == "late":
            return sim.at(self.not_before + self.rng.random() * sim.jitter, self.look)
        # The next look is at most 8.5 s away, so an obedient guest is back well before late_after.
        wait = math.inf
        if got == "unknown":
            wait = 1.0
        elif node.rate:     # also while Redis is away: those next in line must notice its return at once
            wait = (self.n - node.serving) / node.rate
        if wait > 8:
            wait = self.rng.uniform(7, 8.5)
        else:
            wait = max(wait, 0.5) + self.rng.random() * sim.jitter
        sim.at(sim.now + wait, self.look)


START = -2.5  # the plugin starts before the scenarios do, so its opening recovery is over at 5 s


class Sim:
    def __init__(self, p, seed=1, jitter=0.5):
        self.p, self.rng, self.now, self.jitter, self.seed = p, random.Random(seed), START, jitter, seed
        self.made, self.bursts, self.watched = {False: 0, True: 0}, 0, False
        self.heap, self.n = [], 0
        self.users, self.admissions, self.polls, self.issued = [], [], [], {}
        self.track = []           # (time, serving in Redis, tail)
        self.redis = Redis(p)
        self.all_nodes = []
        self.nodes = []
        for _ in range(p.nodes):
            self.add_node()
        self.snapshots = False

    def add_node(self):
        n = Node(self, len(self.all_nodes))
        self.all_nodes.append(n)
        self.nodes.append(n)

    def drop_node(self):
        n = self.nodes.pop()
        n.alive = False
        # Its clients see a broken connection and ask another node. Numbers already on the way are lost.
        for batch in n.queue + list(n.flying.values()):
            for u in batch:
                u.refused()
        n.queue, n.flying = [[] for _ in n.queue], {}

    def node(self, rng=None):
        return (rng or self.rng).choice(self.nodes)

    def at(self, t, fn):
        self.n += 1
        heapq.heappush(self.heap, (t, self.n, fn))

    def every(self, dt, fn, start=0.0):
        def go():
            fn()
            self.at(self.now + dt, go)
        self.at(start, go)

    def arrivals(self, rate, start, stop, make=None):
        """Poisson arrivals."""
        make = make or (lambda: User(self))

        def go():
            if self.now >= stop:
                return
            make()
            self.at(self.now + self.rng.expovariate(rate), go)
        self.at(start, go)

    def burst(self, n, at, over, fake=False):
        self.bursts += 1
        rng = random.Random(self.seed * 7919 + self.bursts)
        for _ in range(n):
            self.at(at + rng.random() * over, lambda: User(self, fake))

    def run(self, until):
        def watch():
            s = self.redis.s
            if self.redis.up and s:
                self.track.append((self.now, math.floor(s["serving"]), s["tail"]))
            if self.snapshots and self.redis.up:
                self.redis.snapshot(self.now)
        if not self.watched:
            self.watched = True
            self.every(0.1, watch, 0.05)
        while self.heap and self.heap[0][0] <= until:
            self.now, _, fn = heapq.heappop(self.heap)
            fn()
        self.now = until
        return self


# -- measurements ---------------------------------------------------------
def windows(times, start, stop, width=10.0, step=0.1):
    """Admissions in every window [t, t + width) that lies inside [start, stop]."""
    times = sorted(times)
    out, i, j, k = [], 0, 0, 0
    while start + k * step + width <= stop + 1e-9:
        a = start + k * step
        while i < len(times) and times[i] < a:
            i += 1
        j = max(i, j)
        while j < len(times) and times[j] < a + width:
            j += 1
        out.append(j - i)
        k += 1
    return out


def extremes(times, start, stop, width=10.0):
    """Exact fewest and most admissions in any window [t, t + width) inside [start, stop]."""
    times, end = sorted(times), stop - width
    if end < start:
        raise ValueError("span shorter than one window")
    inside = times[bisect.bisect_left(times, start):bisect.bisect_right(times, end)]
    left, right = bisect.bisect_left, bisect.bisect_right
    # The count only drops just after an admission leaves, and is at its peak just before that.
    at = [left(times, a + width) - left(times, a) for a in [start, end] + inside]
    after = [right(times, a + width) - right(times, a) for a in inside if a < end]
    return min(at + after), max(at + after)


def stranded(sim):
    """People who asked for a number over 10 s ago and never heard back."""
    return sum(u.n is None and u.asked < sim.now - 10 for u in sim.users)


def inversion(users):
    """Order of numbers against order of arrival: worst time jumped, worst places jumped."""
    got = [u for u in users if u.first_n is not None]
    got.sort(key=lambda u: u.first_n)
    rank = {id(u): i for i, u in enumerate(sorted(got, key=lambda u: u.arrived))}
    worst, latest = 0.0, 0.0
    for u in got:
        worst = max(worst, latest - u.arrived)
        latest = max(latest, u.arrived)
    places = max((abs(rank[id(u)] - i) for i, u in enumerate(got)), default=0)
    return worst, places


def stall(track, start, stop):
    """Longest time that serving did not move although people were waiting."""
    worst, since, last = 0.0, start, None
    for t, s, tail in track:
        if not start <= t <= stop:
            continue
        if last is None or s > last or s >= tail:
            since = t
        worst, last = max(worst, t - since), s
    return worst


def duplicates(sim):
    return sum(n - 1 for n in sim.issued.values() if n > 1)
