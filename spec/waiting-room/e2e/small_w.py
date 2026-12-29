"""T13.5: W1, W3, W4 and W6 on a small scale: 3 nodes, 50 people a second. usage: [KONG_IMAGE=kong:3.9.5] small_w.py [case ...]

It looks for faults. Its figures say nothing about the limits of W, which are for 12 nodes and 10,000 people.
"""
import collections
import time

from claims import PROMETHEUS
from crowd import Crowd, check_crowd, state
from faults import start
from rig import Rig, eq, main

RATE = 50


def windows(times, since, until, width=10):
    """The fewest and the most people who came in during 10 s, in percent of the rate."""
    counts = [sum(s <= t < s + width for t in times) for s in [since + i * 0.5 for i in range(int((until - since - width) * 2) + 1)]]
    return "%.0f-%.0f%%" % (min(counts) * 100 / width / RATE, max(counts) * 100 / width / RATE)


def no_faults(crowd):
    bad = collections.Counter((x.method, x.status, x.reason) for x in crowd.seen() if x.status != 200)
    eq(dict(bad), {}, "answers other than 200")


def no_shows():
    """1,000 people behind 70 numbers that nobody uses."""
    with Rig() as rig:
        nodes = ["k1", "k2", "k3"]
        start(rig, nodes, rig.config(rig.redis(), queue={"admit_rate": RATE}, everywhere=[PROMETHEUS]))
        ghosts, crowd = Crowd(rig, nodes, "ghost"), Crowd(rig, nodes)
        first = time.time()
        ghosts.add(70, act=lambda p: p.send("POST", "/queue"))
        ghosts.join(10)
        eq([(p.name, p.error, p.sent) for p in ghosts.people if p.error or [x[2] for x in p.sent] != [200]][:5], [], "people who take a number and leave")
        eq(float(state(rig)["tail"]), 70, "numbers before the crowd comes")
        crowd.add(1000, over=2)
        late = crowd.join(120)
        check_crowd(crowd, late, ghosts.people)
        no_faults(crowd)
        eq(float(state(rig)["tail"]), 1070, "numbers given out")
        eq([p.name for p in crowd.people if any(x.nb for x in p.numbers)][:5], [], "people who asked in time and were late")
        times = sorted(p.admitted_at for p in crowd.people)
        last = times[-1] - first
        eq(last < 1070 / RATE + 10, True, "the last one came in after %.1f s" % last)
        order = sorted((p for p in crowd.people if p.numbers), key=lambda p: p.numbers[0].n)
        turns = [p.admitted_at - first - p.numbers[0].n / RATE for p in order]
        return "1000 people behind 70 empty numbers: all in, the last after %.1f s (1070 / 50 = 21.4), each %.1f to %.1f s after the turn of a perfect queue, windows of 10 s %s, only 200s" % (
            last, min(turns), max(turns), windows(times, first + 3, first + 21))


def come_back():
    """W6: 40% leave with their ticket and come back within 10 s, when their turn has gone by."""
    with Rig() as rig:
        nodes, window = ["k1", "k2", "k3"], 60
        start(rig, nodes, rig.config(rig.redis(), queue={"admit_rate": RATE, "claim_window": window}, everywhere=[PROMETHEUS]))
        crowd, first = Crowd(rig, nodes), time.time()

        def leave(p):
            """Back at 45 to 55 s: the turn was before 21 s, so every slot is a late one, and none has gone for good."""
            p.take()
            p.sleep(max(0, first + 45 + (int(p.name[1:]) % 100) / 10 - time.time()))
            p.back_at = time.time()
            p.enter()

        def come(p):
            return leave(p) if int(p.name[1:]) % 5 < 2 else p.enter()
        crowd.add(1000, over=2, act=come)
        late = crowd.join(200)
        check_crowd(crowd, late)
        no_faults(crowd)
        back = [p for p in crowd.people if any(x.nb for x in p.numbers)]
        eq(len(back) > 300, True, "people who were late: %d" % len(back))
        eq({len({(x.g, x.n) for x in p.numbers}) <= 1 for p in crowd.people}, {True}, "nobody lost the place")
        times = [p.admitted_at for p in back]
        most = max(sum(s <= t < s + 10 for t in times) for s in times)
        return "%d of 1000 came back late: all in with their first number, each within %.0f s of coming back; at most %d of them in 10 s (%.0f%% of the rate), only 200s" % (
            len(back), max(p.admitted_at - p.back_at for p in back), most, most * 10 / RATE)


CASES = {f.__name__: f for f in (no_shows, come_back)}

if __name__ == "__main__":
    main(CASES, together=1)
