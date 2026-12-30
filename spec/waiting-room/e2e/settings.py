"""T37: the settings of a queue change while people wait. usage: [KONG_IMAGE=kong:3.9.5] settings.py [case ...]

What people keep, and how fast they come in, as "Changing the settings" in the README says it.
"""
import collections
import copy
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from claims import PROMETHEUS
from crowd import Crowd, Person, check_crowd, state
from faults import start
from rig import Rig, eq, main, until
from smoke import TICKET

NODES = ["k1", "k2"]


class Serving:
    """Reads `serving` in Redis all the time -> the speed of the queue between two moments."""

    def __init__(self, rig):
        self.rig, self.on, self.seen, self.asked, self.key = rig, True, [], [], rig.queue_keys()[0]
        self.look()
        self.thread = threading.Thread(target=self.read, daemon=True)
        self.thread.start()

    def look(self):
        a = time.time()
        v = self.rig.cli("redis", "hmget", self.key, "serving", "tail", password=self.rig.password).split()
        self.seen.append(((a + time.time()) / 2, *map(float, v)))
        self.asked.append(a)

    def read(self):
        while self.on:
            self.look()
            time.sleep(0.2)

    def speed(self, since, until):
        part = [x for x in self.seen if since <= x[0] <= until]
        eq(len(part) > 1 and part[-1][0] - part[0][0] > 0.6 * (until - since), True, "enough readings in %.1f s: %d (is this machine too slow?)" % (until - since, len(part)))
        return (part[-1][1] - part[0][1]) / (part[-1][0] - part[0][0])

    def not_yet(self, n):
        """-> the last moment when this number was surely not called yet: Redis was asked after it, and said so."""
        return max((a for a, x in zip(self.asked, self.seen) if x[1] < n), default=self.asked[0])

    def end(self):
        self.on = False
        self.thread.join(10)
        self.look()


def one_number(people):
    eq([p.name for p in people if len({(x.g, x.n) for x in p.numbers}) > 1], [], "people who had to take a second number")


def conflicts(rig):
    return [rig.metrics(n)['config_conflict{queue="loan"}'] for n in NODES]


def rate():
    """5 people a second, then 20, one node after the other, then 5 again, then 50."""
    with Rig() as rig:
        redis = rig.redis()
        config = lambda r: rig.config(redis, queue={"admit_rate": r}, everywhere=[PROMETHEUS])
        start(rig, NODES, config(5))
        crowd, serving = Crowd(rig, NODES), Serving(rig)
        crowd.add(800, 2)           # at most 750 are called before `last`
        time.sleep(10)
        slow = time.time()
        rig.configure("k1", config(20))
        until("a node says that the settings differ", lambda: max(conflicts(rig)) == 1, 5)
        mixed = time.time()
        time.sleep(8)
        both = time.time()
        rig.configure("k2", config(20))
        fast = time.time()
        time.sleep(18)
        fall = time.time()
        for n in NODES:
            rig.configure(n, config(5))
        back = time.time()
        time.sleep(12)
        last = time.time()
        for n in NODES:
            rig.configure(n, config(50))
        until("the nodes agree again", lambda: conflicts(rig) == [0, 0], 40)        # it is told for 30 s after the last sign
        late = crowd.join(60)
        serving.end()
        check_crowd(crowd, late)
        one_number(crowd.people)
        eq([x for x in crowd.seen() if x.status != 200][:5], [], "answers other than 200")
        left = min(tail - v for t, v, tail in serving.seen if back < t <= last)     # `serving` goes a little past the tail
        eq(left > 0, True, "people not called yet when the measuring ended (0: the queue was empty before, so the last speed says nothing): %d" % left)
        speeds = [serving.speed(a, b) for a, b in ((slow - 6, slow), (mixed, both), (fast + 1, fall), (back + 1, last))]
        eq([0.9 < got / want < 1.1 for got, want in zip((speeds[0], *speeds[2:]), (5, 20, 5))], [True] * 3, "people a second at 5, 20 and 5: %s" % speeds)
        eq(5 < speeds[1] < 20, True, "people a second while one node has 5 and one 20: %.1f" % speeds[1])
        # Nobody comes in before their number is called, and nobody later than they were told to ask again: 8.5 s at most.
        gap = max(b - a for a, b in zip(serving.asked, serving.asked[1:]))
        eq(gap < 2, True, "seconds between two readings of Redis (is this machine too slow?): %.1f" % gap)
        # Who is let in at once never sees a number. Those are the numbers that nobody else holds, here in the order in which the people came in.
        came = {p.numbers[-1].n: p.admitted_at for p in crowd.people if p.numbers}
        at_once = sorted(p.admitted_at for p in crowd.people if not p.numbers)
        before, (_, called, after) = int(serving.seen[0][2]), serving.seen[-1]
        others = sorted(set(range(before + 1, int(after) + 1)) - set(came))
        eq((int(after) - before, len(others)), (800, len(at_once)), "numbers given out, and those that no ticket shows")
        came.update(zip(others, at_once))
        eq([n for n in came if n > called][:5], [], "numbers that came in and were never called")
        waited = {n: at - serving.not_yet(n) for n, at in came.items()}
        eq([x for x in waited.items() if x[1] < 0][:5], [], "numbers that came in before they were called, seconds")
        eq([x for x in waited.items() if x[1] > 8.5 + 3][:5], [], "numbers that came in too long after they were called, seconds")
        # So after a rise some hear late that it goes faster now, and come in with those after them, once.
        times = [p.admitted_at for p in crowd.people]
        most = lambda since, until: max(sum(a <= t < a + 10 for t in times) for a in [since + i * 0.5 for i in range(int((until - 10 - since) * 2) + 1)])
        up, down = most(mixed, fall), most(back + 1, last + 0.5)
        eq((up <= 200 * 1.4, down <= 50 * 1.25), (True, True), "the most people in 10 s after a rise to 20, and after the fall to 5: %d, %d" % (up, down))
        return "%s people a second at 5, 5 and 20, 20, 5; at most %d in 10 s after the rise, %d after the fall; 800 people, one number each, at most %.1f s after it was called; %d let in at once" % (
            ", ".join("%.1f" % s for s in speeds), up, down, max(waited.values()), len(at_once))


def numbers(rig, prefix, n):
    """n people come at once and go away with a ticket -> those who did not get in at once."""
    people = [Person(rig, prefix + str(i), NODES) for i in range(n)]
    with ThreadPoolExecutor(n) as pool:
        list(pool.map(lambda p: p.send("POST", "/queue"), people))
    heard = collections.Counter((x.status, x.reason) for p in people for x in p.log)
    people = [p for p in people if p.numbers]
    eq(len(people) >= n / 2, True, "people with a number: %d, answers %s" % (len(people), dict(heard)))
    for p in people:
        p.ticket = p.last
    return people


def window():
    """claim_window 120, then 30, then 120. Whose turn is open for longer than the new time loses it; an appointment stays."""
    with Rig() as rig:
        redis = rig.redis()
        config = lambda w: rig.config(redis, queue={"admit_rate": 20, "claim_window": w}, everywhere=[PROMETHEUS])
        start(rig, NODES, config(120))
        first = time.time()
        have = numbers(rig, "p", 80)
        booked, away = have[:-10], have[-10:]
        until("everybody's turn is more than 10 s ago", lambda: float(state(rig)["late"]) >= max(p.numbers[-1].n for p in have), 40, 0.5)
        for p in booked:
            r = p.poll()
            eq((r.status, r.body.get("status"), r.body.get("position")), (200, "waiting", 0), "the appointment of " + p.name)
        for n in NODES:
            rig.configure(n, config(30))
        changed = time.time()
        held = changed + 30         # from here on, their turns have been open for longer than the new time
        after = sorted(p.numbers[-1].nb for p in booked if p.numbers[-1].nb > held)
        eq(after != [], True, "appointments later than 30 s after the change")
        soon = [p for p in booked if changed + 2 < p.numbers[-1].nb <= after[:5][-1]]       # up to the fifth of them

        def come(p):
            time.sleep(max(0, p.numbers[-1].nb + 0.5 - time.time()))
            return p.name, p.poll().body.get("status"), p.log[-1].reason
        pool = ThreadPoolExecutor(len(soon))
        coming = [pool.submit(come, p) for p in soon]
        until("the shorter time holds", lambda: float(state(rig)["expired"]) >= max(p.numbers[-1].n for p in have), 45, 0.5)
        time.sleep(1)       # the nodes hear of it at their next call
        gone = lambda: {(p.poll().status, p.log[-1].reason) for p in away}
        eq(gone(), {(410, "ticket_expired")}, "turns that have been open for longer than 30 s")
        in_time = [x.result() for x in coming]
        eq([x for x in in_time if x[1] != "admitted"], [], "people who come to an appointment from before the change")
        for n in NODES:
            rig.configure(n, config(120))
        time.sleep(1)
        later = numbers(rig, "l", 80)
        until("their turns are over", lambda: float(state(rig)["late"]) >= max(p.numbers[-1].n for p in later), 40, 0.5)
        time.sleep(35)
        kept = {(p.poll().body.get("status"), p.log[-1].status) for p in later}
        eq(kept, {("waiting", 200)}, "turns that have been open for 45 of 120 s")
        eq(gone(), {(410, "ticket_expired")}, "turns that were lost before, with 120 s again")
        one_number([*have, *later])
        return "120 to 30 s: %d of %d turns lost, %d of %d appointments kept; 30 to 120 s: %d of %d turns still there after 45 s (%.0f s)" % (
            len(away), len(away), len(in_time), len(soon), len(later), len(later), time.time() - first)


def full():
    """max_queue below the number of those who wait, and ticket_ttl shorter: nobody who waits notices."""
    with Rig() as rig:
        redis = rig.redis()
        config = lambda **queue: rig.config(redis, queue={"admit_rate": 5, **queue}, everywhere=[PROMETHEUS])
        start(rig, NODES, config())
        crowd = Crowd(rig, NODES)
        crowd.add(200, 1)
        time.sleep(3)
        for n in NODES:
            rig.configure(n, config(max_queue=50, ticket_ttl=600))
        time.sleep(1)
        new = [Person(rig, "new%d" % i, NODES) for i in range(6)]
        eq({(p.send("POST", "/queue").status, p.log[-1].reason) for p in new}, {(503, "queue_full")}, "newcomers with 180 people before them and room for 50")
        more = Crowd(rig, NODES, "more")
        more.add(20, 1)
        late = crowd.join(80)
        check_crowd(crowd, late, more.people)
        one_number(crowd.people)
        eq([x for x in crowd.seen() if x.status != 200][:5], [], "answers other than 200 for those who had a number")
        check_crowd(more, more.join(60), crowd.people)
        eq({(x.status, x.reason) for x in more.seen()} - {(200, None)}, {(503, "queue_full")}, "what newcomers hear")
        told = [next(e["position"] for e in p.events if e["type"] == "waiting") for p in more.people if p.numbers]
        # At most 50 in Redis, and a node counts from what it knew up to 0.5 s ago. 20 people ask once in 8 s, so soon one of them finds room.
        eq(20 <= max(told) <= 55, True, "the last place that a newcomer got, with room for 50: %d" % max(told))
        return "200 people keep their numbers with room for 50 only; newcomers hear queue_full, then get places up to %d" % max(told)


def address():
    """The same Redis under another address, one node after the other: the queue is in Redis, so it goes on."""
    with Rig() as rig:
        other = rig.slow()          # a proxy in front of the same Redis; here it slows nothing down
        config = lambda redis: rig.config(redis, queue={"admit_rate": 10}, everywhere=[PROMETHEUS])
        start(rig, NODES, config({**other, "host": "redis"}))
        crowd = Crowd(rig, NODES)
        crowd.add(200, 1)
        time.sleep(4)
        for n in NODES:
            rig.configure(n, config(other))
            changed = time.time()
            time.sleep(3)
        late = crowd.join(60)
        check_crowd(crowd, late)
        one_number(crowd.people)
        after = sum(p.admitted_at > changed for p in crowd.people if p.numbers)
        eq(after >= 50, True, "people who came in after the change: %d" % after)
        heard = collections.Counter((x.status, x.reason) for x in crowd.seen() if x.status != 200)
        eq(set(heard) <= {(503, "unavailable")}, True, "answers other than 200: %s" % dict(heard))
        return "200 people keep their numbers, %d come in after the change; %d answers of %d were 503" % (after, sum(heard.values()), len(crowd.seen()))


def other():
    """The whole configuration comes again every second, with changes elsewhere: a new service, and other names for those of the queue, so its plugins get another id each time."""
    with Rig() as rig:
        config = rig.config(rig.redis(), queue={"admit_rate": 10}, everywhere=[PROMETHEUS])
        start(rig, NODES, config)
        crowd, serving = Crowd(rig, NODES), Serving(rig)
        crowd.add(400, 1)
        until("people are inside", lambda: sum(bool(p.pass_token) for p in crowd.people) >= 10, 15)
        ids = lambda: {p["id"] for p in rig.ask("k1", "GET", "/plugins", port=8001).body["data"] if p["name"] == "waiting-room"}
        first = ids()
        users, pushing, calls, seen = [p for p in crowd.people if p.pass_token][:10], threading.Event(), [], []
        pushing.set()

        def push(node):
            """-> how often"""
            for i in range(1, 1000):
                if not pushing.is_set():
                    return i - 1
                new, at = copy.deepcopy(config), time.time()
                for s in new["services"]:
                    s["name"] += "-%d" % i
                new["services"].append({"name": "more", "url": "http://backend:9000", "routes": [{"name": "more", "paths": ["/more%d" % i]}]})
                rig.configure(node, new)
                time.sleep(max(0, at + 1 - time.time()))

        def call(p):
            while pushing.is_set():
                calls.append(p.api())
                time.sleep(0.1)
        with ThreadPoolExecutor(len(NODES) + len(users)) as pool:
            since = time.time()
            pushes, others = [pool.submit(push, n) for n in NODES], [pool.submit(call, p) for p in users]
            try:
                while time.time() < since + 25:
                    seen += conflicts(rig)
                    time.sleep(1)
                end = time.time()
            finally:
                pushing.clear()
            pushes = [x.result() for x in pushes]
            [x.result() for x in others]
        late = crowd.join(60)
        serving.end()
        check_crowd(crowd, late)
        one_number(crowd.people)
        eq(first & ids(), set(), "plugins that kept their id")
        eq(min(pushes) >= 15, True, "configurations for each node: %s (is this machine too slow?)" % pushes)
        speed = serving.speed(since, end)
        eq(9.5 <= speed <= 10.5, True, "people a second in the meantime: %.2f" % speed)
        eq({(x.path, x.status) for x in crowd.seen()}, {("/queue", 200), ("/api", 200)}, "answers")
        eq(set(seen), {0}, "config_conflict")
        eq([l for n in NODES for l in rig.logs(n).splitlines() if "waiting-room" in l and ("[warn]" in l or "[error]" in l)][:3], [], "lines of the plugin in the logs")
        return "%s configurations, %.1f people a second, %d answers of the queue and %d of the API, all 200" % (pushes, speed, len(crowd.seen(path="/queue")), len(calls))


def moved():
    """Another key_prefix is another queue: who waits starts again, by themselves, and passes stay good. Another name ends the passes too."""
    with Rig() as rig:
        redis = rig.redis()
        config = lambda prefix, rate=10, **name: rig.config({**redis, "key_prefix": prefix}, queue={"admit_rate": rate, **name}, door=name, everywhere=[PROMETHEUS])
        start(rig, NODES, config("one"))
        crowd = Crowd(rig, NODES)
        crowd.add(200, 1)
        time.sleep(6)
        inside = [p for p in crowd.people if p.pass_token]
        eq(20 <= len(inside) <= 150, True, "people inside before the change: %d" % len(inside))
        for n in NODES:
            rig.configure(n, config("two"))
        eq({p.api() for p in inside}, {(200, None)}, "calls with a pass from before the change")
        late = crowd.join(90)
        check_crowd(crowd, late)
        eq({(x.status, x.reason) for x in crowd.seen(path="/queue")} - {(200, None)} <= {(410, "ticket_expired"), (503, "unavailable")}, True,
           "what people hear: %s" % {(x.status, x.reason) for x in crowd.seen(path="/queue")})
        again = [p for p in crowd.people if len({x.g for x in p.numbers}) > 1]
        eq(len(again) >= 20, True, "people who took a new number: %d" % len(again))
        # Back to the first place, where k2 already keeps the queue going when k1 comes: nothing to wait for, the ticket is of another queue.
        # Many numbers are still open there. At one a second nobody who comes in the next 18 s gets in without a number.
        eq(float(state(rig)["tail"]) - float(state(rig)["serving"]) > 40, True, "numbers that are open in the first place")
        old = numbers(rig, "old", 40)
        rig.configure("k2", config("one", 1))
        time.sleep(1)
        place = state(rig)["gen"]       # the key of "one" comes before that of "two"

        def there(p):
            """Each worker takes the new config at a moment of its own, so ten answers in a row."""
            return all(p.send("POST", "/queue").status == 200 and p.numbers and p.numbers[-1].g == place for _ in range(10))
        scout = Person(rig, "scout", ["k2"])
        until("the queue is open in the first place", lambda: there(scout), 15, 0.5)
        rig.configure("k1", config("one", 1))
        for p in old:
            p.nodes = ["k1"]
        first = Person(rig, "first", ["k1"])
        until("k1 gives out numbers, much sooner than after a recovery", lambda: there(first), 3)
        ask = lambda p: (p.send("GET", "/queue", {TICKET: p.last}).status, p.log[-1].reason)
        eq({ask(p) for p in old}, {(410, "ticket_expired")}, "tickets of the other place, where the queue is in use")
        old = numbers(rig, "older", 40)
        for n in NODES:
            rig.configure(n, config("one", 1, queue="other"))
        until("all workers have the new name", lambda: all(ask(old[0]) == (400, "ticket_invalid") for _ in range(20)), 5)
        eq({ask(p) for p in old}, {(400, "ticket_invalid")}, "tickets of a queue that had another name")
        eq({p.api() for p in crowd.people[:20]}, {(403, "pass_invalid")}, "calls with a pass of a queue that had another name")
        until("the new queue is open", lambda: old[0].send("POST", "/queue").status == 200, 15, 0.5)
        eq({(x.status, x.reason) for x in old[0].log[-30:] if x.method == "POST"} <= {(200, None), (503, "unavailable")}, True, "what they hear when they ask for a new number")
        return "%d people inside go on, %d of the %d others took a new number, all in; another name: %d tickets refused at once" % (
            len(inside), len(again), 200 - len(inside), len(old))


CASES = {"rate": rate, "window": window, "full": full, "address": address, "other": other, "moved": moved}

if __name__ == "__main__":
    main(CASES, 2)
