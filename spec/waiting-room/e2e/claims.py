"""T13: who holds which number, and passes and tickets while the config changes. usage: [KONG_IMAGE=kong:3.9.5] claims.py [case ...]

T13.1 same_user, next_lot, too_slow. T13.2 one_user. T13.6 keys (11 minutes: it waits for ticket_ttl). T13.7 dry_run, wrong_order, pause.
K4 dict_size, dict_full.
"""
import functools
import re
import threading
import secrets
import time
from concurrent.futures import ThreadPoolExecutor

from crowd import Crowd, Person, Stop, check_crowd, state, stuck, total, twins
from rig import KONG, Answer, Rig, eq, main, sh, until

PROMETHEUS = {"name": "prometheus"}


def open_queue(rig, nodes):
    """Every node knows the queue and gives out numbers."""
    for n in nodes:
        until("the queue is open on " + n, lambda: rig.metrics(n).get('recovering{queue="loan"}') == 0, 20, 0.2)


def together(calls):
    """Starts all of them at one moment -> their results."""
    gate = threading.Barrier(len(calls))

    def one(call):
        gate.wait()
        return call()
    with ThreadPoolExecutor(len(calls)) as pool:
        return list(pool.map(one, calls))


def one_number_each(rig, people):
    """-> how many numbers. Each person has one, no two share one, and none was given out besides."""
    eq([(p.name, sorted({(x.g, x.n) for x in p.numbers})) for p in people if len({(x.g, x.n) for x in p.numbers}) != 1][:5], [], "people without exactly one number")
    eq(twins(people), {}, "numbers held by two people")
    until("the metrics", lambda: total(rig, "issued_total") >= len(people), 5)
    eq((total(rig, "issued_total"), int(state(rig)["tail"])), (len(people), len(people)), "numbers given out, by the node and by Redis")


# Many requests at once, from inside the network of Docker: on a Mac, the port relay cuts some of them on the way in, and some on
# the way out, after Kong has answered. Each line of the file is one request; each line that is printed is one answer, in hex.
BURST = """
local function bytes(hex) return (hex:gsub("..", function(x) return string.char(tonumber(x, 16)) end)) end
local threads = {}
for line in io.lines(arg[1]) do
  threads[#threads + 1] = ngx.thread.spawn(function()
    local s = ngx.socket.tcp(); s:settimeouts(10000, 10000, 30000)
    local ok, err = s:connect(arg[2], 8000)
    if ok then ok, err = s:send(bytes(line)) end
    if ok then ok, err = s:receive("*a") end
    s:close()
    return ok and (ok:gsub(".", function(x) return ("%02x"):format(x:byte()) end)) or "error " .. tostring(err)
  end)
end
for _, th in ipairs(threads) do local _, got = ngx.thread.wait(th); print(got) end
"""


def burst(rig, people):
    """One POST for each entry of people, all at once -> [(status, reason)]"""
    # A new file each time: a container on a Mac may see the old size of a file that was written again.
    calls = "burst-%s" % secrets.token_hex(4)
    (rig.dir / calls).write_text("".join(("POST /queue HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 0\r\n%s\r\n" % "".join(
        "%s: %s\r\n" % h for h in p.login().items())).encode().hex() + "\n" for p in people))
    at, out = time.time(), []
    lines = rig.exec("clients", "resty", "-c", "2048", "/rig/burst.lua", "/rig/" + calls, rig.ip("k1")).splitlines()
    eq(len(lines), len(people), "answers")
    for p, line in zip(people, lines):
        eq(line[:5] != "error", True, "a POST: " + line)
        head, _, body = bytes.fromhex(line).partition(b"\r\n\r\n")
        r = p.note(at, "k1", "POST", "/queue", Answer(int(head.split()[1]), {}, body))
        out.append((r.status, r.reason))
    return out


def same_user(delay):
    """200 users, 5 POSTs of each at once, on one node with 4 workers."""
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.slow(), queue={"admit_rate": 0}, everywhere=[PROMETHEUS]), workers=4)
        (rig.dir / "burst.lua").write_text(BURST)
        rig.run("clients", KONG, "sleep", "infinity")
        open_queue(rig, ["k1"])
        rig.delay(delay)
        time.sleep(1)
        people = [Person(rig, "u%d" % i, ["k1"]) for i in range(200)]
        start = time.time()
        for i in range(0, 200, 50):         # 250 connections at once are enough for this machine
            eq(set(burst(rig, [p for p in people[i:i + 50] for _ in range(5)])) <= {(200, None), (503, "unavailable")}, True, "answers")
        took = time.time() - start
        logged = lambda: len(re.findall(r'\] "POST /queue HTTP', rig.logs("k1")))
        until("Kong's log has the POSTs", lambda: logged() >= 1000, 5)
        eq(logged(), 1000, "POSTs in Kong's log")
        early = sum(bool(p.numbers) for p in people)
        eq(early, 200, "users who got their number while Redis was slow")
        rig.delay(0)
        time.sleep(2)
        with ThreadPoolExecutor(50) as pool:
            again = list(pool.map(lambda p: p.send("POST", "/queue").status, people))
        eq(set(again), {200}, "a POST later")
        one_number_each(rig, people)
        ok = sum(x.status == 200 for p in people for x in p.log) - len(again)
        return "Redis %.1f s slow: 200 users, 1000 POSTs in %.0f s, %d answered with the ticket, the rest 503; %d users had their number then, all 200 later, one each" % (delay, took, ok, early)


def next_lot():
    """The main case of P4: a slow lot is on its way, a guest gets into the next one, also slow, and still has the number."""
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.slow(), queue={"admit_rate": 0}, everywhere=[PROMETHEUS]), workers=4)
        open_queue(rig, ["k1"])
        rig.delay(1.4)
        time.sleep(1.5)
        lead, people = [Person(rig, "lead%d" % i, ["k1"]) for i in range(60)], [Person(rig, "u%d" % i, ["k1"]) for i in range(20)]
        took = {}

        def first(p):
            time.sleep(0.2)
            at = time.time()
            r = p.send("POST", "/queue")
            took[p.name] = time.time() - at, (r.status, bool(r.body.get("ticket")))

        def more(p, after):
            time.sleep(0.2 + after)
            return p.send("POST", "/queue").status
        others = together([functools.partial(p.send, "POST", "/queue") for p in lead] + [functools.partial(first, p) for p in people]
                          + [functools.partial(more, p, s) for p in people for s in (0.5, 2.1, 2.7)])[80:]
        long = [t for t, status in took.values() if t > 2.4]
        eq({status for _, status in took.values()}, {(200, True)}, "the guests of the second lot, after %s s" % sorted(round(t, 2) for t, _ in took.values()))
        eq(len(long) >= 10, True, "enough guests waited for two lots: %d" % len(long))
        eq(set(others) <= {200, 503}, True, "the later POSTs")
        rig.delay(0)
        time.sleep(2)
        for p in lead + people:
            eq(p.send("POST", "/queue").status, 200, "a POST later")
        one_number_each(rig, lead + people)
        return "%d of 20 guests waited for two lots, %.2f s to %.2f s, all with a number; 60 more POSTs of theirs took none" % (len(long), min(long), max(long))


def too_slow():
    """2.5 s is over the limit of a call: the whole lot gets 503, soon, and all is well when Redis is quick again."""
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.slow(), queue={"admit_rate": 0}, everywhere=[PROMETHEUS]), workers=4)
        open_queue(rig, ["k1"])
        rig.delay(2.5)
        people = [Person(rig, "u%d" % i, ["k1"]) for i in range(40)]
        start = time.time()
        got = together([functools.partial(p.send, "POST", "/queue") for p in people])
        took = time.time() - start
        eq({(r.status, r.reason) for r in got}, {(503, "unavailable")}, "the lot")
        eq(took < 4.2, True, "answered after %.1f s" % took)
        rig.delay(0)
        start = time.time()
        until("numbers again", lambda: people[0].send("POST", "/queue").status == 200, 15, 0.3)
        back = time.time() - start
        for p in people:
            eq(p.send("POST", "/queue").status, 200, "a POST later")
        eq(twins(people), {}, "numbers held by two people")
        until("the metrics", lambda: total(rig, "issued_total") >= 40, 5)
        eq(total(rig, "issued_total"), 40, "numbers given out")
        return "40 POSTs: all 503, the last after %.1f s; numbers again %.1f s after Redis was quick" % (took, back)


def one_user():
    """W5, small: one user asks 1,000 times on 3 nodes."""
    with Rig() as rig:
        config, nodes = rig.config(rig.redis(), queue={"admit_rate": 0}, everywhere=[PROMETHEUS]), ["k1", "k2", "k3"]
        with ThreadPoolExecutor() as pool:
            list(pool.map(lambda n: rig.kong(n, config, workers=4), nodes))
        open_queue(rig, nodes)
        p = Person(rig, "alone", nodes)
        with ThreadPoolExecutor(60) as pool:
            got = list(pool.map(lambda i: Person.send(p, "POST", "/queue").status, range(1000)))
        eq(set(got) <= {200, 503}, True, "answers")
        held = {n: {(x.g, x.n) for x in p.numbers if x.node == n} for n in nodes}
        eq({n: len(v) for n, v in held.items()}, {n: 1 for n in nodes}, "numbers by node")
        time.sleep(2.5)     # Kong adds up the counters of its workers once a second
        eq((total(rig, "issued_total"), int(state(rig)["tail"])), (3, 3), "numbers given out")
        return "1000 POSTs, %d with the ticket: 3 numbers, one for each node" % got.count(200)


def keys():
    """P3: a new signing key in three steps, one node after the other, while people wait and others use their pass."""
    first = {"id": "k1", "secret": "{vault://env/wr-key}"}
    second = {"id": "k2", "secret": "{vault://env/wr-key2}"}
    ttl, nodes = 600, ["k1", "k2", "k3"]
    with Rig() as rig:
        redis = rig.redis()

        def config(keys, rate=0.05):
            return rig.config(redis, queue={"signing_keys": keys, "admit_rate": rate, "ticket_ttl": ttl, "pass_ttl": ttl}, door={"signing_keys": keys, "pass_ttl": ttl},
                              everywhere=[PROMETHEUS])

        def change(keys, rate=0.05):
            for n in nodes:
                rig.configure(n, config(keys, rate))
                time.sleep(4)
        for n in nodes:
            rig.kong(n, config([first]), env={"WR_KEY2": "second-" + rig.key})
        open_queue(rig, nodes)
        calls, done = [], threading.Event()

        def live(p):
            p.enter()
            end = p.admitted_at + ttl - 5
            while time.time() < end and not done.is_set():
                calls.append(p.api())
                p.sleep(2)
        crowd = Crowd(rig, nodes)
        crowd.add(60, over=6, act=live)
        time.sleep(20)
        change([first, second])
        change([second, first])
        moved = time.time()
        time.sleep(ttl + 5)
        waiting = sum(not p.pass_token for p in crowd.people)
        away = time.time() - moved
        change([second])
        time.sleep(15)
        change([second], 50)
        until("everybody is in", lambda: not stuck(crowd.people), 60, 1)
        time.sleep(5)
        done.set()
        late = crowd.join(30)
        check_crowd(crowd, late)
        eq(waiting >= 10, True, "people who waited through all of it: %d" % waiting)
        eq({x for x in calls}, {(200, None)}, "calls of the API")
        bad = [x for p in crowd.people for x in p.log if x.status != 200]
        eq(bad[:5], [], "refused")
        eq({len({(x.g, x.n) for x in p.numbers}) <= 1 for p in crowd.people}, {True}, "one number each")
        return "old key away %.0f s after the new one signs: 60 people, %d waited all the time, %d calls of the API, nothing refused" % (away, waiting, len(calls))


def dry_run():
    """P6: enforce goes on at the queue, then, after pass_ttl, at the API. Nobody with a pass is stopped."""
    ttl, nodes = 45, ["k1", "k2"]
    with Rig() as rig:
        redis = rig.redis()

        def config(queue, door):
            return rig.config(redis, queue={"enforce": queue, "admit_rate": 50 if queue else 0.1, "pass_ttl": ttl}, door={"enforce": door, "pass_ttl": ttl}, everywhere=[PROMETHEUS])

        def change(*how):
            for n in nodes:
                rig.configure(n, config(*how))
                time.sleep(3)
        for n in nodes:
            rig.kong(n, config(False, False))
        open_queue(rig, nodes)
        eq(rig.ask("k1", "GET", "/api", Person(rig, "nobody", nodes).login()).status, 200, "no pass while the API lets everybody through")
        done = threading.Event()

        def live(p):
            """Calls the API all the time, and takes a new pass shortly before the old one ends."""
            while not done.is_set():
                p.pass_token = None
                p.enter()
                end = time.time() + ttl - 8
                while time.time() < end and not done.is_set():
                    p.api()
                    p.sleep(0.4)
        crowd = Crowd(rig, nodes)
        crowd.add(20, over=8, act=live)
        time.sleep(10)
        dry = total(rig, "would_wait_total")
        change(True, False)
        time.sleep(ttl + 5)
        change(True, True)
        time.sleep(ttl)
        done.set()
        eq(crowd.join(30), 0, "people still at it")
        eq([(p.name, p.error) for p in crowd.people if p.error], [], "people who gave up")
        eq(dry >= 10, True, "would_wait_total while dry, with a slow queue: %d" % dry)
        calls = crowd.seen(path="/api")
        eq([x for x in calls if x.status != 200][:5], [], "calls of the API that were refused")
        eq([x for x in crowd.seen(path="/queue") if x.status not in (200, 503)][:5], [], "answers of the queue")
        eq(rig.ask("k1", "GET", "/api", crowd.people[0].login()).body.get("reason"), "pass_missing", "now the API wants a pass")
        return "%d calls of the API by 20 people through both steps, none refused; would_wait_total was %d" % (len(calls), dry)


def wrong_order():
    """The other way round the API refuses the passes of the dry run."""
    with Rig() as rig:
        redis = rig.redis()
        config = lambda queue, door: rig.config(redis, queue={"enforce": queue, "admit_rate": 50}, door={"enforce": door}, everywhere=[PROMETHEUS])
        rig.kong("k1", config(False, False))
        open_queue(rig, ["k1"])
        p = Person(rig, "early", ["k1"])
        p.enter()
        eq(p.api(), (200, None), "while both are dry")
        rig.configure("k1", config(False, True))
        time.sleep(2)
        eq(p.api(), (403, "pass_invalid"), "a pass of the dry run at an API that means it")
        return "a pass of the dry run gets 403 pass_invalid"


def pause():
    """admit_rate = 0 stops the queue, and it goes on afterwards."""
    with Rig() as rig:
        redis, nodes = rig.redis(), ["k1", "k2"]
        config = lambda rate: rig.config(redis, queue={"admit_rate": rate}, everywhere=[PROMETHEUS])
        for n in nodes:
            rig.kong(n, config(5))
        open_queue(rig, nodes)
        crowd = Crowd(rig, nodes)
        crowd.add(100, over=1)
        time.sleep(4)
        for n in nodes:
            rig.configure(n, config(0))
        time.sleep(2)
        before = float(state(rig)["serving"])
        eq(0 < before < 100, True, "paused in the middle: %s" % before)
        etas = [len(p.events) for p in crowd.people]
        time.sleep(12)
        eq(float(state(rig)["serving"]), before, "serving while paused")
        told = [e for p, n in zip(crowd.people, etas) for e in p.events[n:] if e["type"] == "waiting"]
        eq(({e["eta_seconds"] for e in told}, len(told) >= 20), ({None}, True), "what people hear: %d answers" % len(told))
        for n in nodes:
            rig.configure(n, config(50))
        start = time.time()
        late = crowd.join(40)
        check_crowd(crowd, late)
        eq([x for x in crowd.seen() if x.status not in (200,)][:5], [], "refused")
        # Nobody waits now. What the queue let in ahead of the numbers is not for people who come during a pause.
        time.sleep(1)
        for n in nodes:
            rig.configure(n, config(0))
        time.sleep(2)
        newcomers = [Person(rig, "new%d" % i, nodes) for i in range(5)]
        for p in newcomers:
            eq((p.send("POST", "/queue").status, len(p.numbers)), (200, 1), "a number while paused")
        time.sleep(3)
        for p in newcomers:
            p.ticket = p.last
            eq(p.poll().body.get("status"), "waiting", "somebody who came while the queue was paused and empty")
        return "stood at %.1f of 100 for 12 s, ETA null; all in %.0f s after it went on at 50/s; paused again with nobody in it, 5 newcomers wait" % (
            before, max(p.admitted_at for p in crowd.people) - start)


FILL = """
local d = ngx.shared.kong_waiting_room
local users = require("kong.plugins.waiting-room.users").new({ dict = d })
local q = require("kong.plugins.waiting-room.queues").build({ { role = "queue_endpoint", queue = "loan", ticket_ttl = 14400, __plugin_id = "p",
  redis = { mode = "standalone", host = "redis", port = 6379, database = 0, key_prefix = "waiting-room" } } }).list[1]     -- the length of its id counts
local n, free = tonumber(arg[1]), d:free_space()
local g, saved = ("g"):rep(22), 0
for i = 1, n do if users:save(q, ngx.md5("user" .. i), { g = g, n = i }) then saved = saved + 1 end end
local found = 0
for i = 1, n do local t = users:find(q, ngx.md5("user" .. i)); if t and t.n == i then found = found + 1 end end
print(n, " ", saved, " ", found, " ", free, " ", d:free_space(), " ", d:capacity())
"""


def dict_size():
    """K4: how many users fit, with the real users.lua."""
    with Rig() as rig:
        (rig.dir / "fill.lua").write_text(FILL)

        def fill(size, n):
            out = sh("docker", "run", "--rm", "--label", "wr=" + rig.id, "-v", "%s:/w:ro" % (rig.dir / "src"), "-v", "%s:/rig:ro" % rig.dir, KONG,
                     "resty", "-I", "/w", "--shdict", "kong_waiting_room " + size, "/rig/fill.lua", str(n))
            return [int(x) for x in out.split()]
        n, saved, found, free, left, _ = fill("32m", 100000)
        eq((saved, found), (n, n), "100,000 users in 32 MB")
        most = fill("32m", 200000)
        eq(most[1], most[2], "what is saved is found")
        return "100000 users fit in 32m, %.0f bytes each; 32m holds %d" % ((free - left) / n, most[1])


def dict_full():
    """K4: a dict that is full still gives out numbers, and the node still follows Redis."""
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.redis(), queue={"admit_rate": 100}, everywhere=[PROMETHEUS]), workers=4, dict_size="256k")
        open_queue(rig, ["k1"])
        crowd = Crowd(rig, ["k1"])
        crowd.add(1800, over=12, act=lambda p: p.take())
        eq(crowd.join(60), 0, "people still at it")
        m = rig.metrics("k1")
        eq([p.name for p in crowd.people if not (p.ticket or p.pass_token)][:5], [], "people without a number")
        eq([x for x in crowd.seen() if x.status not in (200, 503)][:5], [], "answers")
        eq(twins(crowd.people), {}, "numbers held by two people")
        eq((m['sync_age_seconds{queue="loan"}'] < 2, m['recovering{queue="loan"}'], m["dict_free_bytes"]), (True, 0, 0), "the node still follows Redis, and the dict is full")
        before = m['serving{queue="loan"}']
        eq(before > 0 and until("serving moves", lambda: rig.metrics("k1")['serving{queue="loan"}'] > before or before >= 1800, 5), True, "serving")
        return "1800 users into 256k: all have a number, dict_free_bytes 0, serving goes on, %d answers of 503" % len(crowd.seen(status=503))


CASES = {"same_user_%s" % d: functools.partial(same_user, d) for d in (0, 1, 1.4)}
CASES.update({f.__name__: f for f in (next_lot, too_slow, one_user, keys, dry_run, wrong_order, pause, dict_size, dict_full)})

if __name__ == "__main__":
    main(CASES, together=3)
