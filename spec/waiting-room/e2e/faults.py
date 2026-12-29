"""T13: things break while a crowd is in the queue. usage: [KONG_IMAGE=kong:3.9.5] faults.py [case ...]    One case at a time.

T13.3 redis_down, failover. T13.4 nodes. T13.8 total_loss. K2 k2_sentinel, k2_cluster: EVENTS=20 changes of the primary. K3 k3: RELOADS=30.
"""
import collections
import http.client
import itertools
import os
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from claims import PROMETHEUS, open_queue
from crowd import Crowd, Person, check_crowd, state, total, twins
from rig import KONG, Rig, eq, main, sh, until

SUBNET = "10.231.%d.0/24" % (77 + os.getpid() % 100)


def start(rig, nodes, config, **how):
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda n: rig.kong(n, config, **how), nodes))
    open_queue(rig, nodes)


class Watch:
    """While the test runs: `serving` of each node never goes back, and people who hold a pass call the API all the time."""

    def __init__(self, rig, nodes, holders=6):
        self.rig, self.nodes, self.on, self.serving, self.back = rig, nodes, True, collections.defaultdict(list), []
        self.holders = [Person(rig, "holder%d" % i, nodes) for i in range(holders)]
        for p in self.holders:
            p.enter()
        self.threads = [threading.Thread(target=self.read, daemon=True)] + [threading.Thread(target=self.call, args=(p,), daemon=True) for p in self.holders]
        for t in self.threads:
            t.start()

    def read(self):
        while self.on:
            for n in list(self.nodes):
                try:
                    v = self.rig.metrics(n).get('serving{queue="loan"}')
                except (OSError, http.client.HTTPException):
                    continue
                if v is not None:
                    if self.serving[n] and v < self.serving[n][-1][1]:
                        self.back.append((n, self.serving[n][-1][1], v))
                    self.serving[n].append((time.time(), v))
            time.sleep(0.25)

    def call(self, p):
        while self.on:
            try:
                p.api()
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.2)

    def stood(self, since):
        """The longest time that `serving` did not move on a node, from then on."""
        worst, now = 0, time.time()
        for n in self.nodes:
            seen, moved = self.serving[n] or [(now, 0)], since
            for (_, a), (at, b) in zip(seen, seen[1:]):
                if at > since and b > a:
                    worst, moved = max(worst, at - moved), at
            worst = max(worst, now - moved)
        return worst

    def end(self, unreachable=False):
        """-> how many calls. unreachable: a node was killed, so a call to it may have no answer."""
        self.on = False
        for t in self.threads:
            t.join(35)
        eq({n: len(self.serving[n]) >= 20 and self.serving[n][-1][1] > self.serving[n][0][1] for n in self.nodes}, {n: True for n in self.nodes}, "serving was read, and rose")
        eq(self.back[:5], [], "serving went back")
        calls = [x for p in self.holders for x in p.log if x.path == "/api"]
        eq([x for x in calls if x.status != 200 and not (unreachable and x.status == 0)][:5], [], "calls of the API with a good pass")
        return len(calls)


def answers(crowd, method, since=0, until=9e99):
    return collections.Counter((x.status, x.reason) for x in crowd.seen(method=method, path="/queue") if since <= x.at < until)


def redis_down():
    """W7, small: Redis hangs for 20 s and comes back with its data; then it dies and comes back empty."""
    with Rig() as rig:
        nodes = ["k1", "k2", "k3"]
        start(rig, nodes, rig.config(rig.redis(), queue={"admit_rate": 10, "claim_window": 30}, everywhere=[PROMETHEUS]))
        watch, redis = Watch(rig, nodes), rig.id + "-redis"
        # Guests who come late: each has an appointment. Those whose slot opens while Redis is away are the ones to look at.
        late = [Person(rig, "late%d" % i, nodes) for i in range(40)]
        crowd = Crowd(rig, nodes)
        crowd.add(100, over=0.5)                    # so that the others have to wait
        with ThreadPoolExecutor(40) as pool:
            list(pool.map(Person.take, late))
        eq([p.name for p in late if p.pass_token], [], "too early for a pass")
        crowd.add(600, over=3)
        last = max(p.numbers[-1].n for p in late)
        until("the late ones are late", lambda: float(state(rig)["late"]) >= last, 60)
        time.sleep(0.6)                             # every node has heard of it
        for p in late:
            eq(p.poll().status, 200, "a late guest")
        eq([p.name for p in late if p.numbers[-1].nb is None], [], "late guests without an appointment")
        # On time: their turn comes just before Redis goes, and they ask only afterwards.
        serving = float(state(rig)["serving"])
        ready = [p for p in crowd.people if p.numbers and 25 <= p.numbers[-1].n - serving <= 35]
        eq(len(ready) >= 3, True, "guests whose turn comes in 3 s: %d" % len(ready))
        ready = [(p, p.ticket) for p in ready]
        time.sleep(4)
        down = time.time()
        sh("docker", "pause", redis)

        def ask(ticket, p, at):
            """The same guest once more, with the ticket of that moment."""
            q = Person(rig, p.name, nodes)
            q.ticket = ticket
            time.sleep(max(0, at - time.time()))
            r = q.poll()
            return r.status, r.body.get("status"), q.api()
        slots = [p for p in late if down + 3 <= p.numbers[-1].nb <= down + 17]
        eq(len(slots) >= 5, True, "late guests whose slot opens while Redis is away: %d" % len(slots))
        with ThreadPoolExecutor(60) as pool:
            a = [pool.submit(ask, t, p, down + 3) for p, t in ready]
            b = [pool.submit(ask, p.ticket, p, p.numbers[-1].nb + 0.5) for p in slots]
            a, b = [f.result() for f in a], [f.result() for f in b]
        eq((set(a), set(b)), ({(200, "admitted", (200, None))},) * 2, "guests whose turn has come, without Redis")
        time.sleep(max(0, down + 20 - time.time()))
        sh("docker", "unpause", redis)
        time.sleep(15)
        hang = watch.stood(down - 1)
        eq(hang < 20 + 7.5 + 4, True, "serving stood still for %.1f s" % hang)
        eq({k: v for k, v in answers(crowd, "GET").items() if k[0] != 200}, {}, "GETs while Redis hung, and after")
        tail = int(state(rig)["tail"])
        lost = time.time()
        sh("docker", "kill", redis)
        time.sleep(8)
        sh("docker", "start", redis)
        time.sleep(15)
        loss = watch.stood(lost - 1)
        eq(loss < 8 + 7.5 + 4, True, "serving stood still for %.1f s" % loss)
        eq(int(state(rig)["tail"]), tail, "the last number, brought back by the nodes")
        fresh = Crowd(rig, nodes, "fresh")
        fresh.add(50, over=1)
        crowd.people += fresh.people
        crowd.threads += fresh.threads
        n = crowd.join(150)
        fresh.gone.set()
        calls = watch.end()
        check_crowd(crowd, n, late + watch.holders)
        got = answers(crowd, "GET", lost)
        eq(set(got) <= {(200, None), (503, "unavailable")}, True, "GETs after the loss: %s" % got)
        eq(set(answers(crowd, "POST")) <= {(200, None), (503, "unavailable")}, True, "POSTs")
        return ("hang of 20 s: every GET 200, %d guests on time and %d late got their pass meanwhile, serving stood for %.1f s; 8 s dead and all data lost: tail kept, "
                "serving stood for %.1f s, GETs %d of 200 and %d of 503; 750 people in, no number twice; %d calls with a pass, all 200"
                % (len(a), len(b), hang, loss, got[200, None], got[503, "unavailable"], calls))


def primary(rig):
    """Name of the Redis that Sentinel calls the primary."""
    ip = rig.cli("s1", "sentinel", "get-master-addr-by-name", "main", port=26379, password=rig.password).split("\n")[0]
    return next((h for h in rig.redis_hosts if rig.ip(h) == ip), None)


def failover():
    """W7, small: Sentinel changes the primary, once when it is told to and once when the primary is killed."""
    with Rig() as rig:
        nodes = ["k1", "k2", "k3"]
        start(rig, nodes, rig.config(rig.redis("sentinel"), queue={"admit_rate": 10}, everywhere=[PROMETHEUS]))
        watch, crowd, times = Watch(rig, nodes), Crowd(rig, nodes), []
        feeder = threading.Thread(target=crowd.add, args=(500, 45))
        feeder.start()
        time.sleep(12)
        for how in ("command", "kill"):
            old = primary(rig)
            if how == "kill":
                sh("docker", "kill", rig.id + "-" + old)
            else:
                rig.cli("s1", "sentinel", "failover", "main", port=26379, password=rig.password)
            at = time.time()
            until("a new primary", lambda: primary(rig) not in (None, old), 30)
            time.sleep(15)
            times.append("%s: serving stood for %.1f s at most" % (how, watch.stood(at)))
            eq(watch.stood(at) < 5 + 7.5 + 4, True, times[-1])
        feeder.join()
        n = crowd.join(150)
        calls = watch.end()
        check_crowd(crowd, n, watch.holders)
        eq(set(answers(crowd, "GET")), {(200, None)}, "GETs")
        posts = answers(crowd, "POST")
        eq(set(posts) <= {(200, None), (503, "unavailable")}, True, "POSTs: %s" % posts)
        return "%s; 500 people in, no number twice, every GET 200, POSTs %d of 200 and %d of 503; %d calls with a pass, all 200" % (
            "; ".join(times), posts[200, None], posts[503, "unavailable"], calls)


def nodes():
    """W8, small: workers are killed, a node reloads, one comes and one goes, with a healthy Redis."""
    with Rig() as rig:
        nodes = ["k1", "k2", "k3"]
        config = rig.config(rig.redis(), queue={"admit_rate": 10}, everywhere=[PROMETHEUS])
        start(rig, nodes, config, workers=4)
        watch, crowd = Watch(rig, nodes), Crowd(rig, nodes)
        feeder = threading.Thread(target=crowd.add, args=(500, 45))
        feeder.start()
        time.sleep(5)

        def workers(node):
            text = rig.exec(node, "sh", "-c", "for p in /proc/[0-9]*; do tr '\\0' ' ' < $p/cmdline 2>/dev/null | grep -q '^nginx: worker process' && echo ${p#/proc/}; done; true")
            return text.split()
        for _ in range(3):
            pids = workers("k1")
            eq(len(pids), 4, "workers of k1")
            rig.exec("k1", "kill", "-9", *pids[:2])
            until("new workers", lambda: len(set(workers("k1")) - set(pids)) == 2, 10)
            time.sleep(3)
        rig.exec("k2", "kong", "reload")
        time.sleep(8)
        rig.kong("k4", config, workers=4)
        open_queue(rig, ["k4"])
        nodes.append("k4")
        time.sleep(6)
        nodes.remove("k3")
        time.sleep(1)
        sh("docker", "kill", rig.id + "-k3")        # nobody asks it any more; it dies without a word
        feeder.join()
        n = crowd.join(150)
        calls = watch.end(unreachable=True)
        check_crowd(crowd, n, watch.holders)
        got = answers(crowd, "GET") + answers(crowd, "POST")
        eq(set(got) <= {(200, None), (503, "unavailable"), (0, None)}, True, "answers: %s" % got)
        fields = state(rig)
        time.sleep(2)       # Kong adds up the counters of its workers once a second
        eq(total(rig, "recovery_windows_total", ["k1", "k2", "k4"]), 0, "recoveries")
        held = len({(x.g, x.n) for p in crowd.people + watch.holders for x in p.numbers})
        eq(held <= int(fields["tail"]), True, "numbers held and given out")
        lost = sum(x.status == 0 for p in watch.holders for x in p.log)
        return ("6 workers killed, one reload, one node more, one node less: 500 people in, no number twice, tail %s, answers %s, no recovery; %d calls with a pass, %d cut with their worker, the rest 200"
                % (fields["tail"], {k[0]: v for k, v in got.items()}, calls, lost))


def total_loss():
    """Redis loses everything while every node restarts: a pass is still good, a ticket is not, and there are new numbers."""
    with Rig() as rig:
        nodes = ["k1", "k2", "k3"]
        start(rig, nodes, rig.config(rig.redis(), queue={"admit_rate": 1}, everywhere=[PROMETHEUS]))
        first = Person(rig, "first", nodes)
        first.enter()
        people = [Person(rig, "u%d" % i, nodes) for i in range(40)]
        for p in people:
            p.take()
        people = [p for p in people if p.ticket][-20:]
        old = {p.name: (p.numbers[-1].g, p.ticket) for p in people}
        # All are down before the first comes back: one node that lives would give the queue its numbers back.
        boxes = [rig.id + "-" + n for n in nodes + ["redis"]]
        sh("docker", "kill", *boxes)
        sh("docker", "start", *boxes)
        for n in nodes:
            rig.find_ports(n)
        for n in nodes:
            def up():
                try:
                    return rig.ask(n, "GET", "/status", port=8001).status == 200
                except OSError:
                    return False
            until(n, up, 60, 0.05)
        eq({first.api() for _ in range(9)}, {(200, None)}, "the old pass")
        heard, end = collections.OrderedDict(), time.time() + 30
        while time.time() < end and (410, "ticket_expired") not in heard:
            r = people[0].poll()
            heard[r.status, r.reason] = time.time()
            time.sleep(0.05)
        eq(list(heard), [(503, "unavailable"), (410, "ticket_expired")], "what an old ticket hears")
        open_queue(rig, nodes)
        for p in people:
            for _ in nodes:
                r = p.poll()
                eq((r.status, r.reason), (410, "ticket_expired"), "an old ticket")
        for p in people:
            p.ticket = None
            p.numbers = []
            until("a new number", lambda: p.send("POST", "/queue").status == 200, 10, 0.3)
        new = [p for p in people if p.numbers]          # the first ones may get a pass at once
        eq(len(new) >= 10, True, "people with a new number: %d" % len(new))
        eq([p.name for p in people if not (p.numbers or p.admitted_at)], [], "people with neither a number nor a pass")
        eq({p.numbers[-1].g for p in new} & {g for g, _ in old.values()}, set(), "the life of the queue is a new one")
        eq(twins(new), {}, "numbers held by two people")
        eq(first.api(), (200, None), "the old pass")
        return "the old pass is good at once on each node; an old ticket hears 503, then 410; 20 people came again, %d have a new number and the others a pass" % len(new)


# K2 and K3 look at Redis itself: MONITOR shows each command with its time and the address of the node.

OBSERVER = """
local redis = require "resty.redis"
local pass, key = arg[1], arg[2]
io.stdout:setvbuf("line")
local function watch(host, ip)
  local was, red, id
  while true do
    local ok, err
    if not red then
      red = redis:new(); red:set_timeouts(100, 100, 100)
      ok, err = red:connect(ip, 6379, { pool = host .. ngx.now() })
      if ok then ok, err = red:auth(pass) end
      if ok then local i = red:info("server"); id = i and i:match("run_id:(%w+)"); ok = id end
      if not ok then red:close(); red = nil end
    end
    if red then
      ok, err = red:set(key, "1", "EX", 60)
      if ok == nil then red:close(); red = nil end
    end
    ngx.update_time()
    local now = ok and "W" or "N"
    if now ~= was then print(("%.4f %s %s"):format(ngx.now(), host, now)); was = now end
    ngx.sleep(0.01)
  end
end
local th = {}
for i = 3, #arg do local h, ip = arg[i]:match("(.-)=(.+)"); th[#th + 1] = ngx.thread.spawn(watch, h, ip) end
ngx.thread.wait(unpack(th))
"""


def observed(rig):
    """The lines of the observer, without those of nginx."""
    return re.findall(r"^(\d+\.\d+) (\w+) ([WN])$", rig.logs("observer"), re.M)


class Monitor:
    """MONITOR of one Redis, again when Sentinel cuts it off (it does so to each client of
    a Redis that changes its role)."""

    def __init__(self, rig, host):
        self.rig, self.host = rig, host
        self.path = rig.dir / ("monitor-%s-%d" % (host, time.time() * 1000))
        self.file = open(self.path, "w")
        self.proc = subprocess.Popen(["docker", "exec", rig.id + "-" + host, "sh", "-c",
                                      'while :; do redis-cli -a "$0" --no-auth-warning monitor & echo $$ $! > /tmp/monitor; wait $!; done', rig.password],
                                     stdout=self.file, stderr=subprocess.STDOUT)

    def calls(self, done=False):
        """-> [(time, address of the client)] of each call of the script. done: only of those that got to the real write, the
        HSET that begins with `known`; the script first tries HSET and EXPIRE, and those may fail. Redis shows what a script does
        right after the call: an EVALSHA of a script that it does not know has nothing there."""
        out, call = [], None
        for line in open(self.path):
            m = re.match(r'(\d+\.\d+) \[\d+ (?:lua|([\d.]+):\d+)\] "(\w+)"', line)
            if m and m[2]:
                call = (float(m[1]), m[2]) if m[3].lower() in ("eval", "evalsha") else None
                if call and not done:
                    out.append(call)
            elif m and done and call and re.search(r'"hset" "[^"]*" "known" ', line, re.I):
                out.append(call)
                call = None
        return out

    def pulse(self):
        return [float(line.split()[0]) for line in open(self.path) if '"set" "pulse"' in line.lower()]

    def stop(self):
        self.rig.exec(self.host, "sh", "-c", "kill $(cat /tmp/monitor)", check=False)      # `docker exec` leaves them behind
        self.proc.kill()
        self.proc.wait()
        self.file.close()


def shard(rig, key):
    """Cluster: the primary that has the key, and its replicas."""
    alive = next(h for h in rig.redis_hosts if sh("docker", "inspect", "-f", "{{.State.Running}}{{.State.Paused}}", rig.id + "-" + h) == "truefalse")
    slot = int(rig.cli(alive, "cluster", "keyslot", key, password=rig.password))
    rows = [r.split() for r in rig.cli(alive, "cluster", "nodes", password=rig.password).splitlines()]
    host = {rig.addresses[h]: h for h in rig.redis_hosts}
    for r in rows:
        for part in r[8:]:
            a, _, b = part.partition("-")
            if not part.startswith("[") and int(a) <= slot <= int(b or a):
                return host[r[1].split(":")[0]], [host[x[1].split(":")[0]] for x in rows if x[3] == r[0]]


def healthy(rig, kind, key):
    if kind == "sentinel":
        p = primary(rig)
        if not p or rig.cli(p, "info", "replication", password=rig.password).count("state=online") != 2:
            return False
        for s in ("s1", "s2", "s3"):
            got = rig.cli(s, "sentinel", "master", "main", port=26379, password=rig.password).split("\n")
            f = dict(zip(got[::2], got[1::2]))
            if (f.get("flags"), f.get("num-slaves"), f.get("num-other-sentinels"), f.get("ip")) != ("master", "2", "2", rig.addresses[p]):
                return False
            rows = rig.cli(s, "sentinel", "replicas", "main", port=26379, password=rig.password).split("\n")
            if [v for k, v in zip(rows, rows[1:]) if k in ("flags", "master-link-status")] != ["slave", "ok"] * 2:
                return False
        return True
    for h in rig.redis_hosts:
        table = rig.cli(h, "cluster", "nodes", password=rig.password)
        if "cluster_state:ok" not in rig.cli(h, "cluster", "info", password=rig.password) or "fail" in table or table.count(" connected") != 6:
            return False
        if "master_link_status:down" in rig.cli(h, "info", "replication", password=rig.password):
            return False
    return len(shard(rig, key)[1]) == 1


def k2(kind):
    """12 nodes; the primary changes in five ways. From the first write that the new one takes to the first call of each node."""
    count = int(os.environ.get("EVENTS", "20"))
    with Rig(SUBNET) as rig:
        redis = rig.cluster(replicas=1) if kind == "cluster" else rig.redis("sentinel")
        rig.addresses = {h: rig.ip(h) for h in rig.redis_hosts}
        nodes = ["k%d" % (i + 1) for i in range(12)]
        start(rig, nodes, rig.config(redis, everywhere=[PROMETHEUS]), workers=1, env={"KONG_MEM_CACHE_SIZE": "16m"})
        where, key = {rig.ip(n): n for n in nodes}, rig.queue_keys()[0]
        (rig.dir / "observer.lua").write_text(OBSERVER)
        rig.run("observer", KONG, "resty", "/rig/observer.lua", rig.password, key + ":observer", *["%s=%s" % x for x in rig.addresses.items()])
        slowest, by, load = [], collections.defaultdict(list), []
        for way in itertools.islice(itertools.cycle(("command", "shutdown", "pause", "kill", "disconnect")), count):
            until("healthy", lambda: healthy(rig, kind, key), 180, 0.5)
            time.sleep(6)
            old, others = shard(rig, key) if kind == "cluster" else (primary(rig), None)
            others = others or [h for h in rig.redis_hosts if h != old]
            monitors = {h: Monitor(rig, h) for h in others}
            time.sleep(1)
            box, seen = rig.id + "-" + old, len(observed(rig))
            if way == "command" and kind == "sentinel":
                until("Sentinel agrees", lambda: rig.cli("s1", "sentinel", "failover", "main", port=26379, password=rig.password) == "OK", 30, 1)
            elif way == "command":
                rig.cli(others[0], "cluster", "failover", password=rig.password)
            elif way == "shutdown":
                rig.cli(old, "shutdown", "nosave", password=rig.password)
            elif way == "disconnect":
                sh("docker", "network", "disconnect", rig.id, box)
            else:
                sh("docker", way, box)

            def new():
                for at, host, what in observed(rig)[seen:]:
                    if what == "W" and host != old:
                        return float(at), host
            t0, host = until("a new primary", new, 60)
            time.sleep(9)
            first = {}
            for at, ip in monitors[host].calls(done=True):
                if at >= t0 - 0.02 and ip in where:         # the observer looks every 10 ms
                    first.setdefault(where[ip], max(0, at - t0))
            took = [first.get(n, 99) for n in nodes]        # 99: not in 9 s
            slowest.append(max(took))
            by[way] += took
            load.append(os.getloadavg()[0])
            print("%s %2d %-10s %s -> %s: %.2f s to %.2f s, load %.0f" % (kind, len(slowest), way, old, host, min(took), max(took), load[-1]), flush=True)
            for m in monitors.values():
                m.stop()
            if way == "pause":
                sh("docker", "unpause", box)
            elif way == "disconnect":
                sh("docker", "network", "connect", "--ip", rig.addresses[old], "--alias", old, rig.id, box)
            elif way != "command":
                sh("docker", "start", box)
                eq(rig.ip(old), rig.addresses[old], "the address of the Redis that came back")
        note = "%d changes, 12 nodes: slowest node %.2f s; by way %s; load %.0f-%.0f" % (
            count, max(slowest), {w: round(max(v), 2) for w, v in by.items()}, min(load), max(load))
        eq(max(slowest) < 5, True, note)
        return note


def k3():
    """One node, 4 workers, under load: the longest time without a call, from before the first reload to after the last.

    A container of its own writes to Redis every 10 ms. If those writes stop too, Redis or the machine stood still. That
    is told, as the likely cause; the limits are the same."""
    count = int(os.environ.get("RELOADS", "30"))
    with Rig() as rig:
        start(rig, ["k1"], rig.config(rig.redis(), queue={"admit_rate": 5}, everywhere=[PROMETHEUS]), workers=4)
        done = threading.Event()

        def visit(i):
            for k in itertools.count():
                if done.is_set():
                    return
                try:
                    Person(rig, "v%d-%d" % (i, k), ["k1"]).send("POST", "/queue")
                except OSError:
                    pass
                done.wait(0.3)
        visitors = [threading.Thread(target=visit, args=(i,), daemon=True) for i in range(15)]
        for t in visitors:
            t.start()
        (rig.dir / "observer.lua").write_text(OBSERVER)
        rig.run("observer", KONG, "resty", "/rig/observer.lua", rig.password, "pulse", "redis=" + rig.ip("redis"))
        monitor, load = Monitor(rig, "redis"), []
        time.sleep(4)
        for i in range(count):
            rig.exec("k1", "kong", "reload")
            load.append(os.getloadavg()[0])
            time.sleep(7 + i % 5 * 0.21)
        end = float(rig.exec("redis", "date", "+%s.%N"))
        done.set()
        for t in visitors:
            t.join(35)
        monitor.stop()
        t = [x[0] for x in monitor.calls() if x[0] < end] + [end]
        pulse = [x for x in monitor.pulse() if x < end] + [end]
        eq((len(t) > count * 20, len(pulse) > count * 100), (True, True), "calls and beats of the pulse: %d, %d" % (len(t), len(pulse)))
        silent = lambda a, b: max(y - x for x, y in zip(pulse, pulse[1:]) if y > a and x < b)
        longest, a, b = max((y - x, x, y) for x, y in zip(t, t[1:]))
        time.sleep(2)                   # Kong adds up the counters of its workers once a second, so the last second is not there yet
        page = rig.metrics("k1")        # both from one answer: a counter that never moved is not shown, so 0 needs one that did
        eq(page.get('issued_total{queue="loan"}', 0) > 0, True, "the counters are there")
        beyond = int(page.get('recovery_windows_total{queue="loan"}', 0))
        note = "%d reloads under load, %d calls: longest time without one %.2f s (the pulse in that time: %.2f s), %d recoveries; load %.0f-%.0f" % (
            count, len(t) - 1, longest, silent(a, b), beyond, min(load), max(load))
        eq((longest < 1.5, beyond), (True, 0), note)
        return note


def k2_sentinel():
    return k2("sentinel")


def k2_cluster():
    return k2("cluster")


CASES = {f.__name__: f for f in (redis_down, failover, nodes, total_loss, k2_sentinel, k2_cluster, k3)}

if __name__ == "__main__":
    main(CASES, together=1)
