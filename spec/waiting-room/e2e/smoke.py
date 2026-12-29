"""T12: the plugin in a real Kong, from the login to the API. usage: [KONG_IMAGE=kong:3.9.5] [WR_REDIS=8] smoke.py [case ...]"""
import functools
import json
import secrets
import time
from concurrent.futures import ThreadPoolExecutor

from rig import Rig, client, eq, main, until

TICKET, PASS = "X-Waiting-Room-Ticket", "X-Waiting-Room-Pass"
PROMETHEUS = {"name": "prometheus"}


class Guest(client.Client):
    """The sample client, sent to another node at each request, as behind a load balancer. Keeps what it saw."""

    def __init__(self, rig, name, nodes, auth="jwt", headers=None):
        self.rig, self.name, self.nodes, self.auth, self.extra = rig, name, nodes, auth, headers or {}
        self.sent, self.full, self.events, self.secrets, self.end = [], [], [], set(), time.time() + 180
        super().__init__("http://127.0.0.1", rig.bearer(name).split()[1], str(rig.dir / (name + ".json")), on_event=self.events.append)

    def login(self):
        return {"Authorization": self.rig.bearer(self.name)} if self.auth == "jwt" else {"apikey": self.name + "-" + self.rig.login}

    def send(self, method, path, headers=None, body=None):
        if time.time() > self.end:      # the client itself asks for ever; no case here takes that long
            raise AssertionError("%s is still refused: %s" % (self.name, self.sent[-1:]))
        node = self.nodes[len(self.sent) % len(self.nodes)]
        r = self.rig.ask(node, method, path, {**(headers or {}), **self.login(), **(self.extra if path != "/queue" else {})}, body)
        self.full.append((method, path, (headers or {}).get(PASS), body))
        self.sent.append((method, path, r.status, r.body.get("source"), r.body.get("reason")))
        self.secrets.update(v for v in (r.body.get("ticket"), r.body.get("pass")) if v)
        return client.Response(r.status, r.headers, r.raw)

    def count(self, method, status=200):
        return sum(x[0] == method and x[1] == "/queue" and x[2] == status for x in self.sent)


def names(n):
    tag = secrets.token_hex(4)      # so that a name found in a log can only be this guest
    return ["guest%d-%s" % (i, tag) for i in range(n)]


def quiet_logs(rig, guests):
    """T12.5: nothing of a guest and no secret in the logs of Kong, at level info."""
    words = {rig.key, rig.password, rig.login, "eyJ"} | {g.name for g in guests} | {s for g in guests for s in g.secrets}
    for node in rig.nodes:
        words |= {c["id"] for c in rig.ask(node, "GET", "/consumers", port=8001).body["data"]}
        text = rig.logs(node)
        eq([w for w in words if w in text], [], "found in the log of " + node)
        # Lines of the cluster library about a slow Redis are no error of ours.
        eq([x for x in text.splitlines() if any(w in x for w in ("[crit]", "[alert]", "runtime error", "stack traceback"))][:3], [], "errors in the log of " + node)
        eq("GET /" in text or "POST /" in text, True, "the log was read")


def each_open(rig):
    """Each node opens by itself: one may be ready while another still waits for its view of Redis. Needs PROMETHEUS in the config."""
    for n in rig.nodes:
        until("the queue is open on " + n, lambda: rig.metrics(n).get('recovering{queue="loan"}') == 0, 20, 0.2)


def flow(kind, auth):
    with Rig() as rig:
        redis, who = rig.redis(kind), names(10)
        config = rig.config(redis, auth, users=who, queue={"admit_rate": 0.6}, everywhere=[PROMETHEUS])
        nodes = ["k1", "k2"]
        with ThreadPoolExecutor() as pool:
            list(pool.map(lambda n: rig.kong(n, config), nodes))
        # T12.4: the timer finds the password in the vault although no request has come.
        until("the timer writes to Redis before the first request", rig.queue_keys, 10)
        guests = [Guest(rig, n, nodes, auth) for n in who]
        crowd, alice, bob = guests[:8], guests[8], guests[9]
        each_open(rig)
        until("the queue is open", lambda: crowd[0].send("POST", "/queue").status == 200, 10, 0.3)
        for g in crowd[1:]:
            eq(g.send("POST", "/queue").status, 200, "POST of the crowd")
        r = alice.call("POST", "/api/orders", b"{}")
        eq((r.status, r.body["from"], r.body["method"]), (200, "backend", "POST"), "the API")
        eq([h for h in r.body["headers"] if h.startswith("x-waiting-room")], [], "what the backend may not see")
        eq((alice.count("POST"), len(alice.sent) - alice.count("POST") - alice.count("GET")), (1, 1), "one number, one call of the API")
        shown = [e["position"] for e in alice.events if e["type"] == "waiting"]
        eq(len(shown) >= 2 and shown == sorted(shown, reverse=True), True, "positions %s" % shown)
        eq(alice.call("GET", "/api").status, 200, "the pass is good for more than one call")
        for headers, reason in (({}, "pass_missing"), ({PASS: alice.pass_token}, "pass_invalid"), ({PASS: "x"}, "pass_invalid")):
            for node in nodes:
                r = rig.ask(node, "GET", "/api", {**bob.login(), **headers})
                eq((r.status, r.body.get("reason"), r.headers["Retry-After"] is not None), (403, reason, True), "bob on " + node)
        eq(rig.ask("k1", "POST", "/queue").status, 401, "nobody is logged in")
        eq(rig.ask("k1", "GET", "/queue", {**bob.login(), TICKET: next(iter(crowd[0].secrets))}).body.get("reason"), "ticket_invalid", "a ticket of another guest")
        time.sleep(1)
        seen = [rig.metrics(n) for n in nodes]
        eq(sum(m.get('issued_total{queue="loan"}', 0) for m in seen), 9, "issued_total")
        eq(sum(m.get('admitted_total{queue="loan"}', 0) for m in seen) >= 1, True, "admitted_total")
        for m in seen:
            eq((m['recovering{queue="loan"}'], m['config_conflict{queue="loan"}'], m["dict_free_bytes"] > 0), (0, 0, True), "gauges")
            eq(m['serving{queue="loan"}'] > 0 and m['sync_age_seconds{queue="loan"}'] < 2, True, "gauges of the timer")
        quiet_logs(rig, guests)


def no_dict():
    """T12.1: a node without the shared dict says so, answers 503 in the queue and still checks passes."""
    with Rig() as rig:
        config = rig.config(rig.redis())
        rig.kong("k1", config)
        rig.kong("k2", config, dict_size=None)
        guest = Guest(rig, names(1)[0], ["k1"])
        guest.enter()
        guest.nodes = ["k2"]
        eq(guest.send("POST", "/queue").says, (503, "unavailable"), "the queue")
        eq(guest.call("GET", "/api").status, 200, "a good pass")
        eq(rig.ask("k2", "GET", "/api", guest.login()).body["reason"], "pass_missing", "no pass")
        lines = [x for x in rig.logs("k2").splitlines() if "shared dict kong_waiting_room is missing" in x]
        eq(len(lines), 2, "warnings, one for each worker")
        eq("shared dict kong_waiting_room" in rig.logs("k1"), False, "a warning where the dict is")
        quiet_logs(rig, [guest])


def other_429():
    """T12.3: a 429 of backend-guard and of rate-limiting: the guest keeps the pass and never takes another number."""
    with Rig() as rig:
        rig.add_guard()
        redis = rig.redis()
        limit = [{"name": "rate-limiting", "config": {"second": 1, "policy": "local"}}]
        guard = [{"name": "backend-guard", "config": {"limit": 1, "limit_scope": "node"}}]
        rig.kong("k1", rig.config(redis, queue={"admit_rate": 100}, api=guard), plugins="bundled,waiting-room,backend-guard")
        rig.kong("k2", rig.config(redis, queue={"admit_rate": 100}, api=limit, front=limit), workers=1)
        guests = []

        def until_seen(what, act):
            """A slow machine may spread the requests, so that none is refused: then again."""
            for _ in range(10):
                act()
                if what in {x for g in guests for x in g.sent}:
                    return
            raise AssertionError("never seen: %s" % (what,))
        with ThreadPoolExecutor(5) as pool:
            def enter():
                new = [Guest(rig, n, ["k2"], headers={"x-hold": "0.4"}) for n in names(5)]
                guests.extend(new)
                list(pool.map(lambda g: g.enter(), new))

            def call(node):
                for g in guests:
                    g.nodes = [node]
                eq({r.status for r in pool.map(lambda g: g.call("POST", "/api", b"{}"), guests[:5])}, {200}, "the API on " + node)
            until_seen(("POST", "/queue", 429, None, None), enter)
            passes, asked = [g.pass_token for g in guests], [len(g.sent) for g in guests]
            until_seen(("POST", "/api", 429, "backend-guard", "capacity"), lambda: call("k1"))
            until_seen(("POST", "/api", 429, None, None), lambda: call("k2"))
        eq([g.pass_token for g in guests], passes, "passes")
        eq({g.count("POST") for g in guests}, {1}, "numbers taken")
        eq([x for g, n in zip(guests, asked) for x in g.sent[n:] if x[1] == "/queue"], [], "back in the queue after a 429 of the API")
        quiet_logs(rig, guests)


def came_through(rig):
    """The requests with x-try that the backend got, in the order in which they ended."""
    return [json.loads(x[4:]) for x in rig.logs("backend").splitlines() if x.startswith("TRY ")]


def guard_each(rig, name):
    """One metric of the guard, node by node. None while a node does not tell it, so that silence is never a zero."""
    found = []
    for n in rig.nodes:
        r = rig.ask(n, "GET", "/metrics", port=8001)
        eq(r.status, 200, "the metrics of " + n)
        values = [float(x.rsplit(" ", 1)[1]) for x in r.raw.decode().splitlines() if x.startswith("kong_backend_guard_%s{" % name)]
        if len(values) != 1:        # one pool, so one value
            return None
        found += values
    return found


def guard_sum(rig, name):
    found = guard_each(rig, name)
    return found and sum(found)


def settles(fn, want, what, timeout=15):
    """Metrics reach Prometheus by timers, so the value may come late; one that never comes is shown."""
    end = time.time() + timeout
    while fn() != want and time.time() < end:
        time.sleep(0.3)
    eq(fn(), want, what)


def chain(kind, auth):
    """Login, pass_check, guard, backend on one route, with one Redis for the queue and the guard. While the guard is full each step
    answers before the next one; a guest that the guard refused sends the same request with the same pass again and gets through."""
    limit, nodes = 8, ["k1", "k2"]
    with Rig() as rig:
        rig.add_guard()
        redis, who = rig.redis(kind), names(limit + 2)
        guard = [{"name": "backend-guard", "config": {"limit": limit, "limit_scope": "cluster", "hold_timeout": 0, "group": "loan-api", "redis": redis}}]
        config = rig.config(redis, auth, users=who, queue={"admit_rate": 100}, api=guard, everywhere=[PROMETHEUS])
        with ThreadPoolExecutor() as pool:
            list(pool.map(lambda n: rig.kong(n, config, plugins="bundled,waiting-room,backend-guard"), nodes))
        each_open(rig)
        *holders, alice, bob = guests = [Guest(rig, n, nodes, auth) for n in who]
        for i, g in enumerate(holders):
            g.extra = {"x-hold": "20", "x-try": "hold-%d" % i}
        for g in guests[:-1]:
            g.enter()
        passes = [g.pass_token for g in guests]
        with ThreadPoolExecutor(limit) as pool:
            # Half of them on each node, where they stay: a free slot is given to the node that asks for it, but not at once.
            for i, g in enumerate(holders):
                g.nodes = [nodes[i % 2]]
            held = [pool.submit(g.call, "POST", "/api/hold", b"{}") for g in holders]
            until("the guard is full", lambda: guard_sum(rig, "inflight") == limit, 15, 0.2)
            for n in nodes:
                for i, (headers, want) in enumerate((
                        ({}, (401, None, None)),
                        ({PASS: alice.pass_token}, (401, None, None)),
                        (bob.login(), (403, "waiting-room", "pass_missing")),
                        ({**bob.login(), PASS: alice.pass_token}, (403, "waiting-room", "pass_invalid")),
                        ({**alice.login(), PASS: alice.pass_token}, (429, "backend-guard", "capacity")))):
                    r = rig.ask(n, "POST", "/api/orders", {**headers, "x-try": "refused-%d" % i}, b"{}")
                    eq((r.status, r.body.get("source"), r.body.get("reason")), want, "case %d on %s, the guard is full" % (i, n))
                eq(1 <= r.body["retry"]["after_seconds"] <= int(r.headers["Retry-After"]) <= 2, True, "when to come again")
            eq(guard_sum(rig, "inflight"), limit, "the guard is still full")
            alice.extra, asked = {"x-try": "alice"}, len(alice.sent)
            r = alice.call("POST", "/api/orders?n=1", b'{"amount":7}')
            eq({h.result().status for h in held}, {200}, "the holders")
        eq((r.status, r.body["from"]), (200, "backend"), "alice in the end")
        tries = alice.sent[asked:]
        eq(tries[0], ("POST", "/api/orders?n=1", 429, "backend-guard", "capacity"), "the first try of alice")
        eq(set(tries[:-1]), {tries[0]}, "all but the last try of alice")
        eq(set(alice.full[asked:]), {("POST", "/api/orders?n=1", passes[limit], b'{"amount":7}')}, "what alice sent, each time")
        eq([g.pass_token for g in guests], passes, "passes")
        eq([g.count("POST") for g in guests], [1] * (limit + 1) + [0], "numbers taken")
        eq([x for g in holders for x in g.sent if x[2] not in (200, 429)], [], "strange answers to the holders")
        settles(lambda: sorted(x["try"] for x in came_through(rig)), ["alice"] + ["hold-%d" % i for i in range(limit)], "what the backend got, each once")
        got = came_through(rig)
        eq([x for x in got if x["try"] == "alice"], [{"try": "alice", "method": "POST", "uri": "/api/orders?n=1", "body": '{"amount":7}', "pass": ""}], "the request of alice")
        busy = sum(x[3] == "backend-guard" for g in guests for x in g.sent) + len(nodes)
        settles(lambda: (guard_sum(rig, "rejected_total"), guard_sum(rig, "inflight")), (busy, 0), "what the guard counted")
        for reason in ("pass_missing", "pass_invalid"):
            settles(lambda: [rig.metrics(n).get('rejected_total{queue="loan",reason="%s"}' % reason) for n in nodes], [1, 1], reason)
        seen = [rig.metrics(n) for n in nodes]
        # Neither keeps the other from Redis.
        eq((guard_sum(rig, "never_synced"), guard_sum(rig, "nodes")), (0, 4), "the guard knows both nodes, on both nodes")
        eq([m['recovering{queue="loan"}'] for m in seen], [0, 0], "the queue is open")
        eq(max([m['sync_age_seconds{queue="loan"}'] for m in seen] + guard_each(rig, "sync_age_seconds")) < 3, True, "both talk to Redis")
        quiet_logs(rig, guests)
        return "%d tries of alice, %d answers 429 of the guard" % (len(tries), busy)


def guard_no_dict():
    """A 503 guard_unavailable, here of a node without the dict of the guard: the same request with the same pass is good on another node."""
    with Rig() as rig:
        rig.add_guard()
        config = rig.config(rig.redis(), queue={"admit_rate": 100}, api=[{"name": "backend-guard", "config": {"limit": 1, "limit_scope": "node"}}])
        plugins = "bundled,waiting-room,backend-guard"
        rig.kong("k1", config, plugins=plugins)
        rig.kong("k2", config, plugins=plugins, env={"KONG_NGINX_HTTP_LUA_SHARED_DICT": "kong_waiting_room 10m"})
        guest = Guest(rig, names(1)[0], ["k1"], headers={"x-try": "one"})
        guest.enter()
        held, asked = guest.pass_token, len(guest.sent)
        guest.nodes = ["k2", "k1"] if asked % 2 == 0 else ["k1", "k2"]
        eq(guest.call("POST", "/api", b"{}").status, 200, "the API")
        eq(guest.sent[asked:], [("POST", "/api", 503, "backend-guard", "guard_unavailable"), ("POST", "/api", 200, None, None)], "both tries")
        eq((guest.pass_token, guest.count("POST")), (held, 1), "the pass and the numbers taken")
        eq(set(guest.full[asked:]), {("POST", "/api", held, b"{}")}, "what the guest sent, each time")
        settles(lambda: [x["try"] for x in came_through(rig)], ["one"], "what the backend got")
        quiet_logs(rig, [guest])


def cors():
    """T12.6: a page of another domain may send both headers and read Retry-After."""
    web = "https://web.example.com"
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.redis(), everywhere=[{"name": "cors", "config": {"origins": [web], "methods": ["GET", "POST"], "credentials": True,
                 "headers": ["Authorization", TICKET, PASS], "exposed_headers": ["Retry-After"]}}]))
        for path, method, header in (("/queue", "GET", TICKET), ("/queue", "POST", ""), ("/api", "POST", PASS)):
            r = rig.ask("k1", "OPTIONS", path, {"Origin": web, "Access-Control-Request-Method": method, "Access-Control-Request-Headers": "authorization," + header.lower()})
            eq((r.status, r.headers["Access-Control-Allow-Origin"], method in r.headers["Access-Control-Allow-Methods"]), (200, web, True), "preflight of " + path)
            allowed = [h.strip().lower() for h in r.headers["Access-Control-Allow-Headers"].split(",")]
            eq({"authorization", header.lower() or "authorization"} <= set(allowed), True, "headers allowed: %s" % allowed)
        guest = Guest(rig, names(1)[0], ["k1"])
        until("the queue is open", lambda: guest.send("POST", "/queue").status == 200, 10, 0.3)
        for method, path, headers, status in (("POST", "/queue", {}, 200), ("GET", "/queue", {TICKET: "x"}, 400), ("GET", "/api", {}, 403)):
            r = rig.ask("k1", method, path, {**guest.login(), **headers, "Origin": web})
            eq((r.status, r.headers["Access-Control-Allow-Origin"], r.headers["Access-Control-Expose-Headers"]), (status, web, "Retry-After"), "%s %s" % (method, path))
            eq(status == 200 or int(r.headers["Retry-After"]) >= 1, True, "Retry-After")
        quiet_logs(rig, [guest])


CASES = {"%s_%s" % (kind, auth): functools.partial(flow, kind, {"jwt": "jwt", "key": "key-auth"}[auth])
         for kind, auth in (("standalone", "jwt"), ("standalone", "key"), ("sentinel", "jwt"), ("cluster", "key"))}
CASES.update({"chain_" + kind: functools.partial(chain, kind, auth) for kind, auth in (("standalone", "jwt"), ("sentinel", "jwt"), ("cluster", "key-auth"))})
CASES.update({f.__name__: f for f in (no_dict, other_429, guard_no_dict, cors)})

if __name__ == "__main__":
    main(CASES)
