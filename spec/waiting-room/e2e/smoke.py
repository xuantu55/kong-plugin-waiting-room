"""T12: the plugin in a real Kong, from the login to the API. usage: [KONG_IMAGE=kong:3.9.5] [WR_REDIS=8] smoke.py [case ...]"""
import base64
import collections
import copy
import functools
import hashlib
import hmac
import http.client
import itertools
import json
import re
import secrets
import time
from concurrent.futures import ThreadPoolExecutor

from rig import ROOT, Answer, Rig, claims, client, eq, jwt, main, until

TICKET, PASS = "X-Waiting-Room-Ticket", "X-Waiting-Room-Pass"
PROMETHEUS = {"name": "prometheus"}
# Counts how often backend-guard keeps a request to wait for a slot: every wait, however short, starts with this one function.
# In front of the login, so x-waits only asks for the number.
WAITS = {"name": "pre-function", "config": {"access": ["""
local slots, seen = require "kong.plugins.backend-guard.slots", ngx.shared.kong_locks
if not slots.counted then
  local real = assert(slots.wait_enter, "backend-guard has no wait_enter any more")
  slots.counted, slots.wait_enter = true, function(...) seen:incr("test:waits", 1, 0); return real(...) end
end
if kong.request.get_header("x-waits") then return kong.response.exit(200, { waits = seen:get("test:waits") or 0 }) end
"""]}}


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


def quiet_logs(rig, guests, admin=None):
    """T12.5: nothing of a guest and no secret in the logs of Kong, at level info. admin: the node with the Admin API, if not each has it."""
    words = {rig.key, rig.password, rig.login, "eyJ"} | {g.name for g in guests} | {s for g in guests for s in g.secrets}
    for node in rig.nodes:
        words |= {c["id"] for c in rig.ask(admin or node, "GET", "/consumers", port=8001).body["data"]}
        text = rig.logs(node)
        eq([w for w in words if w in text], [], "found in the log of " + node)
        # Lines of the cluster library about a slow Redis are no error of ours.
        eq([x for x in text.splitlines() if any(w in x for w in ("[crit]", "[alert]", "runtime error", "stack traceback"))][:3], [], "errors in the log of " + node)
        eq("GET /" in text or "POST /" in text, True, "the log was read")


def no_failed_call(rig):
    """A call to Redis that fails now and then would still let the guests through, as the next one comes soon."""
    eq([x for n in rig.nodes for x in rig.logs(n).splitlines() if "waiting-room: a call for queue" in x], [], "failed calls to Redis")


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
        # nginx takes "_" for "-" in the name of a header, so each of these is a pass.
        for name in ["X" + "".join(x) for x in itertools.product(("-Waiting", "_Waiting"), ("-Room", "_Room"), ("-Pass", "_Pass"))]:
            for headers in ({name: alice.pass_token}, {name: alice.pass_token, PASS: alice.pass_token}):
                r = rig.ask(nodes[0], "GET", "/api", {**alice.login(), **headers})
                eq((r.status, [h for h in r.body["headers"] if "waiting" in h.lower()]), (200, []), "what the backend may not see, sent as %s" % list(headers))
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
        version = re.search(r'VERSION = "([^"]+)"', (ROOT / "kong/plugins/waiting-room/handler.lua").read_text())[1]
        for m in seen:
            eq({k: v for k, v in m.items() if k.startswith("build_info")}, {'build_info{version="%s"}' % version: 1}, "the version")
            eq((m['recovering{queue="loan"}'], m['config_conflict{queue="loan"}'], m["dict_free_bytes"] > 0), (0, 0, True), "gauges")
            eq(m['serving{queue="loan"}'] > 0 and m['sync_age_seconds{queue="loan"}'] < 2, True, "gauges of the timer")
        quiet_logs(rig, guests)


def half_moved(rig):
    """Moves the queue to another node of the Cluster and stops before the slot follows: the old node answers each call with ASK. Returns the new node."""
    def cli(host, *words):
        return rig.cli(host, *words, password=rig.password)
    old, key = next((h, k) for h in rig.redis_hosts for k in cli(h, "keys", "waiting-room:*").split())
    new = next(h for h in rig.redis_hosts if h != old)
    slot = cli(old, "cluster", "keyslot", key)
    eq(cli(new, "cluster", "setslot", slot, "importing", cli(old, "cluster", "myid")), "OK", "importing")
    eq(cli(old, "cluster", "setslot", slot, "migrating", cli(new, "cluster", "myid")), "OK", "migrating")
    eq(cli(old, "migrate", rig.ip(new), "6379", key, "0", "2000", "auth", rig.password), "OK", "the move of the key")
    eq("ASK " + slot in cli(old, "exists", key), True, "the old node says ASK")
    return new


def acl(kind):
    """T33: a user of Redis with the keys and commands that the README names, and no other, is enough."""
    text = (ROOT / "kong/plugins/waiting-room/README.md").read_text()
    text = text[text.index("- An ACL user needs"):text.index("Without `INFO`")]
    rights = {start: [w for part in line.split("`")[1::2] for w in part.split() if w[0] in "+~"]
              for start in ("- An ACL", "- every mode", "- a `database`", "- mode `sentinel`", "- mode `cluster`")
              for line in text.splitlines() if line.strip().startswith(start)}
    eq((len(rights), all(rights.values())), (5, True), "what the README names: %s" % rights)
    mode = [w for w in rights.get("- mode `%s`" % kind, []) if not w.startswith("+sentinel|")]
    data = rights["- An ACL"] + rights["- every mode"] + mode + (rights["- a `database`"] if kind == "standalone" else [])
    with Rig() as rig:
        redis = {**rig.redis(kind), "username": "wr"}
        users = [(h, 6379, data) for h in rig.redis_hosts]
        if kind == "standalone":
            redis["database"] = 1
        if kind == "sentinel":
            redis["sentinel_username"] = "wr"
            users += [(n["host"], n["port"], [w for w in rights["- mode `sentinel`"] if w.startswith("+sentinel|")]) for n in redis["sentinel_nodes"]]
        for host, port, may in users:
            eq(rig.cli(host, "acl", "setuser", "wr", "on", ">" + rig.password, *may, port=port, password=rig.password), "OK", "the user on " + host)
        rig.kong("k1", rig.config(redis, everywhere=[PROMETHEUS]))
        each_open(rig)
        if kind == "cluster":
            half_moved(rig)
        guest = Guest(rig, names(1)[0], ["k1"])
        eq(guest.call("GET", "/api").status, 200, "the API")
        for host, port, _ in users:
            eq(rig.cli(host, "acl", "log", port=port, password=rig.password, check=True), "", "refused by " + host)
        quiet_logs(rig, [guest])
        no_failed_call(rig)


def tls(kind):
    """T34: Redis, Sentinel and the nodes of a Cluster speak only TLS, with certificates for redis.test from a CA of their own."""
    with Rig(tls="redis.test") as rig:
        redis = {**rig.redis(kind), "ssl": True, "username": "wr"}
        trust = {"KONG_LUA_SSL_TRUSTED_CERTIFICATE": "system,/rig/ca.crt"}

        def cli(host, *words):
            return rig.cli(host, *words, password=rig.password, check=True)

        def node(name, env=trust, **more):
            rig.kong(name, rig.config({**redis, **more}, everywhere=[PROMETHEUS]), env=env)

        for h in rig.redis_hosts:
            eq(cli(h, "acl", "setuser", "wr", "on", ">" + rig.password, "~*", "+@all"), "OK", "the user on " + h)
        node("k1", server_name="redis.test")
        node("k2")                          # no name: only the CA is checked, as the README says
        node("k3", env=None, ssl_verify=False, server_name="nobody.test")       # no certificate has this name
        guests = [Guest(rig, u, [n]) for u, n in zip(names(3), rig.nodes)]

        def reach(host):
            """Which nodes of Kong are logged in there, and which had an answer of Redis in the last 2 s. The timer calls every 0.2 s."""
            text = cli(host, "client", "list").splitlines()
            return ([n for n in rig.nodes if any(" addr=%s:" % rig.ip(n) in x and " user=wr " in x for x in text)],
                    [n for n in rig.nodes if rig.metrics(n)['sync_age_seconds{queue="loan"}'] < 2])

        def each_certificate(host):
            """`host` has the data. How to get there is known, or others tell it, and they still show the good certificate."""
            for crt, who in (("name", ["k2", "k3"]), ("stranger", ["k3"]), ("good", ["k1", "k2", "k3"])):
                eq(cli(host, "config", "set", "tls-cert-file", "/rig/%s.crt" % crt), "OK", "the new certificate")
                cli(host, "client", "kill", "user", "wr")
                until("with %s.crt on %s only %s get there" % (crt, host, who), lambda: reach(host) == (who, who), 15, 0.2)

        each_open(rig)
        for g in guests:
            eq(g.call("GET", "/api").status, 200, "the API")
        quiet_logs(rig, guests)
        no_failed_call(rig)
        key = rig.queue_keys()[0]
        each_certificate(next(h for h in rig.redis_hosts if key in cli(h, "keys", "*") and "role:master" in cli(h, "info", "replication")))
        if kind == "cluster":
            each_certificate(half_moved(rig))       # a call goes to the old node, and from there to this one
        node("k4", server_name="other.test")
        node("k5", env=None)
        node("k6", env=None, server_name="redis.test")
        # The first connection of each: to Redis, to a Sentinel, to a node of the Cluster that tells the slots.
        first = {"standalone": "failed: connect failed: ", "sentinel": "failed: sentinel: s", "cluster": "try_hosts_slots(): unable to connect "}[kind]
        for n, why in (("k4", "certificate host mismatch"), ("k5", "self-signed certificate in certificate chain"), ("k6", "self-signed certificate in certificate chain")):
            def said():
                return [x for x in rig.logs(n).splitlines() if "waiting-room: a call for queue" in x or "unable to connect" in x]
            # On a slow machine the first call may just run out of time. The plugin then says nothing for 30 s.
            until(lambda: "%s says %s%s, not only %s" % (n, first, why, said()[-3:]), lambda: any(first in x and why in x for x in said()), 70)
            eq(rig.metrics(n).get('recovering{queue="loan"}'), 1, "the queue on %s is not open" % n)


def header_name():
    """T45: a proxy or a plugin sets the header that names the guest. Kong also reads X_User_Id as X-User-Id, and old versions prefer it."""
    who = {"source": "header", "name": "X-User-Id"}
    proxy = {"name": "pre-function", "config": {"access": ["ngx.req.set_header('X-User-Id', kong.request.get_query_arg('login'))"]}}   # nobody: removes it
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.redis(), queue={"identity": who}, door={"identity": who}, front=[proxy], api=[proxy], everywhere=[PROMETHEUS]))
        each_open(rig)

        def ask(method, path, login=None, headers=None):
            return rig.ask("k1", method, path + ("?login=" + login if login else ""), {"Authorization": rig.bearer("app"), **(headers or {})})

        def sub(r):
            eq(r.status, 200, "the queue: %s" % r.raw)
            return claims(r.body.get("ticket") or r.body["pass"])["sub"]
        alice, bob = sub(ask("POST", "/queue", "alice")), sub(ask("POST", "/queue", "bob"))
        eq(alice != bob, True, "two guests")
        for name in ("X_User_Id", "x_user_id", "X_User-Id", "X-User-Id"):
            for value in ("bob", "1", "2"):
                eq(sub(ask("POST", "/queue", "alice", {name: value})), alice, "alice with %s: %s" % (name, value))
            r = ask("POST", "/queue", None, {name: "bob"})
            eq((r.status, r.body.get("reason")), (401, "identity_missing"), "nobody with %s: bob" % name)
        many = {"h%d" % i: "1" for i in range(1100)}
        eq(sub(ask("POST", "/queue", "alice", dict(list(many.items())[:900]))), alice, "alice with 900 more headers")
        r = ask("POST", "/queue", "alice", many)                         # more than Kong reads: there may be a second one. Kong 3.9.5 itself refuses them
        eq((r.status, r.body.get("reason")) in ((401, "identity_missing"), (400, None)), True, "alice with 1100 more headers: %s" % r.raw)
        time.sleep(1.5)                                                  # Kong adds up the numbers of its workers once a second
        eq(rig.metrics("k1")['issued_total{queue="loan"}'], 2, "numbers for two guests")
        got = until("alice is in", lambda: ask("POST", "/queue", "alice").body.get("pass"), 15, 0.3)
        eq(ask("GET", "/api", "alice", {PASS: got, "X_User_Id": "bob"}).status, 200, "the API for alice")
        for login in ("bob", None):
            r = ask("GET", "/api", login, {PASS: got, "X_User_Id": "alice"})
            eq(r.status in (401, 403), True, "the pass of alice in the hands of %s: %s" % (login, r.raw))


def part(b):
    return base64.urlsafe_b64encode(b if isinstance(b, bytes) else json.dumps(b).encode()).decode().rstrip("=")


def signed(key, head, body):
    text = part(head) + "." + part(body)
    return text + "." + part(hmac.new(key.encode(), text.encode(), hashlib.sha256).digest())


def bad_tokens(good, key):
    """What may come in the place of `good`. key: signs some of it, which no guest can do; the plugin must stand that too, and may take it."""
    head, body, end = good.split(".")
    h, b = json.loads(base64.urlsafe_b64decode(head + "==")), claims(good)
    yield from ("", " ", ".", "..", "...", "a", "a.b", "a.b.c", "null", "[]", "Bearer " + good, good + "." + end, good + ".", good + " x", good + "," + good, good * 2,
                "." + body + "." + end, head + ".." + end, head + "." + body + ".", head + "." + body, "%00", "\xff\xfe.\x80.\xe9", "a" * 6000, "." * 6000, "=" * 99)
    yield from (good[:n] for n in range(1, len(good), 17))
    for i in range(0, len(good), 5):                                     # another letter here and there
        yield good[:i] + ("A" if good[i] != "A" else "B") + good[i + 1:]
    deep = b"[" * 3000
    odd = [b"", b"null", b"1", b'"x"', b"[]", b"{}", b"{", b"\xff\x00", b"1e999", deep, b'{"alg":' + deep]
    for x in odd:
        yield part(x) + "." + body + "." + end
        yield head + "." + part(x) + "." + end
        yield signed(key, h, x)
        yield signed(key, x, b)
    for more in ({"alg": "none"}, {"alg": "None"}, {"alg": "HS512"}, {"alg": "RS256"}, {"alg": ["HS256"]}, {"alg": None}, {"alg": {}}, {"enc": "A128CBC-HS256"}, {"enc": 1},
                 {"alg": "dir", "enc": "A256GCM"}, {"kid": None}, {"kid": 1}, {"kid": ["k1"]}, {"kid": "k2"}, {"kid": "k1\0"}):
        yield part({**h, **more}) + "." + body + "."
        yield signed(key, {**h, **more}, b)
    for more in ({"x5u": "http://backend:9000/"}, {"x5c": ["x"]}, {"jwk": {"kty": "oct", "k": ""}}):
        yield signed("", {**h, **more}, b)
    for wrong in ("", "secret", "k1", key[:-1]):
        for kid in ("k1", "k2", None):
            yield signed(wrong, {**h, "kid": kid}, b)
    for name in b:                                                       # each claim of another type
        for v in (None, "", "x", -1, 0, 1.5, 1e15, 1e300, True, [], {}, [b[name]]):
            if v != b[name]:
                yield signed(key, h, {**b, name: v})


def hostile(enforce):
    """T47: whatever a guest sends: no 500, no way in without a pass, no error in the log. And with enforce off nobody is refused."""
    with Rig() as rig:
        rate = 50 if enforce else 0.5                                    # in the dry run, slow enough that most would wait
        rig.kong("k1", rig.config(rig.redis(), queue={"enforce": enforce, "admit_rate": rate}, door={"enforce": enforce}, everywhere=[PROMETHEUS]))
        each_open(rig)
        login = {"Authorization": rig.bearer("alice")}

        def ask(method, path, headers=(), body=None):
            c = http.client.HTTPConnection("127.0.0.1", rig.ports["k1", 8000], timeout=20)
            try:
                c.putrequest(method, path)
                for k, v in list(headers) + ([("Content-Length", str(len(body)))] if body is not None else []):
                    c.putheader(k, v.encode("latin-1"))
                c.endheaders(body)
                r = c.getresponse()
                return Answer(r.status, r.headers, r.read())
            finally:
                c.close()
        me = list(login.items())

        def let_in(r):
            return r.status == 200 and bool(r.body.get("pass"))
        first = ask("POST", "/queue", me)
        eq(first.status == 200 if enforce else let_in(first), True, "a number: %s" % first.raw)
        if enforce:
            until("alice is in", lambda: ask("POST", "/queue", me).body.get("pass"), 15, 0.2)
        again = ask("POST", "/queue", me)
        eq(let_in(again), True, "a pass for alice: %s" % again.raw)
        good = again.body["pass"]
        eq(ask("GET", "/api", me + [(PASS, good)]).status, 200, "the good pass")
        gen = rig.cli("redis", "hget", rig.queue_keys()[0], "gen", password=rig.password).strip()
        ticket = signed(rig.key, {"typ": "JWT", "alg": "HS256", "kid": "k1"}, {
            "typ": "wr-ticket", "q": "loan", "sub": claims(good)["sub"], "g": gen, "n": 1, "iat": int(time.time()), "exp": int(time.time()) + 600})
        eq(let_in(ask("GET", "/queue", me + [(TICKET, ticket)])), True, "the good ticket, which is of the one with the first number")
        if enforce:
            for path, name, value, want in (("/api", PASS, good, (403, "pass_invalid")), ("/queue", TICKET, ticket, (400, "ticket_invalid"))):
                r = ask("GET", path, [("Authorization", rig.bearer("bob")), (name, value)])
                eq((r.status, r.body.get("reason")), want, "what is of alice, in the hands of bob: %s" % r.raw)
        sent, mine = [], claims(good)["sub"]

        def may_pass(value, path):
            """Signed with our key, bit for bit, and it says that it is for alice, for this queue and for this use."""
            text, _, end = value.strip().rpartition(".")
            if not re.fullmatch("[A-Za-z0-9_-]{43}", end) or base64.urlsafe_b64decode(end + "=") != hmac.new(rig.key.encode(), text.encode(), hashlib.sha256).digest():
                return False
            c = claims(value)
            return (c["typ"], c["q"], c["sub"]) == ("wr-pass" if path == "/api" else "wr-ticket", "loan", mine)

        def knock(way, name, value, path, headers):
            r = ask("GET", path, me + headers)
            fine = (r.status == 200 if path == "/api" else let_in(r)) if not enforce else 400 <= r.status < 500 or r.status == 200 and may_pass(value, path)
            sent.append((r.status, r.body.get("reason")))
            return None if fine else "%s %s %r: %d %s" % (way, name, value[:300], r.status, r.raw[:120])
        jobs = []
        for bad in dict.fromkeys([good, ticket, *bad_tokens(good, rig.key), *bad_tokens(ticket, rig.key)]):      # each as a pass and as a ticket
            jobs.append(("one", PASS, bad, "/api", [(PASS, bad)]))
            jobs.append(("one", TICKET, bad, "/queue", [(TICKET, bad)]))
        for bad in ("", "a.b.c", good[:-9]):
            jobs.append(("two", PASS, bad, "/api", [(PASS, bad), (PASS, bad)]))
            jobs.append(("two", TICKET, bad, "/queue", [(TICKET, bad), (TICKET, bad)]))
            jobs.append(("_", PASS, bad, "/api", [(PASS.replace("-", "_"), bad)]))
            jobs.append(("_", TICKET, bad, "/queue", [(TICKET.replace("-", "_"), bad)]))
        with ThreadPoolExecutor(8) as pool:
            eq([x for x in pool.map(lambda j: knock(*j), jobs) if x][:5], [], "answers that should not be")
            # Who logs in decides about sub, not we: what it is must not matter.
            somebody = [" ", "a", "a\0", "a\0b", "\u00e9", "\U0001f600", "x" * 5000, "1", "{}", "null", "%s", "\r\n", 1, 0, -1, 2 ** 53 - 1]
            nobody = ["", 1.5, 2 ** 53, 1e300, True, None, [], {}, ["a"], {"a": 1}]
            subs = somebody + nobody
            got = list(pool.map(lambda v: ask("POST", "/queue", [("Authorization", "Bearer " + jwt("app", rig.login, sub=v))]), subs))
            want = [200] * len(somebody) + [401] * len(nobody)
            eq([(v, r.status, r.raw[:120]) for v, r, w in zip(subs, got, want) if r.status != w], [], "a login with this sub")
            ids = [claims(r.body.get("ticket") or r.body["pass"])["sub"] for r in got if r.status == 200]
            eq(len(set(ids)), len(ids), "each sub another guest")
            for method in ("HEAD", "PUT", "DELETE", "PATCH", "OPTIONS", "FOO"):
                r = ask(method, "/queue", me)
                eq((r.status, r.headers.get("Allow")), (405, "GET, POST"), method)
            for body in (b"", b"{", b"\0" * 9, b"x" * 300000):
                eq(let_in(ask("POST", "/queue", me, body)), True, "a pass for alice, who sends %d bytes" % len(body))
            eq(enforce or [v for v, r in zip(subs, got) if r.status == 200 and not let_in(r)], enforce or [], "a dry run that lets somebody wait")
        eq(ask("GET", "/api", me + [(PASS, good)]).status, 200, "the good pass at the end")
        time.sleep(1)
        eq([k for k in rig.metrics("k1") if "error" in k], [], "what the plugin could not do")
        text = rig.logs("k1")
        eq([x for x in text.splitlines() if "[error]" in x or "exited on signal" in x or "let through" in x][:3], [], "errors in the log")
        quiet_logs(rig, [])
        return "%d requests: %s" % (len(sent), dict(collections.Counter(sent).most_common()))


def started_by_root(owner, mode):
    """T44: root starts Kong, and the workers are of the user kong. In a prefix of root they can make no file. In one of kong with the
    sticky bit, where all may write, Linux lets nobody open a file of root in the way that would also make it."""
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.redis(), everywhere=[PROMETHEUS]), user="root", env={"KONG_PREFIX": "/srv/kong"},
                 first="mkdir /srv/kong && chown %s /srv/kong && chmod %s /srv/kong" % (owner, mode))
        def who(what, *more):
            return rig.exec("k1", "sh", "-c", what, *more)
        eq(who("stat -c '%U %a' /srv/kong"), owner + " " + mode, "the prefix")
        if mode == "1777":
            eq(int(who("cat /proc/sys/fs/protected_regular")) > 0, True, "this kernel guards such folders")
        eq(who('for p in /proc/[0-9]*; do case "$(tr "\\0" " " < $p/cmdline)" in "nginx: worker"*) stat -c %U $p;; esac; done').split(), ["kong"] * 2, "the user of the workers")
        guest = Guest(rig, names(1)[0], ["k1"])
        each_open(rig)
        guest.enter()
        rig.exec("k1", "kong", "reload", "-p", "/srv/kong")
        time.sleep(7)           # the old workers are gone after 5 s
        guest = Guest(rig, "late", ["k1"])
        guest.enter()
        quiet_logs(rig, [guest])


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
    return [{k: v for k, v in x.items() if k not in ("end", "took")} for x in told_by_backend(rig)]


def told_by_backend(rig):
    return [json.loads(x[4:]) for x in rig.logs("backend").splitlines() if x.startswith("TRY ")]


def peak(rig, what):
    """The most requests of this x-try that the backend had at one moment, by its own clock."""
    spans = [(x["end"] - x["took"], x["end"]) for x in told_by_backend(rig) if x["try"] == what]
    return max(sum(a <= start < b for a, b in spans) for start, _ in spans)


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
        guard = [{"name": "backend-guard", "config": {"limit": limit, "limit_scope": "cluster", "hold_timeout": 1, "group": "loan-api", "redis": redis}}]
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
            # Half of them on each node, where they stay: a free slot goes to the node where a request waits for it. With `hold_timeout` 0
            # it may be gone again each time that a refused guest comes back.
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
            settles(lambda: [rig.metrics(n).get('rejected_total{queue="loan",reason="%s",role="pass_check"}' % reason) for n in nodes], [1, 1], reason)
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


def guard_redis_down():
    """The Redis that both plugins use dies and comes back empty: who has a pass goes on, the guard still limits, the queue opens again."""
    limit, nodes = 4, ["k1", "k2"]
    with Rig() as rig:
        rig.add_guard()
        redis = rig.redis()
        guard = [{"name": "backend-guard", "config": {"limit": limit, "limit_scope": "cluster", "hold_timeout": 0, "group": "loan-api", "redis": redis}}]
        config = rig.config(redis, queue={"admit_rate": 100}, api=[WAITS, *guard], everywhere=[PROMETHEUS])
        with ThreadPoolExecutor() as pool:
            list(pool.map(lambda n: rig.kong(n, config, plugins="bundled,waiting-room,backend-guard", env={"KONG_UNTRUSTED_LUA": "on"}), nodes))
        each_open(rig)
        until("the guard knows both nodes", lambda: guard_sum(rig, "nodes") == 4, 15, 0.2)
        guests = [Guest(rig, n, nodes) for n in names(13)]
        *crowd, late = guests
        for g in crowd:
            g.enter()

        def at_once(what, most):
            """All of the crowd hold a request for 5 s, half of them on each node, one try each. -> how many each node let through"""
            with ThreadPoolExecutor(len(crowd)) as pool:
                got = list(pool.map(lambda x: rig.ask(nodes[x[0] % 2], "POST", "/api/" + what, {**x[1].login(), PASS: x[1].pass_token, "x-hold": "5", "x-try": what}, b"{}"), enumerate(crowd)))
            says = [(r.status, r.body.get("source"), r.body.get("reason")) for r in got]
            eq(set(says) <= {(200, None, None), (429, "backend-guard", "capacity")}, True, "answers %s: %s" % (what, sorted(set(says), key=str)))
            let = [sum(r.status == 200 for r in got[i::2]) for i in range(2)]
            eq(1 <= sum(let) < len(crowd), True, "some got through and some were refused, %s: %s" % (what, let))
            # The guard has no hold, so nobody waits for a slot.
            eq([rig.ask(n, "GET", "/api", {"x-waits": "1"}).body for n in nodes], [{"waits": 0}] * 2, "requests that the guard kept waiting, by node, " + what)
            settles(lambda: sum(x["try"] == what for x in came_through(rig)), sum(let), "what the backend got, " + what)
            # Not the number let through: on a slow machine a late one takes the slot of one that has ended.
            eq(peak(rig, what) <= most, True, "at the same time in the backend, %s: %d" % (what, peak(rig, what)))
            return let
        before = at_once("before", limit)
        rig.kill("redis")
        until("both plugins have missed Redis for 4 s", lambda: min([rig.metrics(n)['sync_age_seconds{queue="loan"}'] for n in nodes] + guard_each(rig, "sync_age_seconds")) > 4, 30, 0.3)
        # Without Redis a node keeps its share, or uses one slot (fallback_limit) when it had none.
        away = at_once("away", limit + 1)
        eq(min(away) >= 1, True, "each node lets somebody through without Redis: %s" % away)
        for n in nodes:
            r = rig.ask(n, "POST", "/queue", late.login())
            eq((r.status, r.body.get("source"), r.body.get("reason")), (503, "waiting-room", "unavailable"), "a newcomer on %s without Redis" % n)
        rig.start("redis")
        late.enter()
        eq(late.call("POST", "/api", b"{}").status, 200, "the newcomer in the end")
        each_open(rig)
        settles(lambda: max([rig.metrics(n)['sync_age_seconds{queue="loan"}'] for n in nodes] + guard_each(rig, "sync_age_seconds")) < 3, True, "both talk to Redis again")
        settles(lambda: (guard_sum(rig, "nodes"), guard_sum(rig, "inflight")), (4, 0), "the guard knows both nodes again, and holds nothing")
        after = at_once("after", limit)
        eq([g.count("POST") for g in guests], [1] * len(guests), "numbers taken")
        quiet_logs(rig, guests)
        return "of %d at once, with a limit of %d, by node: %s before, %s without Redis, %s after" % (len(crowd), limit, before, away, after)


def ahead(rig, node):
    """Seconds that the clock of the containers is ahead of the one here. Docker on a Mac has its own, and 0.6 s has been seen."""
    tries = []
    for _ in range(5):
        before, there, after = rig.now(), float(rig.exec(node, "date", "+%s.%N")), rig.now()
        tries.append((after - before, there - (before + after) / 2))
    return min(tries)[1]


def guard_pass_expired():
    """The guard stays full for longer than a pass lives: 429 with the pass, then 403 pass_expired, then the guest queues once more and gets through."""
    with Rig() as rig:
        rig.add_guard()
        guard = [{"name": "backend-guard", "config": {"limit": 1, "limit_scope": "node", "hold_timeout": 0}}]
        rig.kong("k1", rig.config(rig.redis(), queue={"admit_rate": 100, "claim_window": 30, "pass_ttl": 40}, api=guard, everywhere=[PROMETHEUS]),
                 plugins="bundled,waiting-room,backend-guard")
        each_open(rig)
        holder, alice = guests = [Guest(rig, n, ["k1"]) for n in names(2)]
        holder.extra, alice.extra = {"x-hold": "50", "x-try": "hold"}, {"x-try": "alice"}
        for g in guests:
            g.enter()
        old, asked, send, times = alice.pass_token, len(alice.sent), alice.send, []
        eq(claims(old)["exp"] - claims(old)["iat"], 40, "the life of the pass")

        def timed(*a, **k):
            """The time before and after each request."""
            before = rig.now()
            r = send(*a, **k)
            times.append((before, rig.now()))
            return r
        alice.send = timed
        with ThreadPoolExecutor(1) as pool:
            held = pool.submit(holder.call, "POST", "/api/hold", b"{}")
            until("the guard is full", lambda: guard_sum(rig, "inflight") == 1, 15, 0.2)
            eq(alice.call("POST", "/api/orders", b'{"amount":7}').status, 200, "alice in the end")
            eq(held.result().status, 200, "the holder, whose pass ended while the request ran")
        eq(len(times), len(alice.sent) - asked, "times")
        api = [(x[2:], y[2]) for x, y in zip(alice.sent[asked:], alice.full[asked:]) if x[1] != "/queue"]
        busy = (429, "backend-guard", "capacity")
        refused = [i for i, x in enumerate(api) if x[0] == (403, "waiting-room", "pass_expired")]
        eq(len(refused), 1, "answers pass_expired: %s" % [x[0] for x in api])
        eq({x for x in api[:refused[0]]}, {(busy, old)}, "until the pass ended")
        # Up to the first refusal there are only calls of the API, so the times go with them. 5 s: the leeway of the plugin.
        # 0.5 s: what is left of the two clocks.
        end = claims(old)["exp"] + 5 - ahead(rig, "k1")
        eq(times[refused[0] - 1][0] <= end + 0.5, True, "the last try that the old pass was good for came %.1f s after its end" % (times[refused[0] - 1][0] - end))
        eq(times[refused[0]][1] > end - 0.5, True, "pass_expired came %.1f s too early" % (end - times[refused[0]][1]))
        new = alice.pass_token
        eq(new != old, True, "a new pass")
        eq({x for x in api[refused[0] + 1:-1]} | {(busy, new)}, {(busy, new)}, "with the new pass")
        eq(api[-1], ((200, None, None), new), "the last try")
        eq([g.count("POST") for g in guests], [1, 2], "numbers taken")
        settles(lambda: sorted(x["try"] for x in came_through(rig)), ["alice", "hold"], "what the backend got, each once")
        quiet_logs(rig, guests)
        return "%d tries with the first pass, %d with the second" % (refused[0] + 1, len(api) - refused[0] - 1)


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


def many():
    """100 queues on one node: each goes at its own rate, and one that is empty costs about 5 calls to Redis a second, on a connection that stays open."""
    with Rig() as rig:
        config = rig.config(rig.redis(), everywhere=[PROMETHEUS])       # 5 people a second
        queue = config["services"].pop(0)
        for i in range(100):
            s = copy.deepcopy(queue)
            s["name"], s["routes"][0]["name"], s["routes"][0]["paths"] = "q%d" % i, "q%d" % i, ["/q%d/" % i]
            s["plugins"][1]["config"]["queue"] = "q%d" % i
            config["services"].append(s)
        rig.kong("k1", config)
        read = lambda name: {k.split('"')[1]: v for k, v in rig.metrics("k1").items() if k.startswith(name + "{")}
        until("100 queues are open", lambda: sorted(read("recovering").values()) == [0] * 100, 30, 0.5)
        connections = lambda: int(re.search(r"total_connections_received:(\d+)", rig.cli("redis", "info", "stats", password=rig.password))[1])
        old = connections()
        count = collections.Counter(re.findall(r'^\S+ \[\d+ [^l]\S*\] "evalsha" "\w+" "1" "[^"]*\{wr:(\w+)\}', rig.exec("redis", "timeout", "5", "redis-cli", "-a", rig.password, "--no-auth-warning", "monitor", check=False), re.M | re.I))
        new = connections() - old       # redis-cli opens some itself
        eq(new < 20, True, "new connections to Redis in 5 s: %d" % new)
        each = {s["name"]: count[s["name"]] / 5 for s in config["services"] if s["name"] != "api"}
        eq({k: round(v, 1) for k, v in each.items() if not 3 < v < 7}, {}, "queues with too few or too many calls to Redis a second")
        busy = ["q%d" % i for i in range(0, 100, 10)]
        ask = lambda name, i, method="POST", ticket=None: rig.ask("k1", method, "/%s/" % name, {"Authorization": rig.bearer("guest%d" % i), **({TICKET: ticket} if ticket else {})})
        with ThreadPoolExecutor(10) as pool:
            for i in range(0, 2000, 10):        # until enough people wait for all of the 8 s, however slow this machine is
                got = list(pool.map(lambda x: ask(*x), [(name, j) for j in range(i, i + 10) for name in busy]))
                eq({r.status for r in got}, {200}, "answers")
                served, tail = read("serving"), read("tail")
                if min(tail[name] - served[name] for name in busy) >= 70:
                    break
            else:
                raise AssertionError("no 70 people wait in each busy queue: %s" % {name: tail[name] - served[name] for name in busy})
        ticket = got[-1].body["ticket"]
        eq([(r.status, r.body.get("reason")) for r in (ask(busy[-1], i + 9, "GET", ticket), ask(busy[0], i + 9, "GET", ticket))], [(200, None), (400, "ticket_invalid")], "a ticket in its own queue, and in another one")
        since, first = time.time(), read("serving")
        time.sleep(8)
        last, took = read("serving"), time.time() - since
        speed = {name: (last[name] - first[name]) / took for name in last}
        eq([(k, round(v, 1)) for k, v in speed.items() if k in busy and not 4.2 < v < 5.8], [], "queues that do not go at 5 a second")
        eq([k for k, v in speed.items() if k not in busy and v], [], "empty queues that move")
        eq([x for x in rig.logs("k1").splitlines() if "waiting-room" in x and ("[warn]" in x or "[error]" in x)][:3], [], "lines of the plugin in the log")
        return "%.1f to %.1f calls to Redis a second for each queue; %d people in each of 10, which go at %.1f to %.1f people a second" % (min(each.values()), max(each.values()), i + 10, min(speed[x] for x in busy), max(speed[x] for x in busy))


CASES = {"%s_%s" % (kind, auth): functools.partial(flow, kind, {"jwt": "jwt", "key": "key-auth"}[auth])
         for kind, auth in (("standalone", "jwt"), ("standalone", "key"), ("sentinel", "jwt"), ("cluster", "key"))}
CASES.update({"chain_" + kind: functools.partial(chain, kind, auth) for kind, auth in (("standalone", "jwt"), ("sentinel", "jwt"), ("cluster", "key-auth"))})
CASES.update({"acl_" + kind: functools.partial(acl, kind) for kind in ("standalone", "sentinel", "cluster")})
CASES.update({"tls_" + kind: functools.partial(tls, kind) for kind in ("standalone", "sentinel", "cluster")})
CASES.update({"hostile_" + name: functools.partial(hostile, on) for name, on in (("on", True), ("off", False))})
CASES.update({"started_by_root_" + name: functools.partial(started_by_root, *how) for name, how in (("own", ("root", "755")), ("sticky", ("kong", "1777")))})
CASES.update({f.__name__: f for f in (header_name, no_dict, other_429, guard_no_dict, guard_redis_down, guard_pass_expired, cors, many)})

if __name__ == "__main__":
    main(CASES)
