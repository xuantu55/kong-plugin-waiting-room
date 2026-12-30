"""The alert rules in tools/alerts and the dashboard in tools/grafana, in a real Prometheus that reads real nodes. usage: [KONG_IMAGE=kong:3.9.5] alerts.py [case ...]

Every time in the rules is 30 times shorter here, and Prometheus reads the nodes once a second. It is the `prometheus` of this
machine, or the image of the same version. A case is quiet first, then something breaks, then exactly the alerts for it come.
"""
import collections
import contextlib
import itertools
import json
import pathlib
import re
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request

from concurrent.futures import ThreadPoolExecutor
from claims import PROMETHEUS, open_queue
from rig import Rig, claims, eq, main, until

TOOLS = pathlib.Path(__file__).resolve().parents[3] / "tools"
RULES, BOARD = TOOLS / "alerts/waiting-room.rules.yml", TOOLS / "grafana/waiting-room.json"
IMAGE, FASTER = "prom/prometheus:v3.11.3", 30
UNIT = {"s": 1, "m": 60, "h": 3600}


@contextlib.contextmanager
def watch(rig, nodes):
    """-> a function that gives the alerts of now: {(name, node or None)}. alerts("pending"): also those that come if nothing changes.
    alerts.ask: any question to the API of Prometheus."""
    with tempfile.TemporaryDirectory() as folder:
        text = re.sub(r"(for: |offset |\[)(\d+)([smh])\b", lambda m: "%s%ds" % (m[1], int(m[2]) * UNIT[m[3]] // FASTER), RULES.read_text())
        pathlib.Path(folder, "rules.yml").write_text(text)
        targets = [{"targets": ["127.0.0.1:%d" % rig.ports[n, 8001]], "labels": {"instance": n}} for n in nodes]
        pathlib.Path(folder, "prometheus.yml").write_text(json.dumps({
            "global": {"scrape_interval": "1s", "evaluation_interval": "1s"}, "rule_files": ["rules.yml"],
            "scrape_configs": [{"job_name": "kong", "static_configs": targets}]}))
        pathlib.Path(folder).chmod(0o755)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        own = shutil.which("prometheus")
        start = [own] if own else ["docker", "run", "--rm", "--init", "--network", "host", "-v", folder + ":" + folder + ":ro", IMAGE]
        with open(pathlib.Path(folder, "log"), "w") as log:
            p = subprocess.Popen(start + ["--config.file=%s/prometheus.yml" % folder, "--web.listen-address=127.0.0.1:%d" % port,
                                          "--storage.tsdb.path=%s" % (folder + "/data" if own else "/tmp/data")], stdout=log, stderr=log)

        def ask(path):
            with urllib.request.urlopen("http://127.0.0.1:%d/api/v1/%s" % (port, path), timeout=5) as r:
                return json.load(r)["data"]

        last = [None]

        def ready():
            assert p.poll() is None, pathlib.Path(folder, "log").read_text()[-2000:]
            try:
                up = ask("targets")["activeTargets"]
            except OSError as e:
                last[0] = e
                return False
            last[0] = [(t["labels"]["instance"], t["health"], t["lastError"]) for t in up]
            return len(up) == len(nodes) and any(t["health"] == "up" for t in up)

        def alerts(*more):
            return {(a["labels"]["alertname"][len("WaitingRoom"):], a["labels"].get("instance"))
                    for a in ask("alerts")["alerts"] if a["state"] in ("firing", *more)}
        alerts.ask, alerts.port = ask, port
        try:
            until(lambda: "Prometheus reads the nodes; the last answer: %s" % (last[0],), ready, 60, 0.3)
            yield alerts
        except Exception:
            print("the log of Prometheus:", pathlib.Path(folder, "log").read_text()[-2000:])
            raise
        finally:
            p.terminate()
            try:
                p.wait(20)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


NAMES = itertools.count()


def guest(rig, node):
    """A new one asks for a number -> login, answer"""
    login = {"Authorization": rig.bearer("guest%d" % next(NAMES))}
    return login, rig.ask(node, "POST", "/queue", login)


def come(alerts, want, seconds, meanwhile=lambda: None):
    """Exactly these alerts, together, within that time. None at all: and none that is about to come."""
    end, seen = time.time() + seconds, set()
    while time.time() < end:
        seen = alerts()
        if seen == want and (want or not alerts("pending")):
            return
        meanwhile()
        time.sleep(0.5)
    eq(seen, want, "the alerts after %d s" % seconds)


def quiet(alerts, seconds, meanwhile=lambda: None):
    end = time.time() + seconds
    while time.time() < end:
        meanwhile()
        eq(alerts(), set(), "alerts while all is well")
        time.sleep(0.5)


def times():
    """The rules as they are, with a scrape every 30 s: what must stay quiet, and when each alert comes."""
    here = pathlib.Path(__file__).parent
    with tempfile.TemporaryDirectory() as folder:
        pathlib.Path(folder).chmod(0o755)
        for f in (RULES, here / "alerts.test.yml"):
            shutil.copy(f, folder)
        own = shutil.which("promtool")
        tool = [own] if own else ["docker", "run", "--rm", "-v", folder + ":" + folder + ":ro", "--entrypoint", "promtool", IMAGE]
        r = subprocess.run([*tool, "test", "rules", folder + "/alerts.test.yml"], capture_output=True, text=True)
        assert r.returncode == 0, r.stdout + r.stderr


def redis_lost():
    with Rig() as rig:
        config = rig.config(rig.redis(), queue={"admit_rate": 2}, everywhere=[PROMETHEUS])
        rig.kong("k1", config)
        open_queue(rig, ["k1"])
        for _ in range(250):
            guest(rig, "k1")
        with watch(rig, ["k1"]) as alerts:
            quiet(alerts, 15, lambda: guest(rig, "k1"))
            rig.pause("redis")
            come(alerts, {("StandsStill", None), ("RedisLost", "k1"), ("RefusesNewGuests", "k1")}, 40, lambda: guest(rig, "k1"))
            rig.unpause("redis")
            until("recovery", lambda: rig.metrics("k1")['recovering{queue="loan"}'] == 1, 10, 0.1)
            open_queue(rig, ["k1"])                             # these 7.5 s are not 30 times shorter
            come(alerts, set(), 20)
            quiet(alerts, 5, lambda: guest(rig, "k1"))


def never_reached():
    """A node that starts while Redis is away: its age counts from the start."""
    with Rig() as rig:
        config = rig.config(rig.redis(), everywhere=[PROMETHEUS])
        rig.pause("redis")
        rig.kong("k1", config)
        with watch(rig, ["k1"]) as alerts:
            come(alerts, {("RedisLost", "k1")}, 30)


def settings():
    """Two nodes that disagree, an API that does not know the key of the passes, and an app that does not send them."""
    with Rig() as rig:
        redis, other = rig.redis(), [{"id": "k1", "secret": "another key of 32 characters, 012345"}]
        for node in ("k1", "k2"):
            rig.kong(node, rig.config(redis, queue={"admit_rate": 50}, everywhere=[PROMETHEUS]))
        open_queue(rig, ["k1", "k2"])

        def visit(header="X-Waiting-Room-Pass"):
            for _ in range(3):
                login, r = guest(rig, "k1")
                if r.body.get("pass"):
                    rig.ask("k1", "GET", "/api", {**login, header: r.body["pass"]})
        with watch(rig, ["k1", "k2"]) as alerts:
            quiet(alerts, 15, visit)
            rig.configure("k2", rig.config(redis, queue={"admit_rate": 60}, everywhere=[PROMETHEUS]))
            come(alerts, {("ConfigConflict", None)}, 40, visit)
            rig.configure("k2", rig.config(redis, queue={"admit_rate": 50}, everywhere=[PROMETHEUS]))
            come(alerts, set(), 50, visit)                      # the metric tells for 30 s of the last sign
            rig.configure("k1", rig.config(redis, queue={"admit_rate": 50}, door={"signing_keys": other}, everywhere=[PROMETHEUS]))
            come(alerts, {("RefusesPasses", None), ("NobodyGetsIn", None)}, 40, visit)
            rig.configure("k1", rig.config(redis, queue={"admit_rate": 50}, everywhere=[PROMETHEUS]))
            come(alerts, {("NobodyGetsIn", None)}, 40, lambda: visit("X-Another-Name"))
            come(alerts, set(), 20, visit)


def paused():
    """admit_rate 0: with enforce off everybody gets in, with it on nobody does."""
    with Rig() as rig:
        redis = rig.redis()
        rig.kong("k1", rig.config(redis, queue={"admit_rate": 0, "enforce": False}, door={"enforce": False}, everywhere=[PROMETHEUS]))
        open_queue(rig, ["k1"])
        with watch(rig, ["k1"]) as alerts:
            def visit():
                login, r = guest(rig, "k1")
                eq((r.body["status"], rig.ask("k1", "GET", "/api", login).status), ("admitted", 200), "a guest who does not use the pass")
            quiet(alerts, 15, visit)
            eq(rig.metrics("k1")['waiting{queue="loan"}'] > 0, True, "numbers were given out")
            rig.configure("k1", rig.config(redis, queue={"admit_rate": 0}, everywhere=[PROMETHEUS]))
            come(alerts, {("StandsStill", None)}, 30, lambda: guest(rig, "k1"))


def flapping():
    """Redis loses its data again and again."""
    with Rig() as rig:
        rig.kong("k1", rig.config(rig.redis(), everywhere=[PROMETHEUS]))
        open_queue(rig, ["k1"])
        with watch(rig, ["k1"]) as alerts:
            quiet(alerts, 5)
            for i in range(4):
                rig.cli("redis", "FLUSHALL", password=rig.password)
                until("recovery %d" % i, lambda: rig.metrics("k1")['recovering{queue="loan"}'] == 1, 5)
                if i < 3:
                    eq(alerts(), set(), "alerts after %d recoveries" % (i + 1))
                until("the end of recovery %d" % i, lambda: rig.metrics("k1")['recovering{queue="loan"}'] == 0, 15)
            come(alerts, {("RecoversOften", None)}, 20)


def dashboard():
    """Each question of the dashboard has an answer, and the right one: people who wait, then a dry run, then no Redis.
    What is counted must be what this case has seen, to the last one: the totals are compared while nobody asks anything, so no speed matters.
    The queue stands still (admit_rate 0) while it is filled: every guest who comes makes it longer, however slow this machine is.
    Limits of time are only for what would never come. What passes by, a recovery, is looked up afterwards. A guest is late from 10 to 30 s after the
    call: that alone needs answers within 5 s, as each question to Prometheus here does."""
    board = json.loads(BOARD.read_text())
    panels = {p["title"]: p for p in board["panels"] if p["type"] != "row"}
    eq(len(panels), sum(p["type"] != "row" for p in board["panels"]), "titles, each used once")
    questions = {(title, t["legendFormat"]): t["expr"] for title, p in panels.items() for t in p["targets"]}
    metrics = set(re.findall(r"kong_waiting_room_(\w+)", " ".join(questions.values())))
    readme = set(re.findall(r"^\| `kong_waiting_room_(\w+)`", (TOOLS.parent / "kong/plugins/waiting-room/README.md").read_text(), re.M))
    eq((metrics - readme, readme - metrics), (set(), {"tail"}), "metrics that only the dashboard, or only the README has")     # tail is in "waiting"
    # Everything that is counted is asked for in one form, a sum of rates. Without the rate it is the sum of the counters themselves.
    form = re.compile(r'(sum by \([a-z, ]+\)) \(rate\((kong_waiting_room_\w+_total\{queue="\$queue"\})\[\$__rate_interval\]\)\)')
    counters = {k: "%s (%s)" % m.groups() for k, m in ((k, form.fullmatch(expr)) for k, expr in questions.items()) if m}
    eq({k[0] for k, expr in questions.items() if "_total" in expr and k not in counters}, {"Recoveries in the last hour"}, "questions about counters in another form")
    with Rig() as rig:
        redis = rig.redis()
        config = lambda enforce, rate=2, **q: rig.config(redis, queue={"admit_rate": rate, "enforce": enforce, **q}, door={"enforce": enforce}, everywhere=[PROMETHEUS])
        for node in ("k1", "k2"):
            rig.kong(node, config(True, max_queue=240))
        open_queue(rig, ["k1", "k2"])
        with watch(rig, ["k1", "k2"]) as alerts:
            def values(expr, legend, **at):
                """-> {labels in the legend: value} for a question, as Grafana sends it. time=...: as it was then."""
                expr = expr.replace("$queue", "loan").replace("$__rate_interval", "10s")
                eq("$" in expr, False, "a variable that nobody fills: " + expr)
                return {re.sub(r"{{(\w+)}}", lambda m: x["metric"][m[1]], legend): float(x["value"][1])
                        for x in alerts.ask("query?" + urllib.parse.urlencode({"query": expr, **at}))["result"]}

            def answer(title, **at):
                return {k: v for (t, legend), expr in questions.items() if t == title for k, v in values(expr, legend, **at).items()}

            def shown(title, **at):
                """The words of a tile that shows a state."""
                (value,) = answer(title, **at).values()
                return next(o["text"] for m in panels[title]["fieldConfig"]["defaults"]["mappings"] for k, o in m["options"].items() if float(k) == value)

            seen, moments = [], []      # (title, label) of everything that must be counted, by the answers that came; how many at each agree()
            saw = lambda *what: seen.append(what)

            def take(node, dry=False):
                """A new guest -> login, answer"""
                login, r = guest(rig, node)
                if dry:
                    eq("pass" in r.body, True, "a new guest in the dry run is let in: %s" % r.body)
                if r.body.get("reason"):
                    saw("Refused, per second", "queue_endpoint " + r.body["reason"])
                    return login, r.body
                saw("Speed, per second", "numbers given out")
                if r.body.get("pass"):
                    saw("Speed, per second", "passes given out")
                if dry:
                    saw("Dry run, per second", "guests let in at once")
                return login, r.body

            def turn(login, ticket):
                """One who waits asks on the other node -> answer"""
                body = rig.ask("k2", "GET", "/queue", {**login, "X-Waiting-Room-Ticket": ticket}).body
                if body.get("pass"):
                    saw("Speed, per second", "passes given out")
                elif body.get("reason"):
                    saw("Refused, per second", "queue_endpoint " + body["reason"])
                    if body["reason"] == "ticket_expired":
                        saw("Late and lost turns, per second", "lost")
                elif body["position"] == 0:
                    saw("Late and lost turns, per second", "late")
                return body

            def call(node, login, token=None, dry=False):
                """The API: with a pass it lets the guest in, without one only in a dry run."""
                r = rig.ask(node, "GET", "/api", {**login, **({"X-Waiting-Room-Pass": token} if token else {})})
                if token or dry:
                    eq(r.status, 200, "a call %s" % ("with a pass" if token else "in the dry run"))
                    saw(*("Calls let in with a pass, per second", "calls") if token else ("Dry run, per second", "pass_missing"))
                else:
                    eq((r.status, r.body.get("reason")), (403, "pass_missing"), "a call without a pass")
                    saw("Refused, per second", "pass_check pass_missing")

            def agree(when):
                """The board has counted what this case has seen, and nothing else."""
                want, last = dict(collections.Counter(seen)), [None]

                def same():
                    last[0] = {(k[0], label): v for k, expr in counters.items() for label, v in values(expr, k[1]).items() if v}
                    return last[0] == want
                until(lambda: "%s: the board counts %s, and there were %s" % (when, last[0], want), same, 120, 0.5)
                moments.append(want)

            def come_in(login, body):
                """Asks until it is their turn -> the pass"""
                got = [body]
                until("the pass of the next one", lambda: got[-1].get("pass") or got.append(turn(login, body["ticket"])), 60, 0.3)
                return got[-1]["pass"]
            queue = board["templating"]["list"][1]["query"]["query"]
            eq(alerts.ask("label/queue/values?match[]=" + re.match(r"label_values\((\w+), queue\)$", queue)[1]), ["loan"], "the list of queues")

            first, body = take("k1")
            token = come_in(first, body)
            # The queue stands still from here on, with room for 240, so 280 guests fill it and some find it full. No time limit but that of each request.
            for node in ("k1", "k2"):
                rig.configure(node, config(True, 0, max_queue=240))
            with ThreadPoolExecutor(16) as pool:
                line = list(pool.map(lambda i: take(("k1", "k2")[i % 2]), range(280)))
            eq({b["reason"] for _, b in line if b.get("reason")}, {"queue_full"}, "why guests were refused")
            line = {claims(b["ticket"])["n"]: (login, b["ticket"]) for login, b in line if b.get("ticket")}
            for _ in range(3):
                call("k1", first, token)
            for _ in range(4):
                call("k2", first)
            agree("people wait")
            waits = lambda: [rig.metrics("k1")['waiting{queue="loan"}'], *answer("Waiting now").values(), *answer("People who wait").values()]
            until(lambda: "the same number of people wait, more than 200: %s" % waits(), lambda: len(waits()) == 3 and len(set(waits())) == 1 and waits()[0] > 200, 120, 0.5)
            serving = lambda: rig.metrics("k1")['serving{queue="loan"}']
            stood = serving()
            for node in ("k1", "k2"):
                rig.configure(node, config(True, max_queue=240))
            until("the queue moves again", lambda: serving() >= stood + 4, 60, 0.5)
            time.sleep(11)
            (now,) = values("vector(time())", "").values()      # what the board shows at this moment is looked at when the turns are done
            # Turns that are open for 10 s give an appointment, those of 30 s are lost. So ask those who were called 20 s and 45 s ago.
            # Two are late and one is lost, so that a board that takes one for the other is wrong.
            for ago, label, times in ((20, "late", 2), (45, "lost", 1)):
                def enough():
                    n = serving() - 2 * ago
                    if n >= min(line):
                        turn(*line.pop(min(line, key=lambda x: abs(x - n))))
                    return seen.count(("Late and lost turns, per second", label)) >= times
                until("turns that are " + label, enough, 180, 0.5)
            agree("turns are late and lost")
            speed = answer("Speed, per second", time=now)
            eq((speed.keys(), 1.6 < speed["turns"] < 2.4), ({"turns", "numbers given out", "passes given out"}, True), "speeds: %s" % speed)
            # Over 2 minutes the board would still count the time in which the queue stood still.
            window = questions["Wait for a newcomer", "Wait for a newcomer"].split("[2m]")
            eq(len(window), 2, "windows of 2 minutes in the wait for a newcomer")
            (wait,), (waiting,) = values("[10s]".join(window), "", time=now).values(), answer("Waiting now", time=now).values()
            eq(waiting / 2 * 0.8 < wait < waiting / 2 * 1.25, True, "seconds for a newcomer: %.0f, with %d people at 2 a second" % (wait, waiting))
            eq((shown("Mode", time=now), shown("Redis", time=now), answer("Nodes", time=now)), ("people wait", "OK", {"Nodes": 2}), "the tiles")
            eq({k: v < 5 for k, v in answer("Last answer from Redis", time=now).items()}, {"k1": True, "k2": True}, "age")
            eq({k: v > 1e6 for k, v in answer("Free memory in the shared dict", time=now).items()}, {"k1": True, "k2": True}, "free bytes")
            eq(answer("Recoveries in the last hour", time=now).keys(), {"recoveries"}, "recoveries")
            version = re.search(r'VERSION = "([^"]+)"', (TOOLS.parent / "kong/plugins/waiting-room/handler.lua").read_text())[1]
            eq(answer("Nodes by version", time=now), {version: 2}, "the version of both nodes")
            until("the settings are the same, 30 s after the last change", lambda: shown("Settings") == "the same", 120, 0.5)
            # A dry run of a queue that stands still again: whoever comes would have to wait.
            rig.configure("k1", config(False, 0, max_queue=240))
            until("the settings differ", lambda: shown("Settings") == "differ", 60, 0.5)
            rig.configure("k2", config(False, 0, max_queue=240))
            until("the mode", lambda: shown("Mode") == "dry run", 60, 0.5)
            for node in ("k1", "k2", "k2"):
                take(node, dry=True)
                call(node, first, dry=True)
            call("k1", first, dry=True)
            agree("a dry run")
            # Two counters with the same numbers all the time could be taken for each other. A lost turn is also a refusal, always.
            course = {k: [m.get(k, 0) for m in moments] for k in moments[-1] if k[1] != "queue_endpoint ticket_expired"}
            eq(len({*map(tuple, course.values())}), len(course), "counters that differ at some moment: %s" % course)
            for node in ("k1", "k2"):
                rig.configure(node, config(False, max_queue=240))
            until("a wait is shown, before Redis is away", lambda: len(answer("Wait for a newcomer")) == 1, 60, 0.5)
            (paused,) = values("vector(time())", "").values()
            rig.pause("redis")
            until("no wait is shown", lambda: answer("Wait for a newcomer") == {}, 60, 0.5)
            until("Redis is lost", lambda: shown("Redis") == "lost", 60, 0.5)
            rig.unpause("redis")
            until("all is well", lambda: shown("Redis") == "OK", 60, 0.5)
            # The queue recovers for 7.5 s. The last moment of that, as Prometheus has it, and what the board showed then.
            (when,) = values('max(max_over_time(timestamp(kong_waiting_room_recovering{queue="$queue"} == 1)[10m:1s]))', "").values()
            eq((when > paused, shown("Redis", time=when), answer("Wait for a newcomer", time=when)), (True, "recovering", {}), "while the queue recovers")
            return "%d questions, all %d metrics" % (len(questions), len(metrics))


if __name__ == "__main__":
    main({f.__name__: f for f in (times, redis_lost, never_reached, settings, paused, flapping, dashboard)})
