"""The alert rules in tools/alerts and the dashboard in tools/grafana, in a real Prometheus that reads real nodes. usage: [KONG_IMAGE=kong:3.9.5] alerts.py [case ...]

Every time in the rules is 30 times shorter here, and Prometheus reads the nodes once a second. It is the `prometheus` of this
machine, or the image of the same version. A case is quiet first, then something breaks, then exactly the alerts for it come.
"""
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

from claims import PROMETHEUS, open_queue
from rig import Rig, eq, main, until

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
    """Each question of the dashboard has an answer, and the right one: people who wait, then a dry run, then no Redis."""
    board = json.loads(BOARD.read_text())
    panels = {p["title"]: p for p in board["panels"] if p["type"] != "row"}
    eq(len(panels), sum(p["type"] != "row" for p in board["panels"]), "titles, each used once")
    questions = {(title, t["legendFormat"]): t["expr"] for title, p in panels.items() for t in p["targets"]}
    metrics = set(re.findall(r"kong_waiting_room_(\w+)", " ".join(questions.values())))
    readme = set(re.findall(r"^\| `kong_waiting_room_(\w+)`", (TOOLS.parent / "kong/plugins/waiting-room/README.md").read_text(), re.M))
    eq((metrics - readme, readme - metrics), (set(), {"tail"}), "metrics that only the dashboard, or only the README has")     # tail is in "waiting"
    with Rig() as rig:
        redis = rig.redis()
        config = lambda enforce, **q: rig.config(redis, queue={"admit_rate": 5, "enforce": enforce, **q}, door={"enforce": enforce}, everywhere=[PROMETHEUS])
        for node in ("k1", "k2"):
            rig.kong(node, config(True, max_queue=120))
        open_queue(rig, ["k1", "k2"])
        with watch(rig, ["k1", "k2"]) as alerts:
            def answer(title, legend=None):
                """-> {labels in the legend: value} for a question of the board, as Grafana sends it."""
                out = {}
                for (t, l), expr in questions.items():
                    if t == title and legend in (None, l):
                        expr = expr.replace("$queue", "loan").replace("$__rate_interval", "10s")
                        eq("$" in expr, False, "a variable that nobody fills: " + expr)
                        for x in alerts.ask("query?" + urllib.parse.urlencode({"query": expr}))["result"]:
                            out[re.sub(r"{{(\w+)}}", lambda m: x["metric"][m[1]], l)] = float(x["value"][1])
                return out

            def shown(title):
                """The words of a tile that shows a state."""
                (value,) = answer(title).values()
                return next(o["text"] for m in panels[title]["fieldConfig"]["defaults"]["mappings"] for k, o in m["options"].items() if float(k) == value)
            queue = board["templating"]["list"][1]["query"]["query"]
            eq(alerts.ask("label/queue/values?match[]=" + re.match(r"label_values\((\w+), queue\)$", queue)[1]), ["loan"], "the list of queues")
            seen = [guest(rig, "k1") for _ in range(170)]
            tickets = [(login, r.body["ticket"]) for login, r in seen if r.body.get("ticket")]
            passes = [(login, r.body["pass"]) for login, r in seen if r.body.get("pass")]
            eq((len(tickets) >= 100, len(passes) >= 1), (True, True), "tickets, passes: %d, %d" % (len(tickets), len(passes)))

            def visit(ask=itertools.cycle(tickets)):
                rig.ask("k1", "GET", "/api", {**passes[0][0], "X-Waiting-Room-Pass": passes[0][1]})
                rig.ask("k2", "GET", "/api", passes[0][0])
                guest(rig, "k2")
                login, ticket = next(ask)
                rig.ask("k2", "GET", "/queue", {**login, "X-Waiting-Room-Ticket": ticket})
            end = time.time() + 12
            while time.time() < end:
                visit()
                time.sleep(0.1)
            waiting = rig.metrics("k1")['waiting{queue="loan"}']
            shows = [*answer("Waiting now").values(), *answer("People who wait").values()]
            eq([abs(x - waiting) <= 15 for x in shows], [True, True], "people who wait: %s, %d" % (shows, waiting))
            speed = answer("Speed, per second")
            eq((4 < speed["turns"] < 6, speed["numbers given out"] > 0, speed["passes given out"] > 0), (True, True, True), "speeds: %s" % speed)
            (wait,) = answer("Wait for a newcomer").values()
            eq(waiting / 5 * 0.6 < wait < waiting / 5 * 1.6, True, "seconds for a newcomer: %.0f, with %d people at 5 a second" % (wait, waiting))
            eq((shown("Mode"), shown("Redis"), shown("Settings"), answer("Nodes")), ("people wait", "OK", "the same", {"Nodes": 2}), "the tiles")
            refused = answer("Refused, per second")
            eq({"queue_endpoint queue_full", "pass_check pass_missing"} <= set(refused), True, "what is refused: %s" % refused)
            eq(answer("Calls let in with a pass, per second")["calls"] > 3, True, "calls with a pass")
            eq({k: v < 5 for k, v in answer("Last answer from Redis").items()}, {"k1": True, "k2": True}, "age")
            eq({k: v > 1e6 for k, v in answer("Free memory in the shared dict").items()}, {"k1": True, "k2": True}, "free bytes")
            eq(answer("Recoveries in the last hour").keys(), {"recoveries"}, "recoveries")
            # Turns that are open for 10 s give an appointment, those of 30 s are lost.
            turns = lambda: answer("Late and lost turns, per second")
            until("late and lost turns", lambda: visit() or min(turns().get(x, 0) for x in ("late", "lost")) > 0, 60, 0.1)
            for node in ("k1", "k2"):
                rig.configure(node, config(False, max_queue=120))
            would = lambda: answer("Dry run, per second")
            until("the dry run", lambda: visit() or min(would().get(x, 0) for x in ("guests let in at once", "pass_missing")) > 0, 30, 0.2)
            eq(shown("Mode"), "dry run", "the mode")
            rig.configure("k2", config(False))
            until("the settings differ", lambda: shown("Settings") == "differ", 15, 0.5)
            eq(len(answer("Wait for a newcomer")), 1, "the wait, before Redis is away")
            rig.pause("redis")
            until("no wait is shown", lambda: answer("Wait for a newcomer") == {}, 10, 0.5)
            until("Redis is lost", lambda: shown("Redis") == "lost", 30, 0.5)
            rig.unpause("redis")
            until("it recovers", lambda: shown("Redis") == "recovering", 10, 0.2)
            eq(answer("Wait for a newcomer"), {}, "the wait while the queue recovers")
            until("all is well", lambda: shown("Redis") == "OK", 20, 0.5)
            return "%d questions, all %d metrics" % (len(questions), len(metrics))


if __name__ == "__main__":
    main({f.__name__: f for f in (times, redis_lost, never_reached, settings, paused, flapping, dashboard)})
