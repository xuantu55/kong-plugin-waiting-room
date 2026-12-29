"""The alert rules in tools/alerts, in a real Prometheus that reads real nodes. usage: [KONG_IMAGE=kong:3.9.5] alerts.py [case ...]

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
import urllib.request

from claims import PROMETHEUS, open_queue
from rig import Rig, eq, main, until

RULES = pathlib.Path(__file__).resolve().parents[3] / "tools/alerts/waiting-room.rules.yml"
IMAGE, FASTER = "prom/prometheus:v3.11.3", 30
UNIT = {"s": 1, "m": 60, "h": 3600}


@contextlib.contextmanager
def watch(rig, nodes):
    """-> a function that gives the alerts of now: {(name, node or None)}. alerts("pending"): also those that come if nothing changes."""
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

        def ready():
            assert p.poll() is None, pathlib.Path(folder, "log").read_text()[-2000:]
            try:
                up = ask("targets")["activeTargets"]
            except OSError:
                return False
            return len(up) == len(nodes) and any(t["health"] == "up" for t in up)
        try:
            until("Prometheus reads the nodes", ready, 60, 0.3)
            yield lambda *more: {(a["labels"]["alertname"][len("WaitingRoom"):], a["labels"].get("instance"))
                                 for a in ask("alerts")["alerts"] if a["state"] in ("firing", *more)}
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


if __name__ == "__main__":
    main({f.__name__: f for f in (times, redis_lost, never_reached, settings, paused, flapping)})
