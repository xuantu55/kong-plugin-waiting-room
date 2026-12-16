#!/usr/bin/env python3
"""One rig run: bring up the stack, load it, inject the fault, verify, clean up.

Invoked by rig/run.sh. Parameters come from the environment (see rigconf).
Exit code: 0 PASS, 1 FAIL, 2 setup error, 130 interrupted.
"""
import datetime
import json
import os
import secrets
import signal
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import cluster  # noqa: E402
import fault  # noqa: E402
import kongverdict  # noqa: E402
import rigconf  # noqa: E402
import verify  # noqa: E402

RIG_DIR = os.path.dirname(HERE)
REPO_ROOT = os.path.dirname(RIG_DIR)


class SetupError(Exception):
    pass


class Run:
    def __init__(self, params):
        self.p = params
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dt%H%M%S")
        self.run_id = os.environ.get("RIG_RUN_ID") or "%s-%s-%s" % (
            stamp, params["SCENARIO"], secrets.token_hex(2))
        self.project = "wr-rig-" + self.run_id
        out_root = os.environ.get("RIG_OUT_DIR") or os.path.join(RIG_DIR, "out")
        self.run_dir = os.path.join(os.path.abspath(out_root), self.run_id)
        self.gen = os.path.join(self.run_dir, "gen")
        os.makedirs(self.gen)
        self.password = secrets.token_hex(24)
        self.token_secret = secrets.token_hex(32)
        self.compose_file = os.path.join(self.gen, "compose.json")
        self.logfh = open(os.path.join(self.run_dir, "rig.log"), "a", buffering=1)
        self.routes = rigconf.routes(params)
        self.nodes = rigconf.redis_nodes(params)
        self.injector = None
        self.k6 = None

    # -- utilities ---------------------------------------------------------
    def log(self, msg):
        line = "%s %s" % (datetime.datetime.now().strftime("%H:%M:%S"), msg)
        print("[rig] " + line, flush=True)
        self.logfh.write(line + "\n")

    def sh(self, args, timeout=120, check=True, **kw):
        res = subprocess.run(args, capture_output=True, text=True, timeout=timeout, **kw)
        if check and res.returncode != 0:
            raise SetupError("%s failed: %s" % (" ".join(args[:6]),
                                                (res.stderr or res.stdout).strip()[-800:]))
        return res

    def compose(self, *args, timeout=300, check=True):
        return self.sh(["docker", "compose", "-f", self.compose_file,
                        "-p", self.project] + list(args), timeout=timeout, check=check)

    def container(self, service):
        return "%s-%s" % (self.project, service)

    # -- phases ------------------------------------------------------------
    def write_files(self):
        p = self.p
        for name, node_ip in self.nodes:
            with open(os.path.join(self.gen, name + ".conf"), "w") as fh:
                fh.write(rigconf.redis_conf(p, node_ip, self.password))
        with open(os.path.join(self.gen, "kong.json"), "w") as fh:
            json.dump(rigconf.kong_config(p, self.password, self.token_secret), fh, indent=1)
        with open(self.compose_file, "w") as fh:
            json.dump(rigconf.compose(p, self.project, self.run_dir, RIG_DIR,
                                      self.password), fh, indent=1)
        with open(os.path.join(self.run_dir, "params.json"), "w") as fh:
            json.dump(dict(p, RUN_ID=self.run_id, PROJECT=self.project), fh,
                      indent=2, sort_keys=True)
        with open(os.path.join(self.run_dir, "routes.json"), "w") as fh:
            json.dump(self.routes, fh, indent=2)
        open(os.path.join(self.run_dir, "events.ndjson"), "w").close()
        open(os.path.join(self.run_dir, "lease-samples.tsv"), "w").close()

    def preflight(self):
        if not os.path.isfile(os.path.join(self.p["PLUGIN_DIR"], "handler.lua")):
            raise SetupError("PLUGIN_DIR has no handler.lua: %s" % self.p["PLUGIN_DIR"])
        if self.p["EXTRA_LUA_DIR"] and not os.path.isdir(self.p["EXTRA_LUA_DIR"]):
            raise SetupError("EXTRA_LUA_DIR is not a directory")
        self.sh(["docker", "info", "--format", "{{.ServerVersion}}"], timeout=20)
        for key in ("REDIS_IMAGE", "KONG_IMAGE", "K6_IMAGE", "BACKEND_IMAGE"):
            img = self.p[key]
            if self.sh(["docker", "image", "inspect", img], check=False,
                       timeout=20).returncode != 0:
                self.log("pulling %s" % img)
                self.sh(["docker", "pull", img], timeout=290)
        # Bind mounts silently become empty directories when the VM does not
        # share the host path (e.g. colima and /private/tmp): fail loudly.
        probe = self.sh(["docker", "run", "--rm", "-v", "%s:/probe:ro" % RIG_DIR,
                         self.p["REDIS_IMAGE"], "ls", "/probe/lib"], timeout=60)
        if "backend.py" not in probe.stdout:
            raise SetupError("bind mounts from %s are not visible inside Docker" % RIG_DIR)

    def start_cluster(self):
        self.log("starting %d Redis nodes and backend (project %s)"
                 % (len(self.nodes), self.project))
        self.compose("up", "-d", "--no-deps",
                     *([n for n, _ in self.nodes] + ["backend"]))
        first = self.container(self.nodes[0][0])
        for _ in range(60):
            if all(cluster.redis_cli(self.container(n), self.password, ["PING"]) == "PONG\n"
                   for n, _ in self.nodes):
                break
            time.sleep(0.5)
        else:
            raise SetupError("Redis nodes did not answer PING")
        addrs = ["%s:6379" % node_ip for _, node_ip in self.nodes]
        res = self.sh(["docker", "exec", "-e", "REDISCLI_AUTH=" + self.password, first,
                       "redis-cli", "--cluster", "create"] + addrs +
                      ["--cluster-replicas", str(self.p["REPLICAS_PER_PRIMARY"]),
                       "--cluster-yes"], timeout=120)
        self.logfh.write(res.stdout)
        probe = fault.Injector(self.p, self.project, self.password, self.routes,
                               os.devnull, 0, time.monotonic(), self.log)
        probe.nodes = self.nodes
        problems = []
        for _ in range(120):
            problems = probe.healthy()
            if not problems:
                break
            time.sleep(0.5)
        else:
            raise SetupError("cluster not healthy: %s" % "; ".join(problems))
        # redis-cli --cluster create assigns the first 3 nodes as primaries.
        self.log("cluster healthy: 3 primaries x %d replicas" % self.p["REPLICAS_PER_PRIMARY"])

    def http_from_backend(self, url, headers=None, timeout=10):
        code = ("import json,sys,urllib.request\n"
                "req=urllib.request.Request(sys.argv[1],headers=json.loads(sys.argv[2]))\n"
                "try:\n r=urllib.request.urlopen(req,timeout=5);print(r.status);print(r.read().decode())\n"
                "except urllib.error.HTTPError as e:\n print(e.code);print(e.read().decode())\n")
        res = self.sh(["docker", "exec", self.container("backend"), "python3", "-c", code,
                       url, json.dumps(headers or {})], timeout=timeout, check=False)
        lines = res.stdout.split("\n", 1)
        try:
            return int(lines[0]), (lines[1] if len(lines) > 1 else "")
        except ValueError:
            return 0, res.stderr

    def start_kong(self):
        self.log("starting Kong (%d workers, %d routes)"
                 % (self.p["KONG_WORKERS"], len(self.routes)))
        self.compose("up", "-d", "--no-deps", "kong")
        kong_ip = rigconf.ip(self.p, rigconf.KONG_IP_SUFFIX)
        deadline = time.time() + 90
        status, body = 0, ""
        attempt = 0
        while time.time() < deadline:
            attempt += 1
            state = self.sh(["docker", "inspect", "-f", "{{.State.Running}}",
                             self.container("kong")], check=False).stdout.strip()
            if state == "false":
                break
            ok = all(
                self.http_from_backend("http://%s:8000%s" % (kong_ip, r["path"]),
                                       {"X-Client-ID": "rig-smoke-%d-%d" % (r["index"], attempt)})[0] == 200
                for r in self.routes)
            if ok:
                self.log("Kong ready: every route admitted a smoke request")
                return
            time.sleep(1)
        logs = self.sh(["docker", "logs", "--tail", "40", self.container("kong")],
                       check=False)
        raise SetupError("Kong not ready (last status %s %s)\n%s"
                         % (status, body[:200], (logs.stdout + logs.stderr)[-3000:]))

    def clock_offset_ms(self):
        """VM clock minus host clock, from the tightest of 5 round trips."""
        best = None
        for _ in range(5):
            t1 = time.time()
            res = self.sh(["docker", "exec", self.container("backend"), "python3", "-c",
                           "import time;print(time.time())"], timeout=10)
            t2 = time.time()
            vm = float(res.stdout.strip())
            rtt = t2 - t1
            if best is None or rtt < best[0]:
                best = (rtt, (vm - (t1 + t2) / 2) * 1000)
        self.log("clock offset VM-host %.1f ms (rtt %.0f ms)" % (best[1], best[0] * 1000))
        return best[1], best[0] * 1000

    def record(self, row):
        with open(os.path.join(self.run_dir, "events.ndjson"), "a") as fh:
            fh.write(json.dumps(row, sort_keys=True) + "\n")

    def record_clock(self, phase):
        offset_ms, rtt_ms = self.clock_offset_ms()
        self.record({"event": "clock", "phase": phase,
                     "ts_ms": int(time.time() * 1000 + offset_ms),
                     "offset_ms": round(offset_ms, 1), "rtt_ms": round(rtt_ms, 1)})
        return offset_ms

    def backend_identity(self, phase):
        status, body = self.http_from_backend("http://127.0.0.1:8080/_stats")
        try:
            stats = json.loads(body) if status == 200 else {}
        except ValueError:
            stats = {}
        self.record({"event": "backend_identity", "phase": phase, "ts_ms": None,
                     "started_at_unix_ms": stats.get("started_at_unix_ms"),
                     "pid": stats.get("pid")})

    def run_load(self):
        offset_ms = self.record_clock("before")
        self.backend_identity("before")
        events_path = os.path.join(self.run_dir, "events.ndjson")
        self.compose("--profile", "sampler", "up", "-d", "--no-deps", "sampler")
        t0 = time.monotonic()
        injector = fault.Injector(self.p, self.project, self.password, self.routes,
                                  events_path, offset_ms, t0, self.log)
        injector.select_target(self.nodes)
        self.injector = injector
        self.log("load: %d flows/s for %ds, scenario=%s fault_at=%ss hold=%ss"
                 % (self.p["RATE"], self.p["DURATION_S"], self.p["SCENARIO"],
                    self.p["FAULT_AT_S"], self.p["HOLD_S"]))
        k6_log = open(os.path.join(self.run_dir, "k6.log"), "w")
        self.k6 = subprocess.Popen(
            ["docker", "compose", "-f", self.compose_file, "-p", self.project,
             "--profile", "load", "run", "--rm", "--no-deps", "-T",
             "--name", self.container("k6"), "k6"],
            stdout=k6_log, stderr=subprocess.STDOUT)
        self.injector.t0 = time.monotonic()
        self.injector.start()
        budget = self.p["DURATION_S"] + 115 + 60
        try:
            rc = self.k6.wait(timeout=budget)
        except subprocess.TimeoutExpired:
            self.log("k6 exceeded %ss; stopping it" % budget)
            self.k6.terminate()
            rc = self.k6.wait(timeout=30)
        k6_log.close()
        self.log("k6 exited with %s" % rc)
        self.injector.join(timeout=fault.HEALTHY_TIMEOUT_S + 10)
        if self.injector.is_alive():
            self.injector.stop_event.set()
            self.injector.join(timeout=30)
        with open(os.path.join(self.run_dir, "k6-exit-code"), "w") as fh:
            fh.write("%s\n" % rc)

    def fetch_final_stats(self):
        """Fetch /_stats after k6 ended into backend-stats-final.json.

        The "before" probe makes the backend write backend-stats.json; that
        file must never be scored as the final snapshot. The final file exists
        only if this fetch succeeded (it is removed first), carries
        "final": true and the backend's own taken_at_unix_ms; the verifier
        fails the run when it is missing or stale."""
        path = os.path.join(self.run_dir, verify.FINAL_STATS_FILE)
        if os.path.exists(path):
            os.remove(path)
        try:
            status, body = self.http_from_backend("http://127.0.0.1:8080/_stats")
            stats = json.loads(body) if status == 200 else None
        except (SetupError, subprocess.SubprocessError, OSError, ValueError) as exc:
            # Not a setup error: the verifier turns the missing file into FAIL.
            self.log("backend final stats fetch failed: %s" % exc)
            return False
        if not isinstance(stats, dict):
            self.log("backend final stats unavailable (status %s)" % status)
            return False
        stats["final"] = True
        with open(path, "w") as fh:
            json.dump(stats, fh, indent=2, sort_keys=True)
        return True

    def collect(self):
        self.fetch_final_stats()
        try:
            self.record_clock("after")
        except (SetupError, ValueError) as exc:
            self.log("clock re-measure failed: %s" % exc)
        self.compose("--profile", "sampler", "stop", "-t", "2", "sampler", check=False)
        logs = os.path.join(self.run_dir, "logs")
        os.makedirs(logs, exist_ok=True)
        for svc in ["kong", "backend"] + [n for n, _ in self.nodes]:
            res = self.sh(["docker", "logs", self.container(svc)], check=False, timeout=60)
            with open(os.path.join(logs, svc + ".log"), "w") as fh:
                fh.write(res.stdout)
                fh.write(res.stderr)

    def stop_injector(self):
        """Stop the injector (undoing an active fault) and wait for it."""
        inj = self.injector
        if inj is None:
            return
        inj.stop_event.set()
        if inj.ident is not None:  # join() on an unstarted thread raises
            inj.join(timeout=fault.DOCKER_TIMEOUT_S + 10)
        if inj.is_alive():
            self.log("injector still running after stop; restoring directly")
        inj.emergency_restore()

    def cleanup(self):
        """Tear everything down; return the list of resources still present."""
        self.stop_injector()
        if self.k6 is not None and self.k6.poll() is None:
            self.k6.terminate()
            try:
                self.k6.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.k6.kill()
        self.log("cleaning up %s" % self.project)
        # Paused containers cannot be stopped; unpause everything first.
        ids = self.sh(["docker", "ps", "-aq", "--filter", "name=^" + self.project],
                      check=False).stdout.split()
        for cid in ids:
            self.sh(["docker", "unpause", cid], check=False)
        if os.path.exists(self.compose_file):
            self.compose("--profile", "load", "--profile", "sampler", "down", "-v",
                         "--remove-orphans", "-t", "3", check=False, timeout=180)
        removed = remove_leftovers(self.project, self.sh)
        if removed:
            self.log("force-removed: %s" % ", ".join(removed))
        self.redact()
        remaining = list_resources(self.project, self.sh)
        if remaining:
            self.log("LEFTOVER Docker resources: %s" % ", ".join(remaining))
        return remaining

    def redact(self):
        """Delete generated files that contain the per-run password."""
        for name in os.listdir(self.gen):
            path = os.path.join(self.gen, name)
            if name == "kong.json":
                with open(path) as fh:
                    data = json.load(fh)
                for plugin in data.get("plugins", []):
                    for key in ("redis_password", "queue_token_secret"):
                        if key in plugin["config"]:
                            plugin["config"][key] = "<redacted>"
                with open(path, "w") as fh:
                    json.dump(data, fh, indent=1)
            else:
                os.remove(path)


LISTINGS = (
    ("container", ["docker", "ps", "-a", "--format", "{{.Names}}"],
     ["docker", "rm", "-f", "-v"]),
    ("network", ["docker", "network", "ls", "--format", "{{.Name}}"],
     ["docker", "network", "rm"]),
    ("volume", ["docker", "volume", "ls", "--format", "{{.Name}}"],
     ["docker", "volume", "rm", "-f"]),
)


def list_resources(prefix, sh):
    """Names of resources starting with prefix; a failed listing is reported
    as a leftover (we cannot prove it is clean)."""
    found = []
    for kind, ls, _ in LISTINGS:
        res = sh(ls, check=False)
        if res.returncode != 0:
            found.append("%s listing failed: %s" % (kind, res.stderr.strip()[:200]))
            continue
        found += ["%s %s" % (kind, n) for n in res.stdout.split() if n.startswith(prefix)]
    return found


def remove_leftovers(prefix, sh):
    """Try to force-remove resources starting with prefix; returns attempts."""
    attempted = []
    for kind, ls, rm in LISTINGS:
        res = sh(ls, check=False)
        for n in res.stdout.split():
            if n.startswith(prefix):
                sh(rm + [n], check=False)
                attempted.append("%s %s" % (kind, n))
    return attempted


def main():
    params = rigconf.load_params(repo_root=REPO_ROOT)
    if params["SCENARIO"] in kongverdict.SCENARIOS:
        raise SystemExit("rig: scenario %s exists only on the k8s rig (rig/k8s/run.sh)"
                         % params["SCENARIO"])
    run = Run(params)

    def on_signal(signum, _frame):
        raise KeyboardInterrupt("signal %d" % signum)

    signal.signal(signal.SIGINT, on_signal)  # inherited as ignored when backgrounded
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGHUP, on_signal)
    rc = 2
    print("[rig] run dir: %s" % run.run_dir, flush=True)
    try:
        run.write_files()
        run.preflight()
        run.start_cluster()
        run.start_kong()
        run.run_load()
        run.collect()
        rc = None
    except KeyboardInterrupt:
        run.log("interrupted")
        rc = 130
    except (SetupError, subprocess.TimeoutExpired) as exc:
        run.log("setup error: %s" % exc)
        rc = 2
    finally:
        # Ignore further signals while restoring and cleaning up.
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(sig, signal.SIG_IGN)
        try:
            remaining = run.cleanup()
        except Exception as exc:  # noqa: BLE001 - never skip the report
            run.log("cleanup error: %s" % exc)
            remaining = ["cleanup error: %s" % exc]
    if rc is None:
        summary = verify.verify_run(run.run_dir)
        run.log("verdict %s%s" % (summary["verdict"],
                                  "" if summary["verdict"] == "PASS"
                                  else ": " + "; ".join(summary["failures"])))
        print(verify.render_text(summary), flush=True)
        rc = 0 if summary["verdict"] == "PASS" else 1
    if remaining:
        print("[rig] ERROR: Docker resources left behind: %s (run rig/cleanup.sh)"
              % ", ".join(remaining), file=sys.stderr, flush=True)
        if rc in (0, 1):
            rc = 3
    return rc


if __name__ == "__main__":
    sys.exit(main())
