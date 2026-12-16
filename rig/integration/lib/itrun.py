#!/usr/bin/env python3
"""Storage integration suite: one run = one Redis Cluster (lane "cluster", every
case) or one standalone Redis (lane "standalone", itconf.STANDALONE_CASES).

Invoked by rig/integration/run.sh. Parameters come from the environment
(itconf.PARAMS). Exit code: 0 every case PASS (or, with the opt-in
XFAIL_CASES, XFAIL/XPASS), 1 a case failed, 2 setup or cleanup error,
130 interrupted. summary.json always carries the same exit code.
"""
import datetime
import json
import os
import secrets
import signal
import subprocess
import sys
import threading
import time
import traceback
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
IT_DIR = os.path.dirname(HERE)
RIG_DIR = os.path.dirname(IT_DIR)
REPO_ROOT = os.path.dirname(RIG_DIR)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(RIG_DIR, "lib"))

import cluster  # noqa: E402
import errclass  # noqa: E402
import fault  # noqa: E402
import itconf  # noqa: E402
import itverify  # noqa: E402
import rigconf  # noqa: E402

# The late block is DEBUG SLEEP: it blocks the event loop for exactly the given
# time and never enters Redis' busy-script state. (A Lua loop on TIME does not
# work: TIME is frozen inside a script, so the loop runs until the 5 s
# busy-reply-threshold, where Redis answers the queued write with -BUSY instead
# of executing it.)
def debug_sleep_args(ms):
    return ["DEBUG", "SLEEP", "%.3f" % (ms / 1000.0)]


# Real block length (host monotonic clock around the admin call, so it includes
# docker exec start-up and is an upper estimate of the sleep): it must outlast
# the client timeout and stay below Redis' 5 s busy threshold, else the step is a
# setup error. A sleep that ends before the client timeout is also caught by the
# driver: the write then answers ok and `*_caller_gets_error` fails.
LATE_BLOCK_MAX_S = 4.5


def late_block_length_problem(elapsed_s, client_timeout_s, max_s=LATE_BLOCK_MAX_S):
    if elapsed_s is None:
        return "block length unknown"
    if elapsed_s >= max_s:
        return "block lasted %.2f s >= %.2f s" % (elapsed_s, max_s)
    if elapsed_s <= client_timeout_s:
        return "block lasted %.2f s <= client timeout %.2f s" % (elapsed_s, client_timeout_s)
    return None


# Bounded poll: the block is proven active when the owner stops answering a
# PING within a short client-side timeout.
LATE_BLOCK_POLL_S = 4.0
LATE_BLOCK_INTERVAL_S = 0.1
LATE_BLOCK_PING_S = 0.3
LATE_BLOCK_JOIN_S = 15.0
LATE_BLOCK_PAUSE_POLL_S = 3.0


def poll_event_loop_blocked(probe_fn, timeout_s=LATE_BLOCK_POLL_S,
                            interval_s=LATE_BLOCK_INTERVAL_S, monotonic=time.monotonic,
                            sleep=time.sleep):
    """probe_fn(max_s) -> "pong" | "blocked" | "error", and takes at most max_s
    (the time left to the deadline). Return True as soon as a probe says
    "blocked"; False when the deadline passes first."""
    deadline = monotonic() + timeout_s
    while True:
        left = deadline - monotonic()
        if left <= 0:
            return False
        if probe_fn(left) == "blocked":
            return True
        left = deadline - monotonic()
        if left <= 0:
            return False
        sleep(min(interval_s, left))


class BlockError(RuntimeError):
    """A block that failed after its owner was known; the owner goes into the
    error ack so a retry can only be excused by a block on the same node."""

    def __init__(self, msg, owner=None):
        super().__init__(msg)
        self.owner = owner


def error_ack(exc):
    return {"error": str(exc)[:300] or type(exc).__name__,
            "owner": getattr(exc, "owner", None)}


SLOWLOG_COUNT = 1024   # slowlog-max-len: the whole log


def _text(x):
    return x.decode("utf-8", "replace") if isinstance(x, bytes) else str(x)


def slowlog_last_id(entries):
    """SLOWLOG GET 1 result -> id of the newest entry, -1 for an empty log,
    None for an unusable reply."""
    if not isinstance(entries, list):
        return None
    if not entries:
        return -1
    try:
        return int(entries[0][0])
    except (TypeError, ValueError, IndexError, KeyError):
        return None


def slowlog_proves_block(entries, after_id, t_write_s, client_timeout_s, tol_s=1.0):
    """SLOWLOG GET result -> True if it holds a DEBUG SLEEP of this attempt (id
    above after_id, the newest id seen before the block) that ran at least the
    client timeout and covers t_write_s, the time the driver sent the measured
    write (VM clock). Redis stamps an entry with the whole second at which the
    command ENDED, so the sleep ran in [end_s - duration, end_s]; tol_s widens
    that for the whole seconds and the VM-host clock offset."""
    if not isinstance(entries, list) or after_id is None or t_write_s is None:
        return False
    for e in entries:
        try:
            eid, end_s, dur_us = int(e[0]), e[1], e[2]
            args = [_text(a).lower() for a in e[3]]
            dur_s = dur_us / 1e6
            if (eid > after_id and args[:2] == ["debug", "sleep"] and dur_s >= client_timeout_s
                    and end_s - dur_s - tol_s <= t_write_s <= end_s + tol_s):
                return True
        except (TypeError, ValueError, IndexError, KeyError):
            continue
    return False


def classify_ping(res):
    """One sampler admin result for PING -> "pong" | "blocked" | "error".
    No reply within the client timeout (socket timeout, even on the AUTH of a
    fresh connection) or BUSY means the event loop is blocked."""
    if res.get("ok"):
        return "pong" if res.get("r") == "PONG" else "error"
    err = str(res.get("err", "")).lower()
    if "timed out" in err or "timeout" in err or err.startswith("busy"):
        return "blocked"
    return "error"

# case -> (primary index per queue, limits, fifo)
LAYOUT = {
    "lifecycle": ([0], [3], "strict"),
    "concurrency": ([0], [5], "relaxed"),
    "replay": ([0], [1], "strict"),
    "multi_shard": ([0, 0, 1, 1, 2, 2], [2] * 6, "strict"),
    # limit 4 = the largest limit the case configures in place (3, 2, 4)
    "config_digest": ([0], [4], "strict"),
    "script_flush": ([0, 1, 2], [2, 2, 2], "strict"),
    "reshard": ([0, 1, 2], [4, 2, 2], "strict"),
    "ambiguous_pause": ([1], [1], "strict"),
    "ambiguous_late": ([0], [1], "strict"),
    "no_quorum": ([0, 0, 1, 1, 2, 2], [2] * 6, "strict"),
    "unreachable": ([0], [2], "strict"),
    "failover_kill": ([0, 0, 1, 1, 2, 2], [2] * 6, "strict"),
    "failover_pause": ([0, 0, 1, 1, 2, 2], [2] * 6, "strict"),
}
FAULT_CASES = ("failover_kill", "failover_pause")
LOAD_CASES = ("script_flush", "reshard") + FAULT_CASES
NO_REDIS_STATE_CASES = ("unreachable",)


class SetupError(Exception):
    pass


class Interrupted(Exception):
    pass


class ItRun:
    def __init__(self, params):
        self.p = params
        self.rp = itconf.rig_params(params)
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dt%H%M%S")
        self.run_id = os.environ.get("IT_RUN_ID") or "%s-%s" % (stamp, secrets.token_hex(2))
        self.project = itconf.PROJECT_PREFIX + self.run_id
        self.run_dir = os.path.join(RIG_DIR, "out", "it-" + self.run_id)
        self.gen = os.path.join(self.run_dir, "gen")
        os.makedirs(self.gen)
        os.makedirs(os.path.join(self.run_dir, "sampler"))
        os.makedirs(os.path.join(self.run_dir, "cases"))
        self.password = secrets.token_hex(24)
        secret = os.path.join(self.gen, "secret")
        fd = os.open(secret, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        with os.fdopen(fd, "w") as fh:
            fh.write(self.password)
        self.compose_file = os.path.join(self.gen, "compose.json")
        self.logfh = open(os.path.join(self.run_dir, "it.log"), "a", buffering=1)
        self.standalone = itconf.is_standalone(params)
        self.nodes = itconf.nodes(params)
        self.offset_ms = 0.0
        self.case_cleanups = []
        self.stop = threading.Event()

    # -- utilities -----------------------------------------------------------
    def log(self, msg):
        line = "%s %s" % (datetime.datetime.now().strftime("%H:%M:%S"), msg)
        print("[it] " + line, flush=True)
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

    def container_for_ip(self, node_ip):
        for name, n_ip in self.nodes:
            if n_ip == node_ip:
                return self.container(name)
        return None

    def vm_now(self):
        return time.time() + self.offset_ms / 1000.0

    def admin(self, ops, timeout=60):
        res = subprocess.run(
            ["docker", "exec", "-i", self.container("sampler"), "python3",
             "/it/lib/sampler.py", "admin"],
            input=json.dumps(ops), capture_output=True, text=True, timeout=timeout)
        if res.returncode != 0:
            raise RuntimeError("admin failed: %s" % res.stderr.strip()[-400:])
        return json.loads(res.stdout)

    def cmd(self, node_ip, *args, timeout=5.0):
        r = self.admin([{"op": "cmd", "host": node_ip, "args": list(args),
                         "timeout": timeout}], timeout=timeout + 30)[0]
        if not r["ok"]:
            raise RuntimeError("%s %s: %s" % (node_ip, args[0], r["err"]))
        return r["r"]

    def view(self):
        for _, n_ip in self.nodes:
            try:
                text = self.cmd(n_ip, "CLUSTER", "NODES", timeout=2.0)
            except RuntimeError:
                continue
            nodes = cluster.parse_cluster_nodes(text)
            if nodes:
                return nodes
        return []

    def primaries(self, view):
        ms = [n for n in view if "master" in n["flags"] and n["slots"]
              and not n["flags"] & {"fail", "fail?"}]
        return sorted(ms, key=lambda n: tuple(int(x) for x in n["ip"].split(".")))

    def injector(self, events_path, scenario="none", hold_s=1):
        rp = dict(self.rp, SCENARIO=scenario, HOLD_S=hold_s, FAULT_AT_S=0,
                  FAULT_ROUTE=1)
        inj = fault.Injector(rp, self.project, self.password, [], events_path,
                             self.offset_ms, time.monotonic(), self.log)
        inj.nodes = self.nodes
        return inj

    def wait_healthy(self, timeout=180):
        if self.standalone:
            return self.wait_standalone_healthy(timeout)
        inj = self.injector(os.devnull)
        deadline = time.time() + timeout
        problems = []
        while time.time() < deadline:
            problems = inj.healthy()
            if not problems:
                return
            time.sleep(0.5)
        raise SetupError("cluster not healthy: %s" % "; ".join(problems))

    def wait_standalone_healthy(self, timeout=60):
        """The standalone Redis answers PING (authenticated) and is a primary
        with cluster mode off."""
        node_ip = self.nodes[0][1]
        deadline = time.time() + timeout
        problem = "no answer yet"
        while time.time() < deadline:
            try:
                if self.cmd(node_ip, "PING", timeout=1.0) != "PONG":
                    problem = "PING did not return PONG"
                else:
                    info = cluster.parse_info(self.cmd(node_ip, "INFO", "replication",
                                                       timeout=2.0))
                    if info.get("role") != "master":
                        problem = "role is %r, not master" % info.get("role")
                    elif self.cmd(node_ip, "INFO", "cluster", timeout=2.0).find(
                            "cluster_enabled:0") < 0:
                        problem = "cluster mode is enabled"
                    else:
                        return
            except (RuntimeError, ValueError) as exc:
                problem = str(exc)[:200]
            time.sleep(0.5)
        raise SetupError("standalone redis not healthy: %s" % problem)

    # -- setup -----------------------------------------------------------------
    def write_files(self):
        for name, node_ip in self.nodes:
            path = os.path.join(self.gen, name + ".conf")
            with open(path, "w") as fh:
                if self.standalone:
                    fh.write(itconf.standalone_redis_conf(
                        self.password,
                        slowlog_slower_than_us=self.p["AMBIG_REDIS_TIMEOUT_MS"] * 1000))
                    continue
                fh.write(rigconf.redis_conf(self.rp, node_ip, self.password, debug_command=True,
                                           slowlog_slower_than_us=self.p["AMBIG_REDIS_TIMEOUT_MS"] * 1000))
        with open(self.compose_file, "w") as fh:
            json.dump(itconf.compose(self.p, self.project, self.run_dir, IT_DIR), fh, indent=1)
        safe = dict(self.p, RUN_ID=self.run_id, PROJECT=self.project)
        with open(os.path.join(self.run_dir, "params.json"), "w") as fh:
            json.dump(safe, fh, indent=2, sort_keys=True)

    def preflight(self):
        if not os.path.isfile(os.path.join(self.p["PLUGIN_DIR"], "storage_redis_v7.lua")):
            raise SetupError("PLUGIN_DIR has no storage_redis_v7.lua: %s" % self.p["PLUGIN_DIR"])
        if self.p["EXTRA_LUA_DIR"] and not os.path.isdir(self.p["EXTRA_LUA_DIR"]):
            raise SetupError("EXTRA_LUA_DIR is not a directory")
        self.sh(["docker", "info", "--format", "{{.ServerVersion}}"], timeout=20)
        for key in ("REDIS_IMAGE", "KONG_IMAGE", "SAMPLER_IMAGE"):
            if self.sh(["docker", "image", "inspect", self.p[key]], check=False,
                       timeout=20).returncode != 0:
                raise SetupError("image %s is not present locally" % self.p[key])
        probe = self.sh(["docker", "run", "--rm", "--label", "wr-it.project=" + self.project,
                         "-v", "%s:/probe:ro" % IT_DIR, self.p["REDIS_IMAGE"],
                         "ls", "/probe/lua"], timeout=60)
        if "driver.lua" not in probe.stdout:
            raise SetupError("bind mounts from %s are not visible inside Docker" % IT_DIR)

    def start(self):
        self.log("starting %d Redis nodes (lane %s, project %s, subnet %s.0/24)"
                 % (len(self.nodes), self.p["LANE"], self.project, self.p["IT_SUBNET_PREFIX"]))
        self.compose("up", "-d", "--no-deps", *([n for n, _ in self.nodes] + ["sampler", "driver"]))
        for _ in range(60):
            try:
                if all(self.cmd(n_ip, "PING", timeout=1.0) == "PONG" for _, n_ip in self.nodes):
                    break
            except (RuntimeError, ValueError):
                pass
            time.sleep(0.5)
        else:
            raise SetupError("Redis nodes did not answer PING")
        if self.standalone:
            self.wait_healthy()
            self.offset_ms = self.clock_offset_ms()
            self.log("standalone redis healthy (no cluster mode, no replicas); "
                     "clock offset VM-host %.1f ms" % self.offset_ms)
            return
        addrs = ["%s:6379" % n_ip for _, n_ip in self.nodes]
        env = dict(os.environ, REDISCLI_AUTH=self.password)
        res = self.sh(["docker", "exec", "-e", "REDISCLI_AUTH", self.container(self.nodes[0][0]),
                       "redis-cli", "--cluster", "create"] + addrs +
                      ["--cluster-replicas", str(self.p["REPLICAS_PER_PRIMARY"]),
                       "--cluster-yes"], timeout=120, env=env)
        self.logfh.write(res.stdout)
        self.wait_healthy()
        self.offset_ms = self.clock_offset_ms()
        self.log("cluster healthy: 3 primaries x %d replicas; clock offset VM-host %.1f ms"
                 % (self.p["REPLICAS_PER_PRIMARY"], self.offset_ms))

    def clock_offset_ms(self):
        best = None
        for _ in range(5):
            t1 = time.time()
            res = self.sh(["docker", "exec", self.container("driver"), "date", "+%s.%N"],
                          timeout=10)
            t2 = time.time()
            vm = float(res.stdout.strip())
            if best is None or t2 - t1 < best[0]:
                best = (t2 - t1, (vm - (t1 + t2) / 2) * 1000)
        return best[1]

    # -- queues ----------------------------------------------------------------
    def place_queues(self, case):
        idx, limits, fifo = LAYOUT[case]
        if self.standalone:
            # one Redis owns every key: any distinct route keys do (slots are
            # still computed, the sampler and the verifier only carry them)
            node_ip = self.nodes[0][1]
            rks = itconf.pick_route_keys("it-%s-%s" % (self.run_id, case),
                                         lambda slot: "redis", ["redis"] * len(idx))
            out = []
            for i, rk in enumerate(rks):
                keys = itconf.queue_keys(rk)
                out.append({"rk": rk, "primary": 1, "primary_ip": node_ip,
                            "slot": itconf.route_slot(rk), "limit": limits[i], "fifo": fifo,
                            "leases": keys["leases"], "queue": keys["queue"]})
            return out
        prims = self.primaries(self.view())
        if len(prims) != 3:
            raise SetupError("expected 3 primaries, saw %d" % len(prims))

        def owner_of(slot):
            o = cluster.slot_owner(prims, slot)
            return o["id"] if o else None
        wanted = [prims[i]["id"] for i in idx]
        rks = itconf.pick_route_keys("it-%s-%s" % (self.run_id, case), owner_of, wanted)
        out = []
        for i, rk in enumerate(rks):
            keys = itconf.queue_keys(rk)
            out.append({"rk": rk, "primary": idx[i] + 1, "primary_ip": prims[idx[i]]["ip"],
                        "slot": itconf.route_slot(rk), "limit": limits[i], "fifo": fifo,
                        "leases": keys["leases"], "queue": keys["queue"]})
        return out

    def sampler_control(self, case, queues, out_path):
        ctl = {"case": case, "out": out_path,
               "queues": [{"rk": q["rk"], "leases": q["leases"], "queue": q["queue"],
                           "slot": q["slot"]} for q in queues]} if case else {"case": None}
        path = os.path.join(self.run_dir, "sampler", "control.json")
        with open(path + ".tmp", "w") as fh:
            json.dump(ctl, fh)
        os.replace(path + ".tmp", path)

    def wait_first_samples(self, path, n, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with open(path) as fh:
                    if sum(1 for line in fh if '"ok":true' in line) >= n:
                        return
            except OSError:
                pass
            time.sleep(0.1)
        raise SetupError("sampler produced no samples for %s" % path)

    # -- host actions (answer driver requests) --------------------------------
    def act_probe(self, case, args):
        q = next(x for x in self.queues if x["rk"] == args["rk"])
        r = self.admin([{"op": "probe", "nodes": [n for _, n in self.nodes],
                         "q": {"leases": q["leases"], "queue": q["queue"],
                               "slot": q["slot"]}}])[0]
        s = r.get("r") or {}
        if not s.get("ok"):
            return {"error": s.get("err") or r.get("err")}
        lmap = {itconf.member(q["rk"], "lease", lid): lid for lid in args.get("leases", [])}
        qmap = {itconf.member(q["rk"], "queue", cid): cid for cid in args.get("clients", [])}
        # same inclusive boundary as the storage (ZCOUNT leases now +inf)
        live = [(m, sc) for m, sc in s["l"] if Decimal(sc) >= Decimal(s["t"])]
        return {
            "node": s["node"], "t": s["t"], "live": len(live), "total_leases": len(s["l"]),
            "queue_len": len(s["q"]),
            "leases": [lmap[m] for m, _ in live if m in lmap],
            "unknown_leases": sum(1 for m, _ in live if m not in lmap),
            "queue": [qmap[m] for m, _ in s["q"] if m in qmap],
            "unknown_queue": sum(1 for m, _ in s["q"] if m not in qmap),
        }

    def flush_all(self):
        res = self.admin([{"op": "cmd", "host": n_ip, "args": ["SCRIPT", "FLUSH"]}
                          for _, n_ip in self.nodes])
        bad = [r.get("err") for r in res if not r["ok"]]
        if bad:
            raise RuntimeError("SCRIPT FLUSH failed: %s" % bad)

    def act_flush(self, case, args):
        self.flush_all()
        return {"t": self.vm_now()}

    def act_flush_storm(self, case, args):
        n = 0
        if int(args.get("count", 0)) < 1:
            raise RuntimeError("flush_storm needs count >= 1")
        for _ in range(int(args["count"])):
            self.flush_all()
            n += 1
            time.sleep(float(args.get("interval_s", 1.0)))
        return {"flushes": n, "t": self.vm_now()}

    def owner_ip(self, rk):
        o = cluster.slot_owner(self.view(), itconf.route_slot(rk))
        if o is None:
            raise RuntimeError("no owner for %s" % rk)
        return o["ip"], o["id"]

    def ping_probe(self, host, max_s):
        """One PING from the sampler container; never longer than max_s."""
        ping_s = min(LATE_BLOCK_PING_S, max_s)
        try:
            res = self.admin([{"op": "cmd", "host": host, "args": ["PING"],
                               "timeout": ping_s}], timeout=max_s)
        except (RuntimeError, subprocess.TimeoutExpired):
            return "error"
        return classify_ping(res[0])

    def act_warm_queue(self, case, args):
        """A throwaway route key on the same slot owner as args.rk: the driver
        warms scripts there, never on the measured queue."""
        owner, _ = self.owner_ip(args["rk"])
        view = self.view()

        def owner_ip_of(slot):
            o = cluster.slot_owner(view, slot)
            return o["ip"] if o else None
        rk = itconf.pick_warm_route_key("it-%s-%s-warm" % (self.run_id, case),
                                        owner_ip_of, owner,
                                        itconf.route_slot(args["rk"]))
        return {"rk": rk, "owner": owner}

    def act_block(self, case, args):
        """Stall the slot owner for args.ms so that a write sent now reaches
        Redis but its reply comes after the client's timeout:
          pause: freeze the node (docker pause); the request waits in the
                 socket buffer and runs on unpause, even if the client has
                 closed its side by then.
          late:  DEBUG SLEEP on the node; the request queues behind it.
        (CLIENT PAUSE is not used: Redis drops a paused command when its
        client disconnects, so the write would never execute.)"""
        owner, _ = self.owner_ip(args["rk"])
        ms = int(args["ms"])
        # an older attempt's DEBUG SLEEP must be over, or the proof below could
        # come from it instead of from this block
        prev = getattr(self, "busy_thread", None)
        if prev is not None:
            prev.join(LATE_BLOCK_JOIN_S)
            if prev.is_alive():
                raise RuntimeError("previous late block still running")
            self.busy_thread = None
        blk = {"mode": args["mode"], "owner": owner, "t": time.time(), "ms": ms}
        self.block = blk
        if args["mode"] == "late":
            # a PONG right before DEBUG SLEEP: a node that is already slow or
            # stuck would make the PING timeout below prove nothing
            if self.ping_probe(owner, LATE_BLOCK_PING_S) != "pong":
                raise BlockError("late block not started: %s did not answer PING "
                                 "before DEBUG SLEEP" % owner, owner)
            # newest SLOWLOG id before this attempt: only a later entry proves it
            last = self.admin([{"op": "cmd", "host": owner, "args": ["SLOWLOG", "GET", 1],
                                "timeout": 5.0}])[0]
            blk["slowlog_id0"] = slowlog_last_id(last.get("r")) if last.get("ok") else None
            if blk["slowlog_id0"] is None:
                raise BlockError("late block not started: no SLOWLOG id on %s: %s"
                                 % (owner, json.dumps(last)[:200]), owner)

            def busy():  # writes into its own block record, not self.block
                t0 = time.monotonic()
                try:
                    blk["result"] = self.admin(
                        [{"op": "cmd", "host": owner, "args": debug_sleep_args(ms),
                          "timeout": ms / 1000.0 + 10}])
                except Exception as exc:  # noqa: BLE001
                    blk["result"] = str(exc)
                blk["elapsed_s"] = time.monotonic() - t0
            th = threading.Thread(target=busy, daemon=True)
            th.start()
            self.block["thread"] = th
            self.busy_thread = th
            if not poll_event_loop_blocked(lambda left: self.ping_probe(owner, left)):
                raise BlockError("late block not acked: %s never stopped answering PING"
                                 % owner, owner)
            # fast pre-check only; act_unblock_wait upgrades it to "slowlog"
            self.block["blocked_proof"] = "ping_timeout"
        elif args["mode"] == "pause":
            c = self.container_for_ip(owner)
            if not c:
                raise RuntimeError("no container for %s" % owner)
            self.case_cleanups.append(
                lambda: self.sh(["docker", "unpause", c], check=False, timeout=30))
            self.sh(["docker", "pause", c], timeout=30)
            self.block["container"] = c
            self.block["t"] = time.time()
            # a paused node must stop answering PING, else the pause proves nothing
            if not poll_event_loop_blocked(lambda left: self.ping_probe(owner, left),
                                           timeout_s=LATE_BLOCK_PAUSE_POLL_S):
                self.sh(["docker", "unpause", c], check=False, timeout=30)
                raise BlockError("pause not acked: %s still answers PING after docker pause "
                                 "of %s" % (owner, c), owner)
            self.block["blocked_proof"] = "pause_ping_timeout"
        else:
            raise RuntimeError("unknown block mode %r" % args["mode"])
        self.block["ack_t"] = self.vm_now()
        ack = {"owner": owner, "t": self.block["ack_t"]}
        if args["mode"] == "pause":
            ack.update(container=self.block["container"],
                       blocked_proof=self.block["blocked_proof"])
        return ack

    def act_unblock_wait(self, case, args):
        b = getattr(self, "block", None)
        if not b:
            raise RuntimeError("unblock_wait without a block")
        self.block = None
        left = b["t"] + b["ms"] / 1000.0 - time.time()
        if left > 0:
            time.sleep(left)
        if b["mode"] == "pause":
            self.sh(["docker", "unpause", b["container"]], timeout=30)
        else:
            b["thread"].join(30)
            if not b["thread"].is_alive():
                self.busy_thread = None
        time.sleep(0.5)
        res = b.get("result")
        self.log("block %s on %s finished: %s" % (b["mode"], b["owner"],
                                                  json.dumps(res)[:200] if res else "-"))
        if b["mode"] == "late":
            if not (isinstance(res, list) and res and res[0].get("ok")
                    and res[0].get("r") == "OK"):
                raise RuntimeError("DEBUG SLEEP did not run: %s" % json.dumps(res)[:200])
            problem = late_block_length_problem(
                b.get("elapsed_s"), self.p["AMBIG_REDIS_TIMEOUT_MS"] / 1000.0)
            if problem:
                raise RuntimeError("late block invalid: " + problem)
            slow = self.admin([{"op": "cmd", "host": b["owner"],
                                "args": ["SLOWLOG", "GET", SLOWLOG_COUNT], "timeout": 5.0}])[0]
            t_write = (args or {}).get("t_write")
            if not (slow.get("ok") and slowlog_proves_block(
                    slow.get("r"), b.get("slowlog_id0"), t_write,
                    self.p["AMBIG_REDIS_TIMEOUT_MS"] / 1000.0,
                    1.0 + abs(self.offset_ms) / 1000.0)):
                raise RuntimeError("late block not proven: no new DEBUG SLEEP in SLOWLOG of %s "
                                   "that outlasted the client timeout and covered the write "
                                   "sent at %s: %s" % (b["owner"], t_write,
                                                       json.dumps(slow)[:200]))
            b["blocked_proof"] = "slowlog"
        return {"t": self.vm_now(), "busy_result": res if isinstance(res, list) else None,
                **({"blocked_proof": b["blocked_proof"]} if b.get("blocked_proof") == "slowlog"
                   else {})}

    def act_reshard(self, case, args):
        slot = itconf.route_slot(args["rk"])
        view = self.view()
        src = cluster.slot_owner(view, slot)
        prims = [n for n in self.primaries(view) if n["id"] != src["id"]]
        dst = prims[0]
        out = {"slot": slot, "src_ip": src["ip"], "dst_ip": dst["ip"]}
        self.cmd(dst["ip"], "CLUSTER", "SETSLOT", slot, "IMPORTING", src["id"])
        self.cmd(src["ip"], "CLUSTER", "SETSLOT", slot, "MIGRATING", dst["id"])
        out["t_migrating"] = self.vm_now()
        time.sleep(float(args.get("hold_migrating_s", 0.5)))
        r = self.admin([{"op": "migrate", "src": src["ip"], "dst": dst["ip"], "slot": slot}])[0]
        if not r["ok"]:
            raise RuntimeError("migrate: %s" % r["err"])
        out["keys_migrated"] = r["r"]
        out["t_keys_moved"] = self.vm_now()
        time.sleep(float(args.get("hold_ask_s", 3)))
        # second pass: keys created on the source meanwhile (none expected)
        r = self.admin([{"op": "migrate", "src": src["ip"], "dst": dst["ip"], "slot": slot}])[0]
        out["keys_migrated_late"] = r.get("r")
        for node in [dst, src] + [n for n in self.primaries(view)
                                  if n["id"] not in (src["id"], dst["id"])]:
            self.cmd(node["ip"], "CLUSTER", "SETSLOT", slot, "NODE", dst["id"])
        out["t_moved"] = self.vm_now()
        # wait until every node agrees
        deadline = time.time() + 30
        while time.time() < deadline:
            agree = 0
            for _, n_ip in self.nodes:
                try:
                    v = cluster.parse_cluster_nodes(self.cmd(n_ip, "CLUSTER", "NODES"))
                except RuntimeError:
                    continue
                o = cluster.slot_owner(v, slot)
                if o and o["id"] == dst["id"]:
                    agree += 1
            if agree == len(self.nodes):
                break
            time.sleep(0.3)
        else:
            raise RuntimeError("nodes do not agree on the owner of slot %d after 30 s"
                               " (%d of %d)" % (slot, agree, len(self.nodes)))
        out["t_all_agree"] = self.vm_now()
        self.log("reshard slot %d %s -> %s (%s keys)" % (slot, src["ip"], dst["ip"],
                                                      out["keys_migrated"]))
        return out

    def act_quorum_loss(self, case, args):
        view = self.view()
        slot = itconf.route_slot(args["rk"])
        target = cluster.slot_owner(view, slot)
        replicas = [n for n in view if n["master_id"] == target["id"]]
        if not replicas:
            raise RuntimeError("target primary %s has no replica" % target["ip"])
        prims = self.primaries(view)
        for m in prims:
            self.cmd(m["ip"], "CONFIG", "SET", "min-replicas-to-write", "1")
        self.case_cleanups.append(self.restore_quorum)
        self.quorum = {"target": target, "replicas": replicas, "prims": prims}
        for r in replicas:
            self.sh(["docker", "stop", "-t", "5", self.container_for_ip(r["ip"])], timeout=60)
        deadline = time.time() + 30
        while time.time() < deadline:
            info = cluster.parse_info(self.cmd(target["ip"], "INFO", "replication"))
            if info.get("connected_slaves") == "0":
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("%s still reports connected replicas" % target["ip"])
        affected = [q["rk"] for q in self.queues
                    if cluster.slot_owner(view, q["slot"])["id"] == target["id"]]
        if not affected:
            raise RuntimeError("no queue on the target primary")
        return {"affected": affected, "target_ip": target["ip"],
                "replicas_stopped": [r["ip"] for r in replicas], "t": self.vm_now()}

    def act_quorum_restore(self, case, args):
        t = self.vm_now()
        for r in self.quorum["replicas"]:
            self.sh(["docker", "start", self.container_for_ip(r["ip"])], timeout=60)
        return {"t_restored": t}

    def restore_quorum(self):
        q = getattr(self, "quorum", None)
        if not q:
            return
        for r in q["replicas"]:
            self.sh(["docker", "start", self.container_for_ip(r["ip"])], timeout=60,
                    check=False)
        for m in self.primaries(self.view()):
            try:
                self.cmd(m["ip"], "CONFIG", "SET", "min-replicas-to-write", "0")
            except RuntimeError as exc:
                self.log("reset min-replicas-to-write on %s: %s" % (m["ip"], exc))
        self.quorum = None

    def act_failover(self, case, args):
        events_path = os.path.join(self.case_dir, "fault-events.ndjson")
        inj = self.injector(events_path, scenario=args["mode"], hold_s=int(args["hold_s"]))
        inj.routes = [{"index": i + 1, "slot": q["slot"]} for i, q in enumerate(self.queues)]
        inj.select_target(self.nodes)
        self.case_cleanups.append(inj.emergency_restore)
        inj.run()  # synchronous: apply, hold, remove, wait for a healthy topology
        events = itverify.load_ndjson(events_path)
        return {"events": events}

    # -- one case ----------------------------------------------------------------
    def run_case(self, case):
        self.case_dir = os.path.join(self.run_dir, "cases", case)
        ctl = os.path.join(self.case_dir, "ctl")
        os.makedirs(ctl)
        self.case_cleanups = []
        self.wait_healthy()
        self.queues = self.place_queues(case)
        out_dir = "/out/cases/%s" % case
        spec = itconf.case_spec(self.p, case, self.run_id, self.queues, out_dir,
                                {"classes": json.loads(errclass.rules_json())})
        with open(os.path.join(self.case_dir, "spec.json"), "w") as fh:
            fh.write(itconf.dumps(spec))
        samples_path = os.path.join(self.case_dir, "samples.ndjson")
        if case not in NO_REDIS_STATE_CASES:
            self.sampler_control(case, self.queues, out_dir + "/samples.ndjson")
            self.wait_first_samples(samples_path, len(self.queues))
        acks = []
        t0 = time.time()
        timed_out = False
        logfh = open(os.path.join(self.case_dir, "driver.log"), "w")
        proc = subprocess.Popen(
            ["docker", "exec", self.container("driver")] +
            itconf.resty_args(self.p, out_dir + "/spec.json"),
            stdout=logfh, stderr=subprocess.STDOUT)
        handled = set()
        try:
            while True:
                if self.stop.is_set():
                    raise Interrupted()
                for name in sorted(os.listdir(ctl)):
                    if not name.endswith(".req") or name in handled:
                        continue
                    handled.add(name)
                    req = {}
                    try:
                        with open(os.path.join(ctl, name)) as fh:
                            req = json.load(fh)
                        fn = getattr(self, "act_" + req["action"], None)
                        if fn is None:
                            raise RuntimeError("unknown action %r" % req["action"])
                        ack = fn(case, req["args"])
                    except Exception as exc:  # noqa: BLE001
                        self.log("action %s failed: %s" % (name, exc))
                        ack = error_ack(exc)
                    itverify.attach_block_proof(acks, ack)
                    acks.append({"action": name[:-4].split("-", 1)[1], "ack": ack,
                                 "args": req.get("args") if isinstance(req, dict) else None})
                    base = os.path.join(ctl, name[:-4])
                    with open(base + ".acktmp", "w") as fh:
                        json.dump(ack, fh)
                    os.replace(base + ".acktmp", base + ".ack")
                if proc.poll() is not None:
                    break
                if time.time() - t0 > self.p["CASE_TIMEOUT_S"]:
                    timed_out = True
                    proc.kill()
                    self.sh(["docker", "exec", self.container("driver"), "pkill", "-f",
                             "resty"], check=False, timeout=20)
                    break
                time.sleep(0.05)
        finally:
            if proc.poll() is None:
                proc.kill()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                pass
            logfh.close()
            for fn in reversed(self.case_cleanups):
                try:
                    fn()
                except Exception as exc:  # noqa: BLE001
                    self.log("case cleanup failed: %s" % exc)
            self.case_cleanups = []
            time.sleep(2 * self.p["SAMPLE_INTERVAL_MS"] / 1000.0)
            self.sampler_control(None, [], None)
        time.sleep(0.3)
        with open(os.path.join(self.case_dir, "acks.json"), "w") as fh:
            json.dump(acks, fh, indent=1)
        return self.verify(case, acks, timed_out, time.time() - t0, samples_path,
                           None if timed_out else proc.returncode)

    # -- verification --------------------------------------------------------------
    def verify(self, case, acks, timed_out, wall_s, samples_path, returncode):
        d = self.case_dir
        events, ev_problems = itverify.load_ndjson_checked(os.path.join(d, "events.ndjson"))
        asserts, as_problems = itverify.load_ndjson_checked(os.path.join(d, "asserts.ndjson"))
        try:
            with open(os.path.join(d, "result.json")) as fh:
                result = json.load(fh)
        except (OSError, ValueError):
            result = None
        facts = result.get("facts", {}) if isinstance(result, dict) else {}
        checks = [itverify.assertion(str(a.get("name")), a.get("ok") is True, a.get("detail"))
                  for a in asserts]
        checks += itverify.driver_output(
            result, asserts, {"events": ev_problems, "asserts": as_problems},
            returncode, timed_out, itverify.expected_assertions(case, facts))
        host_check, excused = itverify.host_actions_check(acks)
        checks.append(host_check)
        if excused:
            facts = dict(facts, host_block_ack_errors_excused=excused)
        report = {"facts": facts, "wall_s": round(wall_s, 1)}
        aborted = {k: v for k, v in facts.items() if k.endswith("_aborted_after")}
        not_exercised = sorted(k for k in facts if "_not_exercised_attempt_" in k)
        if not_exercised:
            aborted["not_exercised_attempts"] = not_exercised
        if aborted:
            report["aborted"] = aborted
        counts = itverify.class_counts(events)
        checks.append(itverify.assertion(
            "no_crash_no_unknown_error", not counts.get("crash") and not counts.get("other"),
            {"crash": counts.get("crash", 0), "other": counts.get("other", 0)}))
        # identity_conflict is expected only where config_digest provokes it
        allowed_conflicts = case == "config_digest"
        checks.append(itverify.assertion(
            "no_application_error", not counts.get("application")
            and (allowed_conflicts or not counts.get("identity_conflict")),
            {"application": counts.get("application", 0),
             "identity_conflict": counts.get("identity_conflict", 0)}))
        checks.append(itverify.scores_are_strings(events))
        limits = {q["rk"]: q["limit"] for q in self.queues}
        rks = [q["rk"] for q in self.queues]
        t_start = (result or {}).get("t_start")
        t_end = (result or {}).get("t_end") or max((e["t1"] for e in events), default=0)
        interval = self.p["SAMPLE_INTERVAL_MS"] / 1000.0
        samples = []
        if case not in NO_REDIS_STATE_CASES:
            samples = itverify.load_ndjson(samples_path)
            inv, inv_metrics = itverify.redis_invariants(
                samples, self.queues, events, strict_membership=case not in FAULT_CASES)
            checks += inv
            report["redis"] = inv_metrics
            checks.append(itverify.observation(samples, "while_driver_runs", rks, t_start,
                                               t_end + 2 * interval,
                                               self.p["MIN_CASE_SAMPLES"]))
            if case in LOAD_CASES:
                lw = facts.get("load_window")
                if isinstance(lw, list) and len(lw) == 2:
                    checks.append(itverify.observation(samples, "during_load", rks, lw[0],
                                                       lw[1], self.p["MIN_LOAD_SAMPLES"]))
                else:
                    checks.append(itverify.assertion("redis_observed_during_load", False,
                                                     {"load_window": lw}))
            checks.append(itverify.positions_never_increase(events))
            if case != "concurrency":
                checks.append(itverify.enqueue_fifo(events))
            max_by, excess = itverify.client_view(events, limits, t_end)
            report["client_view_max_held"] = max_by
            if case in FAULT_CASES:
                report["client_view_excess"] = {"count": len(excess), "first": excess[:5]}
            else:
                checks.append(itverify.assertion("client_view_grants_le_limit", not excess,
                                                 {"count": len(excess), "first": excess[:3]}))
        budget = self.p["RECOVER_TIMEOUT_S"]
        if case in FAULT_CASES:
            ack = next((a["ack"] for a in acks if a["action"] == "failover"), {})
            fault_events = ack.get("events", []) if isinstance(ack, dict) else []
            checks += itverify.injector_checks(fault_events)
            evs = {e.get("event"): e for e in fault_events}
            tsel = evs.get("target_selected", {})
            promo = evs.get("replica_promoted") or evs.get("replica_promoted_after_restore")
            applied = evs.get("fault_applied", {})
            healthy = evs.get("topology_healthy", {})
            aff_idx = set(tsel.get("affected_routes", []))
            affected = [q["rk"] for i, q in enumerate(self.queues) if i + 1 in aff_idx]
            unaffected = [q["rk"] for i, q in enumerate(self.queues) if i + 1 not in aff_idx]
            checks.append(itverify.assertion("fault_has_affected_and_unaffected_queues",
                                             affected and unaffected,
                                             {"affected": len(affected),
                                              "unaffected": len(unaffected)}))
            if promo:
                t_promo = promo["ts_ms"] / 1000.0
                a, m = itverify.recovery(events, t_promo, affected, unaffected, budget,
                                         "after_promotion")
                checks += a
                checks.append(itverify.observation(
                    samples, "affected_after_promotion", affected, t_promo, t_end,
                    self.p["MIN_POST_PROMOTION_SAMPLES"]))
                m["promotion_uncertainty_ms"] = promo.get("uncertainty_ms")
                if applied:
                    m["fault_to_promotion_s"] = round(
                        t_promo - applied["command_started_ms"] / 1000.0, 3)
                report["recovery"] = m
            t_fault = applied.get("command_started_ms", 0) / 1000.0 or None
            t_ok = healthy.get("ts_ms", 0) / 1000.0 or t_end
            report["errors_during_fault"] = {
                "affected": itverify.class_counts(events, t_fault, t_ok, set(affected)),
                "unaffected": itverify.class_counts(events, t_fault, t_ok, set(unaffected))}
            report["calls_during_fault"] = itverify.call_durations(events, t_fault, t_ok)
            report["target"] = {"ip": tsel.get("target_ip"), "affected": len(affected),
                                "unaffected": len(unaffected)}
        if case == "reshard":
            ack = next((a["ack"] for a in acks if a["action"] == "reshard"), {})
            if isinstance(ack, dict) and ack.get("t_moved") and ack.get("t_all_agree"):
                a, m = itverify.recovery(events, ack["t_moved"], [self.queues[0]["rk"]],
                                         [q["rk"] for q in self.queues[1:]], budget,
                                         "after_move")
                checks += a
                report["recovery_after_move"] = m
                report["errors_by_phase"] = {
                    "migrating": itverify.class_counts(events, ack["t_migrating"],
                                                       ack["t_keys_moved"]),
                    "ask_window": itverify.class_counts(events, ack["t_keys_moved"],
                                                        ack["t_moved"]),
                    "after_move": itverify.class_counts(events, ack["t_moved"], None)}
            else:
                checks.append(itverify.assertion("reshard_done", False, ack))
        report["errors_by_class"] = counts
        report["error_samples"] = itverify.error_samples(events)
        report["calls"] = itverify.call_durations(events)
        report["max_call"] = (result or {}).get("max_call")
        xfail = case in itconf.xfail_cases(self.p)
        names = itverify.xfail_assertions(case, budget) if xfail else None
        verdict, failed = itverify.verdict(checks, names)
        out = {"case": case, "verdict": verdict, "failed": failed,
               "assertions": checks, "report": report}
        if xfail:
            out["expected_failure_current_client"] = sorted(names)
        return out

    # -- teardown --------------------------------------------------------------
    def cleanup(self):
        """Undo case faults, then remove exactly the resources that carry this
        run's ownership label (cleanup.sh), then the generated secrets."""
        errors = []
        for fn in reversed(self.case_cleanups):
            try:
                fn()
            except Exception as exc:  # noqa: BLE001
                errors.append("case cleanup: %s" % exc)
        self.case_cleanups = []
        try:
            res = self.sh(["bash", os.path.join(IT_DIR, "cleanup.sh"), self.project],
                          timeout=300, check=False)
            if res.returncode != 0:
                errors.append("cleanup.sh: %s" % (res.stderr or res.stdout).strip()[-300:])
        except Exception as exc:  # noqa: BLE001
            errors.append("cleanup.sh: %s" % exc)
        for name in os.listdir(self.gen):
            if name == "secret" or name.endswith(".conf"):
                try:
                    os.remove(os.path.join(self.gen, name))
                except OSError as exc:
                    errors.append("remove %s: %s" % (name, exc))
        for e in errors:
            self.log(e)
        return errors


def run_cases(run, params, results):
    run.write_files()
    run.preflight()
    run.start()
    for case in itconf.selected_cases(params):
        if run.stop.is_set():
            raise Interrupted()
        run.log("case %s ..." % case)
        try:
            res = run.run_case(case)
        except Interrupted:
            raise
        except Exception as exc:  # noqa: BLE001
            run.log("case %s error: %s" % (case, traceback.format_exc()[-1500:]))
            res = {"case": case, "verdict": "ERROR", "failed": ["case_setup"],
                   "assertions": [itverify.assertion("case_setup", False, str(exc)[:300])],
                   "report": {}}
        results.append(res)
        print("%-5s %s%s" % (res["verdict"], case,
                             "" if not res["failed"] else "  (failed: %s)"
                             % ", ".join(res["failed"][:6])), flush=True)
    if not results:
        raise SetupError("no case ran")
    return 0 if all(r["verdict"] in itverify.OK_VERDICTS for r in results) else 1


def main():
    try:
        params = itconf.load_params(repo_root=REPO_ROOT)
    except SystemExit as exc:
        print(exc, file=sys.stderr)
        return 2
    run = ItRun(params)

    def on_signal(signum, _frame):
        run.log("signal %d: stopping" % signum)
        run.stop.set()
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    results, rc, error = [], 2, None
    started = time.time()
    try:
        rc = run_cases(run, params, results)
    except Interrupted:
        rc = 130
    except SetupError as exc:
        error = "setup error: %s" % exc
        rc = 2
    except BaseException as exc:  # noqa: BLE001  (never leave a summary that says 0)
        error = "unexpected error: %s" % traceback.format_exc()[-2000:]
        rc = 130 if isinstance(exc, KeyboardInterrupt) else 2
    if error:
        run.log(error)
    try:
        cleanup_errors = run.cleanup()
    except BaseException as exc:  # noqa: BLE001
        cleanup_errors = ["cleanup raised: %s" % exc]
    if cleanup_errors and rc == 0:
        rc = 2
    summary = {
        "run_id": run.run_id, "project": run.project, "exit_code": rc,
        "plugin_dir": params["PLUGIN_DIR"],
        "params": {k: v for k, v in params.items()},
        "duration_s": round(time.time() - started, 1),
        "error": error, "cleanup_errors": cleanup_errors,
        "cases": results,
        "aborted": {r["case"]: r["report"]["aborted"] for r in results
                    if r.get("report", {}).get("aborted")},
        "counts": {v: sum(1 for r in results if r["verdict"] == v)
                   for v in ("PASS", "FAIL", "XFAIL", "XPASS", "ERROR")},
    }
    try:
        with open(os.path.join(run.run_dir, "summary.json"), "w") as fh:
            json.dump(summary, fh, indent=1, sort_keys=True, default=str)
        run.log("summary: %s -> %s" % (json.dumps(summary["counts"]),
                                        os.path.join(run.run_dir, "summary.json")))
    except Exception as exc:  # noqa: BLE001
        run.log("cannot write summary: %s" % exc)
        rc = rc or 2
    return rc


if __name__ == "__main__":
    sys.exit(main())
