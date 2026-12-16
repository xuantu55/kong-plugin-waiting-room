"""Fault injector: kill / pause / partition the primary owning a route's slot.

All event timestamps are written in the Docker VM clock (the clock k6 and the
backend use): host_time + clock_offset_ms, where the offset is measured before
the run.  Events (NDJSON, one object per line):

  target_selected   target primary, slot, affected routes (also for "none")
  fault_applied     command_started_ms = docker command issued (the fault
                    start used by the verifier), ts_ms = command returned
  replica_promoted  observed WHILE the fault is active: in each poll ALL
                    other, untouched primaries (observers that report
                    themselves master and not failed) are queried; the first
                    one that shows another node serving the target slot, with
                    that node answering ROLE = master, ends the search.
                    The promotion lies in [prev_poll_started_ms, ts_ms]
                    (earliest = start of the preceding poll, latest = when it
                    was seen); uncertainty_ms = ts_ms - prev_poll_started_ms
  replica_promoted_after_restore
                    the same, but first seen after the fault was removed
                    (does NOT count as a promotion under fault)
  fault_removed     command_started_ms / ts_ms as for fault_applied
  topology_healthy  every node reports cluster_state:ok and the full topology
                    (3 primaries, N replicas each, no fail flags) is back
  error             anything unexpected (message in "detail")
"""
import json
import subprocess
import threading
import time

import cluster

POLL_S = 0.2
HEALTHY_TIMEOUT_S = 180
DOCKER_TIMEOUT_S = 60


class Injector(threading.Thread):
    def __init__(self, params, project, password, routes, events_path,
                 clock_offset_ms, start_monotonic, log):
        super().__init__(daemon=True)
        self.p = params
        self.project = project
        self.password = password
        self.routes = routes
        self.events_path = events_path
        self.offset_ms = clock_offset_ms
        self.t0 = start_monotonic
        self.log = log
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.fault_active = False
        self.target = None  # dict with container/ip/id
        self.observers = []  # containers of untouched primaries
        self.network = project
        self.nodes = None

    # -- helpers -----------------------------------------------------------
    def now_ms(self):
        return int(time.time() * 1000 + self.offset_ms)

    def event(self, name, **fields):
        row = {"event": name, "ts_ms": self.now_ms()}
        row.update(fields)
        with self.lock:
            with open(self.events_path, "a") as fh:
                fh.write(json.dumps(row, sort_keys=True) + "\n")
        self.log("event %s %s" % (name, json.dumps(fields, sort_keys=True)))
        return row

    def container_for_ip(self, node_ip):
        for name, n_ip in self.nodes:
            if n_ip == node_ip:
                return "%s-%s" % (self.project, name)
        return None

    def view_from(self, exclude_ips):
        """CLUSTER NODES as seen from the first responsive node not excluded."""
        for name, n_ip in self.nodes:
            if n_ip in exclude_ips:
                continue
            out = cluster.redis_cli("%s-%s" % (self.project, name), self.password,
                                    ["CLUSTER", "NODES"], timeout=2.0)
            if out:
                return n_ip, cluster.parse_cluster_nodes(out)
        return None, []

    def observer_views(self):
        """[(ip, view)] from EVERY untouched primary that reports itself a
        healthy master (a lagging or unreachable observer is skipped)."""
        out = []
        for container, o_ip in self.observers:
            view = cluster.parse_cluster_nodes(cluster.redis_cli(
                container, self.password, ["CLUSTER", "NODES"], timeout=2.0))
            me = [n for n in view if "myself" in n["flags"]]
            if me and "master" in me[0]["flags"] and \
                    not me[0]["flags"] & {"fail", "fail?"}:
                out.append((o_ip, view))
        return out

    def promoted_owner(self):
        """New owner of the target slot if ANY observer shows it (and the new
        owner answers ROLE master), else (None, None)."""
        for seen_from, view in self.observer_views():
            owner = cluster.slot_owner(view, self.target["slot"])
            if owner is None or owner["id"] == self.target["id"] \
                    or owner["flags"] & {"fail", "fail?"}:
                continue
            role = cluster.redis_cli(self.container_for_ip(owner["ip"]) or "",
                                     self.password, ["ROLE"], timeout=2.0)
            if role and role.startswith("master"):
                return owner, seen_from
        return None, None

    def healthy(self):
        problems = []
        for name, _ in self.nodes:
            info = cluster.parse_info(cluster.redis_cli(
                "%s-%s" % (self.project, name), self.password,
                ["CLUSTER", "INFO"], timeout=2.0))
            if info.get("cluster_state") != "ok":
                problems.append("%s cluster_state=%s" % (name, info.get("cluster_state")))
        _, view = self.view_from(set())
        problems += cluster.topology_problems(
            view, cluster_primaries(), self.p["REPLICAS_PER_PRIMARY"])
        return problems

    def docker(self, args):
        res = subprocess.run(["docker"] + args, capture_output=True, text=True,
                             timeout=DOCKER_TIMEOUT_S)
        if res.returncode != 0:
            raise RuntimeError("docker %s: %s" % (" ".join(args), res.stderr.strip()))

    # -- target ------------------------------------------------------------
    def select_target(self, nodes):
        self.nodes = nodes
        route = self.routes[self.p["FAULT_ROUTE"] - 1]
        _, view = self.view_from(set())
        owner = cluster.slot_owner(view, route["slot"])
        if owner is None:
            raise RuntimeError("no primary serves slot %d" % route["slot"])
        affected = []
        for r in self.routes:
            o = cluster.slot_owner(view, r["slot"])
            if o is not None and o["id"] == owner["id"]:
                affected.append(r["index"])
        self.target = {"id": owner["id"], "ip": owner["ip"],
                       "container": self.container_for_ip(owner["ip"]),
                       "slot": route["slot"]}
        self.observers = [(self.container_for_ip(n["ip"]), n["ip"]) for n in view
                          if "master" in n["flags"] and n["slots"]
                          and n["id"] != owner["id"]]
        self.event("target_selected", scenario=self.p["SCENARIO"],
                   fault_route=route["index"], slot=route["slot"],
                   target_ip=owner["ip"], target_node_id=owner["id"],
                   target_container=self.target["container"],
                   observers=[o_ip for _, o_ip in self.observers],
                   affected_routes=affected,
                   unaffected_routes=[r["index"] for r in self.routes
                                      if r["index"] not in affected])
        return self.target

    # -- fault actions -----------------------------------------------------
    def apply(self):
        c = self.target["container"]
        sc = self.p["SCENARIO"]
        before = self.now_ms()
        # Mark active before the command: a timed-out command may still have
        # changed Docker state, and restore must then be attempted.
        self.fault_active = True
        if sc == "kill":
            self.docker(["kill", "--signal", "KILL", c])
        elif sc == "pause":
            self.docker(["pause", c])
        elif sc == "partition":
            self.docker(["network", "disconnect", "--force", self.network, c])
        self.event("fault_applied", scenario=sc, container=c,
                   command_started_ms=before)

    def remove(self):
        c = self.target["container"]
        sc = self.p["SCENARIO"]
        before = self.now_ms()
        if sc == "kill":
            self.docker(["start", c])
        elif sc == "pause":
            self.docker(["unpause", c])
        elif sc == "partition":
            self.docker(["network", "connect", "--ip", self.target["ip"],
                         self.network, c])
        self.fault_active = False
        self.event("fault_removed", scenario=sc, container=c,
                   command_started_ms=before)

    def emergency_restore(self):
        """Best effort: undo an active fault (used on abort)."""
        if self.fault_active and self.target:
            try:
                self.remove()
            except Exception as exc:  # noqa: BLE001
                self.event("error", detail="restore failed: %s" % exc)

    # -- main loop ---------------------------------------------------------
    def sleep_until(self, rel_s):
        while not self.stop_event.is_set():
            left = self.t0 + rel_s - time.monotonic()
            if left <= 0:
                return True
            self.stop_event.wait(min(left, 0.5))
        return False

    def run(self):
        try:
            self._run()
        except Exception as exc:  # noqa: BLE001
            self.event("error", detail=str(exc))
            self.emergency_restore()

    def _run(self):
        if self.p["SCENARIO"] == "none":
            return
        if not self.sleep_until(self.p["FAULT_AT_S"]):
            return
        self.apply()
        # The hold counts from the moment the fault is in place.
        remove_at = time.monotonic() + self.p["HOLD_S"]
        promoted = False
        prev_poll = self.now_ms()
        while not self.stop_event.is_set() and time.monotonic() < remove_at:
            if not promoted:
                poll_start = self.now_ms()
                owner, seen_from = self.promoted_owner()
                if owner is not None:
                    promoted = True
                    now = self.now_ms()
                    self.event("replica_promoted", new_primary_ip=owner["ip"],
                               new_primary_id=owner["id"], seen_from=seen_from,
                               poll_started_ms=poll_start,
                               prev_poll_started_ms=prev_poll,
                               uncertainty_ms=now - prev_poll)
                prev_poll = poll_start
            self.stop_event.wait(POLL_S)
        if self.stop_event.is_set():
            self.emergency_restore()
            return
        self.remove()
        deadline = time.monotonic() + HEALTHY_TIMEOUT_S
        last = []
        while not self.stop_event.is_set() and time.monotonic() < deadline:
            if not promoted:
                owner, seen_from = self.promoted_owner()
                if owner is not None:
                    promoted = True
                    self.event("replica_promoted_after_restore",
                               new_primary_ip=owner["ip"], new_primary_id=owner["id"],
                               seen_from=seen_from)
            last = self.healthy()
            if not last:
                _, view = self.view_from(set())
                owner = cluster.slot_owner(view, self.target["slot"])
                self.event("topology_healthy",
                           slot_owner_ip=owner["ip"] if owner else None,
                           old_primary_role=role_of(view, self.target["id"]))
                return
            self.stop_event.wait(0.5)
        if not self.stop_event.is_set():
            self.event("error", detail="topology not healthy: %s" % "; ".join(last))


def cluster_primaries():
    return 3


def role_of(view, node_id):
    for n in view:
        if n["id"] == node_id:
            return "primary" if "master" in n["flags"] else "replica"
    return None
