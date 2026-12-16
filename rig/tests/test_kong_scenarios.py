import json
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
RIG = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(RIG, "lib"))
sys.path.insert(0, os.path.join(RIG, "k8s", "lib"))
sys.path.insert(0, HERE)

import fixture_builder as fb  # noqa: E402
import kongverdict as kv  # noqa: E402

# rig/k8s is not part of every checkout (it is left out of the public tree); its tests skip without it.
try:
    import k8sconf  # noqa: E402
    import kongfault  # noqa: E402
    import kube  # noqa: E402
    HAS_K8S = True
except ImportError:
    HAS_K8S = False
NEEDS_K8S = unittest.skipUnless(HAS_K8S, "rig/k8s not present")
import rigconf  # noqa: E402
import verify  # noqa: E402

F = fb.FAULT
A = fb.attempt


SCAN_OUT = """master 10 S 1 5 5
worker 13 S 10 100 20
worker 12 S 10 90 10
worker 11 S 10 80 10
worker 99 S 77 1 1
garbage line
"""


@NEEDS_K8S
class Scan(unittest.TestCase):
    def test_parse_orders_workers_and_ignores_foreign_children(self):
        scan = kongfault.parse_scan(SCAN_OUT)
        self.assertEqual(scan["master"], 10)
        self.assertEqual([w["pid"] for w in scan["workers"]], [11, 12, 13])
        self.assertEqual(scan["workers"][0]["ticks"], 90)
        self.assertEqual(kongfault.coordinator_pid(scan), 11)

    def test_empty_scan(self):
        scan = kongfault.parse_scan("")
        self.assertEqual(scan, {"master": None, "workers": []})
        self.assertIsNone(kongfault.coordinator_pid(scan))

    def test_killed_pids(self):
        self.assertEqual(kongfault.parse_killed("x\nkilled 13 11 12\n"), [11, 12, 13])
        self.assertEqual(kongfault.parse_killed("nothing"), [])

    def test_respawned_needs_full_new_set_under_same_master(self):
        killed = [11, 12, 13]
        new = kongfault.parse_scan("master 10 S 1 0 0\nworker 21 S 10 0 0\n"
                                   "worker 22 S 10 0 0\nworker 23 S 10 0 0\n")
        self.assertTrue(kongfault.respawned(new, killed, 10, 3))
        self.assertFalse(kongfault.respawned(new, killed, 10, 4))      # one missing
        self.assertFalse(kongfault.respawned(new, killed, 99, 3))      # other master
        old = kongfault.parse_scan(SCAN_OUT)
        self.assertFalse(kongfault.respawned(old, killed, 10, 3))      # still the old ones
        zombie = kongfault.parse_scan("master 10 S 1 0 0\nworker 21 Z 10 0 0\n"
                                      "worker 22 S 10 0 0\nworker 23 S 10 0 0\n")
        self.assertFalse(kongfault.respawned(zombie, killed, 10, 3))

    def test_progressed_needs_running_state_and_cpu(self):
        stopped = kongfault.parse_scan("master 10 S 1 0 0\nworker 11 T 10 50 0\n")
        self.assertFalse(kongfault.progressed(stopped, 11, 50))
        running = kongfault.parse_scan("master 10 S 1 0 0\nworker 11 S 10 50 0\n")
        self.assertFalse(kongfault.progressed(running, 11, 50))        # no CPU yet
        busy = kongfault.parse_scan("master 10 S 1 0 0\nworker 11 R 10 52 1\n")
        self.assertTrue(kongfault.progressed(busy, 11, 50))
        self.assertFalse(kongfault.progressed(busy, 12, 0))            # other pid / gone

    def test_scripts_use_proc_not_ps(self):
        self.assertNotIn("ps ", kongfault.SCAN_SCRIPT)
        self.assertIn("kill -KILL $pids", kongfault.kill_script())
        self.assertIn("nginx: worker process", kongfault.kill_script())


class Rates(unittest.TestCase):
    def steady(self, lo, hi, per_s, start=0):
        step = 1000.0 / per_s
        out, t = [], lo
        while t < hi:
            out.append(int(t) + start)
            t += step
        return out

    def test_rate(self):
        times = self.steady(0, 10000, 2)
        self.assertEqual(kv.rate_per_s(times, 0, 10000), 2.0)
        self.assertIsNone(kv.rate_per_s(times, 5, 5))

    def test_capacity_recovery_dip(self):
        times = self.steady(0, 20000, 4) + self.steady(45000, 100000, 4)
        rec = kv.capacity_recovery_ms(times, 4.0, 20000, 100000, 0.9)
        self.assertIsNotNone(rec)
        self.assertGreaterEqual(rec, 23000)   # first window with 90% inside the new traffic
        self.assertLessEqual(rec, 25000)

    def test_capacity_never_dipped_is_zero(self):
        times = self.steady(0, 100000, 4)
        self.assertEqual(kv.capacity_recovery_ms(times, 4.0, 20000, 100000, 0.9), 0)

    def test_capacity_not_back_is_none(self):
        times = self.steady(0, 20000, 4) + self.steady(20000, 100000, 1)
        self.assertIsNone(kv.capacity_recovery_ms(times, 4.0, 20000, 100000, 0.9))

    def test_capacity_late_dip_resets_recovery(self):
        times = (self.steady(0, 20000, 4) + self.steady(30000, 60000, 4)
                 + self.steady(70000, 100000, 4))
        rec = kv.capacity_recovery_ms(times, 4.0, 20000, 100000, 0.9)
        self.assertGreaterEqual(rec, 48000)

    def test_capacity_needs_baseline_and_a_window(self):
        self.assertIsNone(kv.capacity_recovery_ms([1, 2], None, 0, 100000, 0.9))
        self.assertIsNone(kv.capacity_recovery_ms([1, 2], 1.0, 0, 5000, 0.9))


class Leases(unittest.TestCase):
    def test_lease_ttl_from_overrides(self):
        self.assertEqual(kv.lease_ttl_s({}), 30)
        self.assertEqual(kv.lease_ttl_s({"PLUGIN_CONFIG_OVERRIDES": '{"lease_ttl": 12}'}), 12)
        self.assertEqual(kv.lease_ttl_s({"PLUGIN_CONFIG_OVERRIDES": "{broken"}), 30)
        self.assertEqual(kv.lease_ttl_s({"PLUGIN_CONFIG_OVERRIDES": '{"lease_ttl": "x"}'}), 30)

    def test_active_at_counts_grace(self):
        idx = kv.active_index([{"route": "/r", "start_ms": 1000, "end_ms": 1300}])
        self.assertEqual(kv.active_at(idx, "/r", 1100), 1)
        self.assertEqual(kv.active_at(idx, "/r", 1500), 1)    # inside end + grace
        self.assertEqual(kv.active_at(idx, "/r", 1700), 0)
        self.assertEqual(kv.active_at(idx, "/r", 800), 1)     # inside start - grace
        self.assertEqual(kv.active_at(idx, "/r", 500), 0)
        self.assertEqual(kv.active_at(idx, "/other", 1100), 0)

    def test_excess_is_leases_nobody_holds(self):
        idx = kv.active_index([{"route": "/r", "start_ms": 0, "end_ms": 10000}])
        self.assertEqual(kv.lease_excess([(5000, 2), (20000, 2)], idx, "/r"),
                         [(5000, 1), (20000, 2)])

    def series(self, lo, hi, val, step=500):
        return [(t, val) for t in range(lo, hi, step)]

    def test_leak_expires(self):
        excess = self.series(0, 1000, 0) + self.series(1000, 31000, 2) \
            + self.series(31000, 60000, 0)
        rep = kv.leak_report(excess, 1000, 30000)
        self.assertEqual(rep["peak"], 2)
        self.assertFalse(rep["lingering"])
        self.assertEqual(rep["max_after_deadline"], 0)

    def test_leak_lingers(self):
        excess = self.series(1000, 60000, 1)
        rep = kv.leak_report(excess, 1000, 30000)
        self.assertTrue(rep["lingering"])
        self.assertGreaterEqual(rep["longest_run_after_deadline_ms"], 3000)

    def test_blip_after_deadline_is_not_lingering(self):
        excess = self.series(1000, 40000, 0) + [(40000, 1), (40500, 1)] \
            + self.series(41000, 60000, 0)
        rep = kv.leak_report(excess, 1000, 30000)
        self.assertFalse(rep["lingering"])
        self.assertEqual(rep["max_after_deadline"], 1)

    def test_gap_in_samples_ends_a_run(self):
        excess = [(40000, 1), (40500, 1), (50000, 1), (50500, 1)]
        self.assertFalse(kv.leak_report(excess, 1000, 30000)["lingering"])


class Excusal(unittest.TestCase):
    def test_window_overlap_and_status_zero_only(self):
        rows = [A("a", 1, "/rig/q1", F - 100, F + 100, 0, "transport_error"),
                A("b", 1, "/rig/q1", F - 5000, F - 4000, 0, "transport_error"),   # before
                A("c", 1, "/rig/q1", F + 20000, F + 20100, 0, "transport_error"),  # after
                A("d", 1, "/rig/q1", F, F + 100, 502, "unexpected_status")]        # not 0
        self.assertEqual(kv.excused_transport(rows, F, F + 5000), {("a", 1)})


def base_events(extra):
    ev = [e for e in fb.default_events()
          if e["event"] in ("clock", "backend_identity")]
    ev.append({"event": "target_selected", "ts_ms": F - 9000, "scenario": "x",
               "affected_routes": [1, 2], "unaffected_routes": []})
    return ev + extra


def stats():
    return {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0, "final": True,
            "taken_at_unix_ms": F + 200000,
            "routes": {r["path"]: {"max_active": fb.LIMIT, "started": 100000,
                                   "completed": 100000, "duplicate_hits": 0,
                                   "duplicate_examples": []} for r in fb.ROUTES}}


def traffic(spans, status=200, cls="admitted", prefix="f"):
    """spans: [(lo_ms_rel, hi_ms_rel, per_s)] -> admitted-like attempts on both routes."""
    out = []
    for lo, hi, per_s in spans:
        step = 1000.0 / per_s
        for r in fb.ROUTES:
            t, n = float(lo), 0
            while t < hi:
                sent = int(F + t)
                out.append(A("%s%s-%d-%d" % (prefix, r["index"], sent, n), 1, r["path"],
                             sent, sent + 100, status, cls))
                t += step
                n += 1
    return out


class KongRunCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wr-rig-kong-test-")

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def run_verify(self, scenario, attempts, events, lease_rows=None, hits=None,
                   flows=None, summary=None, params=None):
        p = {"DURATION_S": 120 if scenario == "kong-kill" else 60, "KONG_WORKERS": 4}
        p.update(params or {})
        if flows is None:
            flows = [fb.flow(a["flow_id"], a["path"]) for a in attempts]
        if summary is None:
            summary = fb.k6_summary(len(attempts), len(flows))
        fb.write_run(self.tmp, attempts=attempts, flows=flows, events=events,
                     stats=stats(), lease_rows=lease_rows or self.default_leases(),
                     scenario=scenario, summary=summary, params=p)
        if hits is None and scenario == "worker-stall":
            # a real run has one backend hit per admission: an empty file is a failed copy
            hits = [{"route": a["path"], "client": a["flow_id"],
                     "start_ms": a["sent_at_unix_ms"], "end_ms": a["received_at_unix_ms"]}
                    for a in attempts if a["classification"] == "admitted"]
        with open(os.path.join(self.tmp, "backend-hits.ndjson"), "w") as fh:
            for h in hits or []:
                fh.write(json.dumps(h) + "\n")
        return verify.verify_run(self.tmp)

    def failed_copy(self, name="backend-hits.ndjson"):
        """Run the collector's copy of one file with a kubectl that writes part of
        the file and then fails."""
        return ScriptKube("printf '{\"route\"'; echo boom >&2; exit 1").exec_to_file(
            "pod", "backend", "/out/" + name, os.path.join(self.tmp, name))

    def default_leases(self):
        return ["%d\t%d\t0" % (F + t, i) for t in range(-10000, 0, 500) for i in (0, 1)]

    def assertFailsWith(self, summary, needle):
        self.assertEqual(summary["verdict"], "FAIL")
        self.assertTrue(any(needle in f for f in summary["failures"]),
                        "%r not in %r" % (needle, summary["failures"]))


class ScriptKube(kube.Kube if HAS_K8S else object):
    """A Kube whose kubectl is a local sh script (no cluster)."""

    def __init__(self, script):
        self.script = script

    def argv(self, *args):
        return ["sh", "-c", self.script]


@NEEDS_K8S
class HitsCopy(KongRunCase):
    def test_failed_copy_leaves_a_marker_and_no_file(self):
        out = os.path.join(self.tmp, "backend-hits.ndjson")
        self.assertFalse(self.failed_copy())
        self.assertFalse(os.path.exists(out))          # no empty or partial file
        with open(out + kv.COPY_FAILED_SUFFIX) as fh:
            self.assertIn("boom", fh.read())
        self.assertIsNone(kv.read_hits(out))

    def test_marker_wins_over_a_file_left_behind(self):
        out = os.path.join(self.tmp, "backend-hits.ndjson")
        with open(out, "w") as fh:
            fh.write('{"route": "/rig/q1", "client": "c", "start_ms": 1, "end_ms": 2}\n')
        self.assertEqual(len(kv.read_hits(out)), 1)
        self.assertFalse(self.failed_copy())
        self.assertIsNone(kv.read_hits(out))

    def test_good_copy_writes_the_file_and_clears_an_old_marker(self):
        out = os.path.join(self.tmp, "backend-hits.ndjson")
        self.failed_copy()
        ok = ScriptKube("echo '{\"route\": \"/rig/q1\"}'").exec_to_file(
            "pod", "backend", "/out/backend-hits.ndjson", out)
        self.assertTrue(ok)
        self.assertFalse(os.path.exists(out + kv.COPY_FAILED_SUFFIX))
        self.assertEqual(kv.read_hits(out), [{"route": "/rig/q1"}])


def safe503(flow, n, path, sent, recv, reason="waiting_room_unavailable"):
    """A safe 503 as the k6 script frames it: the reason is on the row too."""
    row = A(flow, n, path, sent, recv, 503, "safe_503")
    row["reason"] = reason
    row["safe_503_contract"]["reason"] = reason
    return row


class KilledClaim503(unittest.TestCase):
    TTL = 30000
    EXCUSED = {("k", 1)}

    def attempts(self, flow="k", sent=F + 2000, reason="waiting_room_unavailable"):
        # attempt 1: admitted on a worker that the kill at F took down mid-proxy
        return [A(flow, 1, "/rig/q1", F - 300, F + 100, 0, "transport_error"),
                safe503(flow, 2, "/rig/q1", sent, sent + 50, reason)]

    def hit(self, client="k", start=F - 250, end=F + 50):
        return [{"route": "/rig/q1", "client": client, "start_ms": start, "end_ms": end}]

    def killed(self, attempts, hits, excused=None):
        return kv.killed_claim_503s(attempts, hits, self.EXCUSED if excused is None
                                    else excused, F, self.TTL)

    def test_503_after_killed_claim_is_excused(self):
        self.assertEqual(self.killed(self.attempts(), self.hit()), {("k", 2)})

    def test_claim_pending_reason_is_accepted(self):
        a = self.attempts(reason="claim_pending")
        self.assertEqual(self.killed(a, self.hit()), {("k", 2)})

    def test_other_503_reasons_are_counted(self):
        a = self.attempts(reason="background_coordinator_unavailable")
        self.assertEqual(self.killed(a, self.hit()), set())

    def test_hit_that_started_before_the_killed_attempt_was_sent_is_counted(self):
        # the hit belongs to an earlier request of the flow, not the killed one
        self.assertEqual(self.killed(self.attempts(), self.hit(start=F - 350)), set())

    def test_hit_that_did_not_span_the_kill_is_counted(self):
        # killed attempt sent after the kill, its hit started after the kill too
        a = [A("k", 1, "/rig/q1", F + 300, F + 900, 0, "transport_error"),
             safe503("k", 2, "/rig/q1", F + 1000, F + 1050)]
        self.assertEqual(self.killed(a, self.hit(start=F + 350, end=F + 800)), set())
        # and a hit that ended before the kill
        self.assertEqual(self.killed(self.attempts(), self.hit(end=F - 20)), set())

    def test_503_after_the_lease_could_expire_is_counted(self):
        # the lease was taken after the killed attempt was sent (F - 300) and before
        # its backend hit started (F - 250): the cut-off counts from the send
        late = F - 300 + self.TTL + kv.LEASE_TOLERANCE_MS + 1
        self.assertEqual(self.killed(self.attempts(sent=late - 50), self.hit()), set())
        ok = F - 300 + self.TTL + kv.LEASE_TOLERANCE_MS
        self.assertEqual(self.killed(self.attempts(sent=ok - 50), self.hit()), {("k", 2)})

    def test_inexact_reason_is_told_apart(self):
        a = self.attempts() + [safe503("k", 3, "/rig/q1", F + 4000, F + 4050, "claim_pending")]
        self.assertEqual(self.killed(a, self.hit()), {("k", 2), ("k", 3)})
        self.assertEqual([kv.inexact_claim_reason(x) for x in a], [False, True, False])

    def test_503_on_a_flow_without_a_killed_attempt_is_counted(self):
        self.assertEqual(self.killed(self.attempts("other"), self.hit("other")), set())
        # a plain 503 with no earlier attempt at all
        a = [safe503("p", 1, "/rig/q1", F + 500, F + 550)]
        self.assertEqual(self.killed(a, self.hit("p")), set())

    def test_killed_attempt_that_never_reached_the_backend_is_counted(self):
        self.assertEqual(self.killed(self.attempts(), self.hit(start=F - 9000, end=F - 8000)),
                         set())
        self.assertEqual(self.killed(self.attempts(), None), set())

    def test_non_503_attempts_are_not_touched(self):
        a = self.attempts()
        a[1] = A("k", 2, "/rig/q1", F + 2000, F + 2050, 200, "queued")
        self.assertEqual(self.killed(a, self.hit()), set())

    def test_retry_503_of_a_killed_poll_uses_the_retried_frame(self):
        # Frames as k6 emits a poll admitted then killed mid-proxy and re-sent once:
        # attempt 3 is the failed try (status 0, transport_retried), attempt 4 the
        # retry that got claim_pending. The 503 is sent the moment the reset arrives.
        a = [A("k", 1, "/rig/q1", F - 9000, F - 8990, 429, "queued"),
             A("k", 2, "/rig/q1", F - 5000, F - 4990, 429, "queued"),
             A("k", 3, "/rig/q1", F - 300, F + 5, 0, "transport_retried"),
             safe503("k", 4, "/rig/q1", F + 5, F + 40)]
        excused = kv.excused_transport(a, F, F + 2000)
        self.assertEqual(excused, {("k", 3)})
        self.assertEqual(self.killed(a, self.hit(), excused), {("k", 4)})


class KongKill(KongRunCase):
    EVENTS = [{"event": "fault_applied", "ts_ms": F + 150, "command_started_ms": F},
              {"event": "fault_removed", "ts_ms": F + 900, "command_started_ms": F + 600}]

    def leaks(self, until_rel):
        rows = []
        for i in (0, 1):
            for t in range(-10000, 60000, 500):
                v = 2 if 500 <= t < until_rel else 0
                rows.append("%d\t%d\t%d" % (F + t, i, v))
        return rows

    def ok_traffic(self, back_rel=25000):
        return traffic([(-20000, 0, 2), (back_rel, 100000, 2)])

    def test_pass(self):
        s = self.run_verify("kong-kill", self.ok_traffic(), base_events(self.EVENTS),
                            self.leaks(30000))
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        k = s["kong"]
        self.assertEqual(k["capacity_budget_s"], 40.0)
        self.assertLessEqual(k["total"]["capacity_recovery_s"], 26)
        self.assertEqual(k["leaked_leases_peak_total"], 4)
        self.assertEqual(s["events"]["fault_applied_ms"], F)

    def test_capacity_back_too_late_fails(self):
        s = self.run_verify("kong-kill", self.ok_traffic(45000), base_events(self.EVENTS),
                            self.leaks(30000))
        self.assertFailsWith(s, "back after")
        self.assertFailsWith(s, "lease_ttl + 10")

    def test_capacity_never_back_fails(self):
        a = traffic([(-20000, 0, 2), (25000, 100000, 0.5)])
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000))
        self.assertFailsWith(s, "never got back")

    def test_lingering_leak_fails(self):
        s = self.run_verify("kong-kill", self.ok_traffic(), base_events(self.EVENTS),
                            self.leaks(60000))
        self.assertFailsWith(s, "leaked leases linger")

    def test_leak_held_by_backend_requests_is_not_a_leak(self):
        hits = [{"route": r["path"], "client": "c", "start_ms": F + 500 + 400 * i,
                 "end_ms": F + 500 + 400 * i + 399} for r in fb.ROUTES for i in range(150)]
        rows = self.leaks(60000)
        rows = [r.replace("\t2", "\t1") for r in rows]
        s = self.run_verify("kong-kill", self.ok_traffic(), base_events(self.EVENTS), rows,
                            hits=hits)
        self.assertFailsWith(s, "scenario invalid")  # nothing leaked
        self.assertFalse(any("linger" in f for f in s["failures"]))

    def test_no_leak_at_all_is_an_invalid_scenario(self):
        s = self.run_verify("kong-kill", self.ok_traffic(), base_events(self.EVENTS),
                            self.leaks(0))
        self.assertFailsWith(s, "scenario invalid")

    def test_missing_hits_file_fails(self):
        self.run_verify("kong-kill", self.ok_traffic(), base_events(self.EVENTS),
                        self.leaks(30000))
        os.remove(os.path.join(self.tmp, "backend-hits.ndjson"))
        s = verify.verify_run(self.tmp)
        self.assertFailsWith(s, "backend-hits.ndjson missing")

    @NEEDS_K8S
    def test_failed_hits_copy_fails_the_leak_check(self):
        self.run_verify("kong-kill", self.ok_traffic(), base_events(self.EVENTS),
                        self.leaks(30000))
        self.assertFalse(self.failed_copy())
        s = verify.verify_run(self.tmp)
        self.assertFailsWith(s, "leaked-lease check impossible")

    def test_missing_respawn_event_fails(self):
        s = self.run_verify("kong-kill", self.ok_traffic(), base_events(self.EVENTS[:1]),
                            self.leaks(30000))
        self.assertFailsWith(s, "missing event fault_removed")

    def counters(self, n):
        return [("http_req_failed", {"passes": n}),
                ("wr_mq_failover_transport_error_total", {"count": n}),
                ("wr_mq_failover_unexpected_status_total", {"count": n}),
                ("wr_mq_failover_incomplete_total", {"count": n}),
                ("wr_mq_failover_correctness_failure_total", {"count": 2 * n})]

    def with_reset(self, sent, recv):
        a = self.ok_traffic() + [A("rst", 1, "/rig/q1", F + sent, F + recv, 0,
                                   "transport_error")]
        flows = [fb.flow(x["flow_id"], x["path"],
                         "transport_error" if x["flow_id"] == "rst" else "admitted")
                 for x in a]
        return a, flows

    def test_reset_during_kill_is_excused(self):
        a, flows = self.with_reset(-50, 80)
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows,
                            summary=fb.k6_summary(len(a), len(flows), failed=self.counters(1)))
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["kong"]["excused_transport_errors"], 1)

    def with_retried_reset(self, second_status, second_cls):
        """A poll reset by the kill and re-sent once, framed as k6 emits it: the
        failed try is attempt 1 (status 0, transport_retried), the retry attempt 2."""
        a = self.ok_traffic() + [
            A("rt", 1, "/rig/q1", F - 50, F + 80, 0, "transport_retried"),
            A("rt", 2, "/rig/q1", F + 80, F + 600 if second_status else F + 300,
              second_status, second_cls)]
        outcome = "admitted" if second_status == 200 else "transport_error"
        flows = [fb.flow(x["flow_id"], x["path"], outcome if x["flow_id"] == "rt"
                         else "admitted") for x in a if x["attempt"] == 1]
        return a, flows

    def test_reset_then_200_is_explained(self):
        a, flows = self.with_retried_reset(200, "admitted")
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows,
                            summary=fb.k6_summary(len(a), len(flows),
                                                  failed=[("http_req_failed", {"passes": 1})]))
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["kong"]["excused_transport_errors"], 1)

    def test_reset_then_reset_is_explained(self):
        a, flows = self.with_retried_reset(0, "transport_error")
        failed = [("http_req_failed", {"passes": 2})] + self.counters(1)[1:]
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows, summary=fb.k6_summary(len(a), len(flows), failed=failed))
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["kong"]["excused_transport_errors"], 2)

    def test_retried_reset_does_not_hide_a_missing_failure(self):
        # k6 counted one http_req_failed for two status-0 frames: not explained
        a, flows = self.with_retried_reset(0, "transport_error")
        failed = [("http_req_failed", {"passes": 1})] + self.counters(1)[1:]
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows, summary=fb.k6_summary(len(a), len(flows), failed=failed))
        self.assertFailsWith(s, "http_req_failed count<1")

    def fresh_poll_reset(self, sent_rel):
        """A poll sent at F + sent_rel that times out, is re-sent once and admitted."""
        a = self.ok_traffic() + [
            A("fp", 1, "/rig/q1", F - 4000, F - 3990, 429, "queued"),
            A("fp", 2, "/rig/q1", F + sent_rel, F + sent_rel + 15000, 0, "transport_retried"),
            A("fp", 3, "/rig/q1", F + sent_rel + 15000, F + sent_rel + 15400, 200, "admitted")]
        flows = [fb.flow(x["flow_id"], x["path"]) for x in a if x["attempt"] == 1]
        return self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                               flows=flows,
                               summary=fb.k6_summary(len(a), len(flows),
                                                     failed=[("http_req_failed", {"passes": 1})]))

    def test_retried_poll_sent_after_the_respawn_is_not_excused(self):
        # The respawn was observed at F + 900. A poll sent after that started on a
        # new worker: it was not in flight across the fault, so its timeout is a
        # real failure even inside the 1 s margin of the excusal window.
        s = self.fresh_poll_reset(1500)
        self.assertEqual(s["kong"]["excused_transport_errors"], 0)
        self.assertFailsWith(s, "hard failures")
        self.assertFailsWith(s, "k6 thresholds failed")
        # sent before the respawn was observed: still excused
        s = self.fresh_poll_reset(850)
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["kong"]["excused_transport_errors"], 1)

    def with_claim_503(self, killed):
        """A flow whose attempt 1 was reset by the kill, then a 503 on attempt 2; and a
        plain 503 on a different flow. killed=False drops the backend hit."""
        a, flows = self.with_reset(-50, 80)
        a.append(safe503("rst", 2, "/rig/q1", F + 500, F + 550))
        a.append(safe503("plain", 1, "/rig/q2", F + 520, F + 570))
        flows.append(fb.flow("plain", "/rig/q2"))
        hits = [{"route": "/rig/q1", "client": "rst", "start_ms": F - 30,
                 "end_ms": F + (50 if killed else -20)}]
        return a, flows, hits

    def test_retry_503_of_a_killed_poll_is_info(self):
        # the poll admitted then killed mid-proxy is re-sent once by k6 and the
        # retry gets claim_pending: frames exactly as the k6 script emits them
        a = self.ok_traffic() + [
            A("kp", 1, "/rig/q1", F - 4000, F - 3990, 429, "queued"),
            A("kp", 2, "/rig/q1", F - 50, F + 5, 0, "transport_retried"),
            safe503("kp", 3, "/rig/q1", F + 5, F + 40),
            safe503("kp", 4, "/rig/q1", F + 2040, F + 2080)]
        flows = [fb.flow(x["flow_id"], x["path"]) for x in a if x["attempt"] == 1]
        hits = [{"route": "/rig/q1", "client": "kp", "start_ms": F - 30, "end_ms": F + 370}]
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows, hits=hits,
                            summary=fb.k6_summary(len(a), len(flows),
                                                  failed=[("http_req_failed", {"passes": 1})]))
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        g = s["groups"]["affected"]
        self.assertEqual(g["killed_claim_503"], 2)
        # both carry the outage reason today: shown apart so a reader can see it
        self.assertEqual(g["killed_claim_503_inexact_reason"], 2)
        self.assertEqual(g["safe_503_in_fault_window"], 0)

    def test_redis_kill_has_no_killed_claim_503(self):
        # Redis `kill` kills no Kong worker: its 503s are never killed-claim 503s
        a, flows, hits = self.with_claim_503(True)
        ev = [e for e in fb.default_events()]
        s = self.run_verify("kill", a, ev, flows=flows, hits=hits,
                            params={"DURATION_S": 120})
        self.assertEqual(s["groups"]["affected"]["killed_claim_503"], 0)

    def test_killed_claim_503_is_info_other_503_still_counted(self):
        a, flows, hits = self.with_claim_503(True)
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows, hits=hits,
                            summary=fb.k6_summary(len(a), len(flows), failed=self.counters(1)))
        g = s["groups"]["affected"]
        self.assertEqual(g["killed_claim_503"], 1)
        self.assertEqual(g["safe_503_in_fault_window"], 1)       # only the plain flow's
        self.assertEqual(g["safe_503"], 2)                       # still counted overall

    def test_claim_503_without_backend_evidence_is_counted(self):
        a, flows, hits = self.with_claim_503(False)
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows, hits=hits,
                            summary=fb.k6_summary(len(a), len(flows), failed=self.counters(1)))
        g = s["groups"]["affected"]
        self.assertEqual(g["killed_claim_503"], 0)
        self.assertEqual(g["safe_503_in_fault_window"], 2)

    def test_reset_far_from_the_kill_still_fails(self):
        a, flows = self.with_reset(40000, 40100)
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows,
                            summary=fb.k6_summary(len(a), len(flows), failed=self.counters(1)))
        self.assertFailsWith(s, "hard failures")
        self.assertFailsWith(s, "k6 thresholds failed")

    def test_excused_reset_does_not_hide_extra_threshold_failures(self):
        a, flows = self.with_reset(-50, 80)
        failed = self.counters(2)   # k6 counted more than the frames explain
        s = self.run_verify("kong-kill", a, base_events(self.EVENTS), self.leaks(30000),
                            flows=flows,
                            summary=fb.k6_summary(len(a), len(flows), failed=failed))
        self.assertFailsWith(s, "k6 thresholds failed")

    def test_other_scenarios_do_not_excuse_resets(self):
        a, flows = self.with_reset(-50, 80)
        ev = [e for e in fb.default_events()]
        s = self.run_verify("pause", a, ev, flows=flows,
                            params={"DURATION_S": 120})
        self.assertFailsWith(s, "hard failures")


class WorkerStall(KongRunCase):
    EVENTS = [
        {"event": "fault_applied", "ts_ms": F + 250, "command_started_ms": F,
         "stalled_pid": 11, "state_seen": "T", "stopped_confirmed": True},
        {"event": "fault_removed", "ts_ms": F + 20100, "command_started_ms": F + 20000},
        {"event": "worker_recovered", "ts_ms": F + 20500, "recovered": True,
         "stalled_pid": 11, "state": "S", "cpu_ticks_delta": 3, "seconds_to_progress": 0.4},
    ]

    def run_stall(self, attempts, events=None, **kw):
        return self.run_verify("worker-stall", attempts,
                               base_events(events or self.EVENTS), **kw)

    def healthy(self):
        return traffic([(-20000, 0, 4), (0, 20000, 3.5), (20000, 40000, 4)])

    def held_leases(self, n):
        return ["%d\t%d\t%d" % (F + t, i, n) for t in range(-10000, 500, 500) for i in (0, 1)]

    def test_pass(self):
        s = self.run_stall(self.healthy())
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        k = s["kong"]
        self.assertEqual(k["safe_503_in_stall"], 0)
        # LIMIT 2, 300 ms: 6.67/s of free slots per route; offered 4/s, of which
        # 3/4 reaches a live worker (KONG_WORKERS 4, reuseport) is the cap
        self.assertEqual(k["stall_admitted_floor_per_s"], 4.8)
        self.assertTrue(k["worker_recovered"])

    def pinned(self, n):
        """n polls per route admitted on the stopped worker just before the stop,
        framed as k6 emits them: the try times out with no answer (status 0,
        transport_retried), the retry lands on another worker. Returns
        (attempts, hits, summary failed counters)."""
        a, hits = [], []
        for r in fb.ROUTES:
            for i in range(n):
                f = "pin%d-%d" % (r["index"], i)
                a += [A(f, 1, r["path"], F - 5000, F - 4990, 429, "queued"),
                      A(f, 2, r["path"], F - 200, F + 14800, 0, "transport_retried"),
                      A(f, 3, r["path"], F + 14800, F + 14850, 429, "queued")]
                hits.append({"route": r["path"], "client": f, "start_ms": F - 150,
                             "end_ms": F + 150})
        return a, hits, [("http_req_failed", {"passes": n * len(fb.ROUTES)})]

    def run_pinned(self, traffic_rows, n, **kw):
        a, hits, failed = self.pinned(n)
        a = traffic_rows + a
        flows = [fb.flow(x["flow_id"], x["path"]) for x in a if x["attempt"] == 1]
        return self.run_stall(a, flows=flows, hits=hits,
                              summary=fb.k6_summary(len(a), len(flows), failed=failed), **kw)

    def test_floor_drops_with_leases_pinned_at_the_stop(self):
        # offered 8/s per route, 6/s reaches a live worker. One of 2 slots pinned
        # on both routes: 1/0.3 = 3.33/s each, floor 0.8 * 6.67 = 5.33; unpinned
        # the slots cap it at 6.67/s each, floor 10.67.
        a = traffic([(-20000, 0, 8), (0, 20000, 3.2), (20000, 40000, 8)])
        s = self.run_pinned(a, 1)
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["kong"]["stall_admitted_floor_per_s"], 5.333)
        self.assertEqual(s["kong"]["stall_floor_routes"]["/rig/q1"]["pinned_at_stop"], 1)
        # the same traffic fails when nothing is pinned (floor 6.4)
        s = self.run_stall(a)
        self.assertFailsWith(s, "admitted/s during the stall")

    def test_floor_waits_for_the_plugin_head_grace(self):
        # Polls hung on the stopped worker sit in the claim window until the
        # plugin's head_grace (10 s with plugin defaults) lets followers skip
        # them, so the floor is judged from stop + head_grace.
        a = traffic([(-20000, 0, 4), (10000, 20000, 4), (20000, 40000, 4)])
        a += traffic([(0, 10000, 2)], status=429, cls="queued", prefix="q")
        s = self.run_stall(a)
        self.assertFalse(any("admitted/s during the stall" in f for f in s["failures"]),
                         s["failures"])
        # head_grace 10 s + one 3 s poll with plugin defaults
        self.assertEqual(s["kong"]["stall_floor_from_s"], 13.0)

    def test_floor_still_fails_when_admissions_stop_after_the_grace(self):
        a = traffic([(-20000, 0, 4), (0, 10000, 4), (20000, 40000, 4)])
        a += traffic([(10000, 20000, 2)], status=429, cls="queued", prefix="q")
        s = self.run_stall(a)
        self.assertFailsWith(s, "admitted/s during the stall")

    def test_stall_shorter_than_the_skip_delay_fails(self):
        # retry_after 10, adaptive off: grace 30 s + one 10 s poll > the 20 s
        # stall, so the floor cannot be judged: that is a failure, not a pass.
        a = traffic([(-20000, 0, 4), (20000, 40000, 4)])
        a += traffic([(0, 20000, 2)], status=429, cls="queued", prefix="q")
        s = self.run_stall(a, params={"PLUGIN_CONFIG_OVERRIDES":
                                      '{"retry_after": 10, "enable_adaptive_retry_after": false}'})
        self.assertFailsWith(s, "HOLD_S")

    def test_one_frozen_route_fails_even_if_the_sum_passes(self):
        q1, q2 = fb.ROUTES[0]["path"], fb.ROUTES[1]["path"]
        a = traffic([(-20000, 0, 4), (20000, 40000, 4)])
        a += [x for x in traffic([(0, 20000, 10)], prefix="hot") if x["path"] == q1]
        a += [x for x in traffic([(0, 20000, 2)], status=429, cls="queued", prefix="q")
              if x["path"] == q2]
        s = self.run_stall(a)
        self.assertFailsWith(s, q2)

    def test_floor_is_zero_when_all_slots_are_pinned(self):
        a = traffic([(-20000, 0, 4), (20000, 40000, 4)])
        a += traffic([(0, 20000, 2)], status=429, cls="queued", prefix="q")
        s = self.run_pinned(a, fb.LIMIT)
        self.assertEqual(s["kong"]["stall_admitted_floor_per_s"], 0.0)
        self.assertFalse(any("admitted/s during the stall" in f for f in s["failures"]))

    def test_leases_of_healthy_workers_do_not_lower_the_floor(self):
        # The sampler shows every slot live at the stop, but nothing is pinned on
        # the stopped worker: those leases churn on the healthy workers. Zero
        # admissions during the stall with free slots must fail.
        a = traffic([(-20000, 0, 4), (20000, 40000, 4)])
        a += traffic([(0, 20000, 2)], status=429, cls="queued", prefix="q")
        s = self.run_stall(a, lease_rows=self.held_leases(fb.LIMIT))
        self.assertEqual(s["kong"]["stall_floor_routes"]["/rig/q1"]["leases_at_stop"],
                         fb.LIMIT)
        self.assertEqual(s["kong"]["stall_floor_routes"]["/rig/q1"]["pinned_at_stop"], 0)
        self.assertEqual(s["kong"]["stall_admitted_floor_per_s"], 4.8)
        self.assertFailsWith(s, "admitted/s during the stall")

    def test_answered_or_late_requests_are_not_pinned(self):
        a, hits, _ = self.pinned(1)
        # answered during the stall (a healthy worker had it): not pinned
        a[1] = A("pin1-0", 2, "/rig/q1", F - 200, F + 400, 200, "admitted")
        # sent after the stop: the stopped worker never took it
        a[4] = A("pin2-0", 2, "/rig/q2", F + 100, F + 15100, 0, "transport_retried")
        self.assertEqual(self.pins(a, hits), {})
        a, hits, _ = self.pinned(1)
        # a pinned lease is reported with its expiry: hit start + lease_ttl
        self.assertEqual(self.pins(a, hits),
                         {"/rig/q1": [F - 150 + 30000], "/rig/q2": [F - 150 + 30000]})
        # a hit that started well after the stop is not this worker's admission
        for h in hits:
            h["start_ms"], h["end_ms"] = F + 2000, F + 2300
        self.assertEqual(self.pins(a, hits), {})

    def test_hit_completed_before_the_stop_is_not_pinned(self):
        # The backend answered well before the SIGSTOP, so whichever worker had the
        # request relayed it and released the lease: a later client timeout on that
        # flow says nothing about a slot stuck on the stopped worker.
        a, hits, _ = self.pinned(1)
        for h in hits:
            h["start_ms"], h["end_ms"] = F - 190, F - kv.LEAK_GRACE_MS - 1
        self.assertEqual(self.pins(a, hits), {})
        for h in hits:
            h["end_ms"] = F - kv.LEAK_GRACE_MS      # in flight at the stop (grace)
        self.assertEqual(sorted(self.pins(a, hits)), ["/rig/q1", "/rig/q2"])

    def test_pinned_lease_that_expires_in_the_stall_frees_its_slot(self):
        # lease_ttl 10 s < HOLD_S 20 s: every slot is pinned at the stop, but the
        # leases expire about half way. Zero admissions for the whole stall must
        # fail: the slots were free for the second half.
        a = traffic([(-20000, 0, 4), (20000, 40000, 4)])
        a += traffic([(0, 20000, 2)], status=429, cls="queued", prefix="q")
        s = self.run_pinned(a, fb.LIMIT,
                            params={"PLUGIN_CONFIG_OVERRIDES": '{"lease_ttl": 10}'})
        row = s["kong"]["stall_floor_routes"]["/rig/q1"]
        self.assertEqual(row["pinned_at_stop"], fb.LIMIT)
        self.assertEqual(row["pinned_expired_in_stall"], fb.LIMIT)
        # free from F - 150 + 10 s; the floor window starts at F + 10 s (head_grace),
        # so every slot is free for the whole window: the offered rate
        # (62 flows in the 15 s before the stop, 3/4 of them reach a live worker)
        self.assertEqual(row["expected_per_s"], round(62 / 15 * 0.75, 3))
        self.assertGreater(s["kong"]["stall_admitted_floor_per_s"], 3)
        self.assertFailsWith(s, "admitted/s during the stall")

    def pins(self, a, hits, ttl_ms=30000):
        return kv.pinned_at_stop(a, hits, F, F + kv.STALL_SETTLE_MS, F + 20000, ttl_ms)

    def test_missing_hits_file_fails(self):
        self.run_stall(self.healthy())
        os.remove(os.path.join(self.tmp, "backend-hits.ndjson"))
        s = verify.verify_run(self.tmp)
        self.assertFailsWith(s, "backend-hits.ndjson missing")

    @NEEDS_K8S
    def test_failed_hits_copy_fails_the_floor_check(self):
        # the collector's kubectl copy failed: no hits, so the floor is not judged
        # against "nothing pinned" but fails with the reason
        self.run_stall(self.healthy())
        os.remove(os.path.join(self.tmp, "backend-hits.ndjson"))
        self.assertFalse(self.failed_copy())
        s = verify.verify_run(self.tmp)
        self.assertFailsWith(s, "pinned leases unknown, backend-hits.ndjson missing or its "
                                "copy failed")
        self.assertIsNone(s["kong"]["stall_admitted_floor_per_s"])
        self.assertFalse(any("admitted/s during the stall" in f for f in s["failures"]))

    def test_empty_hits_file_is_treated_as_missing(self):
        # an empty file next to admissions in the frames is a copy that failed
        # (older collector: file created, kubectl exec failed)
        a = traffic([(-20000, 0, 4), (0, 20000, 2.7), (20000, 40000, 4)])
        s = self.run_stall(a, hits=[])
        self.assertFailsWith(s, "backend-hits.ndjson is empty")
        self.assertIsNone(s["kong"]["stall_admitted_floor_per_s"])
        self.assertFalse(any("admitted/s during the stall" in f for f in s["failures"]))

    def test_503_burst_fails(self):
        a = traffic([(-20000, 0, 4), (20000, 40000, 4)])
        a += traffic([(0, 20000, 2)], status=503, cls="safe_503", prefix="b")
        s = self.run_stall(a)
        self.assertFailsWith(s, "safe 503")
        self.assertFailsWith(s, "refused while one worker was stopped")

    def test_small_503_share_inside_budget_passes(self):
        a = self.healthy()
        a.append(A("b1", 1, "/rig/q1", F + 5000, F + 5100, 503, "safe_503"))
        s = self.run_stall(a)
        self.assertEqual(s["verdict"], "PASS", s["failures"])

    def test_admission_collapse_fails(self):
        a = traffic([(-20000, 0, 4), (0, 20000, 1), (20000, 40000, 4)])
        s = self.run_stall(a)
        self.assertFailsWith(s, "admitted/s during the stall")

    def test_worker_not_recovered_fails(self):
        ev = self.EVENTS[:2] + [{"event": "worker_recovered", "ts_ms": F + 50000,
                                 "recovered": False, "reason": "worker 11 is gone"}]
        s = self.run_stall(self.healthy(), ev)
        self.assertFailsWith(s, "did not run again after SIGCONT (worker 11 is gone)")

    def test_missing_recovered_event_fails(self):
        s = self.run_stall(self.healthy(), self.EVENTS[:2])
        self.assertFailsWith(s, "missing event worker_recovered")

    def test_sigstop_not_confirmed_fails(self):
        ev = [dict(self.EVENTS[0], stopped_confirmed=False, state_seen="S")] + self.EVENTS[1:]
        s = self.run_stall(self.healthy(), ev)
        self.assertFailsWith(s, "SIGSTOP not confirmed")

    def test_slow_capacity_after_cont_fails(self):
        a = traffic([(-20000, 0, 4), (0, 20000, 3), (20000, 40000, 2)])
        s = self.run_stall(a)
        self.assertFailsWith(s, "after SIGCONT")

    def test_stall_has_no_killed_claim_503(self):
        # SIGSTOP kills nothing: a 503 after a timed-out poll is a fault-window 503
        a = self.healthy() + [
            A("kp", 1, "/rig/q1", F - 50, F + 14950, 0, "transport_retried"),
            safe503("kp", 2, "/rig/q1", F + 14950, F + 14990)]
        flows = [fb.flow(x["flow_id"], x["path"]) for x in a if x["attempt"] == 1]
        hits = [{"route": "/rig/q1", "client": "kp", "start_ms": F - 30, "end_ms": F + 270}]
        s = self.run_stall(a, flows=flows, hits=hits,
                           summary=fb.k6_summary(len(a), len(flows),
                                                 failed=[("http_req_failed", {"passes": 1})]))
        g = s["groups"]["affected"]
        self.assertEqual(g["killed_claim_503"], 0)
        self.assertEqual(g["safe_503_in_fault_window"], 1)

    def test_timeouts_of_pinned_requests_are_excused(self):
        a = self.healthy() + [A("to", 1, "/rig/q1", F - 1000, F + 14000, 0, "transport_error")]
        flows = [fb.flow(x["flow_id"], x["path"],
                         "transport_error" if x["flow_id"] == "to" else "admitted")
                 for x in a]
        failed = [("http_req_failed", {"passes": 1}),
                  ("wr_mq_failover_transport_error_total", {"count": 1}),
                  ("wr_mq_failover_unexpected_status_total", {"count": 1}),
                  ("wr_mq_failover_incomplete_total", {"count": 1}),
                  ("wr_mq_failover_correctness_failure_total", {"count": 2})]
        s = self.run_stall(a, flows=flows,
                           summary=fb.k6_summary(len(a), len(flows), failed=failed))
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["kong"]["excused_transport_errors"], 1)


@NEEDS_K8S
class Config(unittest.TestCase):
    def test_scenarios_known_to_rigconf(self):
        for sc in ("kong-kill", "worker-stall"):
            self.assertIn(sc, rigconf.SCENARIOS)
            self.assertIn(sc, k8sconf.SCENARIOS)

    def load(self, **env):
        return k8sconf.load_params({k: str(v) for k, v in env.items()}, repo_root="/repo")[0]

    def test_scenario_defaults_apply_only_when_unset(self):
        p = self.load(SCENARIO="kong-kill")
        self.assertEqual((p["BACKEND_LATENCY_MS"], p["DURATION_S"]), (400, 120))
        p = self.load(SCENARIO="kong-kill", BACKEND_LATENCY_MS=250, DURATION_S=150)
        self.assertEqual((p["BACKEND_LATENCY_MS"], p["DURATION_S"]), (250, 150))
        p = self.load(SCENARIO="worker-stall")
        self.assertEqual((p["HOLD_S"], p["DURATION_S"]), (20, 90))
        p = self.load(SCENARIO="pause")
        self.assertEqual((p["BACKEND_LATENCY_MS"], p["HOLD_S"]), (300, 35))

    def test_runs_too_short_to_judge_are_refused(self):
        with self.assertRaises(SystemExit):
            self.load(SCENARIO="kong-kill", DURATION_S=60)
        with self.assertRaises(SystemExit):
            self.load(SCENARIO="worker-stall", HOLD_S=60)
        with self.assertRaises(SystemExit):
            self.load(SCENARIO="worker-stall", KONG_WORKERS=1)

    def test_lease_ttl_override_lengthens_the_kill_run(self):
        with self.assertRaises(SystemExit):
            self.load(SCENARIO="kong-kill", PLUGIN_CONFIG_OVERRIDES='{"lease_ttl": 90}')
        p = self.load(SCENARIO="kong-kill", DURATION_S=200,
                      PLUGIN_CONFIG_OVERRIDES='{"lease_ttl": 90}')
        self.assertEqual(p["DURATION_S"], 200)

    def test_run_id_makes_valid_object_names(self):
        for sc in ("kong-kill", "worker-stall"):
            run_id = "%s%s-%s-ab12" % ("20261210", "t101500", sc)
            self.assertTrue(k8sconf.project_name(run_id).startswith("wrk-"))

    def test_stall_floor_no_leases_held(self):
        # limit 3, 300 ms: 10/s of slots per route; the offered 4/s is the cap
        floor, per = kv.stall_floor_per_s({"/a": 4.0, "/b": 4.0}, {"/a": [], "/b": []}, 3, 300,
                                          500, 20000)
        self.assertEqual(per, {"/a": 4.0, "/b": 4.0})
        self.assertEqual(floor, 6.4)

    def test_stall_floor_with_held_leases(self):
        # /a holds 2 of 3 slots: 1 / 0.3 s = 3.33/s; /b holds all 3: nothing free
        # (leases that outlive the stall window)
        floor, per = kv.stall_floor_per_s({"/a": 4.0, "/b": 4.0, "/c": 1.0},
                                          {"/a": [30000] * 2, "/b": [30000] * 3, "/c": None},
                                          3, 300, 500, 20000)
        self.assertEqual(per, {"/a": 3.333, "/b": 0.0, "/c": 1.0})
        self.assertEqual(floor, round(0.8 * 4.333, 3))

    def test_stall_floor_is_time_weighted_over_lease_expiry(self):
        # /a: 3 of 3 pinned; one lease expires at 5 s, the next at 10 s, the last
        # outlives the window [0, 20 s): 5 s at 0, 5 s at 3.33/s, 10 s at 4/s (offered)
        floor, per = kv.stall_floor_per_s({"/a": 4.0}, {"/a": [5000, 10000, 99000]},
                                          3, 300, 0, 20000)
        self.assertEqual(per, {"/a": round((5 * 1 / 0.3 + 10 * 4.0) / 20, 3)})
        # a lease that expired before the window started never counts
        floor, per = kv.stall_floor_per_s({"/a": 4.0}, {"/a": [400] * 3}, 3, 300, 500, 20000)
        self.assertEqual(per, {"/a": 4.0})

    def test_lease_at_stop_is_nearest_sample_before(self):
        s = [(100, 1), (200, 2), (300, 3)]
        self.assertEqual(kv.lease_at_stop(s, 250), 2)
        self.assertEqual(kv.lease_at_stop(s, 300), 3)
        self.assertEqual(kv.lease_at_stop(s, 50), 1)      # none before: nearest after
        self.assertIsNone(kv.lease_at_stop([], 50))


class OrphanedAdmissions(unittest.TestCase):
    LO, HI, TTL = 1000000, 1005000, 30000

    def hit(self, client, start, end=None, route="/rig/q1"):
        return {"route": route, "client": client, "start_ms": start,
                "end_ms": start + 400 if end is None else end, "active_at_start": 1}

    def run_orphans(self, hits, attempts=()):
        return kv.orphaned_admissions(hits, list(attempts), self.TTL, self.LO, self.HI)

    def test_excused_when_in_flight_over_the_fault_and_after_lease_expiry(self):
        h = [self.hit("f1", self.LO + 20), self.hit("f1", self.LO + 20 + 29000)]  # ttl - 1 s
        out = self.run_orphans(h, [A("f1", 1, "/rig/q1", self.LO + 10, self.LO + 300, 503, "safe_503")])
        self.assertEqual([(o["flow_id"], o["start_ms"]) for o in out], [("f1", self.LO + 29020)])

    def test_excused_when_first_hit_started_before_the_fault(self):
        h = [self.hit("f1", self.LO - 100, self.LO + 300), self.hit("f1", self.LO + 31000)]
        self.assertEqual(len(self.run_orphans(h)), 1)

    def test_2xx_before_the_second_hit_fails(self):
        h = [self.hit("f1", self.LO + 20), self.hit("f1", self.LO + 31000)]
        ok = A("f1", 2, "/rig/q1", self.LO + 500, self.LO + 900, 200, "admitted")
        self.assertEqual(self.run_orphans(h, [ok]), [])
        late_ok = A("f1", 3, "/rig/q1", self.LO + 40000, self.LO + 40100, 200, "admitted")
        self.assertEqual(len(self.run_orphans(h, [late_ok])), 1)   # 200 after hit #2 is fine

    def test_too_early_fails(self):
        h = [self.hit("f1", self.LO + 20), self.hit("f1", self.LO + 20 + 28999)]
        self.assertEqual(self.run_orphans(h), [])

    def test_outside_the_fault_window_fails(self):
        before = [self.hit("f1", self.LO - 5000, self.LO - 4600), self.hit("f1", self.LO + 31000)]
        after = [self.hit("f2", self.HI + 1, self.HI + 400), self.hit("f2", self.HI + 40000)]
        self.assertEqual(self.run_orphans(before + after), [])

    def test_no_hits_file_and_single_hits(self):
        self.assertEqual(self.run_orphans(None), [])
        self.assertEqual(self.run_orphans([self.hit("f1", self.LO)]), [])

    def test_verify_subtracts_orphans_and_keeps_other_duplicates(self):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0, "final": True,
                 "routes": {"/rig/q1": {"max_active": 1, "duplicate_hits": 2,
                                        "duplicate_examples": ["g1", "g9"]},
                            "/rig/q2": {"max_active": 1, "duplicate_hits": 0}}}
        fb.write_run(tmp, stats=stats)
        h = [self.hit("g1", F + 20), self.hit("g1", F + 31000),
             self.hit("g9", F + 20), self.hit("g9", F + 100)]          # g9: too early
        with open(os.path.join(tmp, "backend-hits.ndjson"), "w") as fh:
            fh.write("".join(json.dumps(x) + "\n" for x in h))
        s = verify.verify_run(tmp)
        self.assertEqual(s["orphaned_admissions"]["count"], 1)
        row = s["routes"][0]
        self.assertEqual((row["orphaned_admissions"], row["duplicate_hits"],
                          row["duplicate_examples"]), (1, 1, ["g9"]))
        self.assertTrue(any("duplicate upstream hits on /rig/q1: 1" in f for f in s["failures"]))


if __name__ == "__main__":
    unittest.main()
