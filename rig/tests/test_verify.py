import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "lib"))
sys.path.insert(0, HERE)

import fixture_builder as fb  # noqa: E402
import verify  # noqa: E402

F = fb.FAULT
A = fb.attempt


class VerifyCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wr-rig-test-")

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def run_verify(self, budget=None, **kw):
        fb.write_run(self.tmp, **kw)
        return verify.verify_run(self.tmp, budget_s=budget)

    def assertFailsWith(self, summary, needle):
        self.assertEqual(summary["verdict"], "FAIL")
        self.assertTrue(any(needle in f for f in summary["failures"]),
                        "%r not in %r" % (needle, summary["failures"]))

    def events_without(self, *names):
        return [e for e in fb.default_events() if e["event"] not in names]


class PassingRun(VerifyCase):
    def test_pass_and_metrics(self):
        s = self.run_verify()
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        ev = s["events"]
        self.assertEqual(ev["promotion_s"], 5.6)
        self.assertEqual(ev["promotion_uncertainty_s"], 0.3)
        self.assertEqual(ev["fault_apply_duration_s"], 0.05)
        self.assertEqual(ev["affected_routes"], [1])
        self.assertEqual(s["clock"]["drift_ms"], 10.0)
        aff, una = s["groups"]["affected"], s["groups"]["unaffected"]
        self.assertEqual(aff["safe_503"], 7)
        self.assertEqual(aff["safe_503_in_fault_window"], 7)
        self.assertEqual(aff["last_safe_503_s"], 7.0)
        self.assertEqual(aff["first_success_after_last_safe_503_s"], 7.9)
        self.assertEqual(aff["first_success_after_fault_s"], 7.9)
        self.assertEqual(aff["recovery_after_promotion_s"], 2.6)  # vs earliest promotion
        self.assertEqual(aff["worst_route"], 1)
        self.assertEqual(aff["max_latency_ms"], 500)
        self.assertEqual(una["safe_503"], 0)
        self.assertEqual(una["first_success_after_fault_s"], 3.3)
        self.assertEqual(una["recovery_after_promotion_s"], 0)
        self.assertEqual(s["routes"][0]["lease_max"], 2)
        self.assertEqual(s["routes"][0]["lease_samples_na"], 1)
        self.assertEqual(s["routes"][0]["lease_max_gap_ms"], 900)
        self.assertEqual(s["routes"][0]["requests_before_fault"], 4)
        self.assertEqual(s["routes"][0]["requests_after_recovery"], 1)
        # 1 admission between load start (F-5 s) and the fault -> 0.2/s
        self.assertEqual(aff["admitted_per_s_before_fault"], 0.2)
        self.assertIsNotNone(aff["admitted_per_s_after_recovery"])
        self.assertTrue(os.path.exists(os.path.join(self.tmp, "summary.json")))

    def test_none_scenario_needs_no_fault_events(self):
        events = self.events_without("fault_applied", "replica_promoted",
                                     "fault_removed", "topology_healthy")
        attempts = [a for a in fb.healthy_attempts() if a["classification"] != "safe_503"]
        s = self.run_verify(events=events, attempts=attempts, scenario="none")
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertIsNone(s["groups"]["affected"]["recovery_after_promotion_s"])

    def test_safe_503_is_not_a_hard_failure(self):
        self.assertEqual(self.run_verify()["groups"]["affected"]["hard_failures"], 0)

    def test_first_success_after_fault_differs_from_after_last_503(self):
        # A success between two 503 bursts: the real first success is early,
        # stable recovery is only after the last 503.
        a = fb.healthy_attempts() + [
            A("f7", 1, "/rig/q1", F + 1000, F + 1200, 200, "admitted")]
        s = self.run_verify(attempts=a)
        g = s["groups"]["affected"]
        self.assertEqual(g["first_success_after_fault_s"], 1.2)
        self.assertEqual(g["first_success_after_last_safe_503_s"], 7.9)

    def test_lost_queue_entry_is_reported_not_gated(self):
        a = fb.healthy_attempts() + [
            A("f8", 1, "/rig/q2", F + 2000, F + 2010, 410, "token_expired")]
        flows = [fb.flow(f, p) for f, p in sorted({(x["flow_id"], x["path"])
                                                   for x in fb.healthy_attempts()})]
        flows.append(fb.flow("f8", "/rig/q2", outcome="token_expired"))
        summary = fb.k6_summary(len(a), len(flows), failed=[
            ("wr_mq_failover_token_rejected_total", {"count": 1}),
            ("http_req_failed", {"passes": 1, "rate": 0.01})])
        s = self.run_verify(attempts=a, flows=flows, summary=summary)
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["groups"]["unaffected"]["lost_queue_entries"], 1)
        self.assertEqual(s["groups"]["unaffected"]["contract_violations"], 0)


class LoadValidity(VerifyCase):
    def test_too_few_requests_before_fault(self):
        s = self.run_verify(params={"MIN_REQUESTS_PER_ROUTE": 2})
        self.assertFailsWith(s, "load: /rig/q2 had 1 requests before the fault (< 2)")

    def test_too_few_requests_after_recovery(self):
        a = [x for x in fb.healthy_attempts() if x["flow_id"] != "f6"]
        self.assertFailsWith(self.run_verify(attempts=a),
                             "load: /rig/q2 had 0 requests after recovery")

    def test_dropped_iterations_over_tolerance(self):
        a = fb.healthy_attempts()
        n_flows = len({x["flow_id"] for x in a})
        summary = fb.k6_summary(len(a), n_flows, dropped=1,
                                failed=[("dropped_iterations", {"count": 1})])
        # 1 of 60 scheduled = 1.67 % > 0.5 %
        self.assertFailsWith(self.run_verify(summary=summary), "k6 dropped 1 of 60")

    def test_dropped_threshold_alone_is_tolerated(self):
        a = fb.healthy_attempts()
        n_flows = len({x["flow_id"] for x in a})
        summary = fb.k6_summary(len(a), n_flows, dropped=1,
                                failed=[("dropped_iterations", {"count": 1})])
        s = self.run_verify(summary=summary, params={"DROPPED_TOLERANCE_PCT": 5})
        self.assertEqual(s["verdict"], "PASS", s["failures"])

    def test_other_failed_threshold(self):
        a = fb.healthy_attempts()
        n_flows = len({x["flow_id"] for x in a})
        summary = fb.k6_summary(len(a), n_flows, failed=[
            ("wr_mq_failover_flow_deadline_total", {"count": 1})])
        self.assertFailsWith(self.run_verify(summary=summary),
                             "k6 thresholds failed: wr_mq_failover_flow_deadline_total")

    def test_lost_entry_threshold_beyond_lost_count(self):
        a = fb.healthy_attempts()
        n_flows = len({x["flow_id"] for x in a})
        summary = fb.k6_summary(len(a), n_flows, failed=[
            ("wr_mq_failover_token_rejected_total", {"count": 1})])
        self.assertFailsWith(self.run_verify(summary=summary),
                             "wr_mq_failover_token_rejected_total")

    def test_missing_k6_summary(self):
        self.assertFailsWith(self.run_verify(summary=False), "k6 end-of-test summary missing")

    def test_unknown_response_class_is_gated(self):
        a = fb.healthy_attempts() + [
            A("f9", 1, "/rig/q2", F + 100, F + 110, 404, "unexpected_status")]
        self.assertFailsWith(self.run_verify(attempts=a), "1 contract violations in unaffected")

    def test_token_expired_before_fault_is_a_violation(self):
        a = fb.healthy_attempts() + [
            A("f9", 1, "/rig/q2", F - 1000, F - 990, 410, "token_expired")]
        self.assertFailsWith(self.run_verify(attempts=a), "contract violations in unaffected")

    def test_failed_flow_outcome(self):
        a = fb.healthy_attempts()
        flows = [fb.flow(f, p) for f, p in sorted({(x["flow_id"], x["path"]) for x in a})]
        flows[0]["outcome"] = "queue_invariant_failure"
        self.assertFailsWith(self.run_verify(attempts=a, flows=flows),
                             "ended ['queue_invariant_failure']")


class FrameIntegrity(VerifyCase):
    def test_lost_attempt_frame_fails_reconciliation(self):
        # Line 1 is the first attempt frame; k6 still counts it.
        a = fb.healthy_attempts()
        n_flows = len({x["flow_id"] for x in a})
        s = self.run_verify(drop_lines={1}, summary=fb.k6_summary(len(a), n_flows))
        self.assertFailsWith(s, "attempt frames but k6 counted %d requests" % len(a))

    def test_missing_terminal_frame(self):
        a = fb.healthy_attempts()
        flows = [fb.flow(f, p) for f, p in sorted({(x["flow_id"], x["path"]) for x in a})
                 if f != "f3"]
        self.assertFailsWith(self.run_verify(attempts=a, flows=flows),
                             "have no terminal frame")

    def test_corrupt_frame_is_fatal(self):
        fb.write_run(self.tmp)
        path = os.path.join(self.tmp, "k6.log")
        with open(path) as fh:
            lines = fh.readlines()
        lines.insert(1, 'msg="MQ_FRAME_V1 A 1/2 10 %s abc"\n' % ("0" * 64))
        with open(path, "w") as fh:
            fh.writelines(lines)
        self.assertFailsWith(verify.verify_run(self.tmp), "frames: 1 parse errors")


class Recovery(VerifyCase):
    def test_recovery_over_budget(self):
        s = self.run_verify(budget=2.0)
        self.assertFailsWith(s, "affected recovery_after_promotion_s 2.600 (route 1) > budget 2.0")

    def test_budget_zero_disables_recovery_gate(self):
        # Recovery 26 s fails the default budget of 10 s ...
        a = fb.healthy_attempts() + [
            A("f7", i + 1, "/rig/q2", F + t, F + t + 10, 503, "safe_503")
            for i, t in enumerate(range(6000, 30000, 1000))] + [
            A("f7", 99, "/rig/q2", F + 31000, F + 31300, 200, "admitted")]
        self.assertFailsWith(self.run_verify(attempts=a), "budget 10.0")
        # ... and passes only because budget 0 switches the gate off.
        self.assertEqual(self.run_verify(attempts=a, budget=0)["verdict"], "PASS")

    def test_unaffected_routes_stuck_after_promotion(self):
        a = fb.healthy_attempts() + [
            A("f7", i + 1, "/rig/q2", F + t, F + t + 10, 503, "safe_503")
            for i, t in enumerate(range(6000, 30000, 1000))] + [
            A("f7", 99, "/rig/q2", F + 31000, F + 31300, 200, "admitted")]
        s = self.run_verify(attempts=a)
        self.assertEqual(s["groups"]["unaffected"]["recovery_after_promotion_s"], 26.0)
        self.assertFailsWith(s, "unaffected recovery_after_promotion_s 26.000 (route 2)")

    def test_sibling_success_does_not_mask_stuck_route(self):
        # Three routes in one group: q2 recovers, q3 ends with a 503 burst
        # followed by nothing; group-level "first success after last 503"
        # would be satisfied by q2.
        routes = fb.ROUTES + [{"index": 3, "path": "/rig/q3", "slot": 9100}]
        events = fb.default_events()
        events[2] = dict(events[2], unaffected_routes=[2, 3])
        a = fb.healthy_attempts() + [
            A("g1", 1, "/rig/q3", F - 3000, F - 2700, 200, "admitted"),
            A("g2", 1, "/rig/q3", F + 39000, F + 39010, 503, "safe_503"),
            A("g3", 1, "/rig/q3", F + 39500, F + 39510, 503, "safe_503")]
        old = fb.ROUTES
        fb.ROUTES = routes
        try:
            stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0,
                     "routes": {r["path"]: {"max_active": 1} for r in routes}}
            lease = ["%d\t%d\t0" % (F + i, k) for k in range(3) for i in (0, 1)]
            s = self.run_verify(attempts=a, events=events, stats=stats, lease_rows=lease)
        finally:
            fb.ROUTES = old
        self.assertFailsWith(s, "/rig/q3 never succeeded after its last safe 503")

    def test_response_received_after_fault_but_sent_before_does_not_count(self):
        # Route 1 never succeeds for a request SENT after the fault started;
        # an admission sent before the fault but received after it must not
        # prove recovery.
        a = [x for x in fb.healthy_attempts() if x["flow_id"] not in ("f3", "f5")]
        a += [A("f0", 1, "/rig/q1", F - 100, F + 200, 200, "admitted"),
              A("f3", 1, "/rig/q1", F + 500, F + 1000, 503, "safe_503"),
              A("f5", 1, "/rig/q1", F + 40000, F + 40100, 503, "safe_503")]
        s = self.run_verify(attempts=a)
        self.assertIsNone(s["groups"]["affected"]["first_success_after_fault_s"])
        self.assertFailsWith(s, "/rig/q1 never succeeded after its last safe 503")


class Events(VerifyCase):
    def test_missing_promotion_event(self):
        s = self.run_verify(events=self.events_without("replica_promoted"))
        self.assertFailsWith(s, "missing event replica_promoted")

    def test_promotion_only_after_restore_is_not_promotion_under_fault(self):
        events = self.events_without("replica_promoted") + [
            {"event": "replica_promoted_after_restore", "ts_ms": F + 35500}]
        s = self.run_verify(events=events)
        self.assertFailsWith(s, "promotion seen only after the fault was removed")
        self.assertEqual(s["events"]["promotion_after_restore_s"], 35.5)
        self.assertIsNone(s["events"]["promotion_s"])

    def test_missing_all_fault_events(self):
        s = self.run_verify(events=self.events_without(*verify.FAULT_EVENTS))
        for name in verify.FAULT_EVENTS:
            self.assertFailsWith(s, "missing event " + name)

    def test_fault_window_starts_at_command_start(self):
        # A 503 received between command start and command end is in the window.
        events = fb.default_events()
        events[3] = {"event": "fault_applied", "ts_ms": F + 3000, "command_started_ms": F}
        a = fb.healthy_attempts() + [
            A("f7", 1, "/rig/q2", F + 100, F + 200, 503, "safe_503"),
            A("f7", 2, "/rig/q2", F + 1100, F + 1200, 200, "admitted")]
        s = self.run_verify(attempts=a, events=events)
        self.assertEqual(s["groups"]["unaffected"]["safe_503_in_fault_window"], 1)
        self.assertEqual(s["events"]["fault_apply_duration_s"], 3.0)

    def test_injector_error_event(self):
        events = fb.default_events() + [{"event": "error", "ts_ms": 1, "detail": "boom"}]
        self.assertFailsWith(self.run_verify(events=events), "injector error: boom")

    def test_clock_drift(self):
        events = fb.default_events()
        events[-1] = dict(events[-1], offset_ms=900.0)
        self.assertFailsWith(self.run_verify(events=events), "clock drift 300.0 ms > 250 ms")

    def test_clock_after_missing(self):
        events = [e for e in fb.default_events() if e.get("phase") != "after"]
        self.assertFailsWith(self.run_verify(events=events), "clock offset not measured")


class Oracles(VerifyCase):
    def test_backend_over_limit(self):
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0,
                 "routes": {"/rig/q1": {"max_active": fb.LIMIT + 1, "duplicate_hits": 0},
                            "/rig/q2": {"max_active": 1, "duplicate_hits": 0}}}
        self.assertFailsWith(self.run_verify(stats=stats), "over-limit at backend on /rig/q1")

    def test_redis_lease_over_limit(self):
        rows = ["%d\t0\t1" % F, "%d\t0\t1" % (F + 1),
                "%d\t1\t%d" % (F, fb.LIMIT + 1), "%d\t1\t0" % (F + 1)]
        self.assertFailsWith(self.run_verify(lease_rows=rows), "over-limit in Redis on /rig/q2")

    def test_lease_oracle_without_coverage(self):
        rows = ["%d\t0\t1" % F, "%d\t0\t1" % (F + 1), "%d\t1\tNA" % F, "%d\t1\tNA" % (F + 1)]
        self.assertFailsWith(self.run_verify(lease_rows=rows),
                             "lease oracle: /rig/q2 has 0 valid samples (< 2)")

    def test_backend_restart(self):
        stats = {"started_at_unix_ms": 999, "pid": 8, "missing_client_id": 0,
                 "routes": {r["path"]: {"max_active": 1} for r in fb.ROUTES}}
        self.assertFailsWith(self.run_verify(stats=stats), "backend restarted")

    def test_missing_client_id(self):
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 3,
                 "routes": {r["path"]: {"max_active": 1} for r in fb.ROUTES}}
        self.assertFailsWith(self.run_verify(stats=stats), "3 upstream hits without X-Client-ID")

    def test_hard_5xx(self):
        a = fb.healthy_attempts() + [
            A("f9", 1, "/rig/q2", F + 100, F + 200, 502, "unexpected_status")]
        s = self.run_verify(attempts=a)
        self.assertFailsWith(s, "1 hard failures in unaffected routes")
        self.assertEqual(s["groups"]["unaffected"]["hard_failure_examples"][0]["status"], 502)

    def test_generic_503_is_hard(self):
        a = fb.healthy_attempts() + [
            A("f9", 1, "/rig/q1", F + 100, F + 200, 503, "invalid_503")]
        self.assertFailsWith(self.run_verify(attempts=a), "hard failures in affected")

    def test_transport_error(self):
        a = fb.healthy_attempts() + [
            A("f9", 1, "/rig/q1", F + 100, F + 15100, 0, "transport_error")]
        self.assertFailsWith(self.run_verify(attempts=a), "hard failures in affected")

    def test_position_regression(self):
        a = fb.healthy_attempts() + [
            A("f8", 1, "/rig/q2", F + 100, F + 110, 429, "queued", 2),
            A("f8", 2, "/rig/q2", F + 900, F + 910, 429, "queued", 5),
            A("f8", 3, "/rig/q2", F + 1900, F + 2200, 200, "admitted")]
        self.assertFailsWith(self.run_verify(attempts=a),
                             "position regressions in unaffected routes: 1")

    def test_flow_frame_regression_counts_too(self):
        a = fb.healthy_attempts()
        flows = [fb.flow(f, p, regressions=1 if f == "f1" else 0)
                 for f, p in sorted({(x["flow_id"], x["path"]) for x in a})]
        self.assertFailsWith(self.run_verify(attempts=a, flows=flows),
                             "position regressions in affected")

    def test_duplicate_upstream_hit(self):
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0,
                 "routes": {"/rig/q1": {"max_active": 1, "duplicate_hits": 1,
                                        "duplicate_examples": ["mqf-1"]},
                            "/rig/q2": {"max_active": 1, "duplicate_hits": 0}}}
        self.assertFailsWith(self.run_verify(stats=stats), "duplicate upstream hits on /rig/q1")

    def test_missing_backend_stats(self):
        self.assertFailsWith(self.run_verify(stats=False), "backend final stats missing")

    def test_no_frames(self):
        self.assertFailsWith(self.run_verify(attempts=[], flows=[]), "no k6 attempt frames")


class FinalStatsAndConsistency(VerifyCase):
    def test_before_probe_file_is_not_the_final_snapshot(self):
        # Only the "before" probe's file exists: the final snapshot is missing.
        fb.write_run(self.tmp)
        os.rename(os.path.join(self.tmp, "backend-stats-final.json"),
                  os.path.join(self.tmp, "backend-stats.json"))
        self.assertFailsWith(verify.verify_run(self.tmp), "backend final stats missing")

    def test_stats_not_marked_final(self):
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0,
                 "routes": {r["path"]: {"max_active": 1, "started": 10} for r in fb.ROUTES}}
        self.assertFailsWith(self.run_verify(stats=stats), "not marked as the final snapshot")

    def test_stale_final_snapshot(self):
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0, "final": True,
                 "taken_at_unix_ms": F - 5000,
                 "routes": {r["path"]: {"max_active": 1, "started": 10} for r in fb.ROUTES}}
        self.assertFailsWith(self.run_verify(stats=stats), "backend final stats are stale")

    def test_backend_started_below_admitted(self):
        # k6 saw 3 admitted answers on /rig/q1 but the backend counted 2.
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0, "final": True,
                 "routes": {"/rig/q1": {"max_active": 1, "started": 2},
                            "/rig/q2": {"max_active": 1, "started": 3}}}
        s = self.run_verify(stats=stats)
        self.assertFailsWith(s, "backend stats inconsistent on /rig/q1: started 2 < 3")
        self.assertFalse(any("/rig/q2" in f and "inconsistent" in f for f in s["failures"]))


class Hardening(VerifyCase):
    def stats(self, **over):
        s = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0, "final": True,
             "taken_at_unix_ms": F + 99000,
             "routes": {r["path"]: {"max_active": 1, "started": 10} for r in fb.ROUTES}}
        s.update(over)
        return s

    def deadline_inputs(self, n_deadline, thr_count):
        a = fb.healthy_attempts()
        flows = [fb.flow(f, p) for f, p in sorted({(x["flow_id"], x["path"]) for x in a})]
        for f in flows[:n_deadline]:
            f["outcome"] = "flow_deadline"
        failed = [] if thr_count is None else [
            ("wr_mq_failover_flow_deadline_total", {"count": thr_count})]
        summary = fb.k6_summary(len(a), len(flows), failed=failed)
        if thr_count is None:
            summary["metrics"]["wr_mq_failover_flow_deadline_total"] = {
                "values": {}, "thresholds": {"count<1": {"ok": False}}}
        return a, flows, summary

    def test_threshold_must_equal_deadline_count(self):
        a, flows, summary = self.deadline_inputs(1, 2)  # k6 saw more than the frames
        s = self.run_verify(attempts=a, flows=flows, summary=summary,
                            params={"MAX_DEADLINE_FLOWS_PCT": 100})
        self.assertFailsWith(s, "k6 thresholds failed: wr_mq_failover_flow_deadline_total")

    def test_threshold_below_deadline_count_fails_too(self):
        a, flows, summary = self.deadline_inputs(2, 1)
        s = self.run_verify(attempts=a, flows=flows, summary=summary,
                            params={"MAX_DEADLINE_FLOWS_PCT": 100})
        self.assertFailsWith(s, "k6 thresholds failed: wr_mq_failover_flow_deadline_total")

    def test_missing_threshold_count_is_not_zero(self):
        a, flows, summary = self.deadline_inputs(1, None)
        s = self.run_verify(attempts=a, flows=flows, summary=summary,
                            params={"MAX_DEADLINE_FLOWS_PCT": 100})
        self.assertFailsWith(s, "k6 thresholds failed: wr_mq_failover_flow_deadline_total")

    def test_one_deadline_flow_in_a_huge_run_still_fails_at_limit_zero(self):
        a = fb.healthy_attempts()
        flows = [fb.flow("x%d" % i, "/rig/q2") for i in range(300000)]
        flows[0]["outcome"] = "flow_deadline"
        # 1 of 300000 flows rounds to 0.0 %, but is still a deadline flow.
        self.assertEqual(verify._pct(1, 300000), 0.0)
        failures = []
        import unittest.mock as m
        with m.patch.object(verify.frames, "parse_file", return_value={
                "attempts": a, "flows": flows, "errors": [], "accounting": None}):
            fb.write_run(self.tmp, attempts=a, flows=flows[:1])
            s = verify.verify_run(self.tmp)
        failures = s["failures"]
        self.assertTrue(any("queued flows exceeded the flow deadline" in f
                            for f in failures), failures)

    def test_final_stats_without_timestamp(self):
        self.assertFailsWith(self.run_verify(stats=self.stats(taken_at_unix_ms=None)),
                             "no taken_at_unix_ms timestamp")

    def test_final_stats_missing_started_counter(self):
        st = self.stats()
        st["routes"]["/rig/q2"] = {"max_active": 1, "started": None}
        self.assertFailsWith(self.run_verify(stats=st),
                             "no started counter for /rig/q2")

    def test_final_stats_missing_route(self):
        st = self.stats()
        del st["routes"]["/rig/q2"]
        self.assertFailsWith(self.run_verify(stats=st), "no started counter for /rig/q2")

    def test_cli_rejects_non_finite_budget(self):
        for bad in ("nan", "inf", "x"):
            self.assertEqual(verify.main([self.tmp, "--budget", bad]), 2)


class LateSafe503(VerifyCase):
    def test_503_sent_before_fault_received_after_counts_as_last_503(self):
        a = fb.healthy_attempts() + [
            A("f0", 1, "/rig/q1", F - 100, F + 8500, 503, "safe_503")]
        g = self.run_verify(attempts=a)["groups"]["affected"]
        self.assertEqual(g["last_safe_503_s"], 8.5)
        # the success at +7.9 s is no longer after the last 503; the next one is
        self.assertEqual(g["first_success_after_last_safe_503_s"], 40.3)

    def test_late_503_without_later_success_fails_recovery(self):
        a = [x for x in fb.healthy_attempts() if x["flow_id"] != "f5"] + [
            A("f0", 1, "/rig/q1", F - 100, F + 8500, 503, "safe_503")]
        self.assertFailsWith(self.run_verify(attempts=a),
                             "/rig/q1 never succeeded after its last safe 503")


class DeadlineFlows(VerifyCase):
    def deadline_run(self, **params):
        a = fb.healthy_attempts()
        flows = [fb.flow(f, p) for f, p in sorted({(x["flow_id"], x["path"]) for x in a})]
        for f in flows:
            if f["flow_id"] == "f3":
                f["outcome"] = "flow_deadline"
        summary = fb.k6_summary(len(a), len(flows), failed=[
            ("wr_mq_failover_flow_deadline_total", {"count": 1}),
            ("wr_mq_failover_incomplete_total", {"count": 1}),
            ("wr_mq_failover_correctness_failure_total", {"count": 1})])
        return self.run_verify(attempts=a, flows=flows, summary=summary,
                               params=params or None)

    def test_deadline_flows_have_one_message_and_are_not_failed_flows(self):
        s = self.deadline_run()
        self.assertEqual(s["groups"]["affected"]["flows_deadline_exceeded"], 1)
        self.assertEqual(s["groups"]["unaffected"]["flows_deadline_exceeded"], 0)
        self.assertEqual(s["k6"]["flows_deadline_exceeded"], 1)
        self.assertEqual(s["groups"]["affected"]["failed_flows"], 0)
        self.assertEqual(s["verdict"], "FAIL")
        self.assertEqual(len(s["failures"]), 1, s["failures"])
        self.assertIn("queued flows exceeded the flow deadline (capacity not restored)",
                      s["failures"][0])

    def test_max_deadline_flows_pct_allows_them(self):
        s = self.deadline_run(MAX_DEADLINE_FLOWS_PCT=50)
        self.assertEqual(s["verdict"], "PASS", s["failures"])
        self.assertEqual(s["k6"]["unexplained_failed_thresholds"], [])

    def test_threshold_beyond_deadline_count_still_fails(self):
        a = fb.healthy_attempts()
        flows = [fb.flow(f, p) for f, p in sorted({(x["flow_id"], x["path"]) for x in a})]
        flows[0]["outcome"] = "flow_deadline"
        summary = fb.k6_summary(len(a), len(flows), failed=[
            ("wr_mq_failover_incomplete_total", {"count": 2})])
        s = self.run_verify(attempts=a, flows=flows, summary=summary,
                            params={"MAX_DEADLINE_FLOWS_PCT": 100})
        self.assertFailsWith(s, "k6 thresholds failed: wr_mq_failover_incomplete_total")


class PromotionBounds(VerifyCase):
    def events(self, prev_poll):
        ev = fb.default_events()
        ev[4] = {"event": "replica_promoted", "ts_ms": F + 5600, "uncertainty_ms": 1600,
                 "prev_poll_started_ms": prev_poll}
        return ev

    def test_both_bounds_reported_and_gate_uses_earliest(self):
        s = self.run_verify(events=self.events(F + 4000))
        e = s["events"]
        self.assertEqual((e["promotion_earliest_s"], e["promotion_latest_s"]), (4.0, 5.6))
        # first success after last 503 is +7.9 s: 3.9 s after the earliest bound
        self.assertEqual(s["groups"]["affected"]["recovery_after_promotion_s"], 3.9)
        self.assertFailsWith(self.run_verify(events=self.events(F + 4000), budget=3.5),
                             "recovery_after_promotion_s 3.900")

    def test_render_does_not_print_plus_minus(self):
        self.assertNotIn("+-", verify.render_text(self.run_verify(events=self.events(F + 4000))))


class K6ExitCode(VerifyCase):
    def test_exit_code_99_is_accepted(self):
        self.assertEqual(self.run_verify(k6_rc=99)["verdict"], "PASS")

    def test_other_exit_codes_fail(self):
        for rc in (1, 107, -15):
            self.assertFailsWith(self.run_verify(k6_rc=rc), "k6 exited with code %d" % rc)

    def test_missing_exit_code_fails(self):
        self.assertFailsWith(self.run_verify(k6_rc=None), "k6 exit code not recorded")


if __name__ == "__main__":
    unittest.main()
