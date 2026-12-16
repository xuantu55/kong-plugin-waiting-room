"""Offline tests for the integration suite verifier (rig/integration/lib)."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, os.path.join(HERE, "..", "integration", "lib"))

import itconf  # noqa: E402
import itverify  # noqa: E402

RK = "rk-1"
Q = [{"rk": RK, "limit": 2, "fifo": "strict"}]


def ev(op, t0, t1, cls="ok", **kw):
    r = kw.pop("r", {})
    e = {"op": op, "rk": RK, "t0": t0, "t1": t1, "cls": cls, "r": r}
    e.update(kw)
    return e


def L(lid):
    return itconf.member(RK, "lease", lid)


def C(cid):
    return itconf.member(RK, "queue", cid)


def sample(t, leases, queue):
    """Like sampler.py: Redis time and scores as decimal strings."""
    return {"rk": RK, "ok": True, "t": str(t),
            "l": [[m, str(sc)] for m, sc in leases], "q": [[m, str(sc)] for m, sc in queue]}


EVENTS = [
    ev("admit", 1.0, 1.1, cid="a", lid="La", r={"admitted": True}),
    ev("admit", 1.2, 1.3, cid="b", lid="Lb", r={"admitted": True}),
    ev("admit", 1.4, 1.5, cid="c", lid="Lc1", r={"enqueued": True, "position": 1,
                                                  "queue_score": "100"}),
    ev("admit", 1.6, 1.7, cid="d", lid="Ld1", r={"enqueued": True, "position": 2,
                                                  "queue_score": "200"}),
    ev("release", 2.0, 2.1, lid="La", r={"released": True}),
    ev("poll", 2.2, 2.3, cid="c", lid="Pc", qs="100", r={"granted": True}),
]


class RedisInvariants(unittest.TestCase):
    def run_inv(self, samples):
        out, metrics = itverify.redis_invariants(samples, Q, EVENTS)
        return {a["name"]: a for a in out}, metrics

    def test_clean_history_passes(self):
        res, m = self.run_inv([
            sample(1.5, [[L("La"), 99], [L("Lb"), 99]], [[C("c"), 100], [C("d"), 200]]),
            sample(2.4, [[L("Lb"), 99], [L("Pc"), 99]], [[C("d"), 200]]),
        ])
        self.assertTrue(all(a["ok"] for a in res.values()), res)
        self.assertEqual(m["per_queue"][RK]["max_live"], 2)
        self.assertEqual(m["unknown_members"], 0)

    def test_over_limit_counts_only_live_leases(self):
        res, _ = self.run_inv([sample(5.0, [[L("La"), 9], [L("Lb"), 9], [L("Pc"), 4]], [])])
        self.assertTrue(res["redis_live_leases_le_limit"]["ok"])
        res, _ = self.run_inv([sample(5.0, [[L("La"), 9], [L("Lb"), 9], [L("Pc"), 9]], [])])
        self.assertFalse(res["redis_live_leases_le_limit"]["ok"])

    def test_token_in_queue_and_leases(self):
        res, _ = self.run_inv([sample(2.4, [[L("Pc"), 99]], [[C("c"), 100]])])
        self.assertFalse(res["redis_token_never_in_queue_and_leases"]["ok"])

    def test_fifo_violation(self):
        events = EVENTS + [ev("poll", 2.5, 2.6, cid="d", lid="Pd", qs="200",
                              r={"granted": True})]
        out, _ = itverify.redis_invariants(
            [sample(2.7, [[L("Pd"), 99]], [[C("c"), 100]])], Q, events)
        res = {a["name"]: a for a in out}
        self.assertFalse(res["redis_fifo_no_grant_past_older_waiter"]["ok"])

    def test_lease_at_sample_time_is_live(self):
        # finding 9: same inclusive boundary as ZCOUNT leases now +inf
        res, _ = self.run_inv([sample("5.25", [[L("La"), "5.25"], [L("Lb"), "9"],
                                               [L("Pc"), "9"]], [])])
        self.assertFalse(res["redis_live_leases_le_limit"]["ok"])

    def test_unknown_member_fails(self):
        # finding 11
        res, m = self.run_inv([sample(1.5, [[L("La"), 99], [L("nobody"), 1]], [])])
        self.assertFalse(res["redis_no_unknown_members"]["ok"])
        res, _ = self.run_inv([sample(1.5, [], [[C("ghost"), 5]])])
        self.assertFalse(res["redis_no_unknown_members"]["ok"])
        out, _ = itverify.redis_invariants([sample(1.5, [[L("nobody"), 1]], [])], Q, EVENTS,
                                           strict_membership=False)
        self.assertNotIn("redis_no_unknown_members", [a["name"] for a in out])

    def test_queue_leaves_in_fifo_order_from_redis(self):
        # finding 11: d left the queue while the older c stayed, and no poll
        # reply ever reported the grant
        res, _ = self.run_inv([sample(1.8, [], [[C("c"), 100], [C("d"), 200]]),
                               sample(1.9, [], [[C("c"), 100]])])
        self.assertFalse(res["redis_queue_leaves_in_fifo_order"]["ok"])
        res, _ = self.run_inv([sample(1.8, [], [[C("c"), 100], [C("d"), 200]]),
                               sample(1.9, [], [[C("d"), 200]])])
        self.assertTrue(res["redis_queue_leaves_in_fifo_order"]["ok"])
        removed = EVENTS + [ev("remove", 1.85, 1.86, cid="d")]
        out, _ = itverify.redis_invariants(
            [sample(1.8, [], [[C("c"), 100], [C("d"), 200]]), sample(1.9, [], [[C("c"), 100]])],
            Q, removed)
        self.assertTrue({a["name"]: a for a in out}["redis_queue_leaves_in_fifo_order"]["ok"])

    def test_no_samples_fails(self):
        res, _ = self.run_inv([])
        self.assertFalse(res["redis_samples_present"]["ok"])


class ClientSide(unittest.TestCase):
    def test_positions(self):
        events = [
            ev("admit", 1, 1.1, cid="x", r={"enqueued": True, "position": 3, "queue_score": "7"}),
            ev("poll", 2, 2.1, cid="x", qs="7", r={"position": 2}),
            ev("poll", 3, 3.1, cid="x", qs="7", r={"position": 2}),
        ]
        self.assertTrue(itverify.positions_never_increase(events)["ok"])
        events.append(ev("poll", 4, 4.1, cid="x", qs="7", r={"position": 3}))
        self.assertFalse(itverify.positions_never_increase(events)["ok"])
        # a new queue generation (new score) starts a new sequence
        other = [ev("poll", 5, 5.1, cid="x", qs="9", r={"position": 4})]
        self.assertTrue(itverify.positions_never_increase(events[:3] + other)["ok"])

    def test_enqueue_fifo(self):
        self.assertTrue(itverify.enqueue_fifo(EVENTS)["ok"])
        bad = EVENTS + [ev("admit", 3.0, 3.1, cid="e", lid="Le",
                           r={"enqueued": True, "position": 2, "queue_score": "150"})]
        self.assertFalse(itverify.enqueue_fifo(bad)["ok"])
        # overlapping calls may be ordered either way
        ok = EVENTS + [ev("admit", 1.65, 1.8, cid="e", lid="Le",
                          r={"enqueued": True, "position": 2, "queue_score": "150"})]
        self.assertTrue(itverify.enqueue_fifo(ok)["ok"])

    def test_client_view(self):
        max_by, excess = itverify.client_view(EVENTS, {RK: 2}, 10)
        self.assertEqual(max_by[RK], 2)
        self.assertEqual(excess, [])
        _, excess = itverify.client_view(EVENTS, {RK: 1}, 10)
        self.assertTrue(excess)

    def test_recovery_counts_only_calls_started_after(self):
        # finding 7: a call in flight at the promotion proves nothing
        events = [ev("admit", 10, 10.5, cls="unavailable"),
                  ev("admit", 11, 12.0),
                  ev("poll", 9.0, 10.4, cid="x", qs="7", r={"not_found": True})]
        out, m = itverify.recovery(events, 10.2, [RK], [], 5, "x")
        self.assertEqual([a["name"] for a in out], ["x_affected_calls_succeed_within_5s"])
        self.assertTrue(out[0]["ok"])
        self.assertAlmostEqual(m["affected"]["max_s"], 1.8)
        out, _ = itverify.recovery(events, 10.2, [RK], [], 1, "x")
        self.assertFalse(out[0]["ok"])
        out, m = itverify.recovery(events, 20, [RK], [], 5, "x")
        self.assertFalse(out[0]["ok"])
        self.assertEqual(m["affected"]["missing"], 1)
        # only the in-flight call succeeded after t_ref: no recovery shown
        out, _ = itverify.recovery(events[2:], 10.2, [RK], [], 5, "x")
        self.assertFalse(out[0]["ok"])
        # a poll answering not_found that started after t_ref counts
        nf = [ev("poll", 10.3, 10.4, cid="x", qs="7", r={"not_found": True})]
        out, _ = itverify.recovery(nf, 10.2, [RK], [], 5, "x")
        self.assertTrue(out[0]["ok"])

    def test_recovery_groups_are_separate(self):
        events = [ev("admit", 11, 12.0)]
        out, _ = itverify.recovery(events, 10, [RK], ["other"], 5, "after_promotion")
        res = {a["name"]: a["ok"] for a in out}
        self.assertEqual(res, {"after_promotion_affected_calls_succeed_within_5s": True,
                               "after_promotion_unaffected_calls_succeed_within_5s": False})

    def test_injector_checks(self):
        good = [{"event": "replica_promoted"}, {"event": "topology_healthy"}]
        self.assertTrue(all(a["ok"] for a in itverify.injector_checks(good)))
        res = {a["name"]: a["ok"] for a in itverify.injector_checks(
            [{"event": "replica_promoted"}, {"event": "error", "detail": "x"}])}
        self.assertFalse(res["topology_healthy_after_fault"])
        self.assertFalse(res["injector_no_error"])

    def test_class_counts(self):
        events = [ev("admit", 1, 2), ev("admit", 3, 4, cls="unavailable")]
        self.assertEqual(itverify.class_counts(events), {"ok": 1, "unavailable": 1})
        self.assertEqual(itverify.class_counts(events, 2.5, None), {"unavailable": 1})


class Verdict(unittest.TestCase):
    GOOD = [itverify.assertion("a", True)]
    BAD = GOOD + [itverify.assertion("b", False)]

    def test_strict(self):
        self.assertEqual(itverify.verdict(self.GOOD, None), ("PASS", []))
        self.assertEqual(itverify.verdict(self.BAD, None), ("FAIL", ["b"]))
        slow = self.GOOD + [itverify.assertion(
            "after_promotion_unaffected_calls_succeed_within_60s", False)]
        self.assertEqual(itverify.verdict(slow, None)[0], "FAIL")

    def test_xfail_limited_to_named_assertions(self):
        # finding 2: only unaffected-queue recovery in failover cases
        names = itverify.xfail_assertions("failover_kill", 60.0)
        slow = self.GOOD + [itverify.assertion(
            "after_promotion_unaffected_calls_succeed_within_60s", False)]
        self.assertEqual(itverify.verdict(slow, names)[0], "XFAIL")
        affected = self.GOOD + [itverify.assertion(
            "after_promotion_affected_calls_succeed_within_60s", False)]
        self.assertEqual(itverify.verdict(affected, names)[0], "FAIL")
        self.assertEqual(itverify.verdict(slow + self.BAD, names)[0], "FAIL")
        self.assertEqual(itverify.xfail_assertions("reshard", 60.0), set())
        amb = itverify.xfail_assertions("ambiguous_late", 60.0)
        self.assertIn("late_admit_grant_service_resumes_within_recover_timeout", amb)
        stuck = self.GOOD + [itverify.assertion("late_admit_grant_first_write_executed",
                                                False)]
        self.assertEqual(itverify.verdict(stuck, amb)[0], "FAIL")

    def test_aborted_after_not_exercised_not_xfailable(self):
        amb = itverify.xfail_assertions("ambiguous_late", 60.0)
        assertions = [
            itverify.assertion(
                "late_admit_grant_service_resumes_within_recover_timeout", False),
            itverify.assertion("late_admit_grant_first_write_executed", False),
        ]
        self.assertEqual(itverify.verdict(assertions, amb)[0], "FAIL")

    def test_unexpected_pass_is_not_a_failure(self):
        names = itverify.xfail_assertions("failover_kill", 60.0)
        self.assertEqual(itverify.verdict(self.GOOD, names), ("XPASS", []))
        self.assertIn("XPASS", itverify.OK_VERDICTS)


class DriverOutput(unittest.TestCase):
    CLEAN = {"events": {"missing": False, "bad_lines": 0},
             "asserts": {"missing": False, "bad_lines": 0}}
    ASSERTS = [{"name": "a", "ok": True}, {"name": "end", "ok": True}]

    def run_out(self, result=None, asserts=None, problems=None, rc=0, timed_out=False,
                expected=("end",)):
        result = {"ok": True, "failed_asserts": 0} if result is None else result
        out = itverify.driver_output(result, self.ASSERTS if asserts is None else asserts,
                                     problems or self.CLEAN, rc, timed_out, list(expected))
        return {a["name"]: a["ok"] for a in out}

    def test_clean(self):
        self.assertTrue(all(self.run_out().values()))

    def test_incomplete_output_fails(self):
        # finding 15
        self.assertFalse(self.run_out(rc=1)["driver_finished"])
        self.assertFalse(self.run_out(result=False)["driver_output_well_formed"])
        bad = dict(self.CLEAN, asserts={"missing": False, "bad_lines": 2})
        self.assertFalse(self.run_out(problems=bad)["driver_output_well_formed"])
        self.assertFalse(self.run_out(
            result={"ok": True, "failed_asserts": 1})["driver_assert_count_reconciled"])
        self.assertFalse(self.run_out(expected=("end", "missing_one"))
                         ["expected_assertions_present"])
        self.assertTrue(self.run_out(expected=(("nope", "end"),))
                        ["expected_assertions_present"])
        self.assertFalse(self.run_out(asserts=[], expected=())["expected_assertions_present"])

    def test_expected_per_case(self):
        for case in itconf.CASES:
            self.assertTrue(itverify.expected_assertions(case, {}), case)
        self.assertEqual(itverify.expected_assertions(
            "ambiguous_late", {"late_aborted_after": "admit_grant"}),
            ["late_admit_grant_service_resumes_within_recover_timeout"])
        self.assertEqual(itverify.expected_assertions(
            "ambiguous_late", {"late_aborted_after": "poll_claim",
                               "late_poll_claim_not_exercised_attempt_2": {}}),
            ["late_poll_claim_service_resumes_within_recover_timeout",
             "late_poll_claim_first_write_executed"])
        self.assertEqual(itverify.expected_assertions("ambiguous_late", {}),
                         ["late_admit_grant_first_write_executed", "late_state_inflight_0"])

    def test_load_checked(self):
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".ndjson", delete=False) as fh:
            fh.write('{"a": 1}\n{broken\n[1]\n')
        rows, problems = itverify.load_ndjson_checked(fh.name)
        os.unlink(fh.name)
        self.assertEqual(rows, [{"a": 1}])
        self.assertEqual(problems, {"missing": False, "bad_lines": 2})
        self.assertTrue(itverify.load_ndjson_checked(fh.name)[1]["missing"])


class ExactScores(unittest.TestCase):
    def test_scores_must_be_strings(self):
        # finding 10: the old driver logged admit scores as CJSON numbers
        self.assertTrue(itverify.scores_are_strings(EVENTS)["ok"])
        bad = [ev("admit", 1, 2, cid="x", r={"enqueued": True,
                                             "queue_score": 1.7968608558176e15})]
        self.assertFalse(itverify.scores_are_strings(bad)["ok"])

    def test_no_float_collapse(self):
        a, b = "9007199254740992", "9007199254740993"  # equal as floats
        events = [ev("admit", 1, 1.1, cid="x", r={"enqueued": True, "position": 1,
                                                  "queue_score": a}),
                  ev("admit", 2, 2.1, cid="y", r={"enqueued": True, "position": 2,
                                                  "queue_score": b})]
        self.assertTrue(itverify.enqueue_fifo(events)["ok"])
        # admit score and poll generation are the same history
        events.append(ev("poll", 3, 3.1, cid="y", qs=b, r={"position": 3}))
        self.assertFalse(itverify.positions_never_increase(events)["ok"])


class Observation(unittest.TestCase):
    def test_window_and_minimum(self):
        # finding 8: pre-driver samples and other queues do not count
        samples = [sample("1.0", [], []), sample("5.0", [], []), sample("6.0", [], []),
                   {"rk": RK, "ok": False, "t": "6.5"},
                   {"rk": "rk-2", "ok": True, "t": "5.5", "l": [], "q": []}]
        a = itverify.observation(samples, "load", [RK], 4.0, 7.0, 2)
        self.assertTrue(a["ok"], a)
        a = itverify.observation(samples, "load", [RK], 4.0, 7.0, 3)
        self.assertFalse(a["ok"])
        a = itverify.observation(samples, "load", [RK, "rk-2"], 4.0, 7.0, 2)
        self.assertFalse(a["ok"])
        self.assertEqual(a["name"], "redis_observed_load")
        self.assertFalse(itverify.observation(samples, "x", [], 0, 9, 1)["ok"])


class HostActions(unittest.TestCase):
    @staticmethod
    def blk(step, attempt, err=None, owner="10.0.0.1", proof="slowlog"):
        ack = {"error": err, "owner": owner} if err else {"t": 1, "owner": owner}
        if proof and not err:
            ack["blocked_proof"] = proof
        return {"action": "block", "ack": ack,
                "args": {"step": step, "attempt": attempt}}

    def test_excuse_needs_the_same_owner(self):
        acks = [self.blk("s", 1, "x", owner="10.0.0.1"), self.blk("s", 2, owner="10.0.0.2")]
        check, excused = itverify.host_actions_check(acks)
        self.assertFalse(check["ok"])
        self.assertEqual(excused, [])

    def test_ownerless_failed_ack_is_excused_by_a_later_ack_with_owner_and_proof(self):
        # e.g. a transient `docker pause` failure
        acks = [self.blk("s", 1, "docker pause failed", owner=None),
                self.blk("s", 2, proof="pause_ping_timeout")]
        check, excused = itverify.host_actions_check(acks)
        self.assertTrue(check["ok"])
        self.assertEqual([(e["step"], e["attempt"]) for e in excused], [("s", 1)])

    def test_ownerless_failed_ack_needs_the_later_ack_to_have_owner_and_proof(self):
        for later in (self.blk("s", 2, owner=None), self.blk("s", 2, proof=None),
                      self.blk("s", 2, proof="ping_timeout")):
            acks = [self.blk("s", 1, "x", owner=None), later]
            check, excused = itverify.host_actions_check(acks)
            self.assertFalse(check["ok"])
            self.assertEqual(excused, [])

    def test_retried_pause_with_same_owner_and_ping_proof_is_excused(self):
        acks = [self.blk("s", 1, "pause not acked", owner="10.0.0.1"),
                self.blk("s", 2, owner="10.0.0.1", proof="pause_ping_timeout")]
        self.assertTrue(itverify.host_actions_check(acks)[0]["ok"])
        acks[1]["ack"]["owner"] = "10.0.0.2"
        self.assertFalse(itverify.host_actions_check(acks)[0]["ok"])

    def test_excuse_needs_a_slowlog_or_pause_proof(self):
        for proof in (None, "ping_timeout"):
            acks = [self.blk("s", 1, "x"), self.blk("s", 2, proof=proof)]
            check, excused = itverify.host_actions_check(acks)
            self.assertFalse(check["ok"], proof)
            self.assertEqual(excused, [])

    def test_unblock_proof_is_attached_to_the_last_clean_block_ack(self):
        acks = [self.blk("s", 1, "x"), self.blk("s", 2, proof=None)]
        itverify.attach_block_proof(acks, {"t": 2, "blocked_proof": "slowlog"})
        self.assertEqual(acks[1]["ack"]["blocked_proof"], "slowlog")
        self.assertNotIn("blocked_proof", acks[0]["ack"])
        self.assertTrue(itverify.host_actions_check(acks)[0]["ok"])
        acks = [self.blk("s", 1, "x")]
        itverify.attach_block_proof(acks, {"blocked_proof": "slowlog"})
        self.assertNotIn("blocked_proof", acks[0]["ack"])
        acks = [self.blk("s", 1, proof=None)]
        itverify.attach_block_proof(acks, {"t": 2})
        self.assertNotIn("blocked_proof", acks[0]["ack"])

    def test_retried_block_ack_error_is_excused_and_recorded(self):
        acks = [self.blk("late_admit_grant", 1, "late block not acked"),
                self.blk("late_admit_grant", 2)]
        check, excused = itverify.host_actions_check(acks)
        self.assertTrue(check["ok"])
        self.assertEqual([(e["step"], e["attempt"]) for e in excused],
                         [("late_admit_grant", 1)])

    def test_final_failed_ack_fails(self):
        acks = [self.blk("late_admit_grant", 1, "x"), self.blk("late_admit_grant", 2, "y")]
        check, excused = itverify.host_actions_check(acks)
        self.assertFalse(check["ok"])
        self.assertEqual(excused, [])
        acks = [self.blk("s", 1, "x"), self.blk("s", 2), self.blk("t", 1, "y")]
        check, excused = itverify.host_actions_check(acks)
        self.assertFalse(check["ok"])
        self.assertEqual([e["step"] for e in excused], ["s"])

    def test_other_steps_success_does_not_excuse(self):
        acks = [self.blk("late_admit_grant", 2, "x"), self.blk("late_admit_queue", 1)]
        check, excused = itverify.host_actions_check(acks)
        self.assertFalse(check["ok"])
        self.assertEqual(excused, [])

    def test_non_block_error_fails_even_if_a_block_follows(self):
        acks = [{"action": "probe", "ack": {"error": "boom"}, "args": {}},
                self.blk("late_admit_grant", 1)]
        self.assertFalse(itverify.host_actions_check(acks)[0]["ok"])

    def test_no_errors(self):
        check, excused = itverify.host_actions_check([self.blk("s", 1)])
        self.assertTrue(check["ok"])
        self.assertEqual(excused, [])


if __name__ == "__main__":
    unittest.main()
