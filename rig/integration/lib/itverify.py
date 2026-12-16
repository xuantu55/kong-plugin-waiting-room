"""Host-side checks for one integration case (pure functions, unit-tested).

Inputs: driver events (one per storage call), Redis samples (sampler.py),
the queue specs and, for fault cases, host action acks. Output: a list of
assertions {name, ok, detail} plus report-only metrics.

Scores and Redis times are compared as exact decimals (`decimal.Decimal`
built from the strings Redis and the driver log), never through a float.
"""
import json
import statistics
from decimal import Decimal, InvalidOperation

import itconf


def load_ndjson(path):
    """Rows of an NDJSON file; unreadable files and malformed lines are
    dropped (use load_ndjson_checked where completeness matters)."""
    rows, _ = load_ndjson_checked(path)
    return rows


def load_ndjson_checked(path):
    """(rows, problems): problems = {"missing": bool, "bad_lines": n}."""
    out, bad = [], 0
    try:
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except ValueError:
                    bad += 1
                    continue
                if not isinstance(row, dict):
                    bad += 1
                    continue
                out.append(row)
    except OSError:
        return [], {"missing": True, "bad_lines": 0}
    return out, {"missing": False, "bad_lines": bad}


def assertion(name, ok, detail=None):
    return {"name": name, "ok": bool(ok), "detail": detail}


def dec(value):
    """Exact decimal of a score/time logged as a string (or int)."""
    if value is None:
        return None
    if isinstance(value, float):
        raise TypeError("score passed as float: %r" % value)
    try:
        return Decimal(str(value))
    except InvalidOperation:
        raise ValueError("not a decimal: %r" % value)


def canonical_score(value):
    d = dec(value)
    return str(d.to_integral_value()) if d == d.to_integral_value() else str(d.normalize())


# -- driver output -------------------------------------------------------------
def driver_output(result, asserts, problems, returncode, timed_out, expected):
    """The driver ran to the end and its output is complete.

    result: parsed result.json or None; asserts: asserts.ndjson rows;
    problems: {"events": {...}, "asserts": {...}} from load_ndjson_checked;
    expected: assertion names the case must have produced (a name may be a
    tuple of alternatives)."""
    out = []
    finished = (isinstance(result, dict) and result.get("ok") is True
                and returncode == 0 and not timed_out)
    out.append(assertion("driver_finished", finished, {
        "result_ok": None if not isinstance(result, dict) else result.get("ok"),
        "returncode": returncode, "timed_out": timed_out}))
    bad = {k: v for k, v in problems.items() if v.get("missing") or v.get("bad_lines")}
    out.append(assertion("driver_output_well_formed",
                         isinstance(result, dict) and not bad,
                         {"result_json": isinstance(result, dict), "problems": bad}))
    failed_in_file = sum(1 for a in asserts if not a.get("ok"))
    declared = result.get("failed_asserts") if isinstance(result, dict) else None
    out.append(assertion("driver_assert_count_reconciled", declared == failed_in_file,
                         {"declared": declared, "in_file": failed_in_file}))
    names = {a.get("name") for a in asserts}
    missing = []
    for want in expected:
        alts = want if isinstance(want, tuple) else (want,)
        if not any(a in names for a in alts):
            missing.append(" | ".join(alts))
    out.append(assertion("expected_assertions_present", not missing and bool(asserts),
                         {"missing": missing, "seen": len(asserts)}))
    return out


# -- identity maps ------------------------------------------------------------
def id_maps(events):
    """rk -> {lease_member: info}, rk -> {queue_member: cid} for every id the
    driver ever used (failed calls too: a late-executed write uses them)."""
    leases, queues = {}, {}
    for ev in events:
        rk = ev.get("rk")
        if not rk:
            continue
        lm = leases.setdefault(rk, {})
        qm = queues.setdefault(rk, {})
        lid, cid = ev.get("lid"), ev.get("cid")
        if lid:
            m = itconf.member(rk, "lease", lid)
            if m not in lm:
                lm[m] = {"lid": lid, "cid": cid, "origin": None, "qs": None}
        if cid:
            m = itconf.member(rk, "queue", cid)
            if m not in qm:
                qm[m] = cid
    by_lid = {}
    for rk, lm in leases.items():
        for m, info in lm.items():
            by_lid[(rk, info["lid"])] = info
    for ev in events:
        r = ev.get("r") or {}
        info = by_lid.get((ev.get("rk"), ev.get("lid")))
        if info is None or ev.get("cls") != "ok":
            continue
        if ev["op"] == "admit" and r.get("admitted"):
            info["origin"] = info["origin"] or "direct"
            info["cid"] = ev.get("cid")
        elif ev["op"] == "poll" and r.get("granted"):
            info["origin"] = "queue"
            info["cid"] = ev.get("cid")
            info["qs"] = dec(ev["qs"]) if ev.get("qs") else None
    return leases, queues


def _in_window(t, lo, hi):
    return (lo is None or t >= lo) and (hi is None or t <= hi)


def samples_per_queue(samples, rks, t_from, t_to):
    """Successful samples per queue whose Redis time lies in [t_from, t_to]."""
    lo = None if t_from is None else Decimal(repr(t_from))
    hi = None if t_to is None else Decimal(repr(t_to))
    out = {rk: 0 for rk in rks}
    for s in samples:
        if s.get("ok") and s.get("rk") in out and _in_window(dec(s["t"]), lo, hi):
            out[s["rk"]] += 1
    return out


def observation(samples, name, rks, t_from, t_to, minimum):
    counts = samples_per_queue(samples, rks, t_from, t_to)
    short = {rk: n for rk, n in counts.items() if n < minimum}
    return assertion("redis_observed_%s" % name, bool(rks) and not short,
                     {"minimum": minimum, "short": short, "window": [t_from, t_to],
                      "per_queue": counts})


# -- Redis-side invariants ------------------------------------------------------
def redis_invariants(samples, queues, events, strict_membership=True):
    """queues: list of {rk, limit, fifo}. Returns (assertions, metrics).

    A lease is live when score >= sample time: the inclusive boundary of the
    storage's capacity check (`ZCOUNT leases now +inf`). Expired orphans are
    legitimate and only reported (max_card).
    strict_membership: an unknown member and a queue entry leaving out of
    FIFO order fail (cases without failover, where Redis loses no write)."""
    lease_ids, queue_ids = id_maps(events)
    removed_by_call = {(ev.get("rk"), ev.get("cid")) for ev in events
                       if ev.get("op") == "remove"}
    spec = {q["rk"]: q for q in queues}
    over_limit, both, fifo_bad, unknown, order_bad = [], [], [], [], []
    per_q = {}
    prev_queue = {}
    for s in samples:
        rk = s.get("rk")
        if rk not in spec:
            continue
        st = per_q.setdefault(rk, {"ok": 0, "failed": 0, "max_live": 0, "max_card": 0})
        if not s.get("ok"):
            st["failed"] += 1
            continue
        st["ok"] += 1
        t = dec(s["t"])
        leases = [(m, dec(sc)) for m, sc in s["l"]]
        queue = {m: dec(sc) for m, sc in s["q"]}
        live = [(m, sc) for m, sc in leases if sc >= t]
        st["max_live"] = max(st["max_live"], len(live))
        st["max_card"] = max(st["max_card"], len(leases))
        limit = spec[rk]["limit"]
        if len(live) > limit:
            over_limit.append({"rk": rk, "t": str(t), "live": len(live), "limit": limit})
        lm = lease_ids.get(rk, {})
        qm = queue_ids.get(rk, {})
        queued_cids = {}
        for m, sc in queue.items():
            cid = qm.get(m)
            if cid is None:
                unknown.append({"rk": rk, "t": str(t), "set": "queue", "member": m})
            else:
                queued_cids[cid] = sc
        min_q = min(queue.values(), default=None)
        for m, _ in leases:
            if m not in lm:
                unknown.append({"rk": rk, "t": str(t), "set": "leases", "member": m})
        strict = spec[rk].get("fifo") == "strict"
        for m, _ in live:
            info = lm.get(m)
            if info is None:
                continue
            if info["cid"] and info["cid"] in queued_cids:
                both.append({"rk": rk, "t": str(t), "cid": info["cid"], "lid": info["lid"]})
            if strict and info["origin"] == "queue" and info["qs"] is not None \
                    and min_q is not None and min_q < info["qs"]:
                fifo_bad.append({"rk": rk, "t": str(t), "granted": info["lid"],
                                 "granted_qs": str(info["qs"]),
                                 "older_waiting_qs": str(min_q)})
        # FIFO from Redis alone: an entry may leave the queue only when no
        # older entry stays behind (explicit remove calls excepted).
        if strict and rk in prev_queue:
            before = prev_queue[rk]
            stayed = [sc for m, sc in before.items() if m in queue]
            oldest_stayed = min(stayed, default=None)
            for m, sc in before.items():
                if m in queue or oldest_stayed is None or not oldest_stayed < sc:
                    continue
                if (rk, qm.get(m)) in removed_by_call:
                    continue
                order_bad.append({"rk": rk, "t": str(t), "left": qm.get(m, m),
                                  "left_score": str(sc),
                                  "older_still_queued": str(oldest_stayed)})
        prev_queue[rk] = queue
    out = [
        assertion("redis_live_leases_le_limit", not over_limit,
                  {"violations": len(over_limit), "first": over_limit[:3]}),
        assertion("redis_token_never_in_queue_and_leases", not both,
                  {"violations": len(both), "first": both[:3]}),
        assertion("redis_fifo_no_grant_past_older_waiter", not fifo_bad,
                  {"violations": len(fifo_bad), "first": fifo_bad[:3]}),
    ]
    if strict_membership:
        out.append(assertion("redis_no_unknown_members", not unknown,
                             {"count": len(unknown), "first": unknown[:3]}))
        out.append(assertion("redis_queue_leaves_in_fifo_order", not order_bad,
                             {"violations": len(order_bad), "first": order_bad[:3]}))
    samples_ok = sum(v["ok"] for v in per_q.values())
    out.append(assertion("redis_samples_present", samples_ok > 0 or not queues,
                         {"ok_samples": samples_ok}))
    return out, {"per_queue": per_q, "unknown_members": len(unknown),
                 "unknown_first": unknown[:3], "queue_order_violations": len(order_bad)}


def scores_are_strings(events):
    """Queue scores must travel as decimal strings (a CJSON number keeps 14
    significant digits and can merge or split queue generations)."""
    bad = []
    for ev in events:
        r = ev.get("r") or {}
        for v in (r.get("queue_score"), ev.get("qs")):
            if v is not None and not isinstance(v, str):
                bad.append({"op": ev.get("op"), "value": v})
    return assertion("scores_logged_as_strings", not bad,
                     {"violations": len(bad), "first": bad[:3]})


def enqueue_fifo(events):
    """A queue entry enqueued strictly after another (call windows do not
    overlap) must have a larger queue score."""
    rows = []
    for ev in events:
        r = ev.get("r") or {}
        if ev["op"] == "admit" and ev.get("cls") == "ok" and r.get("enqueued") \
                and r.get("queue_score") is not None:
            rows.append((ev["rk"], ev["t0"], ev["t1"], dec(r["queue_score"]), ev.get("cid")))
    bad = []
    by_rk = {}
    for row in rows:
        by_rk.setdefault(row[0], []).append(row)
    for rk, lst in by_rk.items():
        by_start = sorted(lst, key=lambda x: x[1])
        by_end = sorted(lst, key=lambda x: x[2])
        j, best = 0, None  # entry with the highest score among those ended
        for row in by_start:
            while j < len(by_end) and by_end[j][2] < row[1]:
                if best is None or by_end[j][3] > best[3]:
                    best = by_end[j]
                j += 1
            if best is not None and best[4] != row[4] and best[3] >= row[3]:
                bad.append({"rk": rk, "earlier": best[4], "later": row[4],
                            "earlier_qs": str(best[3]), "later_qs": str(row[3])})
    return assertion("enqueue_order_matches_queue_score", not bad,
                     {"violations": len(bad), "first": bad[:3]})


def positions_never_increase(events):
    seqs = {}
    for ev in events:
        if ev.get("cls") != "ok":
            continue
        r = ev.get("r") or {}
        key = None
        if ev["op"] == "admit" and (r.get("enqueued") or r.get("already_queued")):
            if r.get("queue_score") is None:
                continue
            key = (ev["rk"], ev.get("cid"), canonical_score(r["queue_score"]))
        elif ev["op"] == "poll" and not r.get("granted") and (r.get("position") or 0) > 0:
            if ev.get("qs") is None:
                continue
            key = (ev["rk"], ev.get("cid"), canonical_score(ev["qs"]))
        if key is None:
            continue
        seqs.setdefault(key, []).append((ev["t1"], r["position"]))
    bad = []
    # File order = completion order; one caller's calls are sequential.
    for key, lst in seqs.items():
        for (t_a, a), (t_b, b) in zip(lst, lst[1:]):
            if b > a:
                bad.append({"rk": key[0], "cid": key[1], "from": a, "to": b, "t": t_b})
    return assertion("waiting_positions_never_increase", not bad,
                     {"violations": len(bad), "checked_entries": len(seqs),
                      "first": bad[:3]})


def client_view(events, limits, t_end):
    """Grants the callers hold (grant response .. first release call) per
    queue must not exceed the limit. Returns (max_by_rk, excess list)."""
    start, end = {}, {}
    for ev in events:
        key = (ev.get("rk"), ev.get("lid"))
        r = ev.get("r") or {}
        if ev.get("cls") == "ok" and ((ev["op"] == "admit" and r.get("admitted"))
                                      or (ev["op"] == "poll" and r.get("granted"))):
            start.setdefault(key, ev["t1"])
        elif ev["op"] == "release" and key in start and key not in end:
            end[key] = ev["t0"]
    points = {}
    for key, t0 in start.items():
        t1 = end.get(key, t_end)
        if t1 <= t0:
            continue
        points.setdefault(key[0], []).extend([(t0, 1, key[1]), (t1, -1, key[1])])
    max_by, excess = {}, []
    for rk, pts in points.items():
        pts.sort(key=lambda x: (x[0], x[1]))
        cur, held = 0, set()
        for t, d, lid in pts:
            cur += d
            if d > 0:
                held.add(lid)
            else:
                held.discard(lid)
            max_by[rk] = max(max_by.get(rk, 0), cur)
            if cur > limits.get(rk, 10 ** 9):
                excess.append({"rk": rk, "t": t, "held": cur, "limit": limits[rk],
                               "lids": sorted(held)[:10]})
    return max_by, excess


def class_counts(events, t_from=None, t_to=None, rks=None):
    out = {}
    for ev in events:
        if t_from is not None and ev["t1"] < t_from:
            continue
        if t_to is not None and ev["t0"] > t_to:
            continue
        if rks is not None and ev.get("rk") not in rks:
            continue
        out[ev["cls"]] = out.get(ev["cls"], 0) + 1
    return out


def error_samples(events, limit=5):
    seen, out = set(), []
    for ev in events:
        if ev.get("cls") in ("ok",):
            continue
        key = (ev["cls"], ev.get("op"), (ev.get("err") or "")[:80], ev.get("kind"))
        if key in seen:
            continue
        seen.add(key)
        out.append({"cls": ev["cls"], "op": ev.get("op"), "err": (ev.get("err") or "")[:200],
                    "kind": ev.get("kind")})
        if len(out) >= limit * 4:
            break
    return out


def first_success_after(events, t_ref, rks):
    """Seconds from t_ref to the end of the first successful call per queue
    that STARTED at or after t_ref (a call already in flight proves nothing
    about the new topology)."""
    out = {}
    for rk in rks:
        best = None
        for ev in events:
            if ev.get("rk") == rk and ev.get("cls") == "ok" and ev["t0"] >= t_ref:
                if best is None or ev["t1"] < best:
                    best = ev["t1"]
        out[rk] = None if best is None else round(best - t_ref, 3)
    return out


def call_durations(events, t_from=None, t_to=None):
    ds = [ev["t1"] - ev["t0"] for ev in events
          if (t_from is None or ev["t1"] >= t_from) and (t_to is None or ev["t0"] <= t_to)]
    if not ds:
        return {"n": 0}
    ds.sort()
    return {"n": len(ds), "max_s": round(ds[-1], 3),
            "p50_s": round(statistics.median(ds), 4),
            "p99_s": round(ds[min(len(ds) - 1, int(len(ds) * 0.99))], 3)}


def recovery_name(label, group, budget_s):
    return "%s_%s_calls_succeed_within_%gs" % (label, group, budget_s)


def recovery(events, t_ref, affected, unaffected, budget_s, label):
    """Gate: every queue has a successful call that started after t_ref and
    ended within budget_s of it. One assertion per group (a group with no
    queue gives none). Returns (assertions, metrics)."""
    fa = first_success_after(events, t_ref, affected)
    fu = first_success_after(events, t_ref, unaffected)

    def agg(d):
        vals = [v for v in d.values() if v is not None]
        return {"max_s": max(vals) if vals else None,
                "min_s": min(vals) if vals else None,
                "missing": sum(1 for v in d.values() if v is None)}
    out = []
    for group, d in (("affected", fa), ("unaffected", fu)):
        if not d:
            continue
        late = {rk: v for rk, v in d.items() if v is None or v > budget_s}
        out.append(assertion(recovery_name(label, group, budget_s), not late,
                             {"late": late, "budget_s": budget_s}))
    metrics = {"affected": agg(fa), "unaffected": agg(fu),
               "per_queue_s": dict(list(fa.items()) + list(fu.items()))}
    return out, metrics


def injector_checks(fault_events):
    evs = {e.get("event"): e for e in fault_events}
    errors = [e.get("detail") for e in fault_events if e.get("event") == "error"]
    return [
        assertion("replica_promoted_under_fault", "replica_promoted" in evs,
                  {"events": sorted(k for k in evs if k)}),
        assertion("topology_healthy_after_fault", "topology_healthy" in evs,
                  {"events": sorted(k for k in evs if k)}),
        assertion("injector_no_error", not errors, {"errors": errors[:3]}),
    ]


# -- assertions each case must produce ------------------------------------------
# The last assertion(s) of each driver case: present only if the case ran to
# its end. A tuple lists alternatives.
EXPECTED = {
    "lifecycle": ["redis_empty_at_end"],
    "concurrency": ["redis_leases_eq_limit_after_claims"],
    "replay": ["redis_empty_at_end"],
    "multi_shard": ["after_q1_release_q6_redis"],
    "config_digest": ["redis_empty_at_end"],
    "script_flush": ["storm_flushes_acknowledged", "calls_keep_succeeding_during_flush_storm"],
    "reshard": ["parked_PK2_release_after_move"],
    "no_quorum": ["quorum_loss_affected_nonempty", "write_unavailable_observed",
                  "q1_service_returns_with_replica"],
    "unreachable": [("blackhole_state_bounded", "blackhole_new_error_bounded")],
    "failover_kill": ["failover_promotion_reported"],
    "failover_pause": ["failover_promotion_reported"],
}


def expected_assertions(case, facts):
    if case in ("ambiguous_pause", "ambiguous_late"):
        mode = case.split("_", 1)[1]
        step = facts.get("%s_aborted_after" % mode)
        if step:
            # an abort must come with the failed resume assertion that caused it
            names = ["%s_%s_service_resumes_within_recover_timeout" % (mode, step)]
            if any(k.startswith("%s_%s_not_exercised_attempt_" % (mode, step))
                   for k in facts):
                names.append("%s_%s_first_write_executed" % (mode, step))
            return names
        return ["%s_admit_grant_first_write_executed" % mode, "%s_state_inflight_0" % mode]
    return list(EXPECTED.get(case, ()))


BLOCK_PROOFS = ("slowlog", "pause_ping_timeout")


def host_actions_check(acks):
    """host_actions_succeeded over the acks of one case. A block ack error that
    the driver retried is excused and reported as a fact only if a later block
    ack for the same step succeeded with an owner and a proven block (late:
    "slowlog"; pause: "pause_ping_timeout", i.e. docker pause ok and the node
    stopped answering PING). When the failed ack knows its owner the later one
    must have the same owner; a failed ack without owner (e.g. docker pause
    failed) is excused by any such later ack. Any other error fails."""
    def is_err(a):
        return isinstance(a.get("ack"), dict) and bool(a["ack"].get("error"))

    def retried(a, b):
        ack, later = a["ack"], b["ack"]
        return (b.get("action") == "block" and not is_err(b)
                and (b.get("args") or {}).get("step") == (a.get("args") or {}).get("step")
                and later.get("owner") is not None
                and (ack.get("owner") is None or later["owner"] == ack["owner"])
                and later.get("blocked_proof") in BLOCK_PROOFS)

    failed, excused = [], []
    for i, a in enumerate(acks):
        if not is_err(a):
            continue
        step = (a.get("args") or {}).get("step") if a.get("action") == "block" else None
        if step and any(retried(a, b) for b in acks[i + 1:]):
            excused.append({"step": step, "attempt": (a.get("args") or {}).get("attempt"),
                            "error": a["ack"]["error"]})
        else:
            failed.append(a)
    return assertion("host_actions_succeeded", not failed, {"failed": failed[:3]}), excused


def attach_block_proof(acks, unblock_ack):
    """The SLOWLOG proof is only known after the unblock: copy it onto the last
    block ack that did not fail."""
    if not isinstance(unblock_ack, dict) or unblock_ack.get("blocked_proof") != "slowlog":
        return
    for a in reversed(acks):
        if a.get("action") == "block" and isinstance(a.get("ack"), dict) \
                and not a["ack"].get("error"):
            a["ack"]["blocked_proof"] = "slowlog"
            return


# -- expected failures -----------------------------------------------------------
AMBIGUOUS_STEPS = ("admit_grant", "admit_queue", "poll_claim", "release")


def xfail_assertions(case, budget_s):
    """The only assertions an opt-in expected failure may cover: the
    recovery time of UNAFFECTED queues after a promotion, and the "service
    resumes after the stall" step checks of the ambiguous cases."""
    if case in ("failover_kill", "failover_pause"):
        return {recovery_name("after_promotion", "unaffected", budget_s)}
    if case in ("ambiguous_pause", "ambiguous_late"):
        mode = case.split("_", 1)[1]
        return {"%s_%s_service_resumes_within_recover_timeout" % (mode, s)
                for s in AMBIGUOUS_STEPS}
    return set()


def verdict(assertions, xfail_names):
    """xfail_names: None/empty = strict; else the set of assertion names an
    expected failure may cover. An unexpected pass (XPASS) is not a failure."""
    failed = [a["name"] for a in assertions if not a["ok"]]
    if xfail_names:
        if not failed:
            return "XPASS", failed
        if all(name in xfail_names for name in failed):
            return "XFAIL", failed
    return ("FAIL" if failed else "PASS"), failed


OK_VERDICTS = ("PASS", "XFAIL", "XPASS")
