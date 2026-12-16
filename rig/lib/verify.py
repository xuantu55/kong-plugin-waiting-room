#!/usr/bin/env python3
"""Rig verifier: raw run directory -> summary.json with a PASS/FAIL verdict.

Usage: python3 rig/lib/verify.py <run_dir> [--budget S]
       python3 rig/lib/verify.py --compare <run_dir_a> <run_dir_b>

Inputs in <run_dir>: params.json, routes.json, events.ndjson, k6.log (frames
and the k6 end-of-test summary), backend-stats-final.json, lease-samples.tsv,
k6-exit-code. Field definitions and gates are in rig/README.md.
"""
import json
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import frames  # noqa: E402
import kongverdict  # noqa: E402

SUCCESS = ("admitted", "queued", "full")
FAULT_EVENTS = ("fault_applied", "replica_promoted", "fault_removed", "topology_healthy")
SMOKE_PREFIX = "rig-smoke-"
OK_FLOW_OUTCOMES = ("admitted", "full")
SUMMARY_START = "###K6_SUMMARY_JSON_START###"
SUMMARY_END = "###K6_SUMMARY_JSON_END###"

# k6 thresholds and the rig's position on each failure:
# - None of the workload's thresholds counts safe 503s (503 is an expected
#   status for http_req_failed and no threshold uses the safe-503 counter),
#   so there is no "fails only because of safe 503" exemption.
# - dropped_iterations is gated by DROPPED_TOLERANCE_PCT instead.
# - These count a lost queue entry (410 queue_token_expired after the fault),
#   which is reported, not gated; they may fail only if their count is fully
#   explained by lost_queue_entries.
LOST_ENTRY_THRESHOLDS = {
    "http_req_failed": "passes",
    "wr_mq_failover_token_rejected_total": "count",
    "wr_mq_failover_incomplete_total": "count",
    "wr_mq_failover_correctness_failure_total": "count",
}
TOLERATED_THRESHOLDS = ("dropped_iterations",)
# A flow that hits its own client deadline (outcome "flow_deadline") adds
# exactly 1 to each of these k6 counters (see flag()/incomplete in the
# workload). They are judged by MAX_DEADLINE_FLOWS_PCT, so a failure that is
# fully explained by deadline flows does not produce a second failure message.
DEADLINE_THRESHOLDS = ("wr_mq_failover_flow_deadline_total",
                       "wr_mq_failover_incomplete_total",
                       "wr_mq_failover_correctness_failure_total")
DEADLINE_OUTCOME = "flow_deadline"
# One excused final transport error (a request on a killed or frozen Kong worker,
# see kongverdict) adds this much to each k6 counter: the flow is flagged
# transport_error and unexpected_status (two correctness failures) and ends.
EXCUSED_COUNTERS = {
    "http_req_failed": ("passes", 1),
    "wr_mq_failover_transport_error_total": ("count", 1),
    "wr_mq_failover_unexpected_status_total": ("count", 1),
    "wr_mq_failover_incomplete_total": ("count", 1),
    "wr_mq_failover_correctness_failure_total": ("count", 2),
}
# A poll that dies on the wire is re-sent once (k6 retry); the failed try has its
# own frame (classification RETRIED) and adds only to http_req_failed: the flow
# is not flagged and goes on with the retry's answer.
RETRIED = kongverdict.RETRIED
RETRIED_COUNTERS = {"http_req_failed": 1}
FINAL_STATS_FILE = "backend-stats-final.json"
OK_K6_EXIT_CODES = (0, 99)  # 99 = thresholds crossed, analysed from the summary


def _read_json(path, default=None):
    try:
        with open(path) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def read_events(path):
    events = []
    try:
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if line:
                    events.append(json.loads(line))
    except OSError:
        pass
    return events


def read_k6_summary(path):
    """The handleSummary data block k6 printed at the end of k6.log."""
    try:
        with open(path, errors="replace") as fh:
            text = fh.read()
    except OSError:
        return None
    a, b = text.rfind(SUMMARY_START), text.rfind(SUMMARY_END)
    if a < 0 or b < a:
        return None
    try:
        return json.loads(text[a + len(SUMMARY_START):b])
    except ValueError:
        return None


def k6_metric(summary, name, key="count"):
    m = (summary or {}).get("metrics", {}).get(name)
    if not m:
        return None
    return m.get("values", {}).get(key)


def failed_thresholds(summary):
    out = []
    for name, m in sorted((summary or {}).get("metrics", {}).items()):
        for expr, res in (m.get("thresholds") or {}).items():
            if not res.get("ok", True):
                out.append((name, expr))
    return out


def read_lease_samples(path):
    """{key_index: {"max", "samples", "na", "max_at_ms", "max_gap_ms"}}"""
    out = {}
    last_ok = {}
    try:
        with open(path) as fh:
            for line in fh:
                parts = line.rstrip("\n").split("\t")
                if len(parts) != 3:
                    continue
                ts, idx, val = int(parts[0]), int(parts[1]), parts[2]
                st = out.setdefault(idx, {"max": None, "samples": 0, "na": 0,
                                          "max_at_ms": None, "max_gap_ms": None})
                if val == "NA":
                    st["na"] += 1
                    continue
                st["samples"] += 1
                if idx in last_ok:
                    gap = ts - last_ok[idx]
                    if st["max_gap_ms"] is None or gap > st["max_gap_ms"]:
                        st["max_gap_ms"] = gap
                last_ok[idx] = ts
                v = int(val)
                if st["max"] is None or v > st["max"]:
                    st["max"], st["max_at_ms"] = v, ts
    except OSError:
        pass
    return out


def is_hard_failure(a):
    status = a.get("status") or 0
    if a.get("classification") == "safe_503":
        return False
    return status == 0 or 500 <= status <= 599


def is_lost_entry(a, fault_ms):
    return (a.get("classification") == "token_expired" and fault_ms is not None
            and a["sent_at_unix_ms"] >= fault_ms)


def is_contract_violation(a, fault_ms):
    if is_hard_failure(a) or is_lost_entry(a, fault_ms):
        return False
    return a.get("classification") not in SUCCESS + ("safe_503",)


def position_regressions(attempts):
    """Count position increases between consecutive queued polls of each flow."""
    by_flow = {}
    for a in attempts:
        by_flow.setdefault(a["flow_id"], []).append(a)
    count, examples = 0, []
    for flow_id, rows in by_flow.items():
        rows.sort(key=lambda r: r["attempt"])
        last = None
        for r in rows:
            pos = r.get("position")
            if r.get("classification") != "queued" or pos is None:
                continue
            if last is not None and pos > last:
                count += 1
                if len(examples) < 5:
                    examples.append({"flow_id": flow_id, "from": last, "to": pos,
                                     "attempt": r["attempt"]})
            last = pos
    return count, examples


def _pct(n, d):
    return round(100.0 * n / d, 3) if d else 0.0


def _s(ms):
    return None if ms is None else round(ms / 1000.0, 3)


def _example(a):
    return {"status": a["status"], "classification": a["classification"],
            "validation_error": a.get("validation_error"), "flow_id": a["flow_id"],
            "path": a["path"], "received_at_unix_ms": a["received_at_unix_ms"]}


def route_recovery(attempts, fault_ms, promoted_ms):
    """Per-route recovery.

    Successes count only if SENT at or after the fault start (an answer to a
    request sent earlier proves nothing). A safe 503 counts for
    last_safe_503 whenever it was RECEIVED at or after the fault start,
    whatever its send time: a late 503 is still an outage symptom.
    promoted_ms is the earliest possible promotion time (conservative)."""
    post = [a for a in attempts if a["sent_at_unix_ms"] >= fault_ms]
    r = {"requests_after_fault": len(post)}
    last_503 = max((a["received_at_unix_ms"] for a in attempts
                    if a["classification"] == "safe_503"
                    and a["received_at_unix_ms"] >= fault_ms), default=None)
    succ = sorted(a["received_at_unix_ms"] for a in post if a["classification"] in SUCCESS)
    first_ok = succ[0] if succ else None
    after = [t for t in succ if last_503 is None or t > last_503]
    stable = after[0] if after else None
    r["last_safe_503_ms"] = last_503
    r["first_success_after_fault_ms"] = first_ok
    r["first_success_after_last_safe_503_ms"] = stable
    r["last_safe_503_s"] = _s(None if last_503 is None else last_503 - fault_ms)
    r["first_success_after_fault_s"] = _s(None if first_ok is None else first_ok - fault_ms)
    r["first_success_after_last_safe_503_s"] = _s(
        None if stable is None else stable - fault_ms)
    r["recovered"] = stable is not None
    r["recovery_after_promotion_s"] = None
    if stable is not None and promoted_ms is not None:
        r["recovery_after_promotion_s"] = _s(max(0, stable - promoted_ms))
    return r


def group_metrics(attempts, flows, ctx, route_rows):
    fault_ms, window_end = ctx["fault_ms"], ctx["window_end_ms"]
    m = {"requests": len(attempts), "flows": len(flows), "routes": len(route_rows)}
    status, classes = {}, {}
    for a in attempts:
        status[str(a.get("status"))] = status.get(str(a.get("status")), 0) + 1
        classes[a["classification"]] = classes.get(a["classification"], 0) + 1
    m["status_counts"] = dict(sorted(status.items()))
    m["classification_counts"] = dict(sorted(classes.items()))
    safe = [a for a in attempts if a["classification"] == "safe_503"]
    m["safe_503"] = len(safe)
    m["safe_503_pct"] = _pct(len(safe), len(attempts))
    excused = ctx.get("excused") or set()
    is_excused = lambda a: (a["flow_id"], a["attempt"]) in excused  # noqa: E731
    excused_flows = {fid for fid, _ in excused}
    hard = [a for a in attempts if is_hard_failure(a) and not is_excused(a)]
    m["excused_transport_errors"] = sum(1 for a in attempts if is_excused(a))
    m["hard_failures"] = len(hard)
    m["hard_failure_examples"] = [_example(a) for a in hard[:5]]
    viol = [a for a in attempts if is_contract_violation(a, fault_ms)]
    m["contract_violations"] = len(viol)
    m["contract_violation_examples"] = [_example(a) for a in viol[:5]]
    lost = [a for a in attempts if is_lost_entry(a, fault_ms)]
    m["lost_queue_entries"] = len(lost)
    lat = [a["received_at_unix_ms"] - a["sent_at_unix_ms"] for a in attempts]
    m["max_latency_ms"] = max(lat) if lat else None
    regs, reg_examples = position_regressions(attempts)
    m["position_regressions"] = regs
    m["position_regression_examples"] = reg_examples
    m["flow_frame_position_regressions"] = sum(f.get("position_regressions") or 0
                                               for f in flows)
    outcomes = {}
    for f in flows:
        outcomes[f["outcome"]] = outcomes.get(f["outcome"], 0) + 1
    m["flow_outcomes"] = dict(sorted(outcomes.items()))
    lost_flows = {a["flow_id"] for a in lost}
    deadline_flows = [f for f in flows if f["outcome"] == DEADLINE_OUTCOME]
    m["flows_deadline_exceeded"] = len(deadline_flows)
    m["flows_deadline_exceeded_pct"] = _pct(len(deadline_flows), len(flows))
    bad_flows = [f for f in flows if f["outcome"] not in OK_FLOW_OUTCOMES
                 and f["outcome"] != DEADLINE_OUTCOME
                 and not (f["outcome"] == "token_expired" and f["flow_id"] in lost_flows)
                 and not (f["outcome"] == "transport_error" and f["flow_id"] in excused_flows)]
    m["failed_flows"] = len(bad_flows)
    m["failed_flow_examples"] = [{"flow_id": f["flow_id"], "outcome": f["outcome"],
                                  "path": f["path"]} for f in bad_flows[:5]]
    m["flows_without_terminal_frame"] = len(
        {a["flow_id"] for a in attempts} - {f["flow_id"] for f in flows})

    # Admitted throughput before the fault and after recovery (reported).
    split, after_ref, load_end = ctx["split_ms"], ctx["after_ref_ms"], ctx["load_end_ms"]
    load_start = ctx["load_start_ms"]
    worst = max((r["first_success_after_last_safe_503_ms"] or 0 for r in route_rows),
                default=0)
    after_start = max(after_ref or 0, worst)
    adm = [a["received_at_unix_ms"] for a in attempts if a["classification"] == "admitted"]

    def rate(lo, hi):
        if lo is None or hi is None or hi <= lo:
            return None
        return round(sum(1 for t in adm if lo <= t < hi) * 1000.0 / (hi - lo), 2)
    m["admitted_per_s_before_fault"] = rate(load_start, split)
    m["admitted_per_s_after_recovery"] = rate(after_start, load_end)

    keys = ("requests_in_fault_window", "safe_503_in_fault_window",
            "safe_503_in_fault_window_pct", "last_safe_503_s",
            "first_success_after_fault_s", "first_success_after_last_safe_503_s",
            "recovery_after_promotion_s", "worst_route", "max_latency_in_fault_window_ms")
    for k in keys:
        m[k] = None
    if fault_ms is None:
        return m
    # claim_pending 503s of flows whose claimed request was killed are expected
    # until the lease expires: info, and out of the fault-window 503 rate.
    killed = ctx.get("killed_claim_503") or set()
    m["killed_claim_503"] = sum(1 for a in attempts if (a["flow_id"], a["attempt"]) in killed)
    # Of those, the ones whose reason is the outage reason (inferred, not exact:
    # see kongverdict.INEXACT_CLAIM_REASON). A real storage 503 could hide here.
    m["killed_claim_503_inexact_reason"] = sum(
        1 for a in attempts if (a["flow_id"], a["attempt"]) in killed
        and kongverdict.inexact_claim_reason(a))
    in_win = [a for a in attempts if a["received_at_unix_ms"] >= fault_ms
              and a["sent_at_unix_ms"] <= window_end
              and (a["flow_id"], a["attempt"]) not in killed]
    m["requests_in_fault_window"] = len(in_win)
    m["safe_503_in_fault_window"] = sum(1 for a in in_win if a["classification"] == "safe_503")
    m["safe_503_in_fault_window_pct"] = _pct(m["safe_503_in_fault_window"], len(in_win))
    win_lat = [a["received_at_unix_ms"] - a["sent_at_unix_ms"] for a in in_win]
    m["max_latency_in_fault_window_ms"] = max(win_lat) if win_lat else None
    vals = lambda k: [r[k] for r in route_rows if r[k] is not None]  # noqa: E731
    m["last_safe_503_s"] = max(vals("last_safe_503_s"), default=None)
    m["first_success_after_fault_s"] = min(vals("first_success_after_fault_s"), default=None)
    m["first_success_after_last_safe_503_s"] = max(
        vals("first_success_after_last_safe_503_s"), default=None)
    recs = [(r["recovery_after_promotion_s"], r["index"]) for r in route_rows
            if r["recovery_after_promotion_s"] is not None]
    if recs:
        m["recovery_after_promotion_s"], m["worst_route"] = max(recs)
    return m


def verify_run(run_dir, budget_s=None, write=True):
    params = _read_json(os.path.join(run_dir, "params.json"), {})
    routes = _read_json(os.path.join(run_dir, "routes.json"), [])
    events = read_events(os.path.join(run_dir, "events.ndjson"))
    k6_log = os.path.join(run_dir, "k6.log")
    parsed = frames.parse_file(k6_log) if os.path.exists(k6_log) else \
        {"attempts": [], "flows": [], "errors": ["k6.log missing"], "accounting": None}
    k6sum = read_k6_summary(k6_log)
    # Only the snapshot the orchestrator fetched after k6 ended counts; the
    # "before" probe leaves a different file (backend-stats.json).
    stats = _read_json(os.path.join(run_dir, FINAL_STATS_FILE))
    leases = read_lease_samples(os.path.join(run_dir, "lease-samples.tsv"))
    scenario = params.get("SCENARIO", "none")
    limit = params.get("LIMIT")
    min_req = int(params.get("MIN_REQUESTS_PER_ROUTE", 20))
    min_lease = int(params.get("MIN_LEASE_SAMPLES", 20))
    drop_tol = float(params.get("DROPPED_TOLERANCE_PCT", 0.5))
    max_deadline_pct = float(params.get("MAX_DEADLINE_FLOWS_PCT", 0))
    max_drift = float(params.get("MAX_CLOCK_DRIFT_MS", 250))
    if budget_s is None:
        budget_s = float(params.get("RECOVERY_BUDGET_S", 10))
    k6_rc = None
    try:
        with open(os.path.join(run_dir, "k6-exit-code")) as fh:
            k6_rc = int(fh.read().strip())
    except (OSError, ValueError):
        pass
    failures, warnings = [], []

    ev = {}
    clocks = {}
    backend_before = None
    for e in events:
        ev.setdefault(e["event"], e)
        if e["event"] == "clock":
            clocks[e.get("phase", "before")] = e
        if e["event"] == "backend_identity" and e.get("phase") == "before":
            backend_before = e
    target = ev.get("target_selected", {})
    affected = set(target.get("affected_routes", []))
    applied = ev.get("fault_applied", {})
    fault_ms = applied.get("command_started_ms", applied.get("ts_ms"))
    promoted = ev.get("replica_promoted", {})
    promoted_ms = promoted.get("ts_ms")  # latest bound: when it was observed
    # Earliest bound: the start of the poll that preceded the positive
    # observation (the promotion happened after that). Gates use it.
    if promoted_ms is None:
        promoted_early_ms = None
    elif promoted.get("prev_poll_started_ms") is not None:
        promoted_early_ms = promoted["prev_poll_started_ms"]
    else:
        promoted_early_ms = promoted_ms - (promoted.get("uncertainty_ms") or 0)
    removed = ev.get("fault_removed", {})
    removed_ms = removed.get("command_started_ms", removed.get("ts_ms"))
    healthy_ms = ev.get("topology_healthy", {}).get("ts_ms")
    attempts, flows = parsed["attempts"], parsed["flows"]
    load_start = min((a["sent_at_unix_ms"] for a in attempts), default=None)
    end_ms = max((a["received_at_unix_ms"] for a in attempts), default=None)
    load_end = None if load_start is None else \
        load_start + int(params.get("DURATION_S", 0)) * 1000
    window_end = healthy_ms or removed_ms or end_ms
    if fault_ms is not None and window_end is None:
        window_end = fault_ms
    if scenario == "none" or fault_ms is None:
        split = None if load_start is None else (load_start + load_end) // 2
        after_ref = split
    else:
        split = fault_ms
        after_ref = healthy_ms or (removed.get("ts_ms") if removed else None)
    kong = scenario in kongverdict.SCENARIOS
    excused = set()
    if kong and fault_ms is not None:
        # Requests caught on a killed / frozen Kong worker end as transport
        # errors; excused by time window only (kongverdict.excused_transport).
        recovered_ms = removed.get("ts_ms") or fault_ms + 5000
        excused = kongverdict.excused_transport(
            attempts, fault_ms, recovered_ms + kongverdict.BLACKOUT_MARGIN_MS, recovered_ms)
    ctx = {"fault_ms": fault_ms, "window_end_ms": window_end, "split_ms": split,
           "after_ref_ms": after_ref, "load_start_ms": load_start, "load_end_ms": load_end,
           "excused": excused}

    orphans = []
    if fault_ms is not None:
        orphans = kongverdict.orphaned_admissions(
            kongverdict.read_hits(os.path.join(run_dir, "backend-hits.ndjson")),
            attempts, int(kongverdict.lease_ttl_s(params) * 1000), fault_ms,
            (removed.get("ts_ms") or fault_ms + 5000) + kongverdict.BLACKOUT_MARGIN_MS)
    ctx["killed_claim_503"] = set()
    if scenario in kongverdict.KILLED_CLAIM_SCENARIOS and fault_ms is not None:
        ctx["killed_claim_503"] = kongverdict.killed_claim_503s(
            attempts, kongverdict.read_hits(os.path.join(run_dir, "backend-hits.ndjson")),
            excused, fault_ms, int(kongverdict.lease_ttl_s(params) * 1000))
    orphans_by_route = {}
    for o in orphans:
        orphans_by_route[o["route"]] = orphans_by_route.get(o["route"], 0) + 1

    path_index = {r["path"]: r["index"] for r in routes}
    by_route = {r["index"]: ([], []) for r in routes}
    for a in attempts:
        if a["path"] in path_index:
            by_route[path_index[a["path"]]][0].append(a)
    for f in flows:
        if f["path"] in path_index:
            by_route[path_index[f["path"]]][1].append(f)

    backend_routes = (stats or {}).get("routes", {})
    route_rows = []
    for r in routes:
        ra, _ = by_route[r["index"]]
        b = backend_routes.get(r["path"], {})
        lease = leases.get(r["index"] - 1, {})
        row = {
            "index": r["index"], "path": r["path"],
            "group": "affected" if r["index"] in affected else "unaffected",
            "slot": r["slot"], "limit": limit, "requests": len(ra),
            "requests_before_fault": sum(1 for a in ra if split is not None
                                         and a["sent_at_unix_ms"] < split),
            "requests_after_recovery": sum(1 for a in ra if after_ref is not None
                                           and a["sent_at_unix_ms"] >= after_ref),
            "backend_max_active": b.get("max_active"),
            "backend_started": b.get("started"),
            "backend_completed": b.get("completed"),
            "orphaned_admissions": min(orphans_by_route.get(r["path"], 0),
                                       b.get("duplicate_hits", 0)),
            "duplicate_hits": b.get("duplicate_hits", 0)
            - min(orphans_by_route.get(r["path"], 0), b.get("duplicate_hits", 0)),
            "duplicate_examples": [c for c in b.get("duplicate_examples", [])
                                   if not c.startswith(SMOKE_PREFIX)
                                   and not any(o["flow_id"] == c and o["route"] == r["path"]
                                               for o in orphans)],
            "lease_max": lease.get("max"),
            "lease_samples": lease.get("samples", 0),
            "lease_samples_na": lease.get("na", 0),
            "lease_max_gap_ms": lease.get("max_gap_ms"),
        }
        if fault_ms is not None:
            row.update(route_recovery(ra, fault_ms, promoted_early_ms))
        else:
            row.update({"requests_after_fault": None, "recovered": None,
                        "recovery_after_promotion_s": None,
                        "first_success_after_last_safe_503_ms": None})
        route_rows.append(row)

        if row["requests_before_fault"] < min_req:
            failures.append("load: %s had %d requests before the fault (< %d)"
                            % (r["path"], row["requests_before_fault"], min_req))
        if row["requests_after_recovery"] < min_req:
            failures.append("load: %s had %d requests after recovery (< %d)"
                            % (r["path"], row["requests_after_recovery"], min_req))
        if limit is not None and row["backend_max_active"] is not None \
                and row["backend_max_active"] > limit:
            failures.append("over-limit at backend on %s: max_active %d > limit %d"
                            % (r["path"], row["backend_max_active"], limit))
        if limit is not None and row["lease_max"] is not None and row["lease_max"] > limit:
            failures.append("over-limit in Redis on %s: %d live leases > limit %d"
                            % (r["path"], row["lease_max"], limit))
        if row["lease_samples"] < min_lease:
            failures.append("lease oracle: %s has %d valid samples (< %d)"
                            % (r["path"], row["lease_samples"], min_lease))
        if row["duplicate_hits"]:
            failures.append("duplicate upstream hits on %s: %d"
                            % (r["path"], row["duplicate_hits"]))
        if fault_ms is not None and row["requests_after_fault"] and not row["recovered"]:
            failures.append("%s never succeeded after its last safe 503" % r["path"])

    groups = {}
    for name in ("affected", "unaffected"):
        rows = [x for x in route_rows if x["group"] == name]
        ga = [a for x in rows for a in by_route[x["index"]][0]]
        gf = [f for x in rows for f in by_route[x["index"]][1]]
        groups[name] = group_metrics(ga, gf, ctx, rows)

    drift = None
    if "before" in clocks and "after" in clocks:
        drift = round(clocks["after"]["offset_ms"] - clocks["before"]["offset_ms"], 1)
    summary = {
        "schema": "wr-rig-summary.v2",
        "run_id": params.get("RUN_ID"),
        "scenario": scenario,
        "params": {k: v for k, v in params.items() if k not in ("RUN_ID", "PROJECT")},
        "events": {
            "fault_applied_ms": fault_ms,
            "fault_apply_end_ms": applied.get("ts_ms"),
            "fault_apply_duration_s": _s(None if not applied or fault_ms is None
                                         else applied["ts_ms"] - fault_ms),
            "replica_promoted_ms": promoted_ms,
            "fault_removed_ms": removed_ms,
            "topology_healthy_ms": healthy_ms,
            "promotion_s": _s(None if fault_ms is None or promoted_ms is None
                              else promoted_ms - fault_ms),
            "promotion_earliest_s": _s(None if fault_ms is None or promoted_early_ms is None
                                       else promoted_early_ms - fault_ms),
            "promotion_latest_s": _s(None if fault_ms is None or promoted_ms is None
                                     else promoted_ms - fault_ms),
            "promotion_uncertainty_s": _s(promoted.get("uncertainty_ms")),
            "promotion_after_restore_s": _s(
                None if fault_ms is None or "replica_promoted_after_restore" not in ev
                else ev["replica_promoted_after_restore"]["ts_ms"] - fault_ms),
            "fault_removed_s": _s(None if fault_ms is None or removed_ms is None
                                  else removed_ms - fault_ms),
            "topology_healthy_s": _s(None if fault_ms is None or healthy_ms is None
                                     else healthy_ms - fault_ms),
            "target": {k: target.get(k) for k in ("fault_route", "slot", "target_ip",
                                                   "target_container", "observers")},
            "affected_routes": sorted(affected),
            "unaffected_routes": sorted(target.get("unaffected_routes", [])),
            "errors": [e.get("detail") for e in events if e["event"] == "error"],
        },
        "clock": {"offset_before_ms": clocks.get("before", {}).get("offset_ms"),
                  "offset_after_ms": clocks.get("after", {}).get("offset_ms"),
                  "drift_ms": drift,
                  "rtt_ms": clocks.get("before", {}).get("rtt_ms")},
        "groups": groups,
        "routes": route_rows,
        "orphaned_admissions": {"count": len(orphans), "flows": orphans},
    }

    # -- k6 load validity and frame integrity ------------------------------
    scheduled = int(params.get("RATE", 0)) * int(params.get("DURATION_S", 0))
    dropped = k6_metric(k6sum, "dropped_iterations") or 0
    lost_total = sum(g["lost_queue_entries"] for g in groups.values())
    deadline_total = sum(1 for f in flows if f["outcome"] == DEADLINE_OUTCOME)
    failed_thr = failed_thresholds(k6sum)
    excused_retried = sum(1 for a in attempts if a["classification"] == RETRIED
                          and (a["flow_id"], a["attempt"]) in excused)
    unexplained_thr = []
    for name, expr in failed_thr:
        if name in TOLERATED_THRESHOLDS:
            continue
        field = LOST_ENTRY_THRESHOLDS.get(name, "count")
        explained = (lost_total if name in LOST_ENTRY_THRESHOLDS else 0) + \
            (deadline_total if name in DEADLINE_THRESHOLDS else 0)
        if name in EXCUSED_COUNTERS or name in RETRIED_COUNTERS:
            explained += excused_retried * RETRIED_COUNTERS.get(name, 0) + \
                (len(excused) - excused_retried) * EXCUSED_COUNTERS.get(name, ("", 0))[1]
        if explained:
            # Explained only when k6's count EQUALS what the frames show; a
            # missing count is unknown, not zero.
            v = k6_metric(k6sum, name, field)
            if v is not None and v == explained:
                continue
        unexplained_thr.append("%s %s" % (name, expr))
    k6_requests = k6_metric(k6sum, "wr_mq_failover_requests_total")
    k6_started = k6_metric(k6sum, "wr_mq_failover_flow_started_total")
    k6_terminal = k6_metric(k6sum, "wr_mq_failover_flow_terminal_total")
    summary["k6"] = {
        "exit_code": k6_rc,
        "summary_found": k6sum is not None,
        "attempt_frames": len(attempts), "flow_frames": len(flows),
        "requests_counter": k6_requests, "flows_started": k6_started,
        "flows_terminal": k6_terminal,
        "flows_deadline_exceeded": deadline_total,
        "scheduled_iterations": scheduled, "dropped_iterations": dropped,
        "dropped_pct": _pct(dropped, scheduled),
        "failed_thresholds": ["%s %s" % t for t in failed_thr],
        "unexplained_failed_thresholds": unexplained_thr,
        "frame_errors": len(parsed["errors"]),
        "frame_error_examples": parsed["errors"][:5],
        "accounting": parsed["accounting"],
    }
    if k6_rc is None:
        failures.append("k6 exit code not recorded")
    elif k6_rc not in OK_K6_EXIT_CODES:
        failures.append("k6 exited with code %d (only 0 or 99 are acceptable)" % k6_rc)
    if k6sum is None:
        failures.append("k6 end-of-test summary missing (k6 did not finish)")
    else:
        if summary["k6"]["dropped_pct"] > drop_tol:
            failures.append("load: k6 dropped %d of %d iterations (%.2f%% > %.2f%%)"
                            % (dropped, scheduled, summary["k6"]["dropped_pct"], drop_tol))
        if unexplained_thr:
            failures.append("k6 thresholds failed: %s" % ", ".join(unexplained_thr))
        if k6_requests != len(attempts):
            failures.append("frames: %d attempt frames but k6 counted %s requests"
                            % (len(attempts), k6_requests))
        if k6_terminal != len(flows) or k6_started != k6_terminal:
            failures.append("frames: %d flow frames, k6 started %s / terminal %s flows"
                            % (len(flows), k6_started, k6_terminal))
    if parsed["errors"]:
        failures.append("frames: %d parse errors (%s)"
                        % (len(parsed["errors"]), parsed["errors"][0]))
    if not attempts:
        failures.append("no k6 attempt frames parsed")

    # -- backend oracle ----------------------------------------------------
    if stats is None:
        failures.append("backend final stats missing (no concurrency oracle; "
                        "the snapshot taken after k6 ended could not be fetched)")
    else:
        if not stats.get("final"):
            failures.append("backend stats are not marked as the final snapshot")
        taken = stats.get("taken_at_unix_ms")
        if not isinstance(taken, (int, float)) or isinstance(taken, bool):
            failures.append("backend final stats carry no taken_at_unix_ms timestamp")
        elif end_ms is not None and taken < end_ms:
            failures.append("backend final stats are stale: taken %d ms before the "
                            "last k6 response" % (end_ms - taken))
        if backend_before is None or backend_before.get("started_at_unix_ms") is None:
            failures.append("backend identity before the load not recorded")
        elif (stats.get("started_at_unix_ms"), stats.get("pid")) != \
                (backend_before["started_at_unix_ms"], backend_before.get("pid")):
            failures.append("backend restarted during the run (oracle counters reset)")
        if stats.get("missing_client_id"):
            failures.append("%d upstream hits without X-Client-ID (duplicate check blind)"
                            % stats["missing_client_id"])

    # -- backend / k6 consistency: every admitted (200) answer reached upstream
    for row in route_rows:
        if row["backend_started"] is None:
            if stats is not None:
                failures.append("backend final stats have no started counter for %s"
                                % row["path"])
            continue
        adm = sum(1 for a in by_route[row["index"]][0]
                  if a["classification"] == "admitted" and a.get("status") == 200)
        if row["backend_started"] < adm:
            failures.append("backend stats inconsistent on %s: started %d < %d admitted "
                            "responses recorded by k6" % (row["path"], row["backend_started"], adm))

    # -- correctness per group ---------------------------------------------
    for name, g in groups.items():
        if g["hard_failures"]:
            failures.append("%d hard failures in %s routes" % (g["hard_failures"], name))
        if g["contract_violations"]:
            failures.append("%d contract violations in %s routes (e.g. %s)"
                            % (g["contract_violations"], name,
                               g["contract_violation_examples"][0]["classification"]))
        if g["failed_flows"]:
            failures.append("%d flows in %s routes ended %s"
                            % (g["failed_flows"], name,
                               sorted({x["outcome"] for x in g["failed_flow_examples"]})))
        if g["flows_deadline_exceeded"]:
            warnings.append("%d flows in %s routes exceeded the flow deadline"
                            % (g["flows_deadline_exceeded"], name))
        if g["flows_without_terminal_frame"]:
            failures.append("frames: %d flows in %s routes have no terminal frame"
                            % (g["flows_without_terminal_frame"], name))
        if g["position_regressions"] or g["flow_frame_position_regressions"]:
            failures.append("position regressions in %s routes: %d (frames %d)"
                            % (name, g["position_regressions"],
                               g["flow_frame_position_regressions"]))
        if g["lost_queue_entries"]:
            warnings.append("%d lost queue entries (410 after the fault) in %s routes"
                            % (g["lost_queue_entries"], name))

    if deadline_total:
        # Compare unrounded: with a limit of 0 any deadline flow fails.
        pct = _pct(deadline_total, len(flows))
        if 100.0 * deadline_total / len(flows) > max_deadline_pct:
            failures.append("queued flows exceeded the flow deadline (capacity not "
                            "restored): %d of %d flows (%.2f%% > %.2f%%)"
                            % (deadline_total, len(flows), pct, max_deadline_pct))

    # -- events, timing ----------------------------------------------------
    if not target:
        failures.append("missing event target_selected")
    if "before" not in clocks or "after" not in clocks:
        failures.append("clock offset not measured before and after the run")
    elif abs(drift) > max_drift:
        failures.append("clock drift %.1f ms > %.0f ms" % (drift, max_drift))
    if kong and fault_ms is not None and removed_ms is not None and load_start is not None:
        leases_path = os.path.join(run_dir, "lease-samples.tsv")
        if scenario == "kong-kill":
            kf, kw, kinfo = kongverdict.judge_kong_kill(
                attempts, routes, params, fault_ms, load_start, load_end,
                kongverdict.read_lease_series(leases_path),
                kongverdict.read_hits(os.path.join(run_dir, "backend-hits.ndjson")))
        else:
            kf, kw, kinfo = kongverdict.judge_worker_stall(
                attempts, params, fault_ms, removed_ms, load_start, load_end, applied,
                ev.get("worker_recovered", {}), budget_s, routes,
                kongverdict.read_lease_series(leases_path),
                kongverdict.read_hits(os.path.join(run_dir, "backend-hits.ndjson")))
        failures += kf
        warnings += kw
        summary["kong"] = dict(kinfo, excused_transport_errors=len(excused))
    if scenario != "none":
        for name in (kongverdict.REQUIRED_EVENTS[scenario] if kong else FAULT_EVENTS):
            if name not in ev:
                extra = ""
                if name == "replica_promoted" and "replica_promoted_after_restore" in ev:
                    extra = " under fault (promotion seen only after the fault was removed)"
                failures.append("missing event %s%s" % (name, extra))
        for e in summary["events"]["errors"]:
            failures.append("injector error: %s" % e)
        for name, g in groups.items():
            rec = g["recovery_after_promotion_s"]
            if budget_s and rec is not None and rec > budget_s:
                failures.append("%s recovery_after_promotion_s %.3f (route %s) > budget %.1f"
                                % (name, rec, g["worst_route"], budget_s))
    summary["recovery_budget_s"] = budget_s
    summary["verdict"] = "FAIL" if failures else "PASS"
    summary["failures"] = failures
    summary["warnings"] = warnings
    if write:
        with open(os.path.join(run_dir, "summary.json"), "w") as fh:
            json.dump(summary, fh, indent=2, sort_keys=True)
    return summary


def render_text(s):
    e = s["events"]
    lines = ["== wr-rig %s scenario=%s verdict=%s" % (s["run_id"], s["scenario"], s["verdict"]),
             "promotion_s in [%s, %s] fault_removed_s=%s topology_healthy_s=%s affected=%s "
             "clock_drift_ms=%s dropped=%s"
             % (e["promotion_earliest_s"], e["promotion_latest_s"], e["fault_removed_s"],
                e["topology_healthy_s"], e["affected_routes"], s["clock"]["drift_ms"],
                s["k6"]["dropped_iterations"])]
    for name in ("affected", "unaffected"):
        g = s["groups"][name]
        lines.append(
            "%-10s req=%d safe503=%.2f%% win503=%s%% hard=%d viol=%d lost=%d deadline=%d posreg=%d "
            "last503=%s ok_after_last503=%s rec_after_promo=%s(route %s) adm/s=%s->%s"
            % (name, g["requests"], g["safe_503_pct"], g["safe_503_in_fault_window_pct"],
               g["hard_failures"], g["contract_violations"], g["lost_queue_entries"],
               g["flows_deadline_exceeded"], g["position_regressions"], g["last_safe_503_s"],
               g["first_success_after_last_safe_503_s"], g["recovery_after_promotion_s"],
               g["worst_route"], g["admitted_per_s_before_fault"],
               g["admitted_per_s_after_recovery"]))
    lines.append("backend max_active by route: %s (limit %s); lease max: %s" % (
        [r["backend_max_active"] for r in s["routes"]],
        s["params"].get("LIMIT"), [r["lease_max"] for r in s["routes"]]))
    k = s.get("kong")
    if k:
        lines.append("kong: " + json.dumps(
            {n: v for n, v in k.items() if n != "routes"}, sort_keys=True))
    o = s.get("orphaned_admissions") or {}
    if o.get("count"):
        lines.append("info: %d orphaned admissions (excused re-hits): %s" % (
            o["count"], ", ".join(x["flow_id"] for x in o["flows"])))
    for f in s["failures"]:
        lines.append("FAIL: " + f)
    for w in s["warnings"]:
        lines.append("warn: " + w)
    return "\n".join(lines)


COMPARE_KEYS = ("requests", "safe_503_pct", "safe_503_in_fault_window_pct",
                "hard_failures", "contract_violations", "lost_queue_entries",
                "position_regressions", "last_safe_503_s",
                "first_success_after_fault_s", "first_success_after_last_safe_503_s",
                "recovery_after_promotion_s", "max_latency_ms",
                "admitted_per_s_before_fault", "admitted_per_s_after_recovery")


def compare(run_a, run_b):
    """Side-by-side table of two runs' summary.json."""
    a, b = (_read_json(os.path.join(r, "summary.json")) for r in (run_a, run_b))
    rows = [("verdict", a["verdict"], b["verdict"]),
            ("promotion_s", a["events"]["promotion_s"], b["events"]["promotion_s"])]
    for g in ("affected", "unaffected"):
        for k in COMPARE_KEYS:
            rows.append(("%s.%s" % (g, k), a["groups"][g].get(k), b["groups"][g].get(k)))
    rows.append(("max backend_max_active",
                 max((r["backend_max_active"] or 0) for r in a["routes"]),
                 max((r["backend_max_active"] or 0) for r in b["routes"])))
    width = max(len(r[0]) for r in rows)
    lines = ["%-*s  %-14s %s" % (width, "", os.path.basename(run_a.rstrip("/")),
                                  os.path.basename(run_b.rstrip("/")))]
    lines += ["%-*s  %-14s %s" % (width, k, x, y) for k, x, y in rows]
    return "\n".join(lines)


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return 2
    if argv[0] == "--compare" and len(argv) == 3:
        print(compare(argv[1], argv[2]))
        return 0
    budget = None
    if "--budget" in argv:
        i = argv.index("--budget")
        try:
            budget = float(argv[i + 1])
        except (IndexError, ValueError):
            budget = float("nan")
        if not math.isfinite(budget):
            print("verify: --budget needs a finite number of seconds", file=sys.stderr)
            return 2
        argv = argv[:i] + argv[i + 2:]
    s = verify_run(argv[0], budget)
    print(render_text(s))
    return 0 if s["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
