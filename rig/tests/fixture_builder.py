"""Builds synthetic run directories (k6 frames and summary, events, backend
stats, lease samples) for the offline verifier tests. No Docker involved."""
import json
import os

import frames

LIMIT = 2
FAULT = 1_000_000_000_000  # arbitrary epoch ms (fault command start)
ROUTES = [
    {"index": 1, "path": "/rig/q1", "slot": 100},
    {"index": 2, "path": "/rig/q2", "slot": 9000},
]
PARAMS = {"SCENARIO": "pause", "LIMIT": LIMIT, "RECOVERY_BUDGET_S": 10,
          "RUN_ID": "fixture", "RATE": 1, "DURATION_S": 60,
          "MIN_REQUESTS_PER_ROUTE": 1, "MIN_LEASE_SAMPLES": 2,
          "DROPPED_TOLERANCE_PCT": 0.5, "MAX_CLOCK_DRIFT_MS": 250}


def attempt(flow, n, path, sent, recv, status, classification, position=None):
    return {
        "schema_version": 1, "harness": "h", "label": "wr-rig", "run_id": "r",
        "flow_id": flow, "owner": "o-" + path, "path": path,
        "started_at_unix_ms": sent, "terminal_at_unix_ms": None, "attempt": n,
        "received_at_unix_ms": recv, "sent_at_unix_ms": sent, "status": status,
        "classification": classification, "reason": None, "validation_error": None,
        "request_token_fingerprint": None, "response_token_fingerprint": None,
        "effective_token_fingerprint": None,
        "safe_503_contract": None if classification != "safe_503" else {
            "schema_version": "waiting-room.v1", "waiting_room": "true",
            "waiting_room_schema": "waiting-room.v1", "status": "unavailable",
            "reason": "waiting_room_unavailable", "poll_source": "fallback",
            "poll_after_seconds": 1, "retry_after_seconds": 1},
        "token_expiry_contract": None,
        "admission_contract": None if classification != "admitted" else {
            "contract": "c", "path": path, "sleep_seconds": 0.3, "success": True},
        "position": position, "eta_known": None, "eta_mode": None,
        "eta_seconds": None, "display_seconds": None, "queue_seconds": None,
        "processing_hint_seconds": None, "poll_after_seconds": None,
    }


def flow(flow_id, path, outcome="admitted", regressions=0):
    return {
        "schema_version": 3, "harness": "h", "label": "wr-rig", "run_id": "r",
        "failover_mode": "pause", "failover_profile": "rig", "flow_id": flow_id,
        "owner": "o-" + path, "path": path, "distribution": "uniform",
        "outcome": outcome, "status": 200, "started_at_unix_ms": 1,
        "terminal_at_unix_ms": 2, "attempts": 1, "queued_polls": 0,
        "safe_503_count": 0,
        "safe_503_reasons": {"background_coordinator_unavailable": 0,
                             "waiting_room_unavailable": 0,
                             "claim_pending": 0},
        "terminal_token_fingerprint": None, "token_received": False,
        "token_refreshes": 0, "position_regressions": regressions,
        "unexplained_display_increases": 0, "display_increase_on_position_drop": 0,
        "eta_increase_on_position_drop": 0,
        "unexplained_display_increase_on_position_drop": 0, "display_below_eta": 0,
        "display_below_eta_near_head": 0,
        "correctness": {k: 0 for k in frames.NESTED["F"]["correctness"]},
        "timeline_complete": True,
    }


def healthy_attempts():
    """Pass-shaped traffic: route 1 (affected) 503s during the fault and
    recovers 2.3 s after promotion; route 2 is untouched. Both routes carry
    traffic before the fault and after topology_healthy (+37 s)."""
    a = []
    # Before the fault: one queued flow with 3 -> 2 -> 1, one direct admission.
    a.append(attempt("f1", 1, "/rig/q1", FAULT - 5000, FAULT - 4990, 429, "queued", 3))
    a.append(attempt("f1", 2, "/rig/q1", FAULT - 4000, FAULT - 3990, 429, "queued", 2))
    a.append(attempt("f1", 3, "/rig/q1", FAULT - 3000, FAULT - 2990, 429, "queued", 1))
    a.append(attempt("f1", 4, "/rig/q1", FAULT - 2000, FAULT - 1700, 200, "admitted"))
    a.append(attempt("f2", 1, "/rig/q2", FAULT - 2000, FAULT - 1700, 200, "admitted"))
    # During the fault: affected route answers safe 503 until +7 s.
    for i, t in enumerate(range(500, 7500, 1000)):
        a.append(attempt("f3", i + 1, "/rig/q1", FAULT + t, FAULT + t + 500, 503, "safe_503"))
    a.append(attempt("f3", 8, "/rig/q1", FAULT + 7600, FAULT + 7900, 200, "admitted"))
    a.append(attempt("f4", 1, "/rig/q2", FAULT + 3000, FAULT + 3300, 200, "admitted"))
    # After recovery.
    a.append(attempt("f5", 1, "/rig/q1", FAULT + 40000, FAULT + 40300, 200, "admitted"))
    a.append(attempt("f6", 1, "/rig/q2", FAULT + 40000, FAULT + 40300, 200, "admitted"))
    return a


def default_events():
    return [
        {"event": "clock", "phase": "before", "ts_ms": FAULT - 9000,
         "offset_ms": 600.0, "rtt_ms": 40.0},
        {"event": "backend_identity", "phase": "before", "ts_ms": None,
         "started_at_unix_ms": 1, "pid": 7},
        {"event": "target_selected", "ts_ms": FAULT - 9000, "fault_route": 1,
         "slot": 100, "target_ip": "10.0.0.1", "target_container": "c",
         "affected_routes": [1], "unaffected_routes": [2]},
        {"event": "fault_applied", "ts_ms": FAULT + 50, "command_started_ms": FAULT},
        {"event": "replica_promoted", "ts_ms": FAULT + 5600, "uncertainty_ms": 300},
        {"event": "fault_removed", "ts_ms": FAULT + 35050,
         "command_started_ms": FAULT + 35000},
        {"event": "topology_healthy", "ts_ms": FAULT + 37000},
        {"event": "clock", "phase": "after", "ts_ms": FAULT + 99000,
         "offset_ms": 610.0, "rtt_ms": 40.0},
    ]


def k6_summary(n_attempts, n_flows, dropped=0, failed=()):
    """Minimal handleSummary data with the counters the verifier reads."""
    metrics = {
        "wr_mq_failover_requests_total": {"values": {"count": n_attempts}},
        "wr_mq_failover_flow_started_total": {"values": {"count": n_flows}},
        "wr_mq_failover_flow_terminal_total": {"values": {"count": n_flows}},
        "dropped_iterations": {"values": {"count": dropped}},
    }
    for name, values in failed:
        metrics.setdefault(name, {"values": {}})
        metrics[name]["values"].update(values)
        metrics[name]["thresholds"] = {"count<1": {"ok": False}}
    return {"metrics": metrics}


def write_run(tmp, attempts=None, flows=None, events=None, stats=None,
              lease_rows=None, scenario="pause", summary=None, params=None,
              drop_lines=None, k6_rc=0):
    attempts = healthy_attempts() if attempts is None else attempts
    if flows is None:
        flows = [flow(f, p) for f, p in sorted({(x["flow_id"], x["path"]) for x in attempts})]
    if events is None:
        events = default_events()
    if stats is None:
        stats = {"started_at_unix_ms": 1, "pid": 7, "missing_client_id": 0,
                 "final": True,
                 "routes": {r["path"]: {"max_active": LIMIT, "started": 10,
                                        "completed": 10, "duplicate_hits": 0,
                                        "duplicate_examples": []} for r in ROUTES}}
    if isinstance(stats, dict):
        # Complete snapshot by default; None removes a field (stored as null).
        stats.setdefault("taken_at_unix_ms", FAULT + 99000)
        for r in ROUTES:
            stats.get("routes", {}).get(r["path"], {}).setdefault("started", 10)
    if lease_rows is None:
        lease_rows = ["%d\t0\t2" % FAULT, "%d\t1\t1" % FAULT, "%d\t0\tNA" % (FAULT + 1),
                      "%d\t0\t1" % (FAULT + 900), "%d\t1\t0" % (FAULT + 500)]
    if summary is None:
        summary = k6_summary(len(attempts), len(flows))
    os.makedirs(tmp, exist_ok=True)
    p = dict(PARAMS, SCENARIO=scenario)
    p.update(params or {})
    with open(os.path.join(tmp, "params.json"), "w") as fh:
        json.dump(p, fh)
    with open(os.path.join(tmp, "routes.json"), "w") as fh:
        json.dump(ROUTES, fh)
    with open(os.path.join(tmp, "events.ndjson"), "w") as fh:
        for e in events:
            fh.write(json.dumps(e) + "\n")
    lines = ["unrelated k6 line"]
    for row in attempts:
        lines += frames.encode_frame("A", row)
    for row in flows:
        lines += frames.encode_frame("F", row)
    if drop_lines:
        lines = [ln for i, ln in enumerate(lines) if i not in drop_lines]
    if summary is not False:
        lines += ["###K6_SUMMARY_JSON_START###", json.dumps(summary, indent=2),
                  "###K6_SUMMARY_JSON_END###"]
    with open(os.path.join(tmp, "k6.log"), "w") as fh:
        fh.write("\n".join(lines) + "\n")
    if stats is not False:
        with open(os.path.join(tmp, "backend-stats-final.json"), "w") as fh:
            json.dump(stats, fh)
    if k6_rc is not None:
        with open(os.path.join(tmp, "k6-exit-code"), "w") as fh:
            fh.write("%s\n" % k6_rc)
    with open(os.path.join(tmp, "lease-samples.tsv"), "w") as fh:
        fh.write("\n".join(lease_rows) + "\n")
    return tmp
