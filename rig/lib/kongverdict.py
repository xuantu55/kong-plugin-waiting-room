"""Verdict rules for the Kong-side scenarios of the k8s rig (kong-kill,
worker-stall). Pure functions: rig/lib/verify.py feeds them the parsed run.

kong-kill     SIGKILL of every nginx worker while requests hold slots, so their
              releases never run. Capacity must be back within lease_ttl + 10 s
              of the kill and the leaked leases must expire.
worker-stall  SIGSTOP of one nginx worker (worker 0, the one the plugin elects
              as background coordinator) for HOLD_S, then SIGCONT. The other
              workers must keep admitting without a pod-wide 503 burst and the
              stalled worker must run again after SIGCONT.

Both scenarios scramble requests that sit on a dying or frozen worker: those
end as transport errors (status 0). They are excused by time window only (see
excused_transport); every other hard failure still fails the run.
"""
import bisect
import math
import json
import os

SCENARIOS = ("kong-kill", "worker-stall")
REQUIRED_EVENTS = {
    "kong-kill": ("fault_applied", "fault_removed"),
    "worker-stall": ("fault_applied", "fault_removed", "worker_recovered"),
}

LEASE_TTL_DEFAULT_S = 30       # plugin default (helpers.DEFAULT_LEASE_TTL)
CAPACITY_EXTRA_S = 10          # kong-kill: capacity back within lease_ttl + this
WARMUP_MS = 5000               # ignored at the start of the load for baselines
WINDOW_MS = 10000              # capacity window
STEP_MS = 1000
FRAC_ROUTE = 0.8               # per-route admitted/s vs its own baseline
FRAC_TOTAL = 0.9               # all routes together
BLACKOUT_MARGIN_MS = 1000      # excusal window extends this far past the fault end
LEAK_GRACE_MS = 300            # backend-active tolerance around lease take/release
LEAK_MARGIN_MS = 2000          # leaks must be gone this long after fault + lease_ttl
LEAK_SUSTAIN_MS = 3000         # a lingering excess lease must last this long to count
LEAK_GAP_MS = 2000             # a gap between valid samples longer than this ends a run
ROUTE_MIN_EXPECTED = 5         # per-route stall check needs this many expected admissions
STALL_SETTLE_MS = 500          # stall window starts this long after the SIGSTOP
STALL_MIN_RESPONSES = 20
STALL_FLOOR = 0.8              # of the free-slot capacity, see stall_floor_per_s
BACKEND_LATENCY_DEFAULT_MS = 300
RESPONSE_STATUSES = (200, 429, 503)
RETRIED = "transport_retried"  # k6 frame of a poll's failed try that was re-sent once


def _plugin_overrides(params):
    raw = params.get("PLUGIN_CONFIG_OVERRIDES") or ""
    try:
        conf = json.loads(raw) if raw else {}
    except ValueError:
        conf = {}
    return conf if isinstance(conf, dict) else {}


def wire_hint_s(params):
    """The whole-second poll hint the plugin sends a queued client with the
    run's config: the larger of retry_after and adaptive_retry_after_max *
    (1 + jitter), capped below polling_idle_timeout by the safety margin,
    rounded up (Retry-After). Mirrors storage_redis_v7.head_grace."""
    conf = _plugin_overrides(params)

    def num(key, default):
        v = conf.get(key, default)
        return v if isinstance(v, (int, float)) and not isinstance(v, bool) else default
    hint = num("retry_after", 2)
    if conf.get("enable_adaptive_retry_after", True) is not False:
        hint = max(hint, num("adaptive_retry_after_max", 3)
                   * (1 + min(num("adaptive_retry_after_jitter", 0), 0.5)))
    idle = num("polling_idle_timeout", 210)
    if idle > 0:
        margin = num("poll_hint_idle_safety_margin", 0.5)
        if margin <= 0:
            margin = 0.001
        cap = idle - margin
        if cap <= 0:
            cap = idle * 0.5
        if cap > 0 and hint > cap:
            hint = cap
    return math.ceil(hint), idle


def head_grace_s(params):
    """The plugin's head_grace: 3 x the wire hint, at least 10 s, at most
    polling_idle_timeout. A poll hung on a stopped worker blocks the claim
    window for this long."""
    hint, idle = wire_hint_s(params)
    return min(max(10, 3 * hint), idle)


def skip_delay_s(params):
    """Latest time after the stop at which followers can skip a head hung on
    the stopped worker: stale head_grace after its last poll (at or before the
    stop), then one more follower poll (one wire hint)."""
    return head_grace_s(params) + wire_hint_s(params)[0]


def lease_ttl_s(params):
    """lease_ttl the plugin runs with: PLUGIN_CONFIG_OVERRIDES or its default."""
    raw = params.get("PLUGIN_CONFIG_OVERRIDES") or ""
    if raw:
        try:
            ttl = json.loads(raw).get("lease_ttl")
        except (ValueError, AttributeError):
            ttl = None
        if isinstance(ttl, (int, float)) and not isinstance(ttl, bool) and ttl > 0:
            return ttl
    return LEASE_TTL_DEFAULT_S


def lease_at_stop(samples, stop_ms):
    """Live leases of one route at the SIGSTOP: the last valid sample at or before
    it, else the nearest one after it, else None (no samples)."""
    before = [v for t, v in samples if t <= stop_ms]
    if before:
        return before[-1]
    return samples[0][1] if samples else None


def pinned_at_stop(attempts, hits, stop_ms, lo_ms, cont_ms, ttl_ms):
    """{path: [lease expiry ms, sorted]} of leases pinned on the stopped worker.

    A lease is pinned when its request was admitted by the stopped worker: sent
    at or before the SIGSTOP, its backend hit (same flow and route) started
    between the send and the stop (+ LEAK_GRACE_MS for the bytes already on the
    wire) and was still in flight at the stop (ended no earlier than stop -
    LEAK_GRACE_MS), and the client got no answer during the stall (status 0
    after the settle time, or any answer only after SIGCONT). Such a lease
    cannot be released or renewed until SIGCONT, so it holds its slot until it
    expires: hit start + ttl_ms (the lease was taken just before the hit
    started, so the real expiry is at most the proxy hop earlier).

    A hit that ended before the stop is completed, not pinned: its worker had
    the answer and released the lease. The backend ends a hit when it has
    written the answer, also when the stopped worker never reads it, so a hit
    in flight at the stop normally ends before the settle time; only an end
    before the stop itself rules a pin out.

    The lease sampler is not used: it counts live leases per route without an
    owner, and the healthy workers take a freed slot again at once, so a route
    reads "limit live" all through the stall while its leases churn. Only
    frames plus backend hits tell which slots are stuck. A lease taken just
    before the stop whose upstream request had not started yet is missed: the
    floor errs strict, never lenient."""
    starts = {}
    for h in hits or []:
        if h.get("client") and h["end_ms"] >= stop_ms - LEAK_GRACE_MS:
            starts.setdefault((h["route"], h["client"]), []).append(h["start_ms"])
    flows = {}
    for a in attempts:
        if a["sent_at_unix_ms"] > stop_ms:
            continue
        unanswered = a["received_at_unix_ms"] >= cont_ms or \
            ((a.get("status") or 0) == 0 and a["received_at_unix_ms"] >= lo_ms)
        if not unanswered:
            continue
        own = [st for st in starts.get((a["path"], a["flow_id"]), [])
               if a["sent_at_unix_ms"] <= st <= stop_ms + LEAK_GRACE_MS]
        if own:
            # one lease per flow; its earliest hit gives the earliest expiry (strict)
            by_flow = flows.setdefault(a["path"], {})
            by_flow[a["flow_id"]] = min(min(own) + ttl_ms,
                                        by_flow.get(a["flow_id"], float("inf")))
    return {path: sorted(f.values()) for path, f in flows.items()}


def stall_floor_per_s(offered, pinned, limit, latency_ms, lo_ms, hi_ms):
    """Expected least admitted/s over the stall window [lo, hi), per route and summed.

    The stopped worker cannot release or renew the leases its in-flight requests
    hold, so each of those slots stays taken until its lease expires (see
    pinned_at_stop) and is free from then on. The free slots serve at most one
    request per backend latency each. Per route the expectation is the time
    average over the window of

        min(offered rate, (limit - leases still pinned at t) / latency)

    and floor = STALL_FLOOR * the sum over routes. With HOLD_S < lease_ttl no
    pinned lease expires in the window and the average is a single term.

    offered: {path: flows/s}, pinned: {path: [lease expiry ms]}.
    A route with a free slot and offered load always has a floor above 0.
    Returns (floor, {path: expected})."""
    per_route = {}
    for path, rate in offered.items():
        expiries = sorted(e for e in (pinned.get(path) or []) if e > lo_ms)
        cuts = [lo_ms] + [e for e in expiries if e < hi_ms] + [hi_ms]
        acc = 0.0
        for t0, t1 in zip(cuts, cuts[1:]):
            free = max(0, limit - sum(1 for e in expiries if e > t0))
            acc += min(rate, free * 1000.0 / latency_ms) * (t1 - t0)
        per_route[path] = round(acc / (hi_ms - lo_ms), 3) if hi_ms > lo_ms else 0.0
    return round(STALL_FLOOR * sum(per_route.values()), 3), per_route


def _s(ms):
    return None if ms is None else round(ms / 1000.0, 3)


def _pct(n, d):
    return round(100.0 * n / d, 3) if d else 0.0


# -- excusal ------------------------------------------------------------------

def excused_transport(attempts, lo_ms, hi_ms, recovered_ms=None):
    """{(flow_id, attempt)} of status-0 attempts that overlap [lo, hi]: sent at
    or before hi and answered (or timed out) at or after lo. Only transport
    errors are excused; a 5xx or any other bad answer never is.

    recovered_ms: when the respawn / SIGCONT was observed (hi without its
    margin). The failed try of a re-sent poll (transport_retried) is excused
    only when it was in flight across the fault, so it must have been sent at or
    before recovered_ms: a poll sent later started on a running worker."""
    out = set()
    for a in attempts:
        if (a.get("status") or 0) != 0 or a["received_at_unix_ms"] < lo_ms \
                or a["sent_at_unix_ms"] > hi_ms:
            continue
        if a.get("classification") == RETRIED and recovered_ms is not None \
                and a["sent_at_unix_ms"] > recovered_ms:
            continue
        out.add((a["flow_id"], a["attempt"]))
    return out


LEASE_TOLERANCE_MS = 1000     # orphaned admission: re-hit may come this early vs lease expiry
# killed_claim_503s: only kong-kill kills a Kong worker mid-proxy (worker-stall
# freezes one, Redis `kill` kills a Redis node). The plugin answers claim_pending
# with reason waiting_room_unavailable today; a later plugin gives it its own.
KILLED_CLAIM_SCENARIOS = ("kong-kill",)
# waiting_room_unavailable is also the reason of a real storage failure, so a
# killed-claim 503 that carries it is only inferred: verify.py reports those
# apart (killed_claim_503_inexact_reason). Plugin fix 2b gives claim_pending
# its own reason; from then on the reason is exact and INEXACT_CLAIM_REASON can
# leave CLAIM_PENDING_REASONS.
INEXACT_CLAIM_REASON = "waiting_room_unavailable"
CLAIM_PENDING_REASONS = (INEXACT_CLAIM_REASON, "claim_pending")


def orphaned_admissions(hits, attempts, ttl_ms, lo_ms, hi_ms):
    """Second-or-later upstream hits of one flow that are legitimate at-least-once
    re-admissions: the previous hit was in flight across the fault window
    [lo, hi] (started at or before hi, ended at or after lo), the client had no
    2xx answer before this hit, and this hit came no earlier than the previous
    lease could have expired (previous start + ttl - tolerance). Returns a list
    of {route, flow_id, first_start_ms, start_ms}; every other extra hit stays a
    duplicate. hits: backend rows (X-Client-ID == flow_id), or None."""
    if not hits:
        return []
    first_ok = {}
    for a in attempts:
        if 200 <= (a.get("status") or 0) < 300:
            t = a["received_at_unix_ms"]
            if a["flow_id"] not in first_ok or t < first_ok[a["flow_id"]]:
                first_ok[a["flow_id"]] = t
    by_flow = {}
    for h in hits:
        if h.get("client"):
            by_flow.setdefault((h["route"], h["client"]), []).append(h)
    out = []
    for (route, flow_id), rows in by_flow.items():
        rows.sort(key=lambda h: h["start_ms"])
        for prev, cur in zip(rows, rows[1:]):
            overlap = prev["start_ms"] <= hi_ms and prev["end_ms"] >= lo_ms
            no_ok = first_ok.get(flow_id, cur["start_ms"] + 1) > cur["start_ms"]
            late = cur["start_ms"] >= prev["start_ms"] + ttl_ms - LEASE_TOLERANCE_MS
            if overlap and no_ok and late:
                out.append({"route": route, "flow_id": flow_id,
                            "first_start_ms": prev["start_ms"], "start_ms": cur["start_ms"]})
    return out


def _reason(a):
    return a.get("reason") or (a.get("safe_503_contract") or {}).get("reason")


def inexact_claim_reason(a):
    """True for a 503 whose reason does not tell claim_pending from an outage."""
    return a.get("classification") == "safe_503" and _reason(a) == INEXACT_CLAIM_REASON


def killed_claim_503s(attempts, hits, excused, kill_ms, ttl_ms):
    """{(flow_id, attempt)} of 503s that are the expected answer to a claim whose
    request was killed (kong-kill only, see KILLED_CLAIM_SCENARIOS). The plugin
    answers a re-poll with claim_pending (503) until the dead request's lease
    expires. A 503 qualifies only when all of these hold:
    - its reason is claim_pending-type (CLAIM_PENDING_REASONS);
    - the flow has an earlier attempt k on the same route that got no answer
      (excused status 0: a final transport error, or the transport_retried frame
      of a poll that k6 re-sent once);
    - a backend hit of that flow on that route started at or after k was sent,
      no later than k ended, and was in flight at the kill (start <= kill <= end):
      the request k was admitted and was killed mid-proxy;
    - the 503 was answered before that lease could expire. The lease was taken
      between the send of k and the start of its backend hit; the rig sees no
      closer time, so the cut-off counts from the earlier one: k sent + ttl +
      LEASE_TOLERANCE_MS. A 503 after that is not explained by the lease.
    Any other 503 stays a fault-window 503. hits: backend rows (X-Client-ID ==
    flow_id), or None."""
    if not hits or not excused:
        return set()
    hits_by_flow = {}
    for h in hits:
        if h.get("client") and h["start_ms"] <= kill_ms <= h["end_ms"]:
            hits_by_flow.setdefault((h["route"], h["client"]), []).append(h["start_ms"])
    lease_end = {}   # (flow_id, path) -> [(killed attempt, latest 503 answer time)]
    for a in attempts:
        if (a["flow_id"], a["attempt"]) not in excused:
            continue
        if any(a["sent_at_unix_ms"] <= st <= a["received_at_unix_ms"]
               for st in hits_by_flow.get((a["path"], a["flow_id"]), [])):
            lease_end.setdefault((a["flow_id"], a["path"]), []).append(
                (a["attempt"], a["sent_at_unix_ms"] + ttl_ms + LEASE_TOLERANCE_MS))
    out = set()
    for a in attempts:
        if a["classification"] != "safe_503" or _reason(a) not in CLAIM_PENDING_REASONS:
            continue
        if any(n < a["attempt"] and a["received_at_unix_ms"] <= until
               for n, until in lease_end.get((a["flow_id"], a["path"]), [])):
            out.add((a["flow_id"], a["attempt"]))
    return out


# -- rates --------------------------------------------------------------------

def admitted_times(attempts):
    return sorted(a["received_at_unix_ms"] for a in attempts
                  if a["classification"] == "admitted")


def rate_per_s(times, lo, hi):
    """Events per second in [lo, hi) for a sorted list of times; None if empty window."""
    if lo is None or hi is None or hi <= lo:
        return None
    n = bisect.bisect_left(times, hi) - bisect.bisect_left(times, lo)
    return n * 1000.0 / (hi - lo)


def capacity_recovery_ms(times, baseline_per_s, start_ms, end_ms, frac,
                         window_ms=WINDOW_MS, step_ms=STEP_MS):
    """Milliseconds after start_ms from which EVERY window of window_ms (stepping
    step_ms, fully inside the load) holds at least frac * baseline admissions.
    0 = never below; None = no window fits, no baseline, or the last window is
    still short."""
    if not baseline_per_s or baseline_per_s <= 0:
        return None
    need = frac * baseline_per_s * window_ms / 1000.0
    starts = list(range(int(start_ms), int(end_ms) - window_ms + 1, step_ms))
    if not starts:
        return None
    recovered_from = None
    for s in reversed(starts):
        n = bisect.bisect_left(times, s + window_ms) - bisect.bisect_left(times, s)
        if n < need:
            break
        recovered_from = s
    if recovered_from is None:
        return None
    return recovered_from - start_ms


# -- leases -------------------------------------------------------------------

def read_lease_series(path):
    """{key_index: [(ts_ms, live_leases)]} of the valid (non-NA) samples."""
    out = {}
    try:
        with open(path) as fh:
            for line in fh:
                parts = line.rstrip("\n").split("\t")
                if len(parts) != 3 or parts[2] == "NA":
                    continue
                try:
                    out.setdefault(int(parts[1]), []).append((int(parts[0]), int(parts[2])))
                except ValueError:
                    continue
    except OSError:
        return {}
    for rows in out.values():
        rows.sort()
    return out


COPY_FAILED_SUFFIX = ".copy-failed"   # marker the k8s collector leaves, see kube.exec_to_file


def read_hits(path):
    """Backend hits (one JSON per line) or None when the file is missing or its
    copy out of the pod failed (marker file): whatever such a copy left behind
    is not data."""
    if os.path.exists(path + COPY_FAILED_SUFFIX):
        return None
    rows = []
    try:
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if line:
                    try:
                        rows.append(json.loads(line))
                    except ValueError:
                        continue
    except OSError:
        return None
    return rows


def active_index(hits):
    """{route: (sorted starts, sorted ends)} from backend hit rows."""
    out = {}
    for h in hits:
        s, e = out.setdefault(h["route"], ([], []))
        s.append(h["start_ms"])
        e.append(h["end_ms"])
    for s, e in out.values():
        s.sort()
        e.sort()
    return out


def active_at(index, route, t, grace_ms=LEAK_GRACE_MS):
    """Upper bound of requests inside the upstream handler at time t: those that
    started at most grace before and ended at most grace before t still count."""
    if route not in index:
        return 0
    starts, ends = index[route]
    return bisect.bisect_right(starts, t + grace_ms) - bisect.bisect_left(ends, t - grace_ms)


def lease_excess(samples, index, route, grace_ms=LEAK_GRACE_MS):
    """[(ts, live leases - upstream active)] floored at 0: leases nobody
    holds a request for."""
    return [(t, max(0, v - active_at(index, route, t, grace_ms))) for t, v in samples]


def leak_report(excess, fault_ms, ttl_ms, margin_ms=LEAK_MARGIN_MS,
                sustain_ms=LEAK_SUSTAIN_MS, gap_ms=LEAK_GAP_MS):
    """Peak leak inside [fault, fault+ttl] and whether any excess lease lingers
    past fault + ttl + margin (a run of consecutive excess samples at least
    sustain_ms long, samples more than gap_ms apart end a run)."""
    deadline = fault_ms + ttl_ms + margin_ms
    peak = max((e for t, e in excess if fault_ms <= t <= fault_ms + ttl_ms), default=0)
    before = max((e for t, e in excess if t < fault_ms), default=0)
    max_after, run_start, run_last, longest = 0, None, None, 0
    for t, e in excess:
        if t < deadline:
            continue
        max_after = max(max_after, e)
        if e > 0 and run_start is not None and t - run_last <= gap_ms:
            run_last = t
        elif e > 0:
            run_start = run_last = t
        else:
            run_start = run_last = None
        if run_start is not None:
            longest = max(longest, run_last - run_start)
    return {"peak": peak, "max_before_fault": before, "max_after_deadline": max_after,
            "longest_run_after_deadline_ms": longest,
            "lingering": longest >= sustain_ms}


# -- kong-kill ----------------------------------------------------------------

def judge_kong_kill(attempts, routes, params, fault_ms, load_start_ms, load_end_ms,
                    lease_series, hits):
    """(failures, warnings, info) for the kong-kill scenario."""
    failures, warnings = [], []
    ttl_ms = int(lease_ttl_s(params) * 1000)
    budget_ms = ttl_ms + CAPACITY_EXTRA_S * 1000
    info = {"lease_ttl_s": ttl_ms / 1000.0, "capacity_budget_s": budget_ms / 1000.0,
            "routes": {}}
    warm = load_start_ms + WARMUP_MS
    all_times = admitted_times(attempts)
    base_total = rate_per_s(all_times, warm, fault_ms)
    rec_total = capacity_recovery_ms(all_times, base_total, fault_ms, load_end_ms, FRAC_TOTAL)
    info["total"] = {"baseline_admitted_per_s": _round(base_total),
                     "capacity_recovery_s": _s(rec_total)}
    if rec_total is None:
        failures.append("capacity: total admitted/s never got back to %d%% of its "
                        "pre-fault rate (%s/s) before the load ended"
                        % (FRAC_TOTAL * 100, _round(base_total)))
    elif rec_total > budget_ms:
        failures.append("capacity: total admitted/s back after %.1f s > lease_ttl + %d = %.0f s"
                        % (rec_total / 1000.0, CAPACITY_EXTRA_S, budget_ms / 1000.0))

    index = active_index(hits) if hits is not None else None
    if index is None:
        failures.append("leaked-lease check impossible: backend-hits.ndjson missing or its "
                        "copy failed")
    peaks = 0
    for r in routes:
        times = admitted_times([a for a in attempts if a["path"] == r["path"]])
        base = rate_per_s(times, warm, fault_ms)
        rec = capacity_recovery_ms(times, base, fault_ms, load_end_ms, FRAC_ROUTE)
        row = {"baseline_admitted_per_s": _round(base), "capacity_recovery_s": _s(rec)}
        if rec is None:
            failures.append("capacity: %s admitted/s never got back to %d%% of its "
                            "pre-fault rate (%s/s) before the load ended"
                            % (r["path"], FRAC_ROUTE * 100, _round(base)))
        elif rec > budget_ms:
            failures.append("capacity: %s admitted/s back after %.1f s > lease_ttl + %d = %.0f s"
                            % (r["path"], rec / 1000.0, CAPACITY_EXTRA_S, budget_ms / 1000.0))
        if index is not None:
            excess = lease_excess(lease_series.get(r["index"] - 1, []), index, r["path"])
            rep = leak_report(excess, fault_ms, ttl_ms)
            row["leases"] = rep
            peaks += rep["peak"]
            if rep["lingering"]:
                failures.append("leaked leases linger on %s: %d lease(s) without a request "
                                "for %.1f s, still present after fault + lease_ttl + %.0f s"
                                % (r["path"], rep["max_after_deadline"],
                                   rep["longest_run_after_deadline_ms"] / 1000.0,
                                   LEAK_MARGIN_MS / 1000.0))
        info["routes"][r["path"]] = row
    info["leaked_leases_peak_total"] = peaks
    if index is not None and peaks == 0:
        failures.append("scenario invalid: no lease was leaked by the kill (no request held "
                        "a slot); raise BACKEND_LATENCY_MS or RATE")
    return failures, warnings, info


# -- worker-stall -------------------------------------------------------------

def judge_worker_stall(attempts, params, stop_ms, cont_ms, load_start_ms, load_end_ms,
                       applied, recovered, budget_s, routes=(), lease_series=None,
                       hits=None):
    """(failures, warnings, info) for the worker-stall scenario. applied /
    recovered are the fault_applied / worker_recovered events (or {}). routes
    and hits (read_hits) feed the free-slot floor; lease_series
    (read_lease_series) is reported only, see pinned_at_stop."""
    failures, warnings = [], []
    max_503 = float(params.get("MAX_STALL_503_PCT", 1.0))
    lo, hi = stop_ms + STALL_SETTLE_MS, cont_ms
    warm = load_start_ms + WARMUP_MS
    answered = [a for a in attempts if (a.get("status") or 0) in RESPONSE_STATUSES]

    def p503(rows):
        return _pct(sum(1 for a in rows if a["classification"] == "safe_503"), len(rows))

    base_rows = [a for a in answered if warm <= a["received_at_unix_ms"] < stop_ms]
    win_rows = [a for a in answered if lo <= a["received_at_unix_ms"] < hi]
    base_503, win_503 = p503(base_rows), p503(win_rows)
    all_times = admitted_times(attempts)
    base_rate = rate_per_s(all_times, warm, stop_ms)
    win_rate = rate_per_s(all_times, lo, hi)
    limit = params.get("LIMIT")
    latency_ms = float(params.get("BACKEND_LATENCY_MS") or BACKEND_LATENCY_DEFAULT_MS)
    offered, sampled = {}, {}
    span_s = (stop_ms - warm) / 1000.0
    workers = int(params.get("KONG_WORKERS") or 4)
    live_share = (workers - 1) / float(workers) if workers > 1 else 1.0
    for r in routes:
        n = sum(1 for a in attempts if a["path"] == r["path"] and a["attempt"] == 1
                and warm <= a["sent_at_unix_ms"] < stop_ms)
        # With reuseport (Kong's default) the kernel spreads new connections
        # over the workers; the share sent to the stopped worker hangs until
        # SIGCONT, so only (W-1)/W of the offered load reaches a live worker.
        offered[r["path"]] = (n / span_s if span_s > 0 else 0.0) * live_share
        sampled[r["path"]] = lease_at_stop((lease_series or {}).get(r["index"] - 1, []),
                                           stop_ms)
    pinned = pinned_at_stop(attempts, hits, stop_ms, lo, hi,
                            int(lease_ttl_s(params) * 1000))
    # Polls hung on the stopped worker hold the claim window until the
    # plugin's head_grace lets followers skip them: judge the floor after it.
    floor_lo = stop_ms + max(STALL_SETTLE_MS, int(skip_delay_s(params) * 1000))
    floor_rate = rate_per_s(all_times, floor_lo, hi) if floor_lo < hi else None
    floor, floor_routes = None, {}
    if hits is None:
        failures.append("stall: pinned leases unknown, backend-hits.ndjson missing or its "
                        "copy failed: the admitted/s floor cannot be checked")
    elif not hits and all_times:
        # every admission is a backend hit: an empty file is a copy that failed
        failures.append("stall: pinned leases unknown, backend-hits.ndjson is empty although "
                        "k6 saw %d admissions: the admitted/s floor cannot be checked"
                        % len(all_times))
    elif limit is not None and offered:
        if floor_lo < hi:
            floor, floor_routes = stall_floor_per_s(offered, pinned, int(limit),
                                                    latency_ms, floor_lo, hi)
        else:
            failures.append("stall: the stall (%.1f s) is not longer than the plugin's "
                            "head_grace plus one poll (%.1f s): the admitted/s floor cannot "
                            "be judged; raise HOLD_S"
                            % ((cont_ms - stop_ms) / 1000.0, (floor_lo - stop_ms) / 1000.0))
    else:
        warnings.append("stall: no LIMIT or routes, the admitted/s floor was not checked")
    first_503 = min((a["received_at_unix_ms"] for a in win_rows
                     if a["classification"] == "safe_503"), default=None)
    info = {"stall_s": _s(cont_ms - stop_ms), "responses_in_stall": len(win_rows),
            "safe_503_in_stall": sum(1 for a in win_rows if a["classification"] == "safe_503"),
            "safe_503_pct_in_stall": win_503, "safe_503_pct_baseline": base_503,
            "safe_503_budget_pct": round(base_503 + max_503, 3),
            "first_safe_503_after_stop_s": _s(None if first_503 is None else first_503 - stop_ms),
            "baseline_admitted_per_s": _round(base_rate),
            "stall_admitted_per_s": _round(win_rate), "stall_admitted_floor_per_s": floor,
            "stall_floor_from_s": _s(floor_lo - stop_ms),
            "stall_admitted_per_s_after_grace": _round(floor_rate),
            "stall_floor_routes": {p: {"offered_per_s": _round(offered[p]),
                                       "leases_at_stop": sampled[p],
                                       "pinned_at_stop": len(pinned.get(p, [])),
                                       "pinned_expired_in_stall": sum(
                                           1 for e in pinned.get(p, []) if e < hi),
                                       "expected_per_s": floor_routes.get(p)}
                                   for p in offered}}
    if len(win_rows) < STALL_MIN_RESPONSES:
        failures.append("stall: only %d responses during the stall (< %d): the other workers "
                        "served nothing" % (len(win_rows), STALL_MIN_RESPONSES))
    elif win_503 > base_503 + max_503:
        failures.append("stall: %.2f%% of the %d responses during the stall were safe 503 "
                        "(budget %.2f%% = baseline %.2f%% + %.2f%%): the other workers were "
                        "refused while one worker was stopped"
                        % (win_503, len(win_rows), base_503 + max_503, base_503, max_503))
    if not base_rate:
        failures.append("stall: no admissions before the stall to compare with")
    elif floor is not None and (floor_rate is None or floor_rate < floor):
        failures.append("stall: admitted/s during the stall (from %.1f s after the stop: the "
                        "plugin's head_grace plus one poll) %s < floor %s/s (%.0f%% of what the slots not "
                        "pinned on the stopped worker can serve; baseline %s/s)"
                        % ((floor_lo - stop_ms) / 1000.0, _round(floor_rate), _round(floor),
                           STALL_FLOOR * 100, _round(base_rate)))
    if floor is not None and floor_routes:
        # The sum can hide one frozen route behind busier ones, so each route is
        # also checked on its own. A route sees only a few dozen admissions in
        # the window, so the bound is statistical: at least expected - 3 sigma
        # (Poisson), and at least one admission.
        win_s = (hi - floor_lo) / 1000.0
        for r in routes:
            want = floor_routes.get(r["path"]) or 0.0
            expected = want * win_s
            if expected < ROUTE_MIN_EXPECTED:
                continue
            got = sum(1 for t in admitted_times([a for a in attempts if a["path"] == r["path"]])
                      if floor_lo <= t < hi)
            need = max(1, int(math.floor(expected - 3 * math.sqrt(expected))))
            if got < need:
                failures.append("stall: route %s admitted %d in the %.1f s after the plugin's "
                                "head_grace < %d (expected %.1f at %s/s, less 3 sigma): the "
                                "route stalled while its slots were free"
                                % (r["path"], got, win_s, need, expected, _round(want)))

    rec = capacity_recovery_ms(all_times, base_rate, cont_ms, load_end_ms, FRAC_TOTAL)
    info["capacity_recovery_after_cont_s"] = _s(rec)
    if budget_s:
        if rec is None:
            failures.append("stall: admitted/s never got back to %d%% of the baseline after "
                            "SIGCONT before the load ended" % (FRAC_TOTAL * 100))
        elif rec > budget_s * 1000:
            failures.append("stall: admitted/s back %.1f s after SIGCONT > budget %.1f s"
                            % (rec / 1000.0, budget_s))

    info["stopped_confirmed"] = bool(applied.get("stopped_confirmed"))
    if applied and not applied.get("stopped_confirmed"):
        failures.append("stall: SIGSTOP not confirmed (worker %s state %s)"
                        % (applied.get("stalled_pid"), applied.get("state_seen")))
    info["worker_recovered"] = bool(recovered.get("recovered"))
    info["recovery"] = {k: recovered.get(k) for k in (
        "stalled_pid", "state", "cpu_ticks_delta", "seconds_to_progress", "reason",
        "workers_unchanged", "master_unchanged")}
    if not recovered.get("recovered"):
        failures.append("stall: the stopped worker did not run again after SIGCONT (%s)"
                        % (recovered.get("reason") or "no worker_recovered event"))
    return failures, warnings, info


def _round(v):
    return None if v is None else round(v, 2)
