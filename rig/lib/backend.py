#!/usr/bin/env python3
"""Fake upstream with a per-route concurrency oracle.

Every proxied GET is counted against the route named by its first two path
segments (``/rig/qN``).  The oracle tracks, per route: requests currently in
the handler (``active``), the maximum ever seen (``max_active``), started and
completed counts, and hits per ``X-Client-ID`` (the k6 workload uses one
client id per flow, so more than one hit means a duplicate upstream grant).

The 200 body is exactly the four-field admission contract the k6 workload
checks (``success``, ``message``, ``path``, ``sleep_time``); nothing else may
be added to it.

Endpoints:
  GET /_stats         JSON oracle snapshot (also written to STATS_OUT)
  GET /_health        liveness
  any other GET       sleep BACKEND_LATENCY_MS, then reply 200

Env: PORT (8080), BACKEND_LATENCY_MS (300), HITS_OUT (NDJSON path, optional),
STATS_OUT (JSON path, optional).
"""
import http.server
import json
import os
import socketserver
import threading
import time

PORT = int(os.getenv("PORT", "8080"))
LATENCY_S = max(0.0, float(os.getenv("BACKEND_LATENCY_MS", "300")) / 1000.0)
# A request whose response write began less than this long ago is not counted against
# a newly started one: Kong may already hold that response, release the lease and admit
# the next request before the old thread finishes the write. A write stalled longer than
# this still counts, so a real over-admission is still reported.
WRITE_GRACE_S = max(0.0, float(os.getenv("BACKEND_WRITE_GRACE_MS", "50")) / 1000.0)
HITS_OUT = os.getenv("HITS_OUT", "")
STATS_OUT = os.getenv("STATS_OUT", "")

LOCK = threading.Lock()
# Process identity: the counters are in memory, so a restart would silently
# reset max_active and duplicate detection. The verifier compares these.
STARTED_AT_MS = int(time.time() * 1000)
PID = os.getpid()
MISSING_CLIENT_ID = [0]
ROUTES = {}
HITS_FILE = open(HITS_OUT, "a", buffering=1) if HITS_OUT else None


def route_of(path):
    parts = path.split("?", 1)[0].split("/")
    if len(parts) >= 3 and parts[1]:
        return "/" + parts[1] + "/" + parts[2]
    return path.split("?", 1)[0] or "/"


def route_state(route):
    state = ROUTES.get(route)
    if state is None:
        state = {"active": 0, "max_active": 0, "started": 0, "completed": 0,
                 "writing": {}, "inflight": {}, "finished": [], "written": 0,
                 "clients": {}}
        ROUTES[route] = state
    return state


def grace_s():
    """The write grace, only when requests are served long enough for it to be small:
    with a fast backend, rotating short requests could hide behind per-write graces."""
    return WRITE_GRACE_S if LATENCY_S >= 4 * WRITE_GRACE_S else 0.0


def effective_active(st, now):
    """In-flight requests, minus those whose response write began within the grace
    (monotonic clock)."""
    g = grace_s()
    recent = sum(1 for began in st["writing"].values() if now - began <= g)
    # A request whose write already finished is done for Kong; only cleanup is left.
    return st["active"] - recent - st.get("written", 0)


FINISHED_KEEP_S = 30.0


def served_interval(start, write_began, end):
    """[start, stop) on the monotonic clock: a write that finished within the grace
    stops at the write start (Kong may already hold the response); otherwise the
    request was served until end (the moment its write finished)."""
    if write_began is not None and end - write_began <= grace_s():
        return (start, write_began)
    return (start, end)


def peak_overlap(mine, others):
    """Largest number of intervals (mine included) covering one instant inside mine."""
    lo, hi = mine
    if hi <= lo:
        return 1
    near = [iv for iv in others if iv[0] < hi and iv[1] > lo]
    points = [lo] + [iv[0] for iv in near if iv[0] > lo]
    best = 1
    for p in points:
        n = 1 + sum(1 for s0, e0 in near if s0 <= p < e0)
        if n > best:
            best = n
    return best


def snapshot():
    with LOCK:
        routes = {}
        for route, st in sorted(ROUTES.items()):
            dup = {cid: n for cid, n in st["clients"].items() if n > 1}
            routes[route] = {
                "active": st["active"],
                "max_active": st["max_active"],
                "started": st["started"],
                "completed": st["completed"],
                "distinct_clients": len(st["clients"]),
                "duplicate_clients": len(dup),
                "duplicate_hits": sum(n - 1 for n in dup.values()),
                "duplicate_examples": sorted(dup)[:10],
            }
        return {"schema": "wr-rig-backend-stats.v2",
                "started_at_unix_ms": STARTED_AT_MS,
                "pid": PID,
                "missing_client_id": MISSING_CLIENT_ID[0],
                "latency_ms": LATENCY_S * 1000.0,
                "taken_at_unix_ms": int(time.time() * 1000),
                "routes": routes}


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _json(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/_stats"):
            snap = snapshot()
            if STATS_OUT:
                tmp = STATS_OUT + ".tmp"
                with open(tmp, "w") as fh:
                    json.dump(snap, fh, indent=2, sort_keys=True)
                os.replace(tmp, STATS_OUT)
            self._json(200, snap)
            return
        if self.path.startswith("/_health"):
            self._json(200, {"ok": True})
            return

        route = route_of(self.path)
        client = self.headers.get("X-Client-ID", "")
        start = time.time()
        m_start = time.monotonic()
        token = object()
        with LOCK:
            st = route_state(route)
            st["active"] += 1
            st["started"] += 1
            st["inflight"][token] = [m_start, None, None]   # start, write began, write done
            active_now = effective_active(st, m_start)
            if active_now > st["max_active"]:
                st["max_active"] = active_now
            if not client:
                MISSING_CLIENT_ID[0] += 1
            else:
                st["clients"][client] = st["clients"].get(client, 0) + 1
        try:
            if LATENCY_S > 0:
                time.sleep(LATENCY_S)
            sleep_time = round(LATENCY_S, 4)
            with LOCK:
                st["writing"][token] = st["inflight"][token][1] = time.monotonic()
            self._json(200, {
                "success": True,
                "message": "Request processed after %.4fs sleep" % sleep_time,
                "path": self.path,
                "sleep_time": sleep_time,
            })
            # Write done: a later deschedule before cleanup must not look like a stall,
            # neither to the cleanup recount nor to admission counting.
            with LOCK:
                st["inflight"][token][2] = time.monotonic()
                st["writing"].pop(token, None)
                st["written"] += 1
        finally:
            end = time.time()
            m_now = time.monotonic()
            with LOCK:
                # Re-count once this request's interval is known: a write that outlived
                # the grace overlaps, in full, every request started while it was excluded.
                st["writing"].pop(token, None)
                _, began, done = st["inflight"].pop(token)
                if done is not None:
                    st["written"] -= 1
                mine = served_interval(m_start, began, done if done is not None else m_now)
                g = grace_s()
                inflight = []
                for s0, began_o, done_o in st["inflight"].values():
                    if done_o is not None:
                        inflight.append(served_interval(s0, began_o, done_o))
                    elif began_o is not None and m_now - began_o <= g:
                        inflight.append((s0, began_o))
                    else:
                        inflight.append((s0, m_now))
                peak = peak_overlap(mine, st["finished"] + inflight)
                if peak > st["max_active"]:
                    st["max_active"] = peak
                st["finished"].append(mine)
                horizon = m_now - FINISHED_KEEP_S
                if st["finished"] and st["finished"][0][1] < horizon:
                    st["finished"] = [iv for iv in st["finished"] if iv[1] >= horizon]
                st["active"] -= 1
                st["completed"] += 1
            if HITS_FILE is not None:
                HITS_FILE.write(json.dumps({
                    "route": route, "client": client,
                    "start_ms": int(start * 1000), "end_ms": int(end * 1000),
                    "active_at_start": active_now}) + "\n")

    def log_message(self, fmt, *args):
        pass


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 1024


if __name__ == "__main__":
    print("wr-rig backend on :%d latency=%.3fs" % (PORT, LATENCY_S), flush=True)
    Server(("", PORT), Handler).serve_forever()
