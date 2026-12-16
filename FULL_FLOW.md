# Waiting Room Full Flow

This document describes the runtime flow of the Kong
`waiting-room` plugin. Redis remains the source of truth for admission, queue
order, leases, and cleanup.

Production baseline:

- `strategy=redis`
- `wait_mode=polling`
- signed route-bound queue tokens
- bounded relaxed FIFO by default (`claim_window=0`, effective
  `min(limit, 100)`)
- queue-token pacing is optional and can only answer "still queued"

Operator profiles by client behavior and backend latency are summarized in
`README.md`.

## Runtime State

```mermaid
flowchart LR
  Client["Client"]
  Kong["Kong worker"]
  Redis["Redis"]
  Upstream["Upstream backend"]
  Metrics["Prometheus metrics"]

  subgraph RedisState["Redis keys per route"]
    Queue["queue ZSET<br/>member -> enqueue time"]
    Leases["leases ZSET<br/>lease id -> expiry"]
    PollTimes["poll_times ZSET<br/>member -> last poll time"]
    Pending["pending ZSET<br/>server_wait only"]
    Payload["payload cache keys<br/>optional"]
  end

  Client --> Kong
  Kong --> Redis
  Redis --> Queue
  Redis --> Leases
  Redis --> PollTimes
  Redis --> Pending
  Redis --> Payload
  Kong --> Upstream
  Kong --> Metrics
```

## New Request Flow

```mermaid
flowchart TD
  Start["Request enters Kong access phase"]
  Labels["Resolve route/service labels"]
  Backend["Create storage backend"]
  HasToken{"Has X-Queue-Token?"}
  PollFlow["Polling token flow"]
  QueueFull{"Queue-full local cache says full?"}
  Circuit{"Redis circuit open?"}
  TryAdmit["Redis EVAL try_admit_or_enqueue"]
  RedisError{"Redis error?"}
  FailPolicy{"fail_policy"}
  Admit["Admit request<br/>ctx.has_slot=true"]
  Enqueue["Enqueue request<br/>issue signed token"]
  Already["Already queued<br/>refresh signed token"]
  Full["Reject full/expired"]
  Wait429["Return waiting response"]
  FailClosed["Return 503"]
  FailOpen["Fail open<br/>proxy request"]
  Upstream["Proxy upstream"]

  Start --> Labels --> Backend --> HasToken
  HasToken -- yes --> PollFlow
  HasToken -- no --> QueueFull
  PollFlow -- granted --> Admit
  PollFlow -- still queued --> Wait429
  PollFlow -- not found / expired --> Full
  QueueFull -- yes --> Full
  QueueFull -- no --> Circuit
  Circuit -- open --> FailPolicy
  Circuit -- closed --> TryAdmit --> RedisError
  RedisError -- yes --> FailPolicy
  FailPolicy -- fail_closed --> FailClosed
  FailPolicy -- fail_open --> FailOpen
  RedisError -- admitted --> Admit
  RedisError -- enqueued --> Enqueue --> Wait429
  RedisError -- already queued --> Already --> Wait429
  RedisError -- full --> Full
  Admit --> Upstream
```

## Polling Token Flow

```mermaid
flowchart TD
  Start["Client polls with X-Queue-Token"]
  Verify["Verify signed token<br/>signature, route hash, member hash, expiry"]
  Valid{"Valid?"}
  Pacing{"not-before active<br/>and far enough from claim window?"}
  Local429["Return local 429 still queued<br/>no Redis call<br/>no grant"]
  Circuit{"Redis circuit open?"}
  PollEval["Redis EVAL polling_check_and_claim"]
  Result{"Redis result"}
  Granted["Granted<br/>ZREM queue<br/>ZREM poll_times<br/>ZADD lease"]
  Still["Still queued<br/>position + ETA"]
  RefreshToken["Refresh signed token<br/>position/qsize/inflight/obs/nbf"]
  NotFound["410 resubmit"]
  RedisErr["Apply fail_policy"]
  Upstream["Proxy upstream"]

  Start --> Verify --> Valid
  Valid -- no --> NotFound
  Valid -- yes --> Pacing
  Pacing -- yes --> Local429
  Pacing -- no --> Circuit
  Circuit -- fail_closed --> RedisErr
  Circuit -- fail_open --> Upstream
  Circuit -- closed --> PollEval --> Result
  Result -- granted --> Granted --> Upstream
  Result -- still queued --> Still --> RefreshToken --> Local429
  Result -- not found --> NotFound
  Result -- redis error --> RedisErr
```

Queue-token pacing is deliberately narrow:

- Redis first confirms the token is queued and far from the claim window.
- Kong embeds a short not-before timestamp into the refreshed signed token.
- Polls before that timestamp may return local `429`.
- Polls at/after that timestamp call Redis and refresh `poll_times`.
- The pacing path never grants, releases, removes, or completes a request.

Queue-token pacing is experimental and default-off. Passing a paired
Redis/admitted benchmark gate is necessary but not sufficient for default
enablement. Paired benchmark runs showed that pacing has no
meaningful effect when no queue forms, moderate Redis/admitted savings under a
`0.5s` fixed-poll backlog, and the strongest retained savings under `0.1s`
tight polling. The same test block confirmed that no-token clients remain safe
but do not progress efficiently; they are outside the pacing optimization
scope. See `README.md` for the full enablement gate list and benchmark summary.

Queue-token pacing is only retained as an opt-in Redis-call reduction for
cooperative polling clients. It does not change claim eligibility: Redis still
confirms every grant through the `relaxed` or `strict` FIFO policy.

## Response Contract, ETA, And Poll Hints

Queued responses use the plugin-owned `waiting-room.v1` JSON body and keep
headers as transport/migration hints.

- `body.queue.token` / `X-Queue-Token` is the signed queue token.
- `body.queue.position` / `X-Queue-Position` is the queue position.
- `body.queue_token` and `body.queue_position` are legacy compatibility aliases;
  new clients should use the nested `body.queue.*` fields.
- `body.eta.seconds` / `X-Estimated-Wait` is the queue ETA.
- `body.eta.display_seconds` is the UI-facing wait hint for FE/business display.
- `body.estimated_wait_seconds` is a legacy compatibility alias for
  `body.eta.display_seconds`.
- `body.eta.queue_seconds` and `body.eta.processing_hint_seconds` are
  display-only components used to explain `display_seconds`.
- `body.eta.processing_hint_seconds` is measured from recent completed backend
  slot lifetimes on this route, then bounded internally by the display
  algorithm. It is not a backend sleep value that users must enter manually.
- `body.poll.after_seconds` / `X-Poll-After` / `Retry-After` are poll hints.
- `Retry-After` is integer-rounded compatibility; `X-Poll-After` is the precise
  hint.

The canonical queued body shape is:

```json
{
  "schema_version": "waiting-room.v1",
  "status": "queued",
  "reason": "waiting_room_queued",
  "queue": { "token": "...", "position": 12 },
  "eta": {
    "known": true,
    "seconds": 8,
    "queue_seconds": 7,
    "processing_hint_seconds": 3,
    "display_seconds": 10,
    "mode": "shared-redis-ewma"
  },
  "poll": { "after_seconds": 0.8, "source": "adaptive" }
}
```

When real slot-lifetime samples exist, Redis strategy prefers the shared Redis
EWMA updated during release. Workers read that EWMA with a short local cache,
then fall back to the worker-local recent window only if the shared sample is
unavailable. Queue ETA is rounded by capacity batch:

```text
eta.seconds = ceil(ceil(position / limit) * avg_slot_lifetime)
```

`eta.display_seconds` keeps `eta.seconds` unchanged, but is calculated from the
raw queue-throughput basis, route-local queue-drain, grant-rate, under-estimate,
and recent processing-time guardrails. The processing guardrail is learned from
real completed slot lifetimes; for random backend durations, the plugin follows
the observed route behavior instead of relying on a static operator guess. The
raw basis avoids keeping near-head displays artificially high only because
`eta.seconds` is rounded by capacity batch. It is for display only; clients must
not use it as the next poll interval.

Poll hints use the underlying throughput basis:

```text
poll_basis = (position / limit) * avg_slot_lifetime
poll_after = clamp(poll_basis * adaptive_retry_after_factor, min, max)
```

This avoids showing unrealistically low ETA for users in the same backend slot
wave, while keeping polling responsive. A bounded older real sample may be used
with a `-stale` ETA mode. For legacy compatibility, an explicitly configured
`eta_fallback_slot_seconds` may be used only when no usable real sample exists.
If neither source exists, the plugin omits
`body.eta.seconds`, `body.eta.display_seconds`, and `X-Estimated-Wait`;
`body.eta.known=false`. It still returns queue token, position, and a poll hint.

ETA/display validation must inspect individual flow timelines, not only
aggregate percentiles. The critical UX evidence is a sequence like:

```text
t=0s   position=65  display=23  poll_after=3.4
t=13s  position=23  display=10  poll_after=2.9
t=22s  position=1   display=4   poll_after=0.5
t=32s  admitted
```

This can be hidden by a reasonable p95. Benchmark reports should keep the worst
under-estimated and over-estimated flow samples, plus any display increase or
position regression samples, before summarizing p95/p99.

For the same signed token, `display_seconds` is held flat when position is
stable or improving. The near-head raw ETA remains a floor: if it rises above
the previous display, the display may rise to that floor so the response never
reports a near-head display smaller than `eta.seconds`.

## Redis Poll Claim Logic

```mermaid
flowchart TD
  Start["polling_check_and_claim(member, lease_id)"]
  Cleanup["Clean expired leases and pending markers"]
  Rank["ZRANK member in queue"]
  Exists{"Member exists?"}
  PollTime["Refresh poll_times ZSET"]
  Capacity{"inflight < limit?"}
  Eligible{"rank < effective_claim_window?"}
  HeadScan{"Capacity free but member outside window?"}
  Scan["Bounded stale-head scan<br/>remove idle abandoned heads"]
  ReRank["Recompute rank"]
  Claim{"eligible after cleanup?"}
  Grant["Create lease and remove queue member"]
  Still["Return still queued position"]
  Missing["Return not found"]

  Start --> Cleanup --> Rank --> Exists
  Exists -- no --> Missing
  Exists -- yes --> PollTime --> Capacity
  Capacity -- no --> Still
  Capacity -- yes --> Eligible
  Eligible -- yes --> Grant
  Eligible -- no --> HeadScan
  HeadScan -- yes --> Scan --> ReRank --> Claim
  Claim -- yes --> Grant
  Claim -- no --> Still
```

The head scan is bounded. It removes abandoned queue heads that are already
stale under `polling_idle_timeout`, then stops at the first fresh head. This is
why cleanup correctness must be benchmarked before adding any local cache or
FIFO-tradeoff behavior.

## Response Phase

```mermaid
flowchart TD
  Start["Upstream response phase"]
  HasSlot{"ctx.has_slot?"}
  Local{"strategy=local?"}
  ReleaseLocal["Release local slot"]
  Polling{"wait_mode=polling?"}
  ReleaseOnly["Redis EVAL release_slot_only"]
  ReleaseErr{"release error?"}
  Retry{"release_retry_enabled?"}
  RetryTimer["Schedule best-effort retry"]
  TTL["lease_ttl final fallback"]
  ServerWait["Redis EVAL release_and_batch_grant<br/>server_wait only"]
  Payload{"payload cache token?"}
  DeletePayload["Delete cached payload"]
  Metrics["Update metrics/gauges"]
  Done["Return upstream response"]

  Start --> HasSlot
  HasSlot -- no --> Done
  HasSlot -- yes --> Local
  Local -- yes --> ReleaseLocal --> Metrics --> Done
  Local -- no --> Polling
  Polling -- yes --> ReleaseOnly --> ReleaseErr
  ReleaseErr -- no --> Payload
  ReleaseErr -- yes --> Retry
  Retry -- yes --> RetryTimer --> TTL --> Payload
  Retry -- no --> TTL --> Payload
  Polling -- no --> ServerWait --> Metrics --> Done
  Payload -- yes --> DeletePayload --> Metrics --> Done
  Payload -- no --> Metrics --> Done
```

Polling mode does not grant the next request during release. A free slot becomes
visible to the next eligible poll through Redis `polling_check_and_claim`.

## Payload Cache Flow

```mermaid
sequenceDiagram
  autonumber
  participant Client
  participant Kong
  participant RedisQueue as Redis queue
  participant RedisPayload as Redis payload
  participant Upstream

  Client->>Kong: Request with body
  Kong->>RedisQueue: try_admit_or_enqueue()
  alt queued
    Kong->>RedisPayload: Store metadata + body chunks
    Kong-->>Client: 429 + signed queue token
    loop poll
      Client->>Kong: Poll with token
      Kong->>RedisQueue: polling_check_and_claim()
      alt granted
        Kong->>RedisPayload: Restore payload
        Kong->>Upstream: Proxy restored request
        Upstream-->>Kong: Response
        Kong->>RedisPayload: Delete payload
        Kong->>RedisQueue: release_slot_only()
        Kong-->>Client: Upstream response
      else still queued
        Kong->>RedisPayload: Refresh TTL when throttle allows
        Kong-->>Client: 429 + refreshed token
      end
    end
  else admitted
    Kong->>Upstream: Proxy original request
  end
```

If payload restore fails after a poll grant, Kong releases the claimed slot and
returns `503` with `status=unavailable`, `reason=payload_cache_miss`, and
`action=resubmit`. The client must resubmit the
original request body.

## Background Cleanup And Subscribers

```mermaid
flowchart TD
  Init["init_worker"]
  Timers["Start cleanup / gauge / server_wait promote timers"]
  QSSub["Queue-state Pub/Sub subscriber"]
  HBSub["Heartbeat/keyspace subscriber"]
  ActiveRoutes["Per-worker active route registry"]
  Cleanup["cleanup_stale() for stale queue/leases/pending"]
  Gauges["get_detailed_state() gauge refresh"]
  Promote["promote_queue_head()<br/>server_wait only"]
  Store["waiting_room_store shared dict"]
  Metrics["Prometheus metrics"]

  Init --> Timers
  Init --> QSSub
  Init --> HBSub
  Timers --> ActiveRoutes
  ActiveRoutes --> Cleanup --> Metrics
  ActiveRoutes --> Gauges --> Store
  ActiveRoutes --> Promote --> Metrics
  QSSub --> Store
  HBSub --> Cleanup
```

Cleanup opportunities in polling mode:

- every Redis poll refreshes `poll_times`;
- eligible pollers can remove stale abandoned heads inline;
- new enqueue/admission paths have light zombie cleanup;
- response release refreshes queue/inflight snapshots;
- background cleanup sweeps stale queue and lease state;
- subscribers keep cross-worker queue state convergent.

## FIFO Contract

The default is bounded relaxed FIFO. With `fifo_mode=relaxed`, any token within
the effective claim window can claim a free slot. This improves throughput but
does not guarantee exact head-of-line order. With `fifo_mode=strict`,
effective `claim_window=1`; this is more ordered but can reduce throughput when
the true head polls slowly or disappears.

When `claim_window=0`, the effective window auto-scales to
`min(limit, 100)`. Earlier builds used `min(limit, 20)`, which preserved a
narrower ordering window but underutilized high-limit routes in benchmarks.

Earlier experiments tested a non-FIFO `polling_order` mode where any valid
queued poller could claim a free slot. That mode was removed from the release
flow because it changed service-order semantics without enough benefit over the
retained `relaxed + queue-token pacing` option.

## Future Directions

The following are not part of the supported flow:

- lane FIFO with borrowing: split one route into lane keyspaces, preserve FIFO
  within each lane, and borrow spare capacity from other lanes. The cheap
  route-lane shadow estimate was removed after diagnostics because it
  could not prove exact lane rank or justify behavior enablement;
- local capacity credit: Redis grants short-lived capacity credits to
  pods/workers, allowing local direct admission while bounded by a central
  lease. This is not implemented in the runtime; keep any
  measurement or behavior code in a research branch;
- ticket batch epoch: Redis issues batches of short-lived tickets; ordering is
  preserved only within batch/epoch limits;
- limit-only mode: protect backend concurrency without queue order, position, or
  ETA semantics. This is a separate product shape and is not part of the
  runtime.

All of these trade global FIFO for lower Redis round trips or Redis Cluster
distribution. They require separate benchmark gates for over-limit, duplicate
grant, fairness jump, and starvation.
