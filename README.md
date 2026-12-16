# Kong Waiting Room Plugin

A Kong Gateway plugin that protects upstream services with a Redis-backed
virtual waiting room. It limits concurrent upstream requests, queues overflow
traffic, and lets clients poll with a signed queue token until capacity is
available.

- `strategy=redis`, `wait_mode=polling`, signed queue tokens only
- bounded relaxed FIFO through `claim_window` (`fifo_mode=strict` for exact order)
- adaptive ETA and poll hints, with the displayed ETA separated from poll cadence
- Redis standalone or Redis Cluster (many independent routes spread over the primaries)
- Prometheus metrics, circuit breaker, fail-closed by default

Version: `1.0.0-rc.1` (first public release candidate). For the detailed runtime
flow see [FULL_FLOW.md](FULL_FLOW.md); changes are in
[CHANGELOG.md](CHANGELOG.md).

## Requirements

- **Kong Gateway OSS 3.x** (tested on **3.9.1**). DB-less, traditional and hybrid
  deployments are supported. The plugin only uses OpenResty/LuaJIT modules
  bundled with Kong.
- **Redis 6 or 7**, standalone or Redis Cluster. All state (leases, queue,
  poll freshness, ETA samples) lives in Redis.
- **A Lua shared dictionary named `waiting_room_store`**, used for small
  per-worker coordination data (background coordinator lease, circuit breaker
  state, rate/ETA smoothing). It holds a few short keys per route or capacity
  group, so the size scales with the number of routes, not with traffic:
  `16m` is enough for the integration rig; the benchmark stacks use `50m` to
  `64m`. Declare it with
  `KONG_NGINX_HTTP_LUA_SHARED_DICT="waiting_room_store 64m"` or
  `nginx_http_lua_shared_dict = waiting_room_store 64m` in `kong.conf`.
  Redis Cluster mode also uses Kong's own `kong_locks` dictionary, which Kong
  always defines.
- The plugin enabled in the gateway: `KONG_PLUGINS=bundled,waiting-room`.

## Installation

All runtime Lua lives under `kong/plugins/waiting-room/` (the standard Kong
custom plugin layout, including `vendor/`). Either:

```bash
# from a checkout of this repository (builds the files in the checkout)
luarocks make kong-plugin-waiting-room-1.0.0rc1-1.rockspec

# or, from the published rock
luarocks install kong-plugin-waiting-room
```

(LuaRocks cannot parse `1.0.0-rc.1`, so the rockspec version is `1.0.0rc1-1`;
the plugin reports `1.0.0-rc.1`), or copy the directory onto Kong's Lua path:

```bash
cp -r kong/plugins/waiting-room /usr/local/share/lua/5.1/kong/plugins/
```

Then set `KONG_PLUGINS=bundled,waiting-room` and restart Kong.

## Minimal Configuration

Use the Redis polling mode when clients need queue tokens, position, ETA, and
bounded FIFO behavior. The plugin has no built-in Redis password or queue-token
signing secret: supply explicit values or secret references, and exercise key
rotation, without putting credentials in source or logs.

```yaml
plugins:
  - name: waiting-room
    route: example-route
    config:
      strategy: redis
      wait_mode: polling
      redis:
        host: redis
        password: "<required Redis secret/reference>"
      queue_token_keys:
        - id: primary
          secret: "<required signing secret/reference>"
      # Or deprecated: queue_token_secret / queue_token_previous_secret
      limit: 50
      queue_max_size: 1000
      queue_timeout: 120
      retry_after: 2
```

The rest of this document is reference material. See
[CONTRIBUTING.md](CONTRIBUTING.md) to run the tests and
[SECURITY.md](SECURITY.md) to report a vulnerability.

## Runtime Overview

The plugin gates each protected route in Kong. Redis is the source of truth for
backend leases, FIFO queue membership, poll freshness, and route-level ETA
samples. A client that cannot be admitted immediately receives a signed queue
token, position, poll hint, and ETA when a real or configured ETA sample exists.
On each poll, the client sends back the latest token; the plugin either returns
an updated queued response or claims a backend slot and proxies the request.

The plugin has no `response` phase handler, so Kong streams upstream
responses instead of buffering them. Metrics headers (`include_metrics`) are
set in `header_filter`. The slot is released when the response body ends
(`body_filter` at eof), or in `log` when the request was aborted before that.
The release never blocks the request: it goes to a bounded per-worker release
queue (10,000 entries) drained by one loop per worker, which waits at least
10 ms between ticks so it always yields to the worker. An access-phase
rollback that Redis rejects goes to the same queue. An admitted request is
also tracked by request id, so a release still happens when an internal
redirect replaces `ngx.ctx`. When access runs again for that request on the
same route it keeps the slot it holds (with the config that admitted it, even
after a config change); on another route the held slot is released first.
Every admission has its own lease id (`<request_id>#<n>`), so a late release
never removes a later admission of the same request. A failed release is retried on
every error, including CLUSTERDOWN, timeouts and ambiguous replies (the
release script is idempotent), with backoff from 0.25 s doubling to 2 s plus
jitter. While the circuit breaker is open the queue waits for the half-open
probe instead of dropping. Retries stop when Redis can no longer count the
lease: each renewal is capped at the last Redis time the node saw confirmed
for that lease plus `2 × lease_ttl`, so the queue gives up `2 × lease_ttl + 1 s`
after that confirmation arrived, however many renewals timed out and
whenever Redis ran them.

### Limits

- Background coordinator: one worker per pod leads cleanup through a
  shared-memory lease. A worker paused longer than the lease can, after
  resuming, briefly write stale coordinator state (cleanup schedule, ring
  repair, readiness gauge, tuning digest). The capacity count is not
  affected (admission counts leases by expiry score), but delayed cleanup
  can still change admission outcomes: stale queue entries behind a live
  head count toward `queue_max_size` until cleanup removes them, so a fresh
  request can be rejected as queue-full meanwhile. The readiness gauge can
  be wrong for a few seconds. A leaderless design is planned after 1.0.
- Mixed old and new Redis field names: Kong 3.9 accepts equal scalar values
  and rejects conflicting ones with an unclear error (`attempt to index
  local 'input'`). `redis_cluster_seeds` together with `redis.cluster_nodes`
  is rejected even for the same endpoints (Kong compares `host` with `ip`
  before the alias is applied). Use one form: nested `config.redis` or the
  deprecated flat `redis_*` names.
- A crashed Kong worker leaks its slots for at most `lease_ttl` (default
  30 s): its renewals stop and the Redis TTL frees them.
- If Redis is unreachable for longer than `lease_ttl`, renewals fail, running
  requests lose their leases, and the route may admit up to `limit` extra
  requests until those requests finish.
- A request keeps its lease at most `lease_max_age` (default 900 s): then
  renewal stops and Redis frees the slot within `lease_ttl`, even if the
  request is still running. This also bounds a lease whose request never
  reaches the plugin's log phase (an internal redirect away from the
  plugin). Set it above the longest upstream timeout used on the route
  (`0` turns it off); longer requests stop counting against `limit`.
- A release dropped from the queue (overflow beyond 10,000 pending entries,
  worker shutdown, no timer available to start the drain, or still failing
  at the lease's expiry) holds its slot until the lease TTL; each drop
  counts in `kong_waiting_room_release_abandoned_total{reason}`.
- Redis replication is asynchronous: a write acknowledged by a primary that
  fails before replicating can be lost at failover.
- Queue tokens use the `wr3.<kid>.<payload>.<sig>` envelope with HMAC-SHA256
  (`queue_token_keys` preferred; the deprecated `queue_token_secret` /
  `queue_token_previous_secret` map to ids `default` and `previous`). A signing
  secret is required in every Redis mode; there is no built-in fallback.
  Legacy `wr`/`wr2` (SHA1) tokens verify only when
  `queue_token_accept_legacy=true` (default `false`); enable it for one
  rollout window to drain in-flight `wr2` tokens, then remove it.
- Standalone Redis runs the same scripts and `wr:v7` key layout as Cluster, so
  lease renewal and the release queue work the same in both modes. Not
  supported: `strategy=local`, `wait_mode=server_wait` (BLPOP), Pub/Sub,
  queue-token pacing and the payload cache. The fields
  `redis_blocking_pool_size`, `queue_state_publish_enabled`,
  `grant_batch_size`, `queue_token_pacing_*` and every `payload_cache_*` field
  are still accepted (same types and ranges) as deprecated no-ops until 2.0, so
  a configuration exported with defaults loads unchanged; Kong logs a
  deprecation warning when one is set to a non-default value. A value that
  would turn a removed feature on, `queue_token_pacing_enabled=true` or
  `payload_cache_enabled=true`, is rejected instead of being ignored silently.
  `strategy` and `wait_mode` accept one value each (`redis`, `polling`).
  `queue_timeout` and `lease_ttl` are at most 86400 s.
- Changing the configuration: the owner's meta hash in Redis holds only the
  identity: layout version, contract, owner kind (route or `capacity_group`)
  and owner digest. Every tunable (`limit`, `lease_ttl`, `queue_max_size`,
  `queue_timeout`, `polling_idle_timeout`, `cleanup_batch`, `fifo_mode`,
  `claim_window`, and the poll-hint, ETA and queue-token settings) travels with
  each call, so an edit takes effect on the next request, in Cluster and
  standalone mode, without a 503:
  - lower `limit`: no admits until inflight drains below the new limit;
    running requests keep their leases.
  - higher `limit`: admits at once; queued clients claim on their next poll.
  - lower `queue_max_size`: no enqueue until the queue is below it; queued
    clients keep their place.
  - `lease_ttl`: applies to new leases only. A lease admitted before the
    edit keeps the TTL it was admitted with, and its renewals keep using
    that TTL until the request ends (a shorter TTL never shortens an
    existing lease's expiry in Redis).
  - `queue_timeout`, `polling_idle_timeout`, `cleanup_batch`: the next
    cleanup pass uses the values of the node that runs it.
- Nodes or routes with different tunables on one owner (a config rollout in
  progress, or routes of one `capacity_group` configured differently): each
  call uses its own values, so the owner admits up to the largest `limit`
  among them. The meta keeps a soft `tuning_digest` (last writer wins),
  compared on every admission and poll and at the worker's metadata
  preflight; a node whose digest differs stores its own, counts
  `kong_waiting_room_config_disagreement_total{route,service}` (every
  observation), logs a `config_disagreement` warning (at most once a minute
  per worker, owner and config) and proceeds. Two nodes that disagree keep
  rewriting the digest, so the metric then rises with their traffic. Brief
  increments during a rollout are expected; a steady rate means nodes or
  routes disagree.
- An identity mismatch (meta of another layout, contract, owner kind or
  owner, e.g. a corrupted hash) fails closed on every call that reads the
  meta: 503 with reason `waiting_room_identity_conflict` (Redis error
  `WR_V7_IDENTITY_CONFLICT`), on fresh admission and on token polling,
  under either `fail_policy`. It is a configuration or data conflict, not
  an outage, so `fail_open` does not let traffic through.
- Rolling out a new plugin version: the Redis state of a route is shared by
  every node. Do not change the plugin configuration while nodes of two
  different versions run side by side, and cut all nodes of a route over
  together: a node that does not recognize the stored meta answers 503
  `WR_V7_META_MISMATCH`, and a mixed fleet on one route can briefly admit up to
  twice `limit`. DB-less configs that omit `lease_ttl` get each node's own
  default, so set `lease_ttl` explicitly before a rollout that changes it.

## Choose A Profile

| Profile | Use When | Starting Settings |
|---|---|---|
| `safe_waiting_room` | General user-facing route that needs queue token, position, ETA, and bounded relaxed FIFO. | `strategy=redis`, `wait_mode=polling`, `fifo_mode=relaxed`, `claim_window=0`, adaptive ETA/retry enabled. |
| `current_fe_release` | Front-end clients that store the latest `queue.token`, respect `poll.after_seconds`, and display ETA/position from the JSON body. | Same as `safe_waiting_room`. |
| `client_already_paced` | Client respects `X-Poll-After`/`Retry-After` or polls every `2s` or slower. | Tune adaptive retry hints first. |
| `aggressive_token_client` | Client polls faster than useful grant cadence and always replays the latest `X-Queue-Token`. Backend is slow or variable. | Keep `claim_window=0`; tune adaptive retry hints. |
| `fast_backend` | Backend is stable and fast, roughly `5ms..100ms`. | Keep `claim_window=0`. |
| `slow_or_variable_backend` | Backend is slow or variable, roughly fixed `3s` or random `0..3s`. | Keep `claim_window=0`, adaptive ETA/retry enabled. |
| `strict_order_route` | Arrival order is more important than throughput. | `fifo_mode=strict`, `claim_window=1`. |

## Claim Window

When `claim_window=0`, the effective window auto-scales to `min(limit, 100)`.
This is still bounded relaxed FIFO: a wider route limit means more top queued
tokens may compete for a free slot. Use `fifo_mode=strict` and `claim_window=1`
when exact head ordering is more important than throughput.

A local fast-backend benchmark found a route-specific capacity knee: with
`limit=10`, fixed `50ms` backend latency and `200ms` client polls, the
effective default window of 10 sustained 100 RPS, while `claim_window=30`
sustained 110 RPS and failed the gate at 120 RPS. This is not a default change:
the wider window trades ordering precision for a 10% capacity gain and must be
validated with the route's real traffic and fairness requirements in a
pre-production environment.

## Configuration Reference

### Gateway Support

| Topology | Support |
|---|---|
| DB-less | Yes |
| Traditional | Yes |
| Hybrid | Yes |

Compatible protocols: `http`, `https`.

### Core Settings

| Field | Default | Description |
|---|---:|---|
| `strategy` | `redis` | Storage strategy. Only `redis` is accepted (`local` is not supported). |
| `wait_mode` | `polling` | `polling` returns `429` with a signed queue token. It is the only accepted value (`server_wait` is not supported). |
| `limit` | `100` | Maximum concurrent upstream requests. |
| `lease_ttl` | `30` | TTL of an active lease, in seconds (minimum 10). A running request's lease is renewed every `lease_ttl/3` (retry every `lease_ttl/10`) in every Redis mode, so requests may run longer. A slot leaked by a crashed worker or an abandoned release comes back within `lease_ttl`. DB-less configs that omit it get each node's own default, so set it explicitly before a rollout that changes it (see "Limits"). An edit applies to new leases; existing leases keep their TTL. |
| `lease_max_age` | `900` | Maximum lease age in seconds (`0`–`86400`; `0` = no limit). Renewal stops this long after admission and the slot comes back within `lease_ttl`, even if the request is still running or never reaches the plugin's log phase. **Must exceed the longest upstream timeout in use on the route**; requests that run longer stop counting against `limit`. Node-local: not part of the stored meta or the tuning digest. |
| `queue_max_size` | `1000` | Maximum queued requests. |
| `queue_timeout` | `120` | Maximum queue lifetime, in seconds. |
| `waiting_status_code` | `429` | Status returned while the request is queued. |
| `retry_after` | `2` | Static poll hint fallback, in seconds. It is not used as ETA/backend duration. |
| `fail_policy` | `fail_closed` | Redis error behavior: return `503` (`fail_closed`) or explicitly accept backend bypass with `fail_open`. The default protects the backend. **`fail_open` is standalone-only: Redis Cluster requires `fail_closed`** (the schema rejects `fail_open` there). In Cluster the limit is a shared cap across routes, pods and shards, and a Cluster failure is usually partial (one shard, a failover, a stale topology): a request admitted without a lease would exceed that cap while the other nodes keep counting, and could not be released. Standalone has one Redis, so bypassing on its failure is a whole-or-nothing operator choice. |
| `fifo_mode` | `relaxed` | Polling fairness policy. `relaxed` uses `claim_window` for throughput. `strict` forces effective `claim_window=1`. Non-FIFO polling-order experiments are not supported. |
| `claim_window` | `0` | Polling claim window. `0` auto-sizes to `min(limit, 100)`. Values up to `100` are accepted. Larger values can improve capacity use on high-limit routes but weaken ordering within the window; use `fifo_mode=strict` for exact head ordering. |
| `release_retry_enabled` | `false` | Deprecated, no effect, removed in 2.0. Releases always go through the release queue (see Runtime Overview). |
| `release_retry_attempts` | `3` | Deprecated, no effect, removed in 2.0. |
| `release_retry_initial_delay` | `0.25` | Deprecated, no effect, removed in 2.0. |
| `release_retry_max_delay` | `2` | Deprecated, no effect, removed in 2.0. |

### Redis Settings (`config.redis`)

All Redis knobs live under the required `redis` record (defaults apply when omitted). Field names match Kong 3.9 `kong.tools.redis.schema` where they overlap.

| Field | Default | Description |
|---|---:|---|
| `redis.mode` | `standalone` | `standalone` or `cluster`. |
| `redis.host` | none | Required for standalone. |
| `redis.port` | `6379` | Redis port. |
| `redis.username` | none | Redis ACL username (referenceable). |
| `redis.password` | none | Password or secret reference (encrypted). Required for Cluster. |
| `redis.database` | `0` | Database index (standalone only; Cluster requires `0`). |
| `redis.timeout` | `2000` | Connect/read timeout in milliseconds. |
| `redis.ssl` | `false` | Enable Redis TLS. |
| `redis.ssl_verify` | `false` | Verify Redis TLS certificate. |
| `redis.server_name` | none | TLS SNI. |
| `redis.keepalive_pool_size` | `100` | Connection pool size per Kong worker. |
| `redis.keepalive_backlog` | `0` | Connect waiters per pool (`0` = pool size). |
| `redis.keepalive_timeout` | `60000` | Keepalive timeout in milliseconds. |
| `redis.cluster_nodes` | none | Cluster bootstrap `{ip, port}` records (`cluster` mode only). |
| `redis.cluster_max_redirections` | `5` | MOVED/ASK redirect budget per call. |
| `redis.cluster_topology_ttl` | `60` | **Deprecated, no effect** (still accepted). |
| `redis.circuit_breaker_enabled` | `true` | Per-route (or `capacity_group`) Redis circuit breaker. |
| `redis.circuit_breaker_error_threshold` | `5` | Errors in the window that open the circuit. |
| `redis.circuit_breaker_window` | `10` | Error window in seconds. |
| `redis.circuit_breaker_open_ttl` | `2` | Open interval before a probe. |
| `capacity_group` | none | Optional Cluster owner shared across routes (top-level; Cluster only). |
| `cleanup_batch` | `100` | Maximum stale entries removed by cleanup operations. |

When `redis.password` is set and `redis.ssl` is `false`, each worker logs a one-time warning at configure time and exposes gauge `waiting_room_redis_tls_disabled_with_password{route}` (`1` when the condition holds, else `0`). The `route` label is the plugin instance's Kong `route_id` when set, otherwise `service_id`, otherwise `global`. On each configure, any label from the previous snapshot that is absent is reset to `0`; when several instances share a label, an insecure instance wins (`max`).

**Mixed flat and nested Redis keys (Kong 3.9.1):** Declarative configs may not set the same value through both a deprecated flat shorthand and `config.redis` when they disagree — `kong config parse` fails (for example `redis_host=a` with `redis.host=b`). Equal values in both forms parse successfully; prefer nested `config.redis` only.

**Deprecated flat aliases (removed in 2.0):** `redis_mode` → `redis.mode`, `redis_host` → `redis.host`, `redis_port` → `redis.port`, `redis_username` → `redis.username`, `redis_password` → `redis.password`, `redis_database` → `redis.database`, `redis_timeout` → `redis.timeout`, `redis_pool_size` → `redis.keepalive_pool_size`, `redis_pool_backlog` → `redis.keepalive_backlog`, `redis_keepalive_timeout` → `redis.keepalive_timeout`, `redis_ssl` → `redis.ssl`, `redis_ssl_verify` → `redis.ssl_verify`, `redis_server_name` → `redis.server_name`, `redis_cluster_seeds` (`host` → `ip`) → `redis.cluster_nodes`, `redis_cluster_max_redirects` → `redis.cluster_max_redirections`, `redis_cluster_topology_ttl` → `redis.cluster_topology_ttl`, `redis_circuit_breaker_*` → `redis.circuit_breaker_*`.

### Polling Settings

| Field | Default | Description |
|---|---:|---|
| `include_position` | `true` | Include queue position in queued responses. Required for polling. |
| `include_eta` | `true` | Include estimated wait in queued responses. Required for polling. |
| `include_metrics` | `false` | Include diagnostic response headers. Prefer Prometheus for monitoring. |
| `polling_idle_timeout` | `210` | Treat a polling token as abandoned after this many idle seconds. The default covers the bounded Redis failover/recovery window with scheduling headroom; lower values reclaim abandoned clients faster but can forfeit queue continuity during an outage. |
| `poll_hint_idle_safety_margin` | `0.5` | Safety margin subtracted from idle timeout when generating poll hints. |
| `enable_adaptive_eta` | `true` | Estimate wait time from completed slot lifetimes using capacity-batch rounding. Redis strategy shares an EWMA across Kong nodes. |
| `adaptive_eta_sample_ttl` | `30` | Maximum age of completed slot-lifetime samples used by ETA. |
| `adaptive_eta_shared_redis_enabled` | `true` | Store/read a route-level Redis EWMA for ETA in Redis strategy. |
| `adaptive_eta_ewma_alpha` | `0.2` | EWMA alpha for shared Redis ETA samples. Higher reacts faster; lower is smoother. |
| `adaptive_eta_cache_ttl` | `2` | Worker-local cache TTL for shared ETA reads. |
| `eta_fallback_slot_seconds` | none | Deprecated for new deployments; kept for compatibility. Optional cold-start ETA fallback slot duration, separate from `retry_after`. |
| `eta_display_max_multiple` | `2.5` | Deprecated for new deployments; kept for compatibility. Final cap for `eta.display_seconds` relative to `eta.seconds`. |
| `eta_display_processing_hint_max` | `5` | Deprecated for new deployments; kept for compatibility. Maximum completed-slot processing cushion used by display ETA. |
| `enable_adaptive_retry_after` | `true` | Generate dynamic poll hints from the adaptive poll-basis estimate and queue position. |
| `adaptive_retry_after_min` | `0.5` | Minimum dynamic poll hint, in seconds. |
| `adaptive_retry_after_max` | `3` | Maximum dynamic poll hint, in seconds. |
| `adaptive_retry_after_factor` | `0.4` | Multiplier applied to the poll-basis wait estimate when generating dynamic poll hints. |
| `adaptive_retry_after_jitter` | `0` | Optional +/- jitter ratio for adaptive poll hints. Keep `0` for existing behavior; route-test `0.1..0.15` to spread near-head polling cadence without changing Redis source-of-truth admission. |

### Queue Token Settings

| Field | Default | Description |
|---|---:|---|
| `queue_token_keys` | none | Ordered signing keys `{id, secret}` (max 8, unique ids). First entry signs new `wr3` tokens. Cannot be combined with `queue_token_secret` / `queue_token_previous_secret`. |
| `queue_token_accept_legacy` | `false` | Accept legacy `wr2` HMAC-SHA1 tokens during rollout. New tokens are always `wr3`. |
| `queue_token_secret` | none | Deprecated when `queue_token_keys` is unset: primary secret (kid `default`). Required whenever `queue_token_keys` is unset; an explicit empty `queue_token_keys` list does not fall back to these fields. |
| `queue_token_previous_secret` | none | Deprecated when `queue_token_keys` is unset: rotation secret (kid `previous`). Requires `queue_token_secret` when the key list is unset. |
| `queue_token_ttl` | `0` | Token TTL in seconds. `0` means `max(queue_timeout, lease_ttl, polling_idle_timeout)+60`, keeping the token valid beyond the queue-retention window. A non-zero value explicitly overrides that continuity guarantee. |
| `queue_token_max_length` | `4096` | Maximum issued and accepted `X-Queue-Token` length in bytes. Optional display/near-head enrichment is omitted when needed to keep an otherwise compatible token within this boundary. |

The full schema is in [schema.lua](kong/plugins/waiting-room/schema.lua).

## Client Protocol

Polling clients must return the latest `X-Queue-Token` on every poll. Retrying
without the token is a protocol violation. With `unique_by`, Kong can recognize
an already queued identity, but that path is not a normal poll-claim.

The response body is the canonical plugin contract. Headers mirror important
fields for transport compatibility, migration, and browser Network-tab
inspection.

Common plugin headers:

| Header | Present when | Meaning |
|---|---|---|
| `Content-Type: application/json` | All plugin-generated waiting-room responses | Body is JSON. |
| `X-Waiting-Room: true` | All plugin-generated waiting-room responses | Marks the response as produced by this plugin. |
| `X-Waiting-Room-Schema: waiting-room.v1` | All standardized responses | Header copy of `body.schema_version`. |
| `X-Waiting-Room-Status` | All standardized responses | Header copy of `body.status`, for example `queued`, `busy`, `expired`, `unavailable`, or `error`. |
| `X-Waiting-Room-Reason` | All standardized responses | Header copy of `body.reason`, for example `waiting_room_queued`, `capacity_full`, or `queue_token_expired`. |
| `Retry-After` | Responses that advise a retry/poll delay | Integer seconds, rounded up, kept for HTTP compatibility. |
| `X-Poll-After` | Responses that advise a retry/poll delay | Precise seconds. Mirrors `body.poll.after_seconds`. |

Queued response headers:

| Header | Present when | Meaning |
|---|---|---|
| `X-Queue-Token` | `status=queued` in polling mode | Latest opaque token. Client must send it back as `X-Queue-Token` on the next poll. |
| `X-Queue-Position` | Queue position is known | Header copy of `body.queue.position`. |
| `X-Estimated-Wait` | ETA is known | Header copy of `body.eta.seconds`. Absent when `body.eta.known=false`. |
| `X-Waiting-Room-ETA-Mode` | ETA is known | Diagnostic ETA source, for example `shared-redis-ewma`, `recent-window`, their `-stale`/`-low-sample` variants, or `heuristic-batch-configured`. |
| `X-Inflight`, `X-Queue-Size`, `X-Limit` | `include_metrics=true` | Diagnostic capacity snapshot. Mirrors `body.metrics`. |

`Server`, `Date`, `Content-Length`, `Connection`, `X-Kong-Request-Id`, and
`X-Kong-*Latency` are produced by Nginx/Kong or the proxy layer. They are useful
for debugging, but they are not part of the waiting-room client protocol.

The canonical queued JSON body is:

```json
{
  "schema_version": "waiting-room.v1",
  "status": "queued",
  "reason": "waiting_room_queued",
  "message": "Request queued. Please wait.",
  "queue": {
    "token": "<opaque signed token>",
    "position": 12
  },
  "eta": {
    "known": true,
    "seconds": 8,
    "mode": "shared-redis-ewma"
  },
  "poll": {
    "after_seconds": 0.8,
    "source": "adaptive"
  },
  "metrics": {
    "inflight": 0,
    "queue_size": 12,
    "limit": 3
  }
}
```

Field-level body contract:

| Body field | Present when | Meaning |
|---|---|---|
| `schema_version` | All standardized responses | Parser version, currently `waiting-room.v1`. |
| `status` | All standardized responses | High-level state: `queued`, `busy`, `expired`, `unavailable`, or `error`. |
| `reason` | All standardized responses | Machine-readable reason for branching/reporting. |
| `message` | All standardized responses | Human-facing message fallback. |
| `queue.token` | `status=queued` in polling mode | Latest opaque queue token. Prefer this over the header when present. |
| `queue.position` | Queue position is known | Informational queue position. |
| `queue_token`, `queue_position` | Same conditions as their nested equivalents | Legacy compatibility aliases for `queue.token` and `queue.position`. New clients should use the nested fields. |
| `queue.already_queued` | Dedup/already-queued path | Indicates the identity was already in queue. |
| `eta.known` | Queued/busy responses built by the standard response helper | Whether `eta.seconds` is backed by a real or configured ETA sample. |
| `eta.seconds` | ETA is known | Queue ETA in seconds, based on completed slot-lifetime samples. Do not use it as a poll interval. |
| `eta.display_seconds` | ETA is known | UI/display wait hint. It keeps `eta.seconds` intact, but uses the raw queue-throughput basis plus route-local drain-rate, grant-rate, under-estimate, and recent processing-time guardrails so FE/business displays are less optimistic without being locked to batch rounding near the queue head. |
| `estimated_wait_seconds` | ETA is known | Legacy compatibility alias for `eta.display_seconds`. New clients should use `eta.display_seconds`. |
| `eta.queue_seconds` | ETA is known | Display-only queue component used to build `eta.display_seconds`. Useful for debugging display behavior; not a poll interval. |
| `eta.processing_hint_seconds` | Recent backend slot lifetime exists | Display-only backend processing cushion measured by the plugin from recent completed backend slot lifetimes, then bounded internally by the display algorithm. It is not a backend duration that users must enter manually, and it is not a poll interval. |
| `eta.mode` | ETA diagnostics are available | ETA source/mode. |
| `poll.after_seconds` | Response advises another poll/retry | Canonical delay hint in seconds. |
| `poll.source` | Poll hint is emitted | Poll hint source, for example `adaptive`, `fallback`, or `static`. |
| `metrics.inflight`, `metrics.queue_size`, `metrics.limit` | `include_metrics=true` | Diagnostic snapshot; not required for normal FE behavior. |
| `capacity.inflight`, `capacity.limit` | `status=busy`, capacity-first/full responses | Capacity snapshot for immediate busy responses. |
| `action` | Some terminal/failure responses | Client action such as `resubmit`. |
| `detail` | Some error responses | Diagnostic detail; do not show directly to end users. |

Example `429 queued` response:

```http
HTTP/1.1 429 Too Many Requests
Content-Type: application/json
Retry-After: 3
X-Poll-After: 3
X-Queue-Token: wr.<opaque>
X-Waiting-Room-Status: queued
X-Waiting-Room-Reason: waiting_room_queued
X-Waiting-Room-Schema: waiting-room.v1
X-Estimated-Wait: 53
X-Waiting-Room-ETA-Mode: shared-redis-ewma
X-Queue-Position: 77
X-Inflight: 0
X-Queue-Size: 77
X-Limit: 3
X-Waiting-Room: true
```

```json
{
  "schema_version": "waiting-room.v1",
  "status": "queued",
  "reason": "waiting_room_queued",
  "message": "Request queued. Please wait.",
  "queue": {
    "token": "wr.<opaque>",
    "position": 77
  },
  "eta": {
    "known": true,
    "seconds": 53,
    "queue_seconds": 51,
    "processing_hint_seconds": 3,
    "display_seconds": 56,
    "mode": "shared-redis-ewma"
  },
  "poll": {
    "after_seconds": 3,
    "source": "adaptive"
  },
  "metrics": {
    "inflight": 0,
    "queue_size": 77,
    "limit": 3
  }
}
```

Clients should schedule the next poll from `body.poll.after_seconds`, then
`X-Poll-After`, then `Retry-After`, then a client-side fallback. `Retry-After`
and `X-Poll-After` are polling hints. The plugin cannot force the client poll
interval, and these values are not backend duration estimates.
`body.eta.seconds` / `X-Estimated-Wait` is the queue ETA. It is intentionally
kept separate from the poll hint and from the UI display hint.
`body.eta.display_seconds` is the UI-facing wait hint; it keeps the queue ETA
intact but is calculated from the raw queue-throughput basis, route-local
drain-rate, grant-rate, under-estimate, and recent processing-time guardrails.
This avoids keeping near-head displays artificially high only because
`eta.seconds` is rounded by capacity batch. `body.eta.queue_seconds` and
`body.eta.processing_hint_seconds` expose the display components for diagnostics.
`processing_hint_seconds` is measured from recent completed slot lifetimes on the
route. It is not a user-supplied backend sleep value: if backend duration varies,
for example random `0..3s`, the plugin follows the observed route behavior. The
deprecated compatibility knobs above can still bound the final display and
processing cushion for routes that already set them.
Poll hints still use the underlying throughput estimate, keeping polling
responsive. ETA mode is
`shared-redis-ewma` when derived from the Redis shared completed-slot EWMA,
`recent-window` when derived from the worker-local recent window, or a suffixed
stale/low-sample variant when diagnostics require it. An explicitly configured
`eta_fallback_slot_seconds` uses `heuristic-batch-configured` for legacy compatibility.
If no usable real ETA sample or configured fallback exists, the plugin omits
`body.eta.seconds`, `body.eta.display_seconds`, and `X-Estimated-Wait`;
`body.eta.known=false`. Clients should not substitute `retry_after`,
`Retry-After`, or a static UI default as ETA.

When validating ETA/display behavior, review individual flow timelines before
relying on aggregate p95/p99. A run can have acceptable p95 while a real user
still sees an awkward sequence such as position reaching `1` while
`display_seconds` remains flat for several polls. Keep per-flow samples that
show `position`, `display_seconds`, `poll.after_seconds`, and final wait time;
use p95/p99 only as a summary after those worst samples are understood.

Client behavior by standardized status:

| `body.status` | Usual status code | Client behavior |
|---|---:|---|
| `queued` | `429` or configured `waiting_status_code` | Store latest token, show waiting UI, poll with `X-Queue-Token` after the poll hint. |
| `busy` | `429` or configured `waiting_status_code` | No queue token is available; show busy/capacity-full UI or retry the original request later. |
| `expired` | `410` | Queue token is no longer valid; resubmit the original request to get a fresh token. |
| `unavailable` | `503` | Waiting-room storage is unavailable; follow `body.action` when present, otherwise retry later. |
| `error` | `500` or plugin error status | Treat as a backend/plugin error and avoid continuing the same token loop. |

## Background coordinator

Each pod runs one cleanup leader for the idle-queue eviction and gauges of
every route. Any Nginx worker may lead: every worker runs the timer; the
lease (2 s, created only while absent and renewed without changing its
owner) names exactly one leader, and every leader write re-checks it, so a
stalled worker that resumes after losing the lease writes nothing. When the
leader worker stalls, is starved or respawns, another worker takes over
within a few seconds (after at most the operation fence, 2 x
`redis.timeout` + 5 s, if it stalled inside a Redis call). The pod-local
registry repairs itself after a crash between its writes.

Registering a route with the coordinator never gates admission: a failed
registration (no ready leader yet, registry full) is buffered per worker (at
most 1024 routes, retried every second, dropped after 60 s; a worker that
exits loses its buffer, and the route's next request registers it again)
and the request is admitted normally. Hot-path scripts already purge expired
leases and claims, so a delayed coordinator only delays idle-queue eviction:
abandoned queue entries keep counting toward `queue_max_size` for
`polling_idle_timeout` plus the cleanup cadence (up to 30 s for a busy route)
plus the outage. Every pod that serves a route runs this cleanup for it, so
the outage of one pod's coordinator only matters when no other pod serving
the route has a ready leader. The 503 reason
`background_coordinator_unavailable` is no longer returned.

Abandoned entries at the head of a queue do not block live clients for
`polling_idle_timeout`. With free capacity, a polling client claims when
fewer than `claim_window` live entries are ahead of it. An entry ahead is
stale when it has not polled (or, if it never polled, been enqueued) for
`head_grace`, where `head_grace` is 3 x the largest poll hint sent to
clients (including the `retry_after` fallback), at least 10 s and below `polling_idle_timeout`; a time
ahead of the clock after a clock step back is never stale. A stale entry is
skipped, not evicted: it keeps its place and claims in order if it returns;
eviction stays at `polling_idle_timeout`. The same bound (at least
3 x `claim_window`, so at most 300 entries) also limits how many idle
entries one poll may evict.

A head counts as silent only while the queue is being polled: the poll script
keeps `last_queue_poll` and `last_gap_end` in the queue's meta hash. A poll
that finds no earlier poll within `head_grace` (a Redis or Kong outage, the
first poll, or data from a release without the fields) marks the end of a
gap, and a head is stale only if the later of its own last poll and the last
gap end is older than `head_grace` + 1 s (the gap test's slack). An outage
therefore never counts as silence, whichever follower polls first after it;
silent heads are skipped just over `head_grace` + 1 s after recovery. `last_queue_poll` is written at most once a
second, so a gap is more than `head_grace` + 1 s; a poll that reads a time
before it (the clock stepped back) is a gap too, so the skip waits
`head_grace` from it. With the skip disabled the fields are not touched.

Fairness limit: the skip can be false. A live head that polled less often
than `head_grace`, or a route in the same `capacity_group` with different poll
hints can make a live head look stale. Followers may then claim ahead of it while it stays silent past
`head_grace`; it keeps its place and claims the next free slot in order once
it polls again, and the limit is never exceeded. This is deliberate: a missed
skip would freeze the route until `polling_idle_timeout`.

Rolling upgrade: nodes on the previous release run the old poll script, which
never skips. A client whose polls all land on old nodes can still wait for
`polling_idle_timeout` behind a dead head until those nodes are upgraded.
Nodes from the release before the gap rule do not write the gap fields, so in
a fleet that mixes them with new nodes a new node may see long gaps between
polls and not skip either; this is no worse than before and ends with the
rollout.
Known limit: nodes on the earlier skip release (2a) without the gap rule may
still skip live heads after an outage until they are upgraded.

A poll whose earlier claim of the same token still holds its lease returns
503 with reason `claim_pending` (metric `rejected claim_pending`) and a
`Retry-After` of the remaining lease time (at least 1 s, at most
`lease_ttl`); it is no longer reported as `waiting_room_unavailable`.

## Observability

Internal metric names use `waiting_room_*`. In Kong deployments they are
normally exported as `kong_waiting_room_*`.

Important production signals:

- `kong_waiting_room_requests_total`
- `kong_waiting_room_polling_requests_total`
- `kong_waiting_room_polling_invalid_token_total`
- `kong_waiting_room_inflight_total`
- `kong_waiting_room_queue_length`
- `kong_waiting_room_queue_wait_seconds`
- `kong_waiting_room_slot_lifetime_seconds`
- `kong_waiting_room_eta_sample_count`
- `kong_waiting_room_eta_sample_age_seconds`
- `kong_waiting_room_eta_unavailable_total`
- `kong_waiting_room_eta_prediction_error_seconds`
- `kong_waiting_room_eta_prediction_ratio`
- `kong_waiting_room_eta_prediction_total`
- `kong_waiting_room_poll_hint_seconds`
- `kong_waiting_room_redis_latency_seconds`
- `kong_waiting_room_redis_operation_errors_total`
- `kong_waiting_room_redis_transport_outcome_total{outcome}` (standalone and
  Cluster: one series per outcome `success`, `definite`, `rejected`,
  `write_quorum_unavailable`, `ambiguous`)
- `kong_waiting_room_redis_transport_call_latency_seconds{outcome}` (call
  latency, including connect/AUTH on standalone and any slot refresh inside
  the call on Cluster). `redis_connection_total` and
  `redis_connection_latency_seconds` are no longer emitted since 3.2.
- `kong_waiting_room_redis_circuit_events_total` and
  `kong_waiting_room_redis_circuit_open`
- `kong_waiting_room_redis_pool_backlog_rejected_total`
- `kong_waiting_room_fail_open_total`
- `kong_waiting_room_release_queue_total{result}` (`released`, `not_found`,
  `retry`, `circuit_wait`)
- `kong_waiting_room_release_abandoned_total{reason}` (`expired`, `overflow`,
  `shutdown`, `invalid`, `timer`); should stay 0
- `kong_waiting_room_config_disagreement_total{route,service}`: this node
  found another tunable set stored for the owner and proceeded with its own
  (see "Limits"); should stay flat outside config rollouts. Without request
  labels (background timers) `route`/`service` are the route and service ids.
- `kong_waiting_room_coordinator_unready_seconds`: seconds the pod has gone
  without a ready background coordinator (age of the last leader heartbeat);
  0 while a leader is ready. Every worker's timer writes this one pod-level
  series each second, with or without traffic, so a dead worker leaves no
  stale value. Requests are admitted meanwhile (see "Background
  coordinator"). Alert example:

  ```yaml
  - alert: WaitingRoomCoordinatorUnready
    expr: max by (pod) (kong_waiting_room_coordinator_unready_seconds) > 30
    for: 2m
    annotations:
      summary: No ready waiting-room background leader on {{ $labels.pod }}
  ```

  A leader handover or reload shows as a few seconds; a value that keeps
  growing means no worker can lead (every timer stalled, shared dictionary
  full). A worker whose config generation differs from the leader's keeps
  buffering instead: look at
  `kong_waiting_room_background_coordinator_events_total{event}`
  (`touch_buffered`, `touch_buffer_overflow`, `config_invalid`,
  `registry_repaired`).
- `kong_waiting_room_poll_head_scan_total`
- `kong_waiting_room_poll_head_scan_examined_total`
- `kong_waiting_room_poll_head_scan_evicted_total`

Benchmark/release gates should include admitted/s, HTTP/admitted,
Redis commands/admitted, EVALSHA/admitted, plugin Redis p95/p99 by operation,
Redis exporter p95/p99 by command, Kong/Redis CPU and memory, token-expired,
duplicate grant, over-limit, fail-open, and metrics readiness
for every Kong pod.

## Removed / Not Recommended Experiments

These paths were tested during development and are intentionally not part of
the supported surface:

Not supported: `wait_mode=server_wait` (BLPOP), `strategy=local`, Pub/Sub
subscribers, queue-token pacing and the payload cache (see "Limits").

| Path | Status | Reason |
|---|---|---|
| Header poll pacing token | Removed | Replaced by queue-token embedded pacing. |
| Poll negative cache | Removed | Multi-pod/no-sticky value was unclear and overlapped with queue-token pacing. |
| Local-cache enforcement | Removed | Did not pass mass-abandon and boundary gates. |
| `polling_far_tail_fast_path` | Removed | It reduced some Redis work but did not produce a stable request-path win. |
| `poll_times_local_throttle` | Removed | It saved heartbeat writes but risked delaying abandoned-token cleanup. |
| `release_fast_path` | Removed | No clear queue-path gate. |
| `release_batch` | Removed | Mixed A/B results; slot visibility can be delayed. |
| Adaptive claim head-grace (`fifo_mode=adaptive`) | Removed | Local skew benchmark showed higher Redis/admitted and worse wait p95 than the relaxed baseline because the hot path needs extra reads of earlier positions. |
| `fifo_mode=polling_order` | Removed | It kept queue tokens but allowed any valid queued poller to claim a free slot, so it changed service-order semantics without beating the retained `relaxed + queue-token pacing` path enough to justify release support. |
| `capacity_first` limit-only mode | Removed | It is a different product shape: backend capacity protection without waiting-room queue, position, ETA, or payload replay. Reintroduce only as a separate release line if needed. |
| `grant_cursor_shadow` / `queue_remove_seq` config | Removed from public config | Shadow data did not reach an enable gate. Retired Lua result slots may remain as zeros only to keep script argument/result compatibility. |
| `direct_credit_shadow_enabled` | Removed from runtime | It was useful as a measurement but is not a production option. Reintroduce measurement in a separate research branch if needed. |
| `ticket_batch_shadow_enabled` / `ticket_batch_shadow_size` | Removed from runtime | Ticket-batch diagnostics showed no useful expansion opportunity for the current front-end-client profile. Keep the idea in research notes only. |
| Route-lane shadow estimate | Removed | Lane4/lane8 diagnostics showed possible spare-capacity opportunities only by accepting lane-local service-order jumps. It did not justify behavior enablement and should be revisited only as a new explicit lane-FIFO mode. |
| Static route-lane keys | Future direction | Can distribute a hot route across Redis slots, but changes global FIFO to lane-local FIFO and fragments capacity without borrowing. |
| Local capacity credit | Future direction | Promising for high scale, but it changes fairness semantics and needs a central credit/lease design. |

## Redis Cluster Transport

The plugin has no Redis Cluster client of its own. `redis_transport.lua` is a thin adapter on
[kong-redis-cluster](https://github.com/Kong/resty-redis-cluster) 1.8.0
(`resty.rediscluster`, Apache-2.0), vendored under
`kong.plugins.waiting-room.vendor` with five patches (multi-key same-slot
`EVAL`, `NOSCRIPT` without slot refresh, slot walk past a failed node,
single-flight refresh, and per-worker slot maps with a change hint shared
through `kong_locks`); see [vendor/README.md](kong/plugins/waiting-room/vendor/README.md).
The vendored namespace avoids the unpatched copy bundled with Kong Enterprise.
The library needs the `kong_locks` shared dict, which Kong always defines.

- Every Lua script (key layout `wr:v7`) goes through `EVALSHA`, then one `EVAL` after `NOSCRIPT`.
  No other command is ever re-sent by the transport; admission and poll-claim
  keep their single idempotent replay after an `ambiguous` outcome. Releases
  are retried by the release queue (any outcome, until lease expiry), not by
  the transport; the release script is idempotent.
- Outcomes: `definite` (a `WR_V7_*` code raised by a script, which every
  script does before its first write, or a script that did not compile),
  `rejected` (refused before it ran: `READONLY`, `CLUSTERDOWN`, `LOADING`,
  `TRYAGAIN`, `MASTERDOWN`, auth, redirect limit, connect failed on every
  attempt; standalone also: AUTH/SELECT failed, or the deadline passed before
  the script was sent), `write_quorum_unavailable` (`NOREPLICAS`),
  `ambiguous` (timeout or closed socket after send, any other script runtime
  error such as `ERR`, `WRONGTYPE` or an ACL `NOPERM` inside the script,
  since Redis keeps the writes made before it, or any unknown error).
- Standalone: each step (connect, AUTH, SELECT, EVALSHA, EVAL after
  `NOSCRIPT`) gets only what is left of the call's deadline; connect is
  still capped at 500 ms.
- Slot map per worker, refreshed by the library after connect failures, error
  replies and redirects. After a timeout the adapter also starts one
  refresh on a zero-delay timer (at most one per second per worker and
  cluster), because a frozen primary that accepts TCP and never answers is
  otherwise not detected.
- Timeouts: connect, send and read are `redis.timeout` (`T`); redirects and
  connect attempts are `R = min(redis.cluster_max_redirections, 3)`; one refresh
  walk stops after `T` of failed connects. One call blocks at most about
  `R x (T + W + L)` where `W <= 2T + 5T_reply` is one refresh walk and
  `L <= 5 s` the library's per-worker refresh lock wait; a frozen primary
  costs about `T` per call and a dead one `T` per connect attempt.

## Redis Cluster Status

Standalone Redis and Redis Cluster run the same Lua scripts and the fixed
`wr:v7` key layout, with Redis-clocked queue tokens. Cluster mode is enabled
only with `wait_mode=polling` and `fail_policy=fail_closed` (the schema
rejects other combinations).

Cluster scales many independent route or capacity-group owners across
primaries; it does not shard one hot global-FIFO owner. Any lane or
local-credit design would have to publish its changed fairness and fencing
contract before it could become a supported profile.

This is a release candidate. Failover behavior is covered by the contract
tests and the failover rig in [rig/README.md](rig/README.md); validate your own
topology, load and fault scenarios before relying on it in production.
