# Changelog

All notable changes to the waiting-room plugin are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/) and the project uses
[Semantic Versioning](https://semver.org/).

## [1.0.0-rc.1] - Unreleased

First public release candidate. The plugin was developed privately before this
release; this entry describes the behavior of 1.0.0-rc.1 as a whole.

### Breaking (for anyone who ran pre-release builds)

- Queue tokens are `wr3.<kid>.<payload>.<sig>` with HMAC-SHA256. Configure
  `queue_token_keys` (preferred; key ids allow rotation) or the deprecated
  `queue_token_secret` / `queue_token_previous_secret` pair. A signing secret
  is required in every Redis mode; there is no built-in fallback, and a
  resolved secret shorter than 16 bytes counts as missing. Set
  `queue_token_accept_legacy=true` for one rollout window to verify in-flight
  `wr2` tokens, then remove it. Legacy `wr` tokens are not accepted.
- Standalone Redis runs the same scripts and `wr:v7` key layout as Redis
  Cluster. Not supported any more: `strategy=local`, `wait_mode=server_wait`
  (BLPOP), Pub/Sub, queue-token pacing and the payload cache. Their config
  fields are accepted as deprecated no-ops until 2.0; a value that would turn a
  removed feature on is rejected.
- The default `lease_ttl` is `30` seconds (was `300`). DB-less configs that
  omit it get each node's own default, so set it explicitly during a rollout
  that mixes versions.
- The 503 reasons `background_coordinator_unavailable` and `release_pending`
  are no longer returned.
- `tracing.lua` and the access-span helpers are removed; use Kong's own request
  tracing.

### Added

- Redis settings are nested under `config.redis` (Kong 3.9 field names). The
  previous flat `redis_*` keys remain as deprecated shorthands until 2.0. A
  configure-time warning and the gauge
  `waiting_room_redis_tls_disabled_with_password{route}` fire when
  `redis.password` is set without `redis.ssl`.
- Explicit Redis topology schema (`standalone` / `cluster`) with seeds, TLS and
  authentication, and a thin Redis Cluster transport on a vendored, patched
  kong-redis-cluster 1.8.0 (see `kong/plugins/waiting-room/vendor/README.md`).
  Cluster mode requires `wait_mode=polling` and `fail_policy=fail_closed`.
- `lease_max_age` (seconds, default `900`, `0` = off): renewal stops this long
  after admission, so a slot comes back within `lease_ttl` even if the request
  is still running or never reaches the log phase. Set it above the longest
  upstream timeout on the route.
- Lease renewal in Redis time as one batched call, with a per-lease cap
  (`2 x lease_ttl` after the last confirmation) so Redis can no longer count a
  lease the node has given up on.
- Every admission has its own lease id (`<request_id>#<n>`), so a release or
  renewal that Redis executes late only affects the grant it was sent for.
- Config disagreement detection: the counter
  `kong_waiting_room_config_disagreement_total{route,service}` and a
  `config_disagreement` warning when nodes or routes sharing one queue run
  different tunables.
- Background coordinator metrics: gauge `coordinator_unready_seconds` and the
  events `touch_buffered`, `touch_buffer_overflow` and `registry_repaired` in
  `background_coordinator_events_total`.
- A poll whose earlier claim of the same token still holds its lease returns
  503 `claim_pending` with `Retry-After` equal to the remaining lease time.
- Benchmark and test configuration output redacts any `secret` or `*password*`
  field at any depth.

### Changed

- `fail_policy` defaults to `fail_closed`; `fail_open` is accepted in
  standalone mode only.
- Changing the configuration no longer needs a Redis key reset. The stored meta
  holds only the identity (layout, contract, owner kind, owner digest); every
  tunable travels with each call, so an edit takes effect on the next request
  (see "Limits" in the README).
- Redis Cluster slot maps are kept per worker, with a change hint shared
  through `kong_locks`, instead of one shared map. After a failover an idle
  worker refreshes before its next command rather than waiting for a read
  timeout. Slot walks are rate limited, have a hard deadline and start only on
  evidence (redirect, connection error or cluster-level error reply).
- Release handling never blocks a request: releases go through a bounded
  per-worker queue and are retried with backoff until the lease expires.
- Any worker may lead the background coordinator (a short shared-memory
  lease), and a failed registration is buffered and retried instead of gating
  admission.

### Fixed

- Stale queue heads no longer freeze a route: with free capacity, a live
  polling client behind `claim_window` or more abandoned entries can claim a
  slot instead of waiting for `polling_idle_timeout`. The rule prefers a false
  skip over a frozen route; a skipped head keeps its place.
- A stalled or respawning worker no longer makes every request on the pod
  return 503.
- Changing `limit` or any other tunable no longer returns 503
  `WR_V7_META_MISMATCH` until the meta key is deleted.
- A timed-out release that Redis ran late could delete the lease of a later
  admission of the same request (internal redirect).
- A granted poll redirected within the same route after a config change was
  released and returned 410; it now keeps its slot.
- The slot registry could reject admissions that renewal accepted; the release
  queue could give up while Redis still counted the lease; a release enqueued
  during shutdown at the queue cap was refused.
- After a failed lease-renewal timer reschedule, grants are no longer dropped
  from the worker registry while Redis still holds the lease; expired grants end
  locally and within-bound grants re-arm the timer. Retries and backoff never
  schedule a lease past `lease_max_age`.
- Redis server-error handling: script errors that are application errors
  (`WR_V7_*`, `WRONGTYPE`) are no longer treated as node failures and never
  start a slot refresh; `NOSCRIPT` no longer triggers a refresh; a failure to
  construct a Redis storage object fails closed.
- Redis Cluster slot refresh: a frozen first seed no longer fails every cold
  worker, refreshes are single-flight with a configurable lock wait
  (`refresh_lock_timeout`), and an older map from a lagging node is not
  installed over a newer one.
