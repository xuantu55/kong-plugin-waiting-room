---
-- Waiting Room Plugin — access handler (Redis standalone or Cluster, V7)
-- Atomic lockless operations via Redis Lua scripts; clients poll.
--

local kong = kong
local ngx = ngx
local now = ngx.now
local math_ceil = math.ceil
local math_max = math.max

local helpers = require "kong.plugins.waiting-room.helpers"
local lease_renewal = require "kong.plugins.waiting-room.lease_renewal"
local release_queue = require "kong.plugins.waiting-room.release_queue"
local slot_registry = require "kong.plugins.waiting-room.slot_registry"
local response = require "kong.plugins.waiting-room.response"

local metrics = helpers.metrics
local queue_token = helpers.queue_token
local redis_circuit = helpers.redis_circuit
local cjson = helpers.cjson

local get_lease_ttl = helpers.get_lease_ttl
local get_queue_max_size = helpers.get_queue_max_size
local get_fail_policy = helpers.get_fail_policy
local calculate_eta = helpers.calculate_eta
local build_response_body = helpers.build_response_body
local build_waiting_response = helpers.build_waiting_response
local handle_polling_token = helpers.handle_polling_token

-- Lease identity per grant: every admission
-- attempt (direct admit or poll claim) uses its own lease id,
-- `<request_id>#<n>`, as the lease member's preimage. A request stays on one
-- worker and the counter never repeats in a worker's life, so a release or
-- renewal that Redis executes late can only act on the grant it was sent for,
-- even after the same request (internal redirect) was admitted again. The id
-- is known before the EVAL, so it is known when the reply is lost too; the
-- adapter's identical replay resends it unchanged.
local grant_seq = 0

-- schema.lua default for lease_max_age (seconds; 0 = renew until release).
local DEFAULT_LEASE_MAX_AGE = 900

local function new_lease_id(request_id)
  grant_seq = grant_seq + 1
  return request_id .. "#" .. grant_seq
end

local function issue_public_queue_token(backend, conf, member_id, queue_score, observation)
  local public_token, issue_err = queue_token.issue(backend.route_key, member_id, queue_score, conf, observation)
  if not public_token then
    kong.log.warn("waiting-room queue-token issue failed: member_hash=",
      queue_token.redact(member_id), " err=", issue_err or "unknown")
    if queue_token.enabled(conf) then
      return nil, issue_err or "queue_token_issue_failed"
    end
    return member_id
  end
  return public_token, nil
end

local function queue_token_observation(conf, labels, result, position, extra)
  local redis_now = result and tonumber(result.redis_now) or nil
  local observation = {
    position = position,
    queue_size = result and result.queue_size or 0,
    inflight = result and result.inflight or 0,
    observed_at = redis_now or now(),
    redis_now = redis_now,
  }

  local numeric_position = tonumber(position)
  if numeric_position and numeric_position > 0
    and numeric_position <= helpers.get_effective_claim_window(conf) then
    observation.near_head_observed_at = observation.observed_at
  end

  if extra then
    for k, v in pairs(extra) do
      observation[k] = v
    end
  end

  return observation
end

local function update_state_from_snapshot(labels, conf, snapshot, redis_confirmed)
  if not snapshot then
    return
  end
  if snapshot.queue_size_exact == false then
    -- Lazy queue-size polling keeps Redis authoritative for rank/capacity but
    -- intentionally skips ZCARD on no-change still-queued polls. Do not turn the
    -- placeholder queue_size=0 into gauges or local queue-full cache state.
    return
  end

  if redis_confirmed then
    metrics.update_global_state(labels.route, labels.service,
      snapshot.inflight or 0, snapshot.queue_size or 0, conf.limit or 0,
      snapshot.pending or 0, get_queue_max_size(conf))
  else
    metrics.update_gauges(labels.route, labels.service, conf.strategy,
      snapshot.inflight or 0, snapshot.queue_size or 0, conf.limit or 0,
      snapshot.pending, get_queue_max_size(conf))
  end
end

local function snapshot_is_redis_confirmed(snapshot)
  return snapshot.queue_size_exact ~= false
end

local function remove_from_queue_and_update(backend, queue_id, labels, conf, fallback_state, operation)
  local removal = backend:remove_from_queue(queue_id)
  if removal and removal.error then
    metrics.record_redis_operation_error(labels.route, labels.service,
      operation or "remove_from_queue", removal.error)
    kong.log.warn("waiting-room Redis remove_from_queue had partial/error result: op=",
      operation or "remove_from_queue", " err=", removal.error,
      " qid_hash=", queue_token.redact(queue_id))
  end

  if removal and (removal.queue_size ~= nil or removal.inflight ~= nil) then
    update_state_from_snapshot(labels, conf, removal, true)
    return removal
  end

  if fallback_state then
    update_state_from_snapshot(labels, conf, fallback_state, false)
  end

  return removal
end

-- The owner's meta belongs to another layout, contract or owner:
-- a configuration or data problem, not an outage, so it gets its own reason.
local function is_identity_conflict(err)
  return type(err) == "string"
    and err:find("WR_V7_IDENTITY_CONFLICT", 1, true) ~= nil
end

local function redis_unavailable_response(conf, err)
  local retry_after = tonumber(conf.retry_after) or 1
  local reason = (err == "identity_conflict" or is_identity_conflict(err))
    and "waiting_room_identity_conflict" or "waiting_room_unavailable"
  return kong.response.exit(503, cjson.encode(build_response_body("unavailable", reason,
    "Waiting room storage is unavailable. Please retry later.", {
      poll = {
        after_seconds = retry_after,
        source = "fallback",
      },
    })), {
    ["Content-Type"] = "application/json",
    ["X-Waiting-Room"] = "true",
    ["X-Waiting-Room-Schema"] = "waiting-room.v1",
    ["X-Waiting-Room-Status"] = "unavailable",
    ["X-Waiting-Room-Reason"] = reason,
    ["Retry-After"] = tostring(math_ceil(retry_after)),
    ["X-Poll-After"] = tostring(retry_after),
  })
end

-- A previous claim of this token still holds its lease: not an outage. Retry
-- when that lease ends (at most lease_ttl away), not on the outage cadence.
local function claim_pending_response(conf, remaining)
  local retry_after = math_ceil(math_max(1,
    math.min(tonumber(remaining) or 0, get_lease_ttl(conf))))
  return kong.response.exit(503, cjson.encode(build_response_body("unavailable",
    "claim_pending",
    "A previous request with this queue token is still running. Please retry later.", {
      poll = {
        after_seconds = retry_after,
        source = "claim_lease",
      },
    })), {
    ["Content-Type"] = "application/json",
    ["X-Waiting-Room"] = "true",
    ["X-Waiting-Room-Schema"] = "waiting-room.v1",
    ["X-Waiting-Room-Status"] = "unavailable",
    ["X-Waiting-Room-Reason"] = "claim_pending",
    ["Retry-After"] = tostring(retry_after),
    ["X-Poll-After"] = tostring(retry_after),
  })
end

-- Access-phase rollback of a lease admitted by this request: release now;
-- when Redis does not confirm it, hand it to the release queue so it is
-- retried after recovery like any other release.
local function rollback_lease(backend, conf, labels, lease_id, claim_id,
    operation)
  local release_result = backend.release_slot_only
    and backend:release_slot_only(lease_id, nil, claim_id)
    or { released = false, error = "release_slot_only_not_supported",
      permanent = true }
  if release_result and not release_result.error then
    update_state_from_snapshot(labels, conf, release_result, true)
    return true
  end

  local err = release_result and release_result.error or "invalid_release_result"
  metrics.record_redis_operation_error(labels.route, labels.service,
    operation, err)
  if release_result and release_result.permanent then
    kong.log.err("waiting-room ", operation, " failed; TTL fallback: ", err)
    return false
  end
  local queued, queue_err = release_queue.enqueue({
    backend = backend,
    route_key = backend.route_key,
    conf = conf,
    labels = labels,
    lease_id = lease_id,
    claim_id = claim_id,
    -- Admission ran in Redis before now and was never renewed: now + ttl
    -- (+1 s clock skew, as lease_renewal.expires_at) bounds its expiry.
    give_up_at = release_queue.now() + get_lease_ttl(conf) + 1,
  })
  kong.log.warn("waiting-room ", operation, " failed (", err, "); ",
    queued and "queued for retry" or ("TTL fallback: " .. tostring(queue_err)))
  return false
end

-- Renewal ended this grant (Redis reported the lease gone, or the local
-- bound passed) and the request may never reach the response path: its
-- index entry ends with it and the local inflight gauge is settled once.
-- `admitted` is the ctx the grant was admitted in; after a resume the index
-- holds the ctx it moved to.
local function renewal_ended(admitted, request_id, lease_id)
  return function()
    local ctx = slot_registry.forget_grant(request_id, lease_id) or admitted
    response.settle_inflight(ctx)
  end
end

-- Every Redis mode renews: a request may run longer than lease_ttl
-- up to lease_max_age (0 = no limit). `redis_now` is
-- the Redis time in the admission reply: every renewal is capped at it +
-- 2*lease_ttl until a confirmed renewal moves it.
local function start_lease_renewal(backend, conf, request_id, lease_id,
    labels, claim_id, redis_now)
  local handle, renewal_err = lease_renewal.start(
    backend, lease_id, get_lease_ttl(conf), labels, claim_id,
    renewal_ended(ngx.ctx, request_id, lease_id), {
      redis_now = tonumber(redis_now),
      max_age = tonumber(conf.lease_max_age) or DEFAULT_LEASE_MAX_AGE,
    })
  if handle then
    ngx.ctx.wr_lease_renewal = handle
    return true
  end

  -- Admission already created the Redis lease.  If this worker cannot track a
  -- keepalive timer, release that lease before failing closed so a long
  -- upstream request cannot silently outlive the distributed capacity count.
  rollback_lease(backend, conf, labels, lease_id, claim_id,
    "lease_renewal_rollback")

  kong.log.err("waiting-room V5 lease renewal registration failed; ",
    "failing closed: ", renewal_err or "unknown")
  metrics.record_redis_operation_error(labels.route, labels.service,
    "lease_renewal_start", renewal_err or "unknown")
  metrics.record_request(labels.route, labels.service, conf.strategy,
    "rejected", "lease_renewal_unavailable")
  return nil, redis_unavailable_response(conf)
end

-- Index the admitted slot (ngx.ctx already holds it) so that an internal
-- redirect can still release or resume it. The entry ends with the release
-- or with the renewal (renewal_ended).
local function track_admission(conf)
  local ctx = ngx.ctx
  ctx.wr_conf = conf
  slot_registry.track(ctx)
end

-- ============================================================================
-- Redis strategy access (atomic operations, lockless)
-- ============================================================================

-- Access ran again for this request (internal redirect). On the same route
-- keys it keeps the slot it already holds, with that grant's own backend
-- and config, even under a rebuilt conf table: a poll claim is single use,
-- so releasing and claiming again would turn the grant into a 410. A slot
-- held for another route is released with its own backend and config (one
-- direct attempt, queued when Redis does not confirm it), and this route
-- admits a new grant.
local function resume_redis_access_reentry(request_id, route_key)
  local resumed, held = slot_registry.resume(request_id, route_key)
  if resumed then
    local renewal = ngx.ctx.wr_lease_renewal
    if renewal and not lease_renewal.touch(renewal) then
      -- touch ended the grant (expired) and settled inflight; admit anew.
      local ctx = ngx.ctx
      ctx.has_slot = nil
      ctx.wr_lease_renewal = nil
      ctx.wr_lease_id = nil
      ctx.wr_claim_id = nil
      ctx.wr_conf = nil
      ctx.wr_release_done = nil
      ctx.wr_inflight_settled = nil
      resumed = false
    else
      return true
    end
  end
  if held then
    response.release_ctx(held, held.wr_conf, true)
  end
  return false
end

-- Polling mode: returning client with a queue token (claim, retry, or grant).
-- Returns handled=true and the same values handle_redis_access would return.
local function handle_redis_poll_claim(backend, conf, request_id, labels, limit)
  local poll_lease_id = new_lease_id(request_id)
  local token_granted, token_id, token_metrics, token_error, token_claim_id =
    handle_polling_token(backend, conf, labels, poll_lease_id)
  if token_error == "not_found" then
    metrics.record_request(labels.route, labels.service, conf.strategy, "rejected", "token_expired")
    -- Update gauges from poll result
    if token_metrics then
      update_state_from_snapshot(labels, conf, token_metrics, snapshot_is_redis_confirmed(token_metrics))
    end
    return true, kong.response.exit(410, cjson.encode(build_response_body("expired",
      "queue_token_expired",
      "Queue token no longer valid. Please resubmit your request.", {
        action = "resubmit",
      })), {
      ["Content-Type"] = "application/json",
      ["X-Waiting-Room"] = "true",
      ["X-Waiting-Room-Schema"] = "waiting-room.v1",
      ["X-Waiting-Room-Status"] = "expired",
      ["X-Waiting-Room-Reason"] = "queue_token_expired",
    })
  end
  if token_error == "redis_unavailable" or token_error == "identity_conflict" then
    metrics.record_request(labels.route, labels.service, conf.strategy, "rejected", token_error)
    return true, redis_unavailable_response(conf, token_error)
  end
  if token_error == "claim_pending" then
    -- Remaining lease 0: the previous claim's lease has ended and other
    -- requests hold the capacity, so keep the outage mapping.
    local remaining = tonumber(token_metrics and token_metrics.claim_retry_after) or 0
    local pending = remaining > 0
    metrics.record_request(labels.route, labels.service, conf.strategy,
      "rejected", pending and "claim_pending" or "redis_unavailable")
    if token_metrics then
      update_state_from_snapshot(labels, conf, token_metrics, true)
    end
    if pending then return true, claim_pending_response(conf, remaining) end
    return true, redis_unavailable_response(conf)
  end
  if token_granted == true then
    if token_metrics and token_metrics.source == "fail_open" then
      metrics.record_request(labels.route, labels.service, conf.strategy, "admitted", "fail_open")
      return true, true
    end
    local renewal_ok, renewal_response = start_lease_renewal(
      backend, conf, request_id, poll_lease_id, labels, token_claim_id,
      token_metrics and token_metrics.redis_now)
    if not renewal_ok then
      return true, renewal_response
    end

    ngx.ctx.has_slot = true
    ngx.ctx.backend = backend
    ngx.ctx.request_id = request_id
    ngx.ctx.wr_lease_id = poll_lease_id
    ngx.ctx.wr_claim_id = token_claim_id
    ngx.ctx.strategy = conf.strategy
    ngx.ctx.limit = limit
    ngx.ctx.metrics_labels = labels
    ngx.ctx.waiting_room_admit_source = "poll_granted"
    track_admission(conf)
    metrics.record_slot_start()
    metrics.increment_inflight(labels.route, labels.service, conf.strategy)
    -- Update gauges from poll result (state changed: claimed slot)
    if token_metrics then
      update_state_from_snapshot(labels, conf, token_metrics, snapshot_is_redis_confirmed(token_metrics))
    end
    if conf.include_metrics then
      ngx.ctx.metrics = token_metrics
    end
    kong.log.debug("waiting-room Redis ALLOWED (polling token granted)")

    metrics.record_request(labels.route, labels.service, conf.strategy, "admitted", "batch")
    return true, true
  elseif token_granted == false then
    local position = token_metrics and token_metrics.position or 0
    local eta = tonumber(token_metrics and token_metrics.response_eta)
    local eta_mode = token_metrics and token_metrics.response_eta_mode
    local poll_hint_eta = tonumber(token_metrics and token_metrics.response_poll_hint_eta)
    local precomputed_poll_after = tonumber(token_metrics and token_metrics.response_poll_after)
    local precomputed_poll_after_mode = token_metrics and token_metrics.response_poll_after_mode
    if not eta or eta <= 0 then
      eta, eta_mode, poll_hint_eta = calculate_eta(position, conf, labels, backend)
    end
    metrics.record_request(labels.route, labels.service, conf.strategy, "queued", "polling_retry")
    -- Update gauges from poll result (no state change but keeps gauges fresh)
    if token_metrics then
      update_state_from_snapshot(labels, conf, token_metrics, snapshot_is_redis_confirmed(token_metrics))
    end
    local waiting = build_waiting_response(conf, position, eta, nil, token_metrics,
      token_metrics and token_metrics.public_queue_token or token_id, nil, eta_mode,
      poll_hint_eta, nil, precomputed_poll_after, precomputed_poll_after_mode)
    return true, kong.response.exit(waiting.status, waiting.body, waiting.headers)
  end
  return false
end

local function handle_redis_circuit_open(backend, conf, labels)
  redis_circuit.record_short_circuit(backend.route_key, conf, labels)
  local fail_policy = get_fail_policy(conf)
  kong.log.warn("waiting-room Redis circuit open before admission, ",
    fail_policy == "fail_closed" and "failing closed" or "failing open")
  metrics.record_redis_error(labels.route, labels.service, "admission_circuit_open")
  if fail_policy == "fail_closed" then
    metrics.record_request(labels.route, labels.service, conf.strategy, "rejected", "redis_unavailable")
    return true, redis_unavailable_response(conf)
  end
  metrics.record_fail_open(labels.route, labels.service, "access")
  metrics.record_request(labels.route, labels.service, conf.strategy, "admitted", "fail_open")
  return true, true
end

local function handle_redis_admit_error(backend, conf, labels, result, circuit_ticket)
  local fail_policy = get_fail_policy(conf)
  kong.log.warn("waiting-room Redis error, ",
    fail_policy == "fail_closed" and "failing closed: " or "failing open: ",
    result.error)
  metrics.record_redis_error(labels.route, labels.service, "admit")
  metrics.record_redis_operation_error(labels.route, labels.service, "try_admit_or_enqueue", result.error)
  redis_circuit.record_failure(backend.route_key, conf, labels,
    circuit_ticket, result.error_kind)
  -- An identity conflict is a configuration or data conflict, not an
  -- outage: it fails closed under either fail_policy.
  local identity_conflict = is_identity_conflict(result.error)
  if fail_policy == "fail_closed" or identity_conflict then
    metrics.record_request(labels.route, labels.service, conf.strategy, "rejected",
      identity_conflict and "identity_conflict" or "redis_unavailable")
    return true, redis_unavailable_response(conf, result.error)
  end
  metrics.record_fail_open(labels.route, labels.service, "access")
  metrics.record_request(labels.route, labels.service, conf.strategy, "admitted", "fail_open")
  return true, true
end

-- Single atomic EVAL: try admit → if not, enqueue → if full, reject.
-- Returns handled=true with the access return value, or handled=false with the
-- successful eval context needed to build a response.
local function redis_try_admit_or_enqueue(backend, conf, labels, queue_id,
    request_id, lease_ttl, identity_type)
  -- No local queue-full shortcut: a repeated identity may already own a
  -- queue entry and must reach the idempotent Redis EVAL to recover its
  -- token/position even while the queue is full.
  local queue_max_size = get_queue_max_size(conf)

  local circuit_allowed, circuit_ticket = redis_circuit.acquire(
    backend.route_key, conf, labels)
  if not circuit_allowed then
    local _, circuit_result = handle_redis_circuit_open(backend, conf, labels)
    return true, circuit_result
  end

  local request_backend = backend
  local lease_id = new_lease_id(request_id)
  local t0 = now()
  local result = request_backend:try_admit_or_enqueue(
    queue_id, lease_id, lease_ttl, identity_type)
  local redis_delay_time = now() - t0

  if result.error then
    local _, err_result = handle_redis_admit_error(
      backend, conf, labels, result, circuit_ticket)
    return true, err_result
  end

  return false, nil, request_backend, lease_id, result, redis_delay_time,
    circuit_ticket, queue_max_size
end

local function record_try_admit_success_metrics(backend, conf, labels, client_id,
    limit, result, redis_delay_time, circuit_ticket, queue_max_size)
  metrics.record_redis_latency(labels.route, labels.service, "try_admit_or_enqueue", redis_delay_time)
  redis_circuit.record_success(backend.route_key, conf, labels, circuit_ticket)
  metrics.update_global_state(labels.route, labels.service,
    result.inflight, result.queue_size, limit, result.pending or 0, queue_max_size)

  -- v1.4.3: zombie-skip observability metrics
  if result.zombie_skipped and result.zombie_skipped > 0 then
    metrics.record_zombie_skip(labels.route, labels.service)
    metrics.record_zombie_cleaned_inline(labels.route, labels.service, result.zombie_skipped)
    kong.log.notice("waiting-room zombie-skip: cleaned=", result.zombie_skipped,
      " for_hash=", queue_token.redact(client_id),
      " inflight=", result.inflight, "/", limit,
      " queue_size=", result.queue_size,
      " redis_ms=", string.format("%.1f", redis_delay_time * 1000),
      result.zombie_skip_hit_cap and " [CAP HIT — more zombies may remain]" or "")
  end
  if result.zombie_skip_hit_cap then
    metrics.record_zombie_skip_cap_hit(labels.route, labels.service)
  end
end

local function queue_token_issue_failed_response(token_issue_err)
  return kong.response.exit(500, cjson.encode(build_response_body("error",
    "queue_token_issue_failed",
    "Queue token could not be issued. Please retry.", {
      detail = token_issue_err,
    })), {
    ["Content-Type"] = "application/json",
    ["X-Waiting-Room"] = "true",
    ["X-Waiting-Room-Schema"] = "waiting-room.v1",
    ["X-Waiting-Room-Status"] = "error",
    ["X-Waiting-Room-Reason"] = "queue_token_issue_failed",
  })
end

local function atomic_queue_wait_eta(conf, labels, request_backend, position,
    result, limit)
  local metrics_data = {
    inflight = result.inflight or 0,
    queue_size = result.queue_size or 0,
    limit = limit,
    position = position,
    redis_now = result.redis_now,
  }
  local eta, eta_mode, poll_hint_eta = calculate_eta(position, conf, labels, request_backend)
  local poll_after, poll_after_mode = helpers.calculate_retry_after(position, poll_hint_eta or eta,
    conf, labels, metrics_data)
  local display_seconds, queue_seconds, processing_hint_seconds =
    helpers.calculate_display_eta_for_response(position, eta, poll_after, conf, labels, metrics_data,
      poll_hint_eta)
  metrics_data.response_display_seconds = display_seconds
  metrics_data.response_queue_seconds = queue_seconds
  metrics_data.response_processing_hint_seconds = processing_hint_seconds
  return metrics_data, eta, eta_mode, poll_hint_eta, poll_after, poll_after_mode,
    display_seconds, queue_seconds, processing_hint_seconds
end

local function respond_atomic_queue_wait(backend, conf, labels, queue_id,
    result, position, request_backend, limit, message, already_queued)
  local metrics_data, eta, eta_mode, poll_hint_eta, poll_after, poll_after_mode,
    display_seconds, queue_seconds, processing_hint_seconds =
    atomic_queue_wait_eta(conf, labels, request_backend, position, result, limit)
  local public_queue_token, token_issue_err =
    issue_public_queue_token(backend, conf, queue_id, result.queue_score,
      queue_token_observation(conf, labels, result, position, {
        queue_eta = eta,
        eta_mode = eta_mode,
        poll_after = poll_after,
        display_eta = display_seconds,
        display_queue_eta = queue_seconds,
        display_processing_hint = processing_hint_seconds,
      }))
  if not public_queue_token then
    metrics.record_request(labels.route, labels.service, conf.strategy, "rejected", "queue_token_issue_failed")
    return false, token_issue_err
  end
  local waiting = build_waiting_response(conf, position, eta, message, metrics_data,
    public_queue_token, already_queued, eta_mode, poll_hint_eta, nil, poll_after, poll_after_mode)
  -- `issued` is decided here, never from exit's return value (it may be nil).
  return true, nil, kong.response.exit(waiting.status, waiting.body, waiting.headers)
end

local function dispatch_try_admit_result(backend, conf, request_id, labels,
    client_id, identity_type, limit, queue_id, request_backend, lease_id, result)
  if result.admitted then
    local renewal_ok, renewal_response = start_lease_renewal(
      request_backend, conf, request_id, lease_id, labels, nil,
      result.redis_now)
    if not renewal_ok then
      return renewal_response
    end

    ngx.ctx.has_slot = true
    ngx.ctx.backend = request_backend
    ngx.ctx.request_id = request_id
    ngx.ctx.wr_lease_id = lease_id
    ngx.ctx.strategy = conf.strategy
    ngx.ctx.limit = limit
    ngx.ctx.metrics_labels = labels
    ngx.ctx.waiting_room_admit_source = "direct"
    track_admission(conf)
    metrics.record_slot_start()
    metrics.increment_inflight(labels.route, labels.service, conf.strategy)
    metrics.record_request(labels.route, labels.service, conf.strategy, "admitted", "fast")

    if conf.include_metrics then
      ngx.ctx.metrics = {
        inflight = result.inflight,
        queue_size = result.queue_size,
        limit = limit
      }
    end

    kong.log.debug("waiting-room Redis ALLOWED (lockless). Inflight: ", result.inflight)
    return true
  end

  if result.rejected then
    kong.log.debug("waiting-room Redis QUEUE FULL")
    metrics.record_queue_overflow(labels.route, labels.service)
    metrics.record_request(labels.route, labels.service, conf.strategy, "rejected", "full")
    local metrics_data = { inflight = result.inflight, queue_size = result.queue_size, limit = limit }
    local response = build_waiting_response(conf, -1, nil, "Server is busy. Please try again later.", metrics_data)
    return kong.response.exit(response.status, response.body, response.headers)
  end

  if result.already_queued then
    local position = result.position or 0
    kong.log.debug("waiting-room Redis ALREADY QUEUED (dedup) at position: ", position)
    metrics.record_request(labels.route, labels.service, conf.strategy, "queued", "dedup")
    metrics.record_dedup(labels.route, labels.service, identity_type)
    local issued, token_issue_err, dedup_response = respond_atomic_queue_wait(
      backend, conf, labels, queue_id, result, position, request_backend, limit,
      "Already queued. Please wait.", true)
    if not issued then
      return queue_token_issue_failed_response(token_issue_err)
    end
    return dedup_response
  end

  -- Enqueued
  metrics.record_queue_start()
  metrics.record_request(labels.route, labels.service, conf.strategy, "queued", "atomic")
  ngx.ctx.queued = true
  ngx.ctx.backend = request_backend
  ngx.ctx.request_id = request_id
  ngx.ctx.queue_id = queue_id
  ngx.ctx.strategy = conf.strategy
  ngx.ctx.limit = limit
  ngx.ctx.metrics_labels = labels

  local position = result.position or 0
  kong.log.debug("waiting-room Redis QUEUED at position: ", position)

  -- Return 429 immediately with a queue token; the client polls.
  local issued, token_issue_err, enqueue_response = respond_atomic_queue_wait(
    backend, conf, labels, queue_id, result, position, request_backend, limit,
    nil, nil)
  if not issued then
    kong.log.warn("waiting-room queue-token issue failed after enqueue, removing queue entry")
    remove_from_queue_and_update(request_backend, queue_id, labels, conf, {
      queue_size = math_max((result.queue_size or 1) - 1, 0),
      inflight = result.inflight or 0,
      pending = result.pending or 0,
    }, "remove_from_queue_token_issue_failed")
    ngx.ctx.queued = false
    return queue_token_issue_failed_response(token_issue_err)
  end
  return enqueue_response
end

local function handle_redis_access(backend, conf, request_id, labels, client_id, identity_type)
  metrics.record_start()

  local limit = conf.limit
  local lease_ttl = get_lease_ttl(conf)

  if resume_redis_access_reentry(request_id, backend.route_key) then
    return true
  end

  local poll_handled, poll_result = handle_redis_poll_claim(
    backend, conf, request_id, labels, limit)
  if poll_handled then
    return poll_result
  end

  local queue_id = client_id or request_id
  local eval_handled, eval_result, request_backend, lease_id, result,
    redis_delay_time, circuit_ticket, queue_max_size =
    redis_try_admit_or_enqueue(backend, conf, labels, queue_id, request_id,
      lease_ttl, identity_type)
  if eval_handled then
    return eval_result
  end

  record_try_admit_success_metrics(backend, conf, labels, client_id, limit,
    result, redis_delay_time, circuit_ticket, queue_max_size)

  return dispatch_try_admit_result(backend, conf, request_id, labels, client_id,
    identity_type, limit, queue_id, request_backend, lease_id, result)
end

return handle_redis_access
