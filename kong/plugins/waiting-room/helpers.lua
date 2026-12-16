---
-- Waiting Room Plugin — Shared helpers, constants, and response builders
--

local kong = kong
local ngx = ngx
local now = ngx.now
local cjson = require "cjson"

local storage_redis_v7 = require "kong.plugins.waiting-room.storage_redis_v7"
local metrics = require "kong.plugins.waiting-room.metrics"
local queue_token = require "kong.plugins.waiting-room.queue_token"
local redis_circuit = require "kong.plugins.waiting-room.redis_circuit"
local waiting_room_store = ngx.shared.waiting_room_store

-- ============================================================================
-- Constants
-- ============================================================================

local DEFAULT_LEASE_TTL = 30
local MIN_LEASE_TTL = 10
local DEFAULT_RETRY_AFTER = 2
local DEFAULT_QUEUE_TIMEOUT = 30
local DEFAULT_QUEUE_MAX_SIZE = 1000
local CLEANUP_INTERVAL = 30
local ROUTE_STALE_TTL = 3600
-- Display-only guardrails tuned from the 2026-06-25 FE demo benchmarks.
-- These do not affect poll cadence, Redis grant, or backend admission.
local ETA_DISPLAY_MAX_MULTIPLE = 2.5
local ETA_DISPLAY_PROCESSING_HINT_MAX = 5
local ETA_LOW_SAMPLE_COUNT = 3
local ETA_STALE_SAMPLE_MIN_AGE = 120
local ETA_STALE_SAMPLE_MAX_AGE = 600
local ETA_STALE_SAMPLE_FACTOR = 1.15

-- ============================================================================
-- Route / Labels / Backend
-- ============================================================================

local function get_route_key()
  local route = kong.router.get_route()
  local service = kong.router.get_service()
  local route_id = route and route.id or "default"
  local service_id = service and service.id or "default"
  return route_id .. ":" .. service_id
end

local function get_metrics_labels()
  local route = kong.router.get_route()
  local service = kong.router.get_service()
  return {
    route = route and route.name or route and route.id or "default",
    service = service and service.name or service and service.id or "default"
  }
end

-- One data path for standalone and Cluster.
local function get_storage_backend(conf, route_key, labels)
  return storage_redis_v7.new(route_key, conf, labels)
end

-- ============================================================================
-- Configuration Normalization
-- ============================================================================

local function get_lease_ttl(conf)
  local ttl = conf.lease_ttl or DEFAULT_LEASE_TTL
  if ttl < MIN_LEASE_TTL then ttl = MIN_LEASE_TTL end
  return ttl
end

local function get_queue_timeout(conf)
  return conf.queue_timeout or DEFAULT_QUEUE_TIMEOUT
end

local function get_queue_max_size(conf)
  return conf.queue_max_size or DEFAULT_QUEUE_MAX_SIZE
end

local function get_fail_policy(conf)
  -- Runtime safety must not depend solely on schema default injection. Only an
  -- exact, explicit fail_open value may bypass backend protection; nil, stale
  -- or otherwise invalid values fail closed.
  if conf and conf.fail_policy == "fail_open" then
    return "fail_open"
  end
  return "fail_closed"
end

local function get_effective_claim_window(conf)
  if conf and conf.fifo_mode == "strict" then
    return 1
  end

  local configured = tonumber(conf and conf.claim_window)
  if configured and configured > 0 then
    return configured
  end

  local limit = tonumber(conf and conf.limit) or 100
  if limit < 1 then
    limit = 1
  end

  return math.min(limit, 100)
end

-- ============================================================================
-- ETA Calculation (recent completed slot window)
-- ============================================================================

local math_ceil = math.ceil
local math_floor = math.floor
local math_max = math.max
local math_min = math.min
local string_byte = string.byte
local string_format = string.format

local function clamp(value, min_value, max_value)
  if value < min_value then
    return min_value
  end
  if value > max_value then
    return max_value
  end
  return value
end

local function cap_poll_hint_for_idle_timeout(value, conf)
  if not value or value <= 0 or not conf then
    return value, false, nil
  end

  local idle_timeout = conf.polling_idle_timeout or 210
  if idle_timeout <= 0 then
    return value, false, nil
  end

  local safety_margin = conf.poll_hint_idle_safety_margin or 0.5
  if safety_margin <= 0 then
    safety_margin = 0.001
  end

  local idle_cap = idle_timeout - safety_margin
  if idle_cap <= 0 then
    idle_cap = idle_timeout * 0.5
  end
  if idle_cap <= 0 then
    return value, false, nil
  end

  if value > idle_cap then
    return idle_cap, true, idle_cap
  end

  return value, false, idle_cap
end

local function format_seconds(value)
  if not value or value <= 0 then
    value = DEFAULT_RETRY_AFTER
  end

  return tostring(math_ceil(value))
end

local function format_fractional_seconds(value)
  if not value or value <= 0 then
    value = DEFAULT_RETRY_AFTER
  end

  local text = string_format("%.3f", value)
  text = text:gsub("0+$", ""):gsub("%.$", "")
  return text
end

local RESPONSE_SCHEMA_VERSION = "waiting-room.v1"

local function build_response_body(status, reason, message, extra)
  local body = {
    schema_version = RESPONSE_SCHEMA_VERSION,
    status = status,
    reason = reason,
    message = message,
  }

  if extra then
    for key, value in pairs(extra) do
      body[key] = value
    end
  end

  return body
end

local function calculate_batch_eta(position, conf, mode, slot_seconds)
  if not position or position <= 0 then
    return nil, "none", nil
  end

  local limit = tonumber(conf and conf.limit) or 100
  if limit <= 0 then
    limit = 1
  end

  local effective_slot_seconds = tonumber(slot_seconds)
  if not effective_slot_seconds or effective_slot_seconds <= 0 then
    return nil, mode or "unknown", nil
  end

  local throughput_eta_seconds = (position / limit) * effective_slot_seconds
  local batches_ahead = math_ceil(position / limit)
  return math_max(1, math_ceil(batches_ahead * effective_slot_seconds)),
    mode or "heuristic-batch",
    math_max(0.001, throughput_eta_seconds)
end

local function eta_from_avg_slot_time(position, conf, avg_slot_time, mode)
  return calculate_batch_eta(position, conf, mode, avg_slot_time)
end

-- V4 compatibility: this explicit fallback remains supported for deployments
-- that configured it before adaptive samples were available. New deployments
-- should prefer observed slot-lifetime samples.
local function configured_eta_fallback_slot_seconds(conf)
  local value = conf and conf.eta_fallback_slot_seconds
  if value == ngx.null then
    return nil
  end
  value = tonumber(value)
  if value and value > 0 then
    return value
  end
  return nil
end

local function eta_sample_ttl(conf)
  local ttl = tonumber(conf and conf.adaptive_eta_sample_ttl) or 30
  if ttl < 1 then
    ttl = 30
  end
  return ttl
end

local function eta_stale_sample_max_age(conf)
  local ttl = eta_sample_ttl(conf)
  local max_age = ttl * 10
  if max_age < ETA_STALE_SAMPLE_MIN_AGE then
    max_age = ETA_STALE_SAMPLE_MIN_AGE
  end
  if max_age > ETA_STALE_SAMPLE_MAX_AGE then
    max_age = ETA_STALE_SAMPLE_MAX_AGE
  end
  if max_age < ttl then
    max_age = ttl
  end
  return max_age
end

local function eta_mode_with_sample_state(mode, sample_count, is_stale)
  local effective_mode = mode or "unknown"
  if is_stale then
    effective_mode = effective_mode .. "-stale"
  end
  if sample_count and sample_count > 0 and sample_count < ETA_LOW_SAMPLE_COUNT then
    effective_mode = effective_mode .. "-low-sample"
  end
  return effective_mode
end

local function queue_drain_rate_key(labels)
  if not labels then
    return nil
  end
  return "wr:eta_queue_drain_rate:"
    .. tostring(labels.route or "default") .. ":"
    .. tostring(labels.service or "default")
end

local function record_queue_drain_observation(labels, previous_position, current_position,
                                             previous_observed_at, current_observed_at)
  local key = queue_drain_rate_key(labels)
  if not key or not waiting_room_store then
    return
  end

  local prev_pos = tonumber(previous_position)
  local curr_pos = tonumber(current_position)
  local prev_time = tonumber(previous_observed_at)
  local curr_time = tonumber(current_observed_at) or now()
  if not prev_pos or not curr_pos or not prev_time then
    return
  end

  local delta = prev_pos - curr_pos
  local elapsed = curr_time - prev_time
  if delta <= 0 or elapsed <= 0.05 then
    return
  end

  local rate = delta / elapsed
  if rate <= 0 then
    return
  end

  local previous = tonumber(waiting_room_store:get(key .. ":rate"))
  local alpha = 0.25
  local updated = previous and (previous + ((rate - previous) * alpha)) or rate
  waiting_room_store:set(key .. ":rate", updated, 120)
  -- The rate uses Redis observation deltas for cv2, while cache freshness stays
  -- in this worker's local clock domain like every other shared-dict timestamp.
  waiting_room_store:set(key .. ":updated_at", now(), 120)
end

local function get_queue_drain_rate(labels, max_age_seconds)
  local key = queue_drain_rate_key(labels)
  if not key or not waiting_room_store then
    return nil
  end

  local rate = tonumber(waiting_room_store:get(key .. ":rate"))
  local updated_at = tonumber(waiting_room_store:get(key .. ":updated_at"))
  if not rate or rate <= 0 or not updated_at then
    return nil
  end

  local max_age = tonumber(max_age_seconds) or 30
  if max_age < 1 then
    max_age = 30
  end
  if now() - updated_at > max_age then
    return nil
  end

  return rate
end

local function eta_display_route_key(labels, suffix)
  if not labels then
    return nil
  end
  return "wr:eta_display:" .. tostring(suffix or "default") .. ":"
    .. tostring(labels.route or "default") .. ":"
    .. tostring(labels.service or "default")
end

local function update_eta_display_ewma(key, value, ttl, alpha)
  if not key or not waiting_room_store then
    return
  end
  value = tonumber(value)
  if not value or value <= 0 then
    return
  end
  local previous = tonumber(waiting_room_store:get(key .. ":value"))
  local smoothing = tonumber(alpha) or 0.20
  local updated = previous and (previous + ((value - previous) * smoothing)) or value
  waiting_room_store:set(key .. ":value", updated, ttl or 180)
  waiting_room_store:set(key .. ":updated_at", now(), ttl or 180)
end

local function read_eta_display_ewma(labels, suffix, max_age_seconds)
  local key = eta_display_route_key(labels, suffix)
  if not key or not waiting_room_store then
    return nil
  end
  local value = tonumber(waiting_room_store:get(key .. ":value"))
  local updated_at = tonumber(waiting_room_store:get(key .. ":updated_at"))
  if not value or value <= 0 or not updated_at then
    return nil
  end
  local max_age = tonumber(max_age_seconds) or 60
  if now() - updated_at > max_age then
    return nil
  end
  return value
end

local function record_queue_grant_observation(labels, previous_position,
                                              previous_observed_at, completed_at)
  local prev_pos = tonumber(previous_position)
  local prev_time = tonumber(previous_observed_at)
  local done_at = tonumber(completed_at) or now()
  if not prev_pos or prev_pos <= 0 or not prev_time then
    return
  end
  local elapsed = done_at - prev_time
  if elapsed <= 0.05 then
    return
  end
  update_eta_display_ewma(eta_display_route_key(labels, "grant_rate"),
    prev_pos / elapsed, 180, 0.20)
end

local function get_queue_grant_rate(labels, max_age_seconds)
  return read_eta_display_ewma(labels, "grant_rate", max_age_seconds)
end

local function record_eta_under_observation(labels, predicted_eta,
                                            observed_at, completed_at)
  local predicted = tonumber(predicted_eta)
  local started = tonumber(observed_at)
  local done_at = tonumber(completed_at) or now()
  if not predicted or predicted <= 0 or not started then
    return
  end
  local under = (done_at - started) - predicted
  if under <= 0 then
    return
  end
  update_eta_display_ewma(eta_display_route_key(labels, "eta_under"),
    math_min(under, 30), 180, 0.20)
end

local function get_eta_under_seconds(labels, max_age_seconds)
  return read_eta_display_ewma(labels, "eta_under", max_age_seconds)
end

local function record_near_head_wait_observation(labels, near_head_observed_at,
                                                 completed_at)
  local started = tonumber(near_head_observed_at)
  local done_at = tonumber(completed_at) or now()
  if not started or started <= 0 then
    return
  end
  local wait = done_at - started
  if wait <= 0 then
    return
  end

  local bounded = math_min(wait, 60)
  update_eta_display_ewma(eta_display_route_key(labels, "near_head_wait"),
    bounded, 180, 0.25)

  local high_key = eta_display_route_key(labels, "near_head_wait_high")
  if high_key and waiting_room_store then
    local previous = tonumber(waiting_room_store:get(high_key .. ":value"))
    local updated = previous and math_max(bounded, previous * 0.90) or bounded
    waiting_room_store:set(high_key .. ":value", updated, 180)
    waiting_room_store:set(high_key .. ":updated_at", now(), 180)
  end
end

local function get_near_head_wait_seconds(labels, max_age_seconds)
  local avg = read_eta_display_ewma(labels, "near_head_wait", max_age_seconds)
  local high = read_eta_display_ewma(labels, "near_head_wait_high", max_age_seconds)
  if high and high > 0 then
    avg = math_max(avg or 0, high * 0.75)
  end
  return avg
end

local function calculate_eta(position, conf, labels, backend)
  if not position or position <= 0 then
    return nil, "none"
  end

  -- ETA should describe user-visible wait time, not client poll interval.
  -- Use the actual lifetime of the last completed serving slots for this route
  -- instead of the cumulative Prometheus histogram or retry_after config.
  if conf.enable_adaptive_eta ~= false and labels then
    local sample_ttl = eta_sample_ttl(conf)
    local stale_sample_max_age = eta_stale_sample_max_age(conf)

    -- Read the shared sample once using the longest usable age. Classify it
    -- locally as fresh or stale so stale/no-sample traffic still benefits from
    -- the worker cache instead of issuing an uncached second HMGET per request.
    local shared_avg_slot_time
    local shared_sample_count
    local shared_sample_age
    local shared_sample_is_usable = false

    if backend and backend.get_shared_eta_sample
      and conf.adaptive_eta_shared_redis_enabled ~= false then
      shared_avg_slot_time, shared_sample_count, shared_sample_age =
        backend:get_shared_eta_sample(stale_sample_max_age,
          conf.adaptive_eta_cache_ttl, labels)
      shared_sample_is_usable = shared_avg_slot_time and shared_avg_slot_time > 0
        and shared_sample_age ~= nil and shared_sample_age >= 0
      local shared_is_fresh = shared_sample_is_usable
        and shared_sample_age <= sample_ttl
      if shared_is_fresh then
        metrics.record_eta_sample_state(labels.route, labels.service,
          "shared_redis", shared_sample_count or 0, shared_sample_age)
        return eta_from_avg_slot_time(position, conf, shared_avg_slot_time,
          eta_mode_with_sample_state("shared-redis-ewma", shared_sample_count, false))
      end
      metrics.record_eta_sample_state(labels.route, labels.service, "shared_redis", 0)
    end

    local avg_slot_time, sample_count, _, sample_age =
      metrics.get_recent_slot_lifetime_avg(labels.route, labels.service, sample_ttl)

    if avg_slot_time and avg_slot_time > 0 then
      metrics.record_eta_sample_state(labels.route, labels.service,
        "recent_window", sample_count or 0, sample_age)
      return eta_from_avg_slot_time(position, conf, avg_slot_time,
        eta_mode_with_sample_state("recent-window", sample_count, false))
    end

    if stale_sample_max_age > sample_ttl then
      if shared_sample_is_usable then
        metrics.record_eta_sample_state(labels.route, labels.service,
          "shared_redis_stale", shared_sample_count or 0, shared_sample_age)
        return eta_from_avg_slot_time(position, conf,
          shared_avg_slot_time * ETA_STALE_SAMPLE_FACTOR,
          eta_mode_with_sample_state("shared-redis-ewma", shared_sample_count, true))
      elseif backend and backend.get_shared_eta_sample
        and conf.adaptive_eta_shared_redis_enabled ~= false then
        metrics.record_eta_sample_state(labels.route, labels.service, "shared_redis_stale", 0)
      end

      avg_slot_time, sample_count, _, sample_age =
        metrics.get_recent_slot_lifetime_avg(labels.route, labels.service, stale_sample_max_age)
      if avg_slot_time and avg_slot_time > 0 then
        metrics.record_eta_sample_state(labels.route, labels.service,
          "recent_window_stale", sample_count or 0, sample_age)
        return eta_from_avg_slot_time(position, conf,
          avg_slot_time * ETA_STALE_SAMPLE_FACTOR,
          eta_mode_with_sample_state("recent-window", sample_count, true))
      end
    end

    metrics.record_eta_sample_state(labels.route, labels.service, "recent_window", 0)
    metrics.record_eta_unavailable(labels.route, labels.service, "no_fresh_samples")
    local fallback_slot_seconds = configured_eta_fallback_slot_seconds(conf)
    if fallback_slot_seconds then
      return calculate_batch_eta(position, conf, "heuristic-batch-configured",
        fallback_slot_seconds)
    end
    return nil, "unknown"
  elseif conf.enable_adaptive_eta == false then
    if labels then
      metrics.record_eta_unavailable(labels.route, labels.service, "disabled")
    end
    local fallback_slot_seconds = configured_eta_fallback_slot_seconds(conf)
    if fallback_slot_seconds then
      return calculate_batch_eta(position, conf,
        "heuristic-batch-adaptive-disabled", fallback_slot_seconds)
    end
    return nil, "disabled"
  end

  local fallback_slot_seconds = configured_eta_fallback_slot_seconds(conf)
  if fallback_slot_seconds then
    return calculate_batch_eta(position, conf, "heuristic-batch-configured",
      fallback_slot_seconds)
  end
  return nil, "unknown"
end

local function apply_poll_hint_jitter(value, position, eta, conf, min_delay, max_delay)
  if not value or value <= 0 then
    return value
  end

  local jitter = tonumber(conf and conf.adaptive_retry_after_jitter) or 0
  if jitter <= 0 then
    return value
  end
  if jitter > 0.5 then
    jitter = 0.5
  end

  local seed = tostring(ngx.var.request_id or "") .. ":"
    .. tostring(position or "") .. ":" .. tostring(eta or "") .. ":"
    .. tostring(value or "")
  local hash = 0
  for i = 1, #seed do
    hash = (hash + (string_byte(seed, i) or 0) * i) % 10007
  end
  local offset = hash / 10006
  return clamp(value * (1 + (offset * jitter)),
    min_delay or value, (max_delay or value) * (1 + jitter))
end

local function calculate_adaptive_poll_hint(position, eta, conf)
  if not position or position <= 0 or not eta or eta <= 0 then
    return nil, "missing_eta"
  end

  local min_delay = conf.adaptive_retry_after_min or 0.5
  local max_delay = conf.adaptive_retry_after_max or 3
  local factor = conf.adaptive_retry_after_factor or 0.3

  if max_delay < min_delay then
    max_delay = min_delay
  end

  local suggested = clamp(eta * factor, min_delay, max_delay)
  suggested = apply_poll_hint_jitter(suggested, position, eta, conf, min_delay, max_delay)
  local effective, idle_capped, idle_cap = cap_poll_hint_for_idle_timeout(suggested, conf)

  return effective, "adaptive", suggested, idle_capped, idle_cap, min_delay, max_delay, factor
end

local function record_poll_hint_observation(labels, source, mode, value, idle_capped, cap_reason)
  if not labels then
    return
  end

  metrics.record_poll_hint(labels.route, labels.service, source, mode, value)
  if idle_capped then
    metrics.record_poll_hint_cap(labels.route, labels.service, cap_reason or "idle_timeout")
  end
end

local function calculate_retry_after(position, eta, conf, labels, metrics_data)
  local fallback = conf.retry_after or DEFAULT_RETRY_AFTER
  local metric_labels = labels

  if not (position and position > 0) then
    metric_labels = nil
  end

  if conf.enable_adaptive_retry_after ~= true then
    local candidate, _, _, candidate_capped =
      calculate_adaptive_poll_hint(position, eta, conf)
    if candidate then
      record_poll_hint_observation(metric_labels, "adaptive_candidate", "dark_launch",
        candidate, candidate_capped, "candidate_idle_timeout")
    end

    local capped, idle_capped = cap_poll_hint_for_idle_timeout(fallback, conf)
    record_poll_hint_observation(metric_labels, "static", "emitted",
      capped, idle_capped, "emitted_idle_timeout")
    return capped, "static"
  end

  local effective_suggested, _, suggested, idle_capped, idle_cap, min_delay, max_delay, factor =
    calculate_adaptive_poll_hint(position, eta, conf)

  if not effective_suggested then
    local capped, fallback_capped = cap_poll_hint_for_idle_timeout(fallback, conf)
    record_poll_hint_observation(metric_labels, "fallback", "emitted",
      capped, fallback_capped, "emitted_idle_timeout")
    return capped, "fallback"
  end

  record_poll_hint_observation(metric_labels, "adaptive", "emitted",
    effective_suggested, idle_capped, "emitted_idle_timeout")

  return effective_suggested, "adaptive"
end

local function normalize_display_eta_components(display_seconds, queue_seconds)
  display_seconds = tonumber(display_seconds)
  if not display_seconds or display_seconds <= 0 then
    return nil
  end

  display_seconds = math_max(1, math_floor(display_seconds))
  queue_seconds = tonumber(queue_seconds)
  if not queue_seconds or queue_seconds <= 0 then
    queue_seconds = display_seconds
  end
  queue_seconds = math_max(1, math_min(math_ceil(queue_seconds), display_seconds))

  local processing_hint_seconds = display_seconds - queue_seconds
  return display_seconds, queue_seconds,
    processing_hint_seconds > 0 and processing_hint_seconds or nil
end

local function calculate_display_eta_seconds(position, eta, retry_after, conf, labels, metrics_data,
                                             queue_eta_hint)
  eta = tonumber(eta)
  if not eta or eta <= 0 then
    return nil
  end

  local queue_eta = tonumber(queue_eta_hint)
  if not queue_eta or queue_eta <= 0 then
    queue_eta = eta
  end

  local token_display_seconds = tonumber(metrics_data
    and metrics_data.token_display_seconds)
  local token_eta = tonumber(metrics_data and metrics_data.token_eta)
  local has_estimate_history = (token_display_seconds
    and token_display_seconds > 0)
    or (token_eta and token_eta > 0)
  local initial_observation = conf ~= nil and not has_estimate_history

  -- A request has no user-visible display history until its signed token
  -- carries ds or eta. The first polls may already carry
  -- position/observation fields while ETA is still unknown, so those fields
  -- alone must not enable pod-local drain/grant guards. Start the first
  -- numeric display from the public Redis-backed ETA. Subsequent polls keep
  -- the learned guards; eta also covers length-bounded tokens whose
  -- optional ds field was omitted.
  local display_queue_eta = initial_observation and eta or queue_eta
  local processing_hint = 0
  local effective_position = tonumber(position) or 0

  if conf and effective_position > 0
    and not initial_observation
  then
    local current_observed_at = tonumber(metrics_data and metrics_data.redis_now)
      or now()
    local drain_rate = get_queue_drain_rate(labels,
      conf.adaptive_eta_sample_ttl or 30)
    if metrics_data then
      local previous_position = tonumber(metrics_data.token_position)
      local previous_observed_at = tonumber(metrics_data.token_observed_at)
      if (not drain_rate or drain_rate <= 0) and previous_position and previous_observed_at then
        local delta = previous_position - effective_position
        local elapsed = current_observed_at - previous_observed_at
        if delta > 0 and elapsed > 0.05 then
          drain_rate = delta / elapsed
        end
      end
    end
    local grant_rate = get_queue_grant_rate(labels, conf.adaptive_eta_sample_ttl or 60)
    if grant_rate and grant_rate > 0 then
      drain_rate = grant_rate
    end
    if drain_rate and drain_rate > 0 then
      local claim_window = get_effective_claim_window(conf)
      local tail_ratio = effective_position / math_max(claim_window, 1)
      local factor = tail_ratio >= 4 and 1.35 or tail_ratio >= 2 and 1.25 or 1.10
      display_queue_eta = math_max(display_queue_eta, (effective_position / drain_rate) * factor)
    end
    local under_guard = get_eta_under_seconds(labels, conf.adaptive_eta_sample_ttl or 60)
    if under_guard and under_guard > 0 then
      display_queue_eta = math_max(display_queue_eta, queue_eta + (under_guard * 0.75))
    end

    local claim_window = get_effective_claim_window(conf)
    local near_head_wait = get_near_head_wait_seconds(labels, conf.adaptive_eta_sample_ttl or 60)
    -- D/F benchmark choice: add a modest learned claim-zone reserve for tail
    -- users, then use a stronger floor once the token is actually near-head.
    if near_head_wait and near_head_wait > 0 and effective_position > claim_window then
      display_queue_eta = display_queue_eta + math_min(near_head_wait * 0.40, eta)
    end

    if effective_position <= claim_window then
      display_queue_eta = math_max(display_queue_eta, eta)
      if near_head_wait and near_head_wait > 0 then
        display_queue_eta = math_max(display_queue_eta, near_head_wait * 1.35)
      end
    end
  end

  -- In Cluster mode the public eta.seconds value is Redis-backed and shared
  -- across Kong workers.  Keep the user-facing display at least as large as
  -- that public estimate throughout the queue, not only after the token enters
  -- the claim window.  Otherwise a lower queue hint can make display_seconds
  -- fall below eta.seconds just outside the window and then jump back up when
  -- the next poll crosses the boundary, even while position is improving.
  if conf then
    display_queue_eta = math_max(display_queue_eta, eta)
  end

  -- V4 compatibility: keep honoring the per-route knobs while retaining the
  -- benchmarked constants as defaults.
  local max_multiple = tonumber(conf and conf.eta_display_max_multiple)
    or ETA_DISPLAY_MAX_MULTIPLE
  local hard_cap
  if max_multiple > 0 then
    hard_cap = eta * max_multiple
    display_queue_eta = math_min(display_queue_eta, hard_cap)
  end

  local avg_slot_time
  if initial_observation and effective_position > 0 then
    -- Derive one completed batch from the selected public ETA (shared Redis on
    -- the normal adaptive Cluster path) instead of consulting a worker-local
    -- sample which may be missing on the Kong worker that serves this poll.
    -- This keeps the first display cushion consistent across workers without
    -- another Redis round trip.
    local limit = tonumber(conf.limit) or 100
    if limit <= 0 then
      limit = 1
    end
    local batches_ahead = math_max(1, math_ceil(effective_position / limit))
    avg_slot_time = eta / batches_ahead
  elseif conf and labels then
    avg_slot_time = metrics.get_recent_slot_lifetime_avg(labels.route, labels.service,
      conf.adaptive_eta_sample_ttl or 30)
  end
  if avg_slot_time and avg_slot_time > 0 then
    processing_hint = math_max(processing_hint, avg_slot_time)
  end
  local processing_hint_max = tonumber(conf and conf.eta_display_processing_hint_max)
  if processing_hint_max == nil then
    processing_hint_max = ETA_DISPLAY_PROCESSING_HINT_MAX
  end
  if processing_hint_max >= 0 then
    processing_hint = math_min(processing_hint, processing_hint_max)
  end

  local display_eta = display_queue_eta + processing_hint
  if hard_cap then
    local rounded_cap = math_floor(hard_cap)
    local rounded_display = math_ceil(display_eta)
    return normalize_display_eta_components(
      math_max(1, math_min(rounded_display, rounded_cap)), display_queue_eta)
  end
  return normalize_display_eta_components(math_ceil(display_eta), display_queue_eta)
end

local function calculate_display_eta_for_response(position, eta, retry_after, conf, labels, metrics_data,
                                                  queue_eta_hint)
  local display_seconds, queue_seconds, processing_hint_seconds =
    calculate_display_eta_seconds(position, eta, retry_after, conf, labels, metrics_data, queue_eta_hint)

  local previous_display = tonumber(metrics_data and metrics_data.token_display_seconds)
  local previous_position = tonumber(metrics_data and metrics_data.token_position)
  local current_position = tonumber(position)
  if display_seconds and previous_display and previous_display > 0
    and display_seconds > previous_display
    and (not previous_position or not current_position or current_position <= previous_position)
  then
    -- Display is a user-facing hint for the same queue token. Route-wide EWMA
    -- can rise after another near-head request completes slowly; do not make
    -- a waiting user's visible countdown go backwards while their position is
    -- stable or improving. A display may rise only to follow a higher
    -- Redis-backed public ETA; apply that correction immediately instead of
    -- delaying it until the token crosses the claim-window boundary.
    local held_display = math_max(previous_display,
      math_ceil(tonumber(eta) or 0))
    display_seconds = held_display

    -- Keep the explanatory components aligned with the clamped display value.
    -- Prefer the components signed into the previous token. Tokens created by
    -- older V4 versions may only have ds, so normalize the newly calculated
    -- components in that case.
    local previous_queue = tonumber(metrics_data and metrics_data.token_queue_seconds)
    local previous_processing = tonumber(metrics_data
      and metrics_data.token_processing_hint_seconds)
    local component_queue
    if previous_processing and previous_processing > 0 then
      component_queue = display_seconds - previous_processing
    elseif previous_queue then
      component_queue = previous_queue
    end
    if not component_queue then
      component_queue = tonumber(queue_seconds)
    end
    if not component_queue or component_queue <= 0 then
      component_queue = display_seconds
    end

    display_seconds, queue_seconds, processing_hint_seconds =
      normalize_display_eta_components(display_seconds, component_queue)
  end

  return display_seconds, queue_seconds, processing_hint_seconds
end

-- ============================================================================
-- Identity Resolution (unique_by dedup)
-- ============================================================================

local EMPTY = {}
local function get_identifier(conf)
  if conf.unique_by == "consumer" then
    local consumer = kong.client.get_consumer()
    local id = (consumer or EMPTY).id
    if id then return queue_token.identity_hash("consumer", id), "consumer" end

  elseif conf.unique_by == "header" then
    local val = kong.request.get_header(conf.header_name)
    if val then return queue_token.identity_hash("header", val), "header" end
  end

  return queue_token.identity_hash("request", ngx.var.request_id) or ngx.var.request_id, "connection"
end

-- ============================================================================
-- Response Builders
-- ============================================================================

local function build_waiting_response(conf, position, eta, message, metrics_data, queue_token, already_queued, eta_mode, poll_hint_eta, reason, precomputed_retry_after, precomputed_retry_after_mode)
  local labels = get_metrics_labels()
  local retry_after = tonumber(precomputed_retry_after)
  local retry_after_mode = precomputed_retry_after_mode
  if not retry_after or retry_after <= 0 then
    retry_after, retry_after_mode = calculate_retry_after(position, poll_hint_eta or eta,
      conf, labels, metrics_data)
  else
    retry_after_mode = retry_after_mode or "precomputed"
  end
  local is_queued = queue_token ~= nil or (position and position > 0)
  local eta_known = eta ~= nil and eta > 0
  local status = is_queued and "queued" or "busy"
  reason = reason
    or (already_queued and "already_queued")
    or (is_queued and "waiting_room_queued")
    or "capacity_full"

  local body = build_response_body(status, reason, message or conf.waiting_message, {
    eta = {
      known = eta_known,
      mode = eta_mode,
    },
    poll = {
      after_seconds = retry_after,
      source = retry_after_mode,
    },
  })

  if already_queued then
    body.queue = { already_queued = true }
  end
  local headers = {
    ["Content-Type"] = "application/json",
    ["X-Waiting-Room"] = "true",
    ["X-Waiting-Room-Schema"] = RESPONSE_SCHEMA_VERSION,
    ["X-Waiting-Room-Status"] = status,
    ["X-Waiting-Room-Reason"] = reason,
    ["Retry-After"] = format_seconds(retry_after),
    ["X-Poll-After"] = format_fractional_seconds(retry_after),
  }

  if queue_token then
    headers["X-Queue-Token"] = queue_token
    body.queue = body.queue or {}
    body.queue.token = queue_token
    body.queue_token = queue_token
  end

  if (is_queued or conf.include_position) and position > 0 then
    body.queue = body.queue or {}
    body.queue.position = position
    body.queue_position = position
    headers["X-Queue-Position"] = tostring(position)
  end

  if (is_queued or conf.include_eta) and eta_known then
    body.eta.seconds = eta
    local display_seconds = tonumber(metrics_data and metrics_data.response_display_seconds)
    local queue_seconds = tonumber(metrics_data and metrics_data.response_queue_seconds)
    local processing_hint_seconds = tonumber(metrics_data and metrics_data.response_processing_hint_seconds)
    if not display_seconds or display_seconds <= 0 then
      display_seconds, queue_seconds, processing_hint_seconds =
        calculate_display_eta_for_response(position, eta, retry_after, conf, labels, metrics_data, poll_hint_eta)
    end
    body.eta.display_seconds = display_seconds
    body.eta.queue_seconds = queue_seconds
    body.eta.processing_hint_seconds = processing_hint_seconds
    body.estimated_wait_seconds = display_seconds
    headers["X-Estimated-Wait"] = tostring(eta)
    if eta_mode then
      headers["X-Waiting-Room-ETA-Mode"] = eta_mode
    end
  end

  if metrics_data and conf.include_metrics then
    headers["X-Inflight"] = tostring(metrics_data.inflight or 0)
    headers["X-Queue-Size"] = tostring(metrics_data.queue_size or 0)
    headers["X-Limit"] = tostring(metrics_data.limit or 0)
    body.metrics = {
      inflight = metrics_data.inflight or 0,
      queue_size = metrics_data.queue_size or 0,
      limit = metrics_data.limit or 0,
    }
  end

  return {
    status = conf.waiting_status_code,
    headers = headers,
    body = cjson.encode(body)
  }
end

local function set_metrics_headers(inflight, queue_size, limit)
  kong.response.set_header("X-Inflight", tostring(inflight))
  kong.response.set_header("X-Queue-Size", tostring(queue_size))
  kong.response.set_header("X-Limit", tostring(limit))
end

local function refresh_queue_token_observation(backend, conf, labels, route_key,
                                               member_id, token_payload, result,
                                               metrics_data)
  if not metrics_data
    or type(token_payload) ~= "table"
    or not result
    or result.error
  then
    return metrics_data
  end
  if result.not_found or result.expired or result.stale_generation
      or result.granted then
    return metrics_data
  end

  local position = tonumber(result.position)
  if not position or position <= 0 then
    return metrics_data
  end

  metrics_data = metrics_data or {}
  metrics_data.inflight = result.inflight or metrics_data.inflight or 0
  metrics_data.queue_size = result.queue_size_exact == false and token_payload.qsz
    or result.queue_size or metrics_data.queue_size or 0
  metrics_data.limit = metrics_data.limit or conf.limit or 0
  metrics_data.position = position
  metrics_data.queue_size_exact = result.queue_size_exact

  local eta, eta_mode, poll_hint_eta = calculate_eta(position, conf, labels, backend)
  local poll_after, poll_after_mode = calculate_retry_after(position, poll_hint_eta or eta,
    conf, labels, metrics_data)
  -- Tokens carry Redis TIME only (cv=2): the refresh needs the poll's clock.
  local observed_at = tonumber(result.redis_now)
  if not observed_at or observed_at <= 0 then
    return metrics_data
  end
  metrics_data.redis_now = observed_at
  record_queue_drain_observation(labels, token_payload.pos, position, token_payload.obs, observed_at)
  local claim_window = get_effective_claim_window(conf)
  local near_head_observed_at = tonumber(token_payload.nhobs)
  if position <= claim_window and (not near_head_observed_at or near_head_observed_at <= 0) then
    near_head_observed_at = observed_at
  end
  metrics_data.response_eta = eta
  metrics_data.response_eta_mode = eta_mode
  metrics_data.response_poll_hint_eta = poll_hint_eta
  metrics_data.response_poll_after = poll_after
  metrics_data.response_poll_after_mode = poll_after_mode
  metrics_data.token_position = token_payload.pos
  metrics_data.token_display_seconds = token_payload.ds
  metrics_data.token_queue_seconds = token_payload.dq
  metrics_data.token_processing_hint_seconds = token_payload.dp
  local display_seconds, queue_seconds, processing_hint_seconds =
    calculate_display_eta_for_response(position, eta, poll_after, conf, labels, metrics_data, poll_hint_eta)
  metrics_data.response_display_seconds = display_seconds
  metrics_data.response_queue_seconds = queue_seconds
  metrics_data.response_processing_hint_seconds = processing_hint_seconds

  local refreshed, err = queue_token.issue(route_key, member_id, token_payload.qs, conf, {
    position = position,
    queue_size = result.queue_size_exact == false and token_payload.qsz
      or result.queue_size,
    inflight = result.inflight or 0,
    observed_at = observed_at,
    redis_now = observed_at,
    queue_eta = eta,
    eta_mode = eta_mode,
    poll_after = poll_after,
    display_eta = display_seconds,
    display_queue_eta = queue_seconds,
    display_processing_hint = processing_hint_seconds,
    initial_eta = token_payload.iet,
    initial_observed_at = token_payload.iobs,
    initial_eta_mode = token_payload.iem,
    initial_eta_missing = token_payload.iet == nil and token_payload.iobs == nil,
    near_head_observed_at = near_head_observed_at,
  })

  if refreshed then
    metrics_data.public_queue_token = refreshed
  else
    kong.log.warn("waiting-room queue-token refresh failed: err=", err or "unknown")
  end

  return metrics_data
end

-- ============================================================================
-- Polling Token Handler
-- ============================================================================

local function handle_polling_token(backend, conf, labels, lease_id)
  local public_queue_token = kong.request.get_header("X-Queue-Token")
  if not public_queue_token or public_queue_token == "" then
    return nil, nil, nil
  end

  local limit = conf.limit
  local lease_ttl = get_lease_ttl(conf)
  local route_key = backend.route_key
  local member_id, token_payload_or_err = queue_token.resolve(route_key, public_queue_token, conf)
  if not member_id then
    kong.log.debug("waiting-room POLL INVALID: token_hash=", queue_token.redact(public_queue_token),
      " reason=", token_payload_or_err or "invalid")
    metrics.record_polling_invalid_token(labels.route, labels.service, token_payload_or_err or "invalid")
    return nil, nil, nil, "not_found"
  end

  local token_payload = token_payload_or_err
  local poll_claim_id, claim_err = queue_token.poll_claim_id(
    route_key, public_queue_token, token_payload, conf)
  if not poll_claim_id then
    kong.log.err("waiting-room POLL CLAIM ID failed: token_hash=",
      queue_token.redact(public_queue_token), " reason=",
      claim_err or "invalid")
    return nil, member_id, nil, "redis_unavailable"
  end

  local circuit_allowed, circuit_ticket = redis_circuit.acquire(
    route_key, conf, labels)
  if not circuit_allowed then
    redis_circuit.record_short_circuit(route_key, conf, labels)
    local fail_policy = get_fail_policy(conf)
    kong.log.warn("waiting-room polling Redis circuit open, ",
      fail_policy == "fail_closed" and "failing closed" or "failing open")
    metrics.record_redis_error(labels.route, labels.service, "polling_circuit_open")
    if fail_policy == "fail_closed" then
      return nil, member_id, nil, "redis_unavailable"
    end
    metrics.record_fail_open(labels.route, labels.service, "polling")
    return true, member_id, { source = "fail_open" }
  end

  local result
  local polling_backend = backend
  local t0 = now()
  local idle_threshold = conf.polling_idle_timeout or 210
  result = polling_backend:polling_check_and_claim(member_id, lease_id,
    lease_ttl, idle_threshold, false, token_payload.exp, token_payload.qs,
    { claim_id = poll_claim_id })
  local poll_delay_time = now() - t0

  if not result then
    kong.log.warn("waiting-room polling_check_and_claim failed")
    return nil, nil, nil
  end

  -- Handle Redis errors (OOM, script_failed, connection lost).
  if result.error then
    local fail_policy = get_fail_policy(conf)
    kong.log.warn("waiting-room polling Redis error, ",
      fail_policy == "fail_closed" and "failing closed: " or "failing open: ",
      result.error)
    metrics.record_redis_error(labels.route, labels.service, "polling")
    metrics.record_redis_operation_error(labels.route, labels.service, "polling_check_and_claim", result.error)
    redis_circuit.record_failure(route_key, conf, labels, circuit_ticket,
      result.error_kind)
    -- An identity conflict is a configuration or data conflict, not an
    -- outage: it fails closed under either fail_policy.
    local identity_conflict = type(result.error) == "string"
      and result.error:find("WR_V7_IDENTITY_CONFLICT", 1, true) ~= nil
    if fail_policy == "fail_closed" or identity_conflict then
      return nil, member_id, nil,
        identity_conflict and "identity_conflict" or "redis_unavailable"
    end
    metrics.record_fail_open(labels.route, labels.service, "polling")
    return true, member_id, { source = "fail_open" }
  end

  redis_circuit.record_success(route_key, conf, labels, circuit_ticket)
  metrics.record_redis_latency(labels.route, labels.service, "polling_check_and_claim", poll_delay_time)
  metrics.record_poll_claim_window(labels.route, labels.service, get_effective_claim_window(conf))

  local metrics_data = {
    inflight = result.inflight or 0,
    queue_size = result.queue_size or 0,
    queue_size_exact = result.queue_size_exact,
    limit = limit,
    position = result.position or 0,
    pending = result.pending or 0,
    observed_rank = result.observed_rank or 0,
    public_queue_token = public_queue_token,
    queue_score = token_payload.qs,
    token_eta = token_payload.eta,
    token_position = token_payload.pos,
    token_observed_at = token_payload.obs,
    token_eta_mode = token_payload.em,
    token_display_seconds = token_payload.ds,
    token_queue_seconds = token_payload.dq,
    token_processing_hint_seconds = token_payload.dp,
    initial_eta = token_payload.iet,
    initial_observed_at = token_payload.iobs,
    initial_eta_mode = token_payload.iem,
    redis_now = result.redis_now,
  }

  if result.claim_pending then
    -- No lease time left: the capacity is held by other requests, which the
    -- access phase still answers as an outage, so do not call it pending.
    local pending = (tonumber(result.claim_retry_after) or 0) > 0
    local outcome = pending and "claim_pending" or "claim_unavailable"
    metrics.record_polling_request(labels.route, labels.service, outcome)
    metrics_data.claim_retry_after = result.claim_retry_after
    return nil, member_id, metrics_data, "claim_pending"
  end
  if result.scan_attempted and result.scan_attempted > 0 then
    local head_evicted = result.head_evicted or 0
    local scan_examined = result.scan_examined or 0
    metrics.record_poll_head_scan(labels.route, labels.service, "attempt")
    metrics.record_poll_head_scan(labels.route, labels.service,
      head_evicted > 0 and "cleaned" or "no_stale")
    if scan_examined > 0 then
      metrics.record_poll_head_scan_examined(labels.route, labels.service, scan_examined)
    end
    if head_evicted > 0 then
      metrics.record_poll_head_scan_evicted(labels.route, labels.service, head_evicted)
    end
    if result.scan_cap_hit and result.scan_cap_hit > 0 then
      metrics.record_poll_head_scan(labels.route, labels.service, "cap_hit")
    end
  end

  if result.head_evicted and result.head_evicted > 0 then
    metrics.record_zombie_skip(labels.route, labels.service)
    metrics.record_zombie_cleaned_inline(labels.route, labels.service, result.head_evicted)
  end

  if result.granted then
    local completed_at = tonumber(result.redis_now)
    record_near_head_wait_observation(labels, token_payload.nhobs, completed_at)
    record_queue_grant_observation(labels, token_payload.pos, token_payload.obs, completed_at)
    record_eta_under_observation(labels, token_payload.eta, token_payload.obs, completed_at)
    metrics.record_polling_request(labels.route, labels.service, "granted")
    if result.observed_rank and result.observed_rank > 0 then
      metrics.record_poll_claim_rank(labels.route, labels.service, "granted", result.observed_rank)
    end
    if result.queue_wait then
      metrics.record_queue_wait_duration(labels.route, labels.service, result.queue_wait)
    end
    local latest_observed_at = tonumber(token_payload.obs)
    if token_payload.eta and latest_observed_at then
      metrics.record_eta_prediction(labels.route, labels.service, "latest",
        token_payload.em, token_payload.eta, completed_at - latest_observed_at)
    else
      metrics.record_eta_prediction(labels.route, labels.service, "latest")
    end
    local initial_observed_at = tonumber(token_payload.iobs)
    if token_payload.iet and initial_observed_at then
      metrics.record_eta_prediction(labels.route, labels.service, "initial",
        token_payload.iem, token_payload.iet, completed_at - initial_observed_at)
    else
      metrics.record_eta_prediction(labels.route, labels.service, "initial")
    end
    return true, member_id, metrics_data, nil, poll_claim_id
  end

  if result.expired or result.stale_generation then
    local reason = result.expired and "expired" or "stale_generation"
    kong.log.debug("waiting-room POLL TOKEN FENCE: token_hash=",
      queue_token.redact(public_queue_token), " reason=", reason)
    metrics.record_polling_invalid_token(labels.route, labels.service, reason)
    metrics.record_polling_request(labels.route, labels.service, reason)
    return nil, nil, {
      inflight = result.inflight or 0,
      queue_size = result.queue_size or 0,
      queue_size_exact = result.queue_size_exact,
      limit = limit,
      pending = result.pending or 0,
      redis_now = result.redis_now,
    }, "not_found"
  end

  if result.not_found then
    kong.log.debug("waiting-room POLL NOT_FOUND: token_hash=", queue_token.redact(public_queue_token),
      " inflight=", result.inflight or "?", " queue_size=", result.queue_size or "?",
      " — entry removed externally (zombie-skip or cleanup?)")
    metrics.record_polling_request(labels.route, labels.service, "not_found")
    local nf_metrics = {
      inflight = result.inflight or 0,
      queue_size = result.queue_size or 0,
      queue_size_exact = result.queue_size_exact,
      limit = limit,
      pending = result.pending or 0,
      public_queue_token = public_queue_token,
      queue_score = token_payload.qs,
      initial_eta = token_payload.iet,
      initial_observed_at = token_payload.iobs,
      initial_eta_mode = token_payload.iem,
    }
    return nil, nil, nf_metrics, "not_found"
  end

  -- Still queued: refresh the signed token's observation metadata.
  refresh_queue_token_observation(backend, conf, labels, route_key, member_id,
    token_payload, result, metrics_data)

  metrics.record_polling_request(labels.route, labels.service, "still_queued")
  return false, member_id, metrics_data
end

-- ============================================================================
-- Exports
-- ============================================================================

return {
  -- Constants
  DEFAULT_LEASE_TTL = DEFAULT_LEASE_TTL,
  DEFAULT_RETRY_AFTER = DEFAULT_RETRY_AFTER,
  DEFAULT_QUEUE_TIMEOUT = DEFAULT_QUEUE_TIMEOUT,
  DEFAULT_QUEUE_MAX_SIZE = DEFAULT_QUEUE_MAX_SIZE,
  CLEANUP_INTERVAL = CLEANUP_INTERVAL,
  ROUTE_STALE_TTL = ROUTE_STALE_TTL,

  -- Functions
  get_route_key = get_route_key,
  get_metrics_labels = get_metrics_labels,
  get_storage_backend = get_storage_backend,
  get_lease_ttl = get_lease_ttl,
  get_queue_timeout = get_queue_timeout,
  get_queue_max_size = get_queue_max_size,
  get_fail_policy = get_fail_policy,
  get_effective_claim_window = get_effective_claim_window,
  calculate_eta = calculate_eta,
  calculate_retry_after = calculate_retry_after,
  calculate_display_eta_for_response = calculate_display_eta_for_response,
  get_identifier = get_identifier,
  build_response_body = build_response_body,
  build_waiting_response = build_waiting_response,
  set_metrics_headers = set_metrics_headers,
  handle_polling_token = handle_polling_token,

  -- Re-export dependencies for submodules
  metrics = metrics,
  queue_token = queue_token,
  redis_circuit = redis_circuit,
  cjson = cjson,
}
