---
-- Waiting Room Plugin Prometheus Metrics Module
-- Writes metrics to prometheus_metrics shared dict
-- Metrics are automatically included in Kong's /metrics endpoint
--

local ngx = ngx
local now = ngx.now
local shared = ngx.shared
local math_min = math.min

local PREFIX = "waiting_room_"
local SHARED_DICT = "prometheus_metrics"
local ETA_RECENT_WINDOW = 10
local BUFFER_FLUSH_INTERVAL = 1
local BUFFER_MAX_KEYS = 4096
local REDIS_CONNECTION_LATENCY_BUCKETS = {
  0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
  0.1, 0.25, 0.5, 1, 2, 5,
}

-- These dimensions describe shared Redis connection pools, not individual
-- routes or endpoints. Keep every accepted value internal and finite so a raw
-- error, host, pool name, or caller-controlled value can never create a new
-- Prometheus series.
-- Redis Cluster connections are pooled inside the vendored library, which
-- does not report them; Cluster traffic is measured per call through
-- redis_transport_* instead.
local REDIS_CONNECTION_MODES = {
  standalone = true,
}
local REDIS_CONNECTION_ROLES = {
  command = true,
  blocking = true,
  subscriber = true,
  payload = true,
}
local REDIS_CONNECTION_MODE_ROLES = {
  standalone = {
    command = true,
    blocking = true,
    subscriber = true,
    payload = true,
  },
}
-- Outcomes of one Redis Cluster transport call (redis_transport.lua).
local REDIS_TRANSPORT_OUTCOMES = {
  success = true,
  definite = true,
  rejected = true,
  write_quorum_unavailable = true,
  ambiguous = true,
}
local REDIS_CONNECTION_OUTCOMES = {
  new = true,
  reused = true,
  timeout = true,
  backlog_rejected = true,
  error = true,
}

-- Label names for each metric (must match Prometheus format)
local LABEL_NAMES = {
  metrics_buffer_expected_workers = {},
  metrics_buffer_enabled = {"worker"},
  metrics_buffer_pending = {"worker"},
  metrics_buffer_flush_total = {"worker", "result"},
  metrics_buffer_overflow_total = {"worker"},
  requests_total = {"route", "service", "status", "mode"},
  polling_requests_total = {"route", "service", "result"},
  polling_invalid_token_total = {"route", "service", "reason"},
  dedup_total = {"route", "service", "identity_type"},
  inflight_total = {"route", "service", "strategy"},
  active_leases_total = {"route", "service"},
  pending_grants_total = {"route", "service"},
  queue_length = {"route", "service"},
  queue_max_size = {"route", "service"},
  limit = {"route", "service"},
  lock_retries_total = {"route", "service", "outcome"},
  release_fallback_total = {"route", "service", "strategy"},
  release_retry_total = {"route", "service", "operation", "result"},
  release_queue_total = {"route", "service", "result"},
  release_abandoned_total = {"route", "service", "reason"},
  config_disagreement_total = {"route", "service"},
  queue_token_pacing_total = {"route", "service", "result"},
  queue_token_pacing_delay_seconds = {"route", "service"},
  redis_errors_total = {"route", "service", "error_type"},
  redis_operation_errors_total = {"route", "service", "operation", "reason"},
  redis_publish_errors_total = {"route", "service", "operation", "reason"},
  redis_publish_latency_seconds = {"route", "service", "operation"},
  redis_script_events_total = {"event"},
  redis_circuit_events_total = {"route", "service", "endpoint", "event"},
  redis_circuit_open = {"route", "service", "endpoint"},
  redis_tls_disabled_with_password = {"route"},
  redis_transport_outcome_total = {"outcome"},
  redis_transport_call_latency_seconds = {"outcome"},
  redis_connection_total = {"mode", "role", "outcome"},
  redis_connection_latency_seconds = {"mode", "role", "outcome"},
  redis_pool_backlog_rejected_total = {"mode", "role"},
  server_wait_blpop_errors_total = {"route", "service", "reason"},
  server_wait_blpop_timeouts_total = {"route", "service"},
  fail_open_total = {"route", "service", "phase"},
  queue_overflow_total = {"route", "service"},
  timeout_total = {"route", "service"},
  queue_wait_seconds = {"route", "service"},
  slot_lifetime_seconds = {"route", "service"},
  redis_latency_seconds = {"route", "service", "operation"},
  pubsub_wakeup_total = {"route", "service"},
  pubsub_reconnect_total = {},
  payload_cache_operations_total = {"route", "service", "operation", "result"},
  payload_cache_bytes_total = {"route", "service", "operation"},
  subscriber_status = {"subscriber"},
  subscriber_expected = {"subscriber"},
  redis_keyspace_notifications_enabled = {"endpoint"},
  redis_keyspace_notifications_probe_total = {"endpoint", "result"},
  background_active_routes = {"worker"},
  background_timer_routes_total = {"timer", "worker", "result"},
  background_timer_eval_total = {"timer", "route", "service", "operation"},
  background_coordinator_timer_ready = {},
  background_coordinator_configured = {},
  background_coordinator_registry_size = {},
  background_coordinator_leader = {"worker"},
  background_coordinator_events_total = {"worker", "event"},
  background_coordinator_backend_total = {"worker", "result"},
  background_coordinator_tick_visits = {"worker"},
  background_coordinator_tick_redis_routes = {"worker"},
  coordinator_unready_seconds = {},
  cleanup_duration_seconds = {"route", "service"},
  cleanup_expired_total = {"route", "service", "type"},
  zombie_skip_total = {"route", "service"},
  zombie_cleaned_inline_total = {"route", "service"},
  zombie_skip_cap_hit_total = {"route", "service"},
  subscriber_promote_total = {"route", "service"},
  poll_claim_window = {"route", "service"},
  poll_claim_rank = {"route", "service", "result"},
  poll_head_scan_total = {"route", "service", "result"},
  poll_head_scan_examined_total = {"route", "service"},
  poll_head_scan_evicted_total = {"route", "service"},
  poll_hint_seconds = {"route", "service", "source", "mode"},
  poll_hint_cap_total = {"route", "service", "reason"},
  eta_sample_count = {"route", "service", "source"},
  eta_sample_age_seconds = {"route", "service", "source"},
  eta_unavailable_total = {"route", "service", "reason"},
  eta_prediction_error_seconds = {"route", "service", "scope", "mode"},
  eta_prediction_ratio = {"route", "service", "scope", "mode"},
  eta_prediction_total = {"route", "service", "scope", "result"},
}

local _M = {
  initialized = false
}

local counter_buffer = {}
local counter_buffer_keys = {}
local counter_buffer_key_count = 0
local counter_buffer_enabled = false
local counter_buffer_started = false
local counter_buffer_flushing = false

-- Get shared dict
local function get_dict()
  return shared[SHARED_DICT]
end

local function get_runtime_dict()
  return shared.waiting_room_store or get_dict()
end

local function worker_label()
  if ngx.worker and ngx.worker.id then
    return tostring(ngx.worker.id())
  end
  return "unknown"
end

-- Format labels with proper key="value" format
-- @param metric_name string The metric name (to lookup label names)
-- @param label_values table Array of label values
-- @return string Formatted labels like {route="example",service="backend"}
local function escape_label_value(value)
  return tostring(value or "")
    :gsub("\\", "\\\\")
    :gsub("\n", "\\n")
    :gsub('"', '\\"')
end

local function format_labels(metric_name, label_values)
  if not label_values or #label_values == 0 then
    return ""
  end

  local names = LABEL_NAMES[metric_name] or {}
  local parts = {}

  for i, value in ipairs(label_values) do
    local name = names[i] or ("label" .. i)
    parts[i] = name .. '="' .. escape_label_value(value) .. '"'
  end

  return "{" .. table.concat(parts, ",") .. "}"
end

local function metric_key(metric_name, label_values)
  return PREFIX .. metric_name .. format_labels(metric_name, label_values)
end

local function metric_bucket_key(metric_name, label_values, bucket)
  local names = LABEL_NAMES[metric_name] or {}
  local base_parts = {}
  for i, v in ipairs(label_values or {}) do
    local name = names[i] or ("label" .. i)
    base_parts[i] = name .. '="' .. escape_label_value(v) .. '"'
  end
  local base_labels = table.concat(base_parts, ",")
  if #base_labels > 0 then
    base_labels = base_labels .. ","
  end
  return PREFIX .. metric_name .. "_bucket{" .. base_labels .. 'le="' .. bucket .. '"}'
end

local function incr_key_direct(key, value)
  local dict = get_dict()
  if not dict then return end
  local _, err = dict:incr(key, value or 1, 0)
  if err and err ~= "not found" then
    ngx.log(ngx.DEBUG, "waiting-room metrics incr error: ", err)
  end
end

local function counter_inc_direct(metric_name, label_values, value)
  incr_key_direct(metric_key(metric_name, label_values), value or 1)
end

local function gauge_set_direct(metric_name, label_values, value)
  local dict = get_dict()
  if not dict then return false, "shared_dict_unavailable" end

  local ok, err = dict:set(metric_key(metric_name, label_values), value or 0)
  if not ok then
    ngx.log(ngx.WARN, "waiting-room metrics gauge set error: ", err)
    return false, err
  end
  return true
end

local function buffer_incr_key(key, value)
  if not counter_buffer_enabled or counter_buffer_flushing then
    incr_key_direct(key, value)
    return
  end

  if counter_buffer[key] == nil then
    if counter_buffer_key_count >= BUFFER_MAX_KEYS then
      counter_inc_direct("metrics_buffer_overflow_total", {worker_label()}, 1)
      incr_key_direct(key, value)
      return
    end
    if counter_buffer_key_count == 0 then
      -- Publish the nonempty state before touching worker-local data.  One
      -- shared write per empty->nonempty cycle keeps scrape readiness exact
      -- without giving up the benefit of buffering every counter update.
      local pending_ok = gauge_set_direct(
        "metrics_buffer_pending", {worker_label()}, 1)
      if not pending_ok then
        counter_buffer_enabled = false
        gauge_set_direct("metrics_buffer_enabled", {worker_label()}, 0)
        incr_key_direct(key, value)
        return
      end
    end
    counter_buffer_key_count = counter_buffer_key_count + 1
    counter_buffer_keys[counter_buffer_key_count] = key
    counter_buffer[key] = 0
  end

  counter_buffer[key] = counter_buffer[key] + (value or 1)
end

local function flush_counter_buffer()
  if counter_buffer_flushing then
    return true
  end

  local dict = get_dict()
  if not dict then
    return false
  end

  counter_buffer_flushing = true

  local remaining_keys = {}
  local remaining_count = 0
  local failed = 0
  local flushed = 0

  for i = 1, counter_buffer_key_count do
    local key = counter_buffer_keys[i]
    local value = counter_buffer[key]
    if value and value ~= 0 then
      local _, err = dict:incr(key, value, 0)
      if err and err ~= "not found" then
        failed = failed + 1
        remaining_count = remaining_count + 1
        remaining_keys[remaining_count] = key
        ngx.log(ngx.DEBUG, "waiting-room metrics buffer flush error: ", err)
      else
        counter_buffer[key] = nil
        flushed = flushed + 1
      end
    else
      counter_buffer[key] = nil
    end
  end

  counter_buffer_keys = remaining_keys
  counter_buffer_key_count = remaining_count
  counter_buffer_flushing = false

  local worker = worker_label()
  gauge_set_direct("metrics_buffer_pending", {worker}, remaining_count)
  if flushed > 0 or failed > 0 then
    counter_inc_direct("metrics_buffer_flush_total",
      {worker, failed > 0 and "partial" or "success"}, 1)
  end

  return failed == 0
end

-- ============================================================================
-- Initialize metrics
-- ============================================================================

function _M.init()
  if _M.initialized then
    return true
  end

  local dict = get_dict()
  if not dict then
    ngx.log(ngx.WARN, "waiting-room metrics: shared dict '", SHARED_DICT, "' not found")
    return false
  end

  _M.initialized = true
  ngx.log(ngx.INFO, "waiting-room metrics initialized using shared dict: ", SHARED_DICT)
  return true
end

function _M.init_worker()
  if not _M.init() then
    return false
  end

  if counter_buffer_started then
    return true
  end

  if not ngx.timer or not ngx.timer.every then
    return false
  end

  local expected_workers = ngx.worker and ngx.worker.count
    and ngx.worker.count() or nil
  if type(expected_workers) ~= "number"
      or expected_workers < 1
      or expected_workers ~= math.floor(expected_workers) then
    ngx.log(ngx.WARN,
      "waiting-room metrics buffer disabled: worker count is unavailable")
    return false
  end

  counter_buffer_enabled = true
  counter_buffer_started = true
  local expected_ok = gauge_set_direct(
    "metrics_buffer_expected_workers", {}, expected_workers)
  local pending_ok = gauge_set_direct(
    "metrics_buffer_pending", {worker_label()}, 0)
  local enabled_ok = expected_ok and pending_ok
    and gauge_set_direct("metrics_buffer_enabled", {worker_label()}, 1)
  if not enabled_ok then
    counter_buffer_enabled = false
    counter_buffer_started = false
    gauge_set_direct("metrics_buffer_enabled", {worker_label()}, 0)
    ngx.log(ngx.WARN,
      "waiting-room metrics buffer disabled: readiness publication failed")
    return false
  end

  local ok, err = ngx.timer.every(BUFFER_FLUSH_INTERVAL, function(premature)
    if premature then
      return
    end
    flush_counter_buffer()
  end)

  if not ok then
    counter_buffer_enabled = false
    counter_buffer_started = false
    gauge_set_direct("metrics_buffer_enabled", {worker_label()}, 0)
    ngx.log(ngx.WARN, "waiting-room metrics buffer disabled: failed to start flush timer: ", err)
    flush_counter_buffer()
    return false
  end

  ngx.log(ngx.INFO, "waiting-room metrics counter/histogram buffer enabled")
  return true
end

function _M.flush_buffer()
  return flush_counter_buffer()
end

function _M.buffer_pending()
  return counter_buffer_key_count
end

-- ============================================================================
-- Counter Operations
-- ============================================================================

local function counter_inc(metric_name, label_values, value)
  buffer_incr_key(metric_key(metric_name, label_values), value or 1)
end

-- ============================================================================
-- Gauge Operations
-- ============================================================================

local function gauge_set(metric_name, label_values, value)
  gauge_set_direct(metric_name, label_values, value)
end

-- ============================================================================
-- Histogram Operations
-- ============================================================================

local function histogram_observe(metric_name, label_values, value, buckets)
  local dict = get_dict()
  if not dict then return end

  local bucket_list = buckets or {0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

  local label_str = format_labels(metric_name, label_values)

  -- Increment appropriate buckets
  for _, bucket in ipairs(bucket_list) do
    if value <= bucket then
      buffer_incr_key(metric_bucket_key(metric_name, label_values, string.format("%.5f", bucket)), 1)
    end
  end

  -- Always increment +Inf bucket
  buffer_incr_key(metric_bucket_key(metric_name, label_values, "+Inf"), 1)

  -- Increment count
  local count_key = PREFIX .. metric_name .. "_count" .. label_str
  buffer_incr_key(count_key, 1)

  -- Add to sum (atomic incr to avoid race condition across workers)
  local sum_key = PREFIX .. metric_name .. "_sum" .. label_str
  buffer_incr_key(sum_key, value)
end

-- ============================================================================
-- Convenience Methods
-- ============================================================================

-- Record request start time in ngx.ctx
function _M.record_start()
  ngx.ctx.waiting_room_start_time = now()
end

-- Record the moment a request actually owns a serving slot. This is separate
-- from request start because server_wait requests can sit in queue inside Kong
-- before reaching the upstream service.
function _M.record_slot_start()
  ngx.ctx.waiting_room_slot_start = now()
end

-- Record queue entry time
function _M.record_queue_start()
  ngx.ctx.waiting_room_queue_start = now()
end

-- Record request outcome
function _M.record_request(route, service, strategy, status, mode)
  counter_inc("requests_total", {route, service, status, mode})
end

-- Record polling mode request outcome.
-- result examples: granted, still_queued, not_found.
function _M.record_polling_request(route, service, result)
  counter_inc("polling_requests_total", {route, service, result})
end

function _M.record_polling_invalid_token(route, service, reason)
  counter_inc("polling_invalid_token_total", {route, service, reason or "invalid"})
end

-- Record dedup hit (unique_by: identity already has a queue entry)
-- identity_type: "consumer", "header"
function _M.record_dedup(route, service, identity_type)
  counter_inc("dedup_total", {route, service, identity_type})
end

-- Record lock retry outcome
function _M.record_lock_retry(route, service, outcome)
  counter_inc("lock_retries_total", {route, service, outcome})
end

-- Record one attempt to obtain a usable Redis connection. The caller reports
-- only canonical outcomes; malformed or unbounded dimensions are dropped
-- rather than mapped to an "unknown" series. A connection marked "new" is
-- ready after its required authentication/selection/attestation, while a
-- "reused" connection was obtained from the matching keepalive pool.
function _M.record_redis_connection(mode, role, outcome, duration)
  if not REDIS_CONNECTION_MODES[mode]
      or not REDIS_CONNECTION_ROLES[role]
      or not REDIS_CONNECTION_MODE_ROLES[mode][role]
      or not REDIS_CONNECTION_OUTCOMES[outcome] then
    return false
  end

  duration = tonumber(duration)
  if not duration or duration < 0 or duration ~= duration
      or duration == math.huge or duration == -math.huge then
    return false
  end

  local labels = {mode, role, outcome}
  counter_inc("redis_connection_total", labels)
  histogram_observe("redis_connection_latency_seconds", labels, duration,
    REDIS_CONNECTION_LATENCY_BUCKETS)
  if outcome == "backlog_rejected" then
    counter_inc("redis_pool_backlog_rejected_total", {mode, role})
  end
  return true
end

-- Record Redis error
function _M.record_redis_error(route, service, error_type)
  counter_inc("redis_errors_total", {route, service, error_type})
end

-- Classify Redis/client errors into bounded label values.
function _M.classify_redis_error(err)
  local msg = tostring(err or ""):lower()

  if msg == "" or msg == "nil" then
    return "unknown"
  end
  if msg:find("timeout", 1, true)
      or msg:find("timed out", 1, true)
      or msg:find("deadline exceeded", 1, true) then
    return "timeout"
  end
  if msg:find("oom", 1, true) or msg:find("out of memory", 1, true) then
    return "oom"
  end
  local server_msg = msg:gsub("^err%s+", "")
  if msg == "redis_write_unavailable"
      or server_msg == "noreplicas"
      or server_msg:match("^noreplicas[%s:]") then
    return "no_replicas"
  end
  if msg:find("noscript", 1, true) then
    return "noscript"
  end
  if msg:find("too many waiting connect operations", 1, true) then
    return "pool_saturated"
  end
  if msg:find("wrongtype", 1, true) or msg:find("script", 1, true) or msg:find("eval", 1, true) then
    return "script_failed"
  end
  if msg:find("refused", 1, true)
    or msg:find("closed", 1, true)
    or msg:find("reset", 1, true)
    or msg:find("broken pipe", 1, true)
    or msg:find("connection", 1, true)
    or msg:find("connect", 1, true) then
    return "connect_failed"
  end

  return "redis_error"
end

-- Record Redis error by exact plugin operation with bounded reason labels.
function _M.record_redis_operation_error(route, service, operation, err)
  counter_inc("redis_operation_errors_total",
    {route, service, operation, _M.classify_redis_error(err)})
end

function _M.record_redis_publish_error(route, service, operation, err)
  counter_inc("redis_publish_errors_total",
    {route, service, operation or "publish", _M.classify_redis_error(err)})
end

function _M.record_redis_publish_latency(route, service, operation, duration)
  histogram_observe("redis_publish_latency_seconds",
    {route, service, operation or "publish"}, duration,
    {0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1})
end

function _M.record_redis_script_event(event)
  counter_inc("redis_script_events_total", {event or "unknown"})
end

function _M.record_redis_circuit_event(route, service, endpoint, event)
  counter_inc("redis_circuit_events_total",
    {route, service, endpoint or "unknown", event or "unknown"})
end

function _M.set_redis_circuit_open(route, service, endpoint, state)
  gauge_set("redis_circuit_open", {route, service, endpoint or "unknown"}, state or 0)
end

function _M.set_redis_tls_disabled_with_password(route, state)
  gauge_set("redis_tls_disabled_with_password", {route or "global"}, state or 0)
end

-- One Redis Cluster transport call (EVALSHA, plus EVAL after NOSCRIPT) by
-- outcome, and its latency including any slot refresh the library runs
-- inside the call. Unknown outcomes create no series.
function _M.record_redis_transport_call(outcome, duration)
  if not REDIS_TRANSPORT_OUTCOMES[outcome] then
    return false
  end
  duration = tonumber(duration)
  if not duration or duration < 0 or duration ~= duration
      or duration == math.huge then
    return false
  end
  counter_inc("redis_transport_outcome_total", {outcome})
  histogram_observe("redis_transport_call_latency_seconds", {outcome},
    duration, REDIS_CONNECTION_LATENCY_BUCKETS)
  return true
end

function _M.record_server_wait_blpop_error(route, service, err)
  counter_inc("server_wait_blpop_errors_total",
    {route, service, _M.classify_redis_error(err)})
end

function _M.record_server_wait_blpop_timeout(route, service)
  counter_inc("server_wait_blpop_timeouts_total", {route, service})
end

-- Update Redis/global state gauges from a Redis-confirmed snapshot.
-- active_leases_total is the source-of-truth backend occupancy gauge for
-- multi-pod monitoring. inflight_total remains a local lifecycle debug gauge.
function _M.update_global_state(route, service, active_leases, queue_size, limit_val, pending, queue_max_size)
  if active_leases ~= nil then
    gauge_set("active_leases_total", {route, service}, active_leases)
  end
  if queue_size ~= nil then
    gauge_set("queue_length", {route, service}, queue_size)
  end
  if queue_max_size ~= nil then
    gauge_set("queue_max_size", {route, service}, queue_max_size)
  end
  if limit_val ~= nil then
    gauge_set("limit", {route, service}, limit_val)
  end
  if pending ~= nil then
    gauge_set("pending_grants_total", {route, service}, pending)
  end
end

-- Update legacy gauges from a possibly cached/local snapshot.
-- Deliberately does not update active_leases_total; callers must use
-- update_global_state only when the values came from Redis or another
-- authoritative source.
function _M.update_gauges(route, service, strategy, inflight, queue_size, limit_val, pending, queue_max_size)
  _M.update_global_state(route, service, nil, queue_size, limit_val, pending, queue_max_size)
end

-- Increment inflight gauge (atomic operation)
function _M.increment_inflight(route, service, strategy)
  local dict = get_runtime_dict()
  if not dict then return end

  local key = PREFIX .. "inflight_total" .. format_labels("inflight_total", {route, service, strategy})
  -- Use atomic incr to avoid race conditions across workers
  local new_val, err = dict:incr(key, 1, 0)
  if err then
    ngx.log(ngx.DEBUG, "waiting-room metrics increment inflight error: ", err)
  end
end

-- Decrement inflight gauge (atomic operation)
function _M.decrement_inflight(route, service, strategy)
  local dict = get_runtime_dict()
  if not dict then return end

  local key = PREFIX .. "inflight_total" .. format_labels("inflight_total", {route, service, strategy})
  -- Use atomic incr with -1 to avoid race conditions across workers
  local new_val, err = dict:incr(key, -1, 0)
  if err then
    ngx.log(ngx.DEBUG, "waiting-room metrics decrement inflight error: ", err)
  end
  -- Ensure we don't go negative (could happen if increment was missed)
  if new_val and new_val < 0 then
    dict:set(key, 0)
  end
end

-- Record queue wait time
function _M.record_queue_wait(route, service)
  if ngx.ctx.waiting_room_queue_start then
    local wait_time = now() - ngx.ctx.waiting_room_queue_start
    _M.record_queue_wait_duration(route, service, wait_time)
  end
end

-- Record queue wait time when the caller already knows the queue duration.
-- Polling mode uses this because enqueue and claim happen on different HTTP requests.
function _M.record_queue_wait_duration(route, service, wait_time)
  if wait_time and wait_time >= 0 then
    histogram_observe("queue_wait_seconds", {route, service}, wait_time,
      {0.1, 0.5, 1, 2, 5, 10, 30, 60, 120})
  end
end

-- Record slot lifetime
function _M.record_slot_lifetime(route, service)
  local slot_start = ngx.ctx.waiting_room_slot_start or ngx.ctx.waiting_room_start_time
  if slot_start then
    local lifetime = now() - slot_start
    histogram_observe("slot_lifetime_seconds", {route, service}, lifetime,
      {0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30})
    _M.record_recent_slot_lifetime(route, service, lifetime)
  end
end

function _M.record_recent_slot_lifetime(route, service, lifetime)
  if not lifetime or lifetime < 0 then
    return
  end

  local dict = get_runtime_dict()
  if not dict then
    return
  end

  local base = PREFIX .. "eta_recent_slot_lifetime:"
    .. tostring(route or "default") .. ":"
    .. tostring(service or "default")
  local idx = dict:incr(base .. ":idx", 1, 0)
  if not idx then
    return
  end

  local slot = ((idx - 1) % ETA_RECENT_WINDOW) + 1
  local value_key = base .. ":v:" .. slot
  local time_key = base .. ":t:" .. slot
  local old = dict:get(value_key)

  dict:set(value_key, lifetime)
  dict:set(time_key, now())
  dict:incr(base .. ":sum", lifetime - (old or 0), 0)

  if old == nil then
    local count = dict:incr(base .. ":count", 1, 0)
    if count and count > ETA_RECENT_WINDOW then
      dict:set(base .. ":count", ETA_RECENT_WINDOW)
    end
  end
end

function _M.get_recent_slot_lifetime_avg(route, service, max_age_seconds)
  local dict = get_runtime_dict()
  if not dict then
    return nil
  end

  local base = PREFIX .. "eta_recent_slot_lifetime:"
    .. tostring(route or "default") .. ":"
    .. tostring(service or "default")
  local count = math_min(dict:get(base .. ":count") or 0, ETA_RECENT_WINDOW)

  if count <= 0 then
    return nil
  end

  local current_time = now()
  local max_age = tonumber(max_age_seconds) or 30
  local cutoff = current_time - max_age
  local fresh_count = 0
  local fresh_sum = 0
  local newest_sample_time

  for slot = 1, ETA_RECENT_WINDOW do
    local sample_time = dict:get(base .. ":t:" .. slot)
    if sample_time and tonumber(sample_time) >= cutoff then
      local value = dict:get(base .. ":v:" .. slot)
      if value and tonumber(value) and tonumber(value) > 0 then
        fresh_sum = fresh_sum + tonumber(value)
        fresh_count = fresh_count + 1
        if not newest_sample_time or tonumber(sample_time) > newest_sample_time then
          newest_sample_time = tonumber(sample_time)
        end
      end
    end
  end

  if fresh_count <= 0 or fresh_sum <= 0 then
    return nil, 0, ETA_RECENT_WINDOW
  end

  return fresh_sum / fresh_count, fresh_count, ETA_RECENT_WINDOW,
    newest_sample_time and (current_time - newest_sample_time) or nil
end

-- Record release fallback
function _M.record_release_fallback(route, service, strategy)
  counter_inc("release_fallback_total", {route, service, strategy})
end

function _M.record_release_retry(route, service, operation, result)
  counter_inc("release_retry_total", {route, service, operation, result})
end

-- Release queue attempts: released, not_found, retry, circuit_wait.
function _M.record_release_queue(route, service, result)
  counter_inc("release_queue_total", {route, service, result})
end

-- Release dropped before Redis confirmed it; the lease TTL frees the slot.
-- reason: expired (past the lease's local expiry), overflow, shutdown, invalid.
function _M.record_release_abandoned(route, service, reason)
  counter_inc("release_abandoned_total", {route, service, reason})
end

-- The owner's stored tunables differ from this node's; the call
-- proceeded with this node's values.
function _M.record_config_disagreement(route, service)
  counter_inc("config_disagreement_total", {route, service})
end

-- Record queue overflow
function _M.record_queue_overflow(route, service)
  counter_inc("queue_overflow_total", {route, service})
end

-- Record timeout
function _M.record_timeout(route, service)
  counter_inc("timeout_total", {route, service})
end

-- Record fail-open event (dedicated counter for alerting)
-- phase: "access" (Redis error during admission), "release" (Redis error during slot release)
function _M.record_fail_open(route, service, phase)
  counter_inc("fail_open_total", {route, service, phase})
end

-- Record Redis operation latency
-- operation: "try_admit_or_enqueue", "polling_check_and_claim", "release_slot", etc.
function _M.record_redis_latency(route, service, operation, duration)
  histogram_observe("redis_latency_seconds", {route, service, operation}, duration,
    {0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1})
end

-- Record Pub/Sub wakeup (subscriber received grant notification)
function _M.record_pubsub_wakeup(route, service, num_granted)
  counter_inc("pubsub_wakeup_total", {route, service}, num_granted or 1)
end

-- Record Pub/Sub subscriber reconnection
function _M.record_pubsub_reconnect()
  counter_inc("pubsub_reconnect_total", {})
end

-- Record payload cache operation (store/restore/delete)
-- operation: "store", "restore", "delete"
-- result: "success", "error"
function _M.record_payload_cache_operation(route, service, operation, result)
  counter_inc("payload_cache_operations_total", {route, service, operation, result})
end

-- Record payload cache bytes transferred
-- operation: "store", "restore"
function _M.record_payload_cache_bytes(route, service, operation, bytes)
  counter_inc("payload_cache_bytes_total", {route, service, operation}, bytes)
end

-- Set Redis subscriber status (1=connected, 0=disconnected).
-- Backward-compatible call style: set_subscriber_status(status) records "qs".
function _M.set_subscriber_status(subscriber, status)
  if status == nil then
    status = subscriber
    subscriber = "qs"
  end
  gauge_set("subscriber_status", {subscriber or "unknown"}, status)
end

function _M.set_subscriber_expected(subscriber, expected)
  gauge_set("subscriber_expected", {subscriber or "unknown"}, expected or 0)
end

function _M.set_redis_keyspace_notifications_enabled(endpoint, status)
  gauge_set("redis_keyspace_notifications_enabled", {endpoint or "unknown"}, status)
end

function _M.record_redis_keyspace_notifications_probe(endpoint, result)
  counter_inc("redis_keyspace_notifications_probe_total",
    {endpoint or "unknown", result or "unknown"})
end

function _M.set_background_active_routes(worker, count)
  gauge_set("background_active_routes", {worker or "unknown"}, count or 0)
end

function _M.record_background_timer_routes(timer, worker, result, count)
  counter_inc("background_timer_routes_total",
    {timer or "unknown", worker or "unknown", result or "processed"}, count or 1)
end

function _M.record_background_timer_eval(timer, route, service, operation, count)
  counter_inc("background_timer_eval_total",
    {timer or "unknown", route, service, operation or "unknown"}, count or 1)
end

local BACKGROUND_COORDINATOR_EVENTS = {
  config_invalid = true,
  registration_error = true,
  readiness_error = true,
  registry_full = true,
  registry_poisoned = true,
  shared_dict_error = true,
  registered = true,
  leader_active = true,
  leader_error = true,
  registry_error = true,
  config_missing = true,
  config_pruned = true,
  stale_removed = true,
  tick_overlap = true,
  tick_error = true,
  timer_error = true,
  touch_buffered = true,
  touch_buffer_overflow = true,
  registry_repaired = true,
}

local BACKGROUND_COORDINATOR_RESULTS = {
  success = true,
  error = true,
}

function _M.set_background_coordinator_timer_ready(ready)
  gauge_set("background_coordinator_timer_ready", {}, ready or 0)
end

function _M.set_background_coordinator_configured(count)
  gauge_set("background_coordinator_configured", {}, count or 0)
end

function _M.set_background_coordinator_registry_size(count)
  gauge_set("background_coordinator_registry_size", {}, count or 0)
end

function _M.set_background_coordinator_leader(worker, ready)
  gauge_set("background_coordinator_leader", {worker or "unknown"}, ready or 0)
end

-- Seconds the pod has gone without a ready background coordinator (age of
-- the last leader heartbeat); 0 while a leader is ready.  One pod-level
-- series, written by every worker's timer, so a dead worker leaves no stale
-- value behind.
function _M.set_coordinator_unready_seconds(seconds)
  gauge_set("coordinator_unready_seconds", {}, seconds or 0)
end

function _M.record_background_coordinator_event(worker, event, count)
  local bounded_event = BACKGROUND_COORDINATOR_EVENTS[event]
    and event or "registry_error"
  counter_inc("background_coordinator_events_total",
    {worker or "unknown", bounded_event}, count or 1)
end

function _M.record_background_coordinator_backend(worker, result, count)
  local bounded_result = BACKGROUND_COORDINATOR_RESULTS[result]
    and result or "error"
  counter_inc("background_coordinator_backend_total",
    {worker or "unknown", bounded_result}, count or 1)
end

function _M.record_background_coordinator_tick(worker, visits, redis_routes)
  gauge_set("background_coordinator_tick_visits",
    {worker or "unknown"}, visits or 0)
  gauge_set("background_coordinator_tick_redis_routes",
    {worker or "unknown"}, redis_routes or 0)
end

-- Record background cleanup sweeper duration
function _M.record_cleanup_duration(route, service, duration)
  histogram_observe("cleanup_duration_seconds", {route, service}, duration,
    {0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5})
end

-- Record cleanup expired entries count
-- entry_type: "queue", "lease"
function _M.record_cleanup_expired(route, service, entry_type, count)
  counter_inc("cleanup_expired_total", {route, service, entry_type}, count)
end

-- Record zombie-skip events (v1.4.3: inline cleanup in try_admit_or_enqueue)
-- Tracks how often the zombie-skip path triggers (abnormal state: idle server + non-empty queue)
function _M.record_zombie_skip(route, service)
  counter_inc("zombie_skip_total", {route, service})
end

-- Record zombie entries cleaned inline during try_admit_or_enqueue
-- Tracks actual zombie heads removed per admission request
function _M.record_zombie_cleaned_inline(route, service, count)
  counter_inc("zombie_cleaned_inline_total", {route, service}, count)
end

-- Record when zombie-skip hit the safety cap (more zombies may remain)
-- High rate = queue has persistent zombie buildup exceeding cap
function _M.record_zombie_skip_cap_hit(route, service)
  counter_inc("zombie_skip_cap_hit_total", {route, service})
end

-- server_wait still uses promote_queue_head as a safety path.
function _M.record_subscriber_promote(route, service, count)
  counter_inc("subscriber_promote_total", {route, service}, count)
end

function _M.record_queue_token_pacing(route, service, result)
  counter_inc("queue_token_pacing_total", {route, service, result or "unknown"})
end

function _M.record_queue_token_pacing_delay(route, service, value)
  if value and value >= 0 then
    histogram_observe("queue_token_pacing_delay_seconds", {route, service}, value,
      {0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 10})
  end
end

-- Record current claim window value so dashboard/benchmarks can correlate
-- admitted throughput and FIFO relaxation.
function _M.record_poll_claim_window(route, service, claim_window)
  gauge_set("poll_claim_window", {route, service}, claim_window or 0)
end

-- Record the observed queue rank at claim time. Low rank means strict FIFO; a
-- high rank means the larger claim window admitted farther from the head.
function _M.record_poll_claim_rank(route, service, result, rank)
  if not rank or rank <= 0 then
    return
  end
  histogram_observe("poll_claim_rank", {route, service, result}, rank,
    {1, 2, 3, 5, 10, 15, 20, 30, 50, 100})
end

-- Record bounded stale-head scan decisions inside polling_check_and_claim.
-- result: "attempt", "no_stale", "cleaned", "cap_hit"
function _M.record_poll_head_scan(route, service, result)
  counter_inc("poll_head_scan_total", {route, service, result})
end

-- Record number of queue heads inspected by polling_check_and_claim head-scan.
function _M.record_poll_head_scan_examined(route, service, count)
  counter_inc("poll_head_scan_examined_total", {route, service}, count)
end

-- Record number of queue heads evicted by polling_check_and_claim head-scan.
function _M.record_poll_head_scan_evicted(route, service, count)
  counter_inc("poll_head_scan_evicted_total", {route, service}, count)
end

-- Record emitted or dark-launched poll hint values.
-- source: static, fallback, adaptive, adaptive_candidate
-- mode: emitted, dark_launch
function _M.record_poll_hint(route, service, source, mode, seconds)
  if not seconds or seconds <= 0 then
    return
  end
  histogram_observe("poll_hint_seconds", {route, service, source, mode}, seconds,
    {0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 20, 30, 60, 120})
end

-- Record why a poll hint was capped.
-- reason examples: emitted_idle_timeout, candidate_idle_timeout
function _M.record_poll_hint_cap(route, service, reason)
  counter_inc("poll_hint_cap_total", {route, service, reason or "unknown"})
end

-- Record ETA sample health used by adaptive ETA/poll-hint calculations.
function _M.record_eta_sample_state(route, service, source, count, age_seconds)
  gauge_set("eta_sample_count", {route, service, source}, count or 0)
  gauge_set("eta_sample_age_seconds", {route, service, source},
    age_seconds and age_seconds >= 0 and age_seconds or -1)
end

-- Record why ETA was unavailable for a queued response.
function _M.record_eta_unavailable(route, service, reason)
  counter_inc("eta_unavailable_total", {route, service, reason or "unknown"})
end

-- Compare an ETA displayed to the client with the actual remaining wait once
-- the queued token is granted. scope examples: "latest", "initial".
function _M.record_eta_prediction(route, service, scope, mode, predicted_seconds,
                                  actual_seconds)
  predicted_seconds = tonumber(predicted_seconds)
  actual_seconds = tonumber(actual_seconds)
  scope = scope or "unknown"

  if not predicted_seconds or predicted_seconds <= 0
    or not actual_seconds or actual_seconds < 0 then
    counter_inc("eta_prediction_total", {route, service, scope, "missing"})
    return
  end

  local error_seconds = math.abs(actual_seconds - predicted_seconds)
  local ratio = error_seconds / math.max(actual_seconds, 0.001)

  histogram_observe("eta_prediction_error_seconds",
    {route, service, scope, mode or "unknown"}, error_seconds,
    {0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120})
  histogram_observe("eta_prediction_ratio",
    {route, service, scope, mode or "unknown"}, ratio,
    {0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10})
  counter_inc("eta_prediction_total", {route, service, scope, "recorded"})
end

return _M
