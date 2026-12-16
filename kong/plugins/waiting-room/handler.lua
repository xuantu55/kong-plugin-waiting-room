---
-- Kong Waiting Room Plugin
-- Concurrent limiting with a bounded relaxed-FIFO waiting room
--
-- Architecture:
-- - inflight: number of requests currently running (or active leases)
-- - queue: FIFO queue of waiting request IDs
-- - lease:<req_id>: marks that request holds a slot (with TTL as safety net)
--
-- Storage: Redis, standalone or Cluster, through the V7 scripts
-- (storage_redis_v7.lua and redis_transport.lua). Clients wait by polling.
--
-- Module structure:
-- - handler.lua: thin dispatcher (this file)
-- - helpers.lua: constants, response builders, polling token, ETA
-- - queue_size_cache.lua: per-worker queue-size cache
-- - redis_access.lua: access handler
-- - response.lua: metrics headers (header_filter), slot release at
--   body end or in log, through release_queue.lua
-- - background_coordinator.lua: cleanup and gauges of every route
--

local kong = kong
local ngx = ngx
local math_ceil = math.ceil

local helpers = require "kong.plugins.waiting-room.helpers"
local background_coordinator = require "kong.plugins.waiting-room.background_coordinator"
local handle_redis_access = require "kong.plugins.waiting-room.redis_access"
local response = require "kong.plugins.waiting-room.response"

local metrics = helpers.metrics

local get_route_key = helpers.get_route_key
local get_metrics_labels = helpers.get_metrics_labels
local get_storage_backend = helpers.get_storage_backend
local get_identifier = helpers.get_identifier
local get_fail_policy = helpers.get_fail_policy

local WaitingRoomHandler = {
  VERSION = "1.0.0-rc.1",
  PRIORITY = 900,
}

function WaitingRoomHandler:configure(configs)
  return background_coordinator.configure(configs)
end

function WaitingRoomHandler:init_worker()
  metrics.init_worker()

  local coordinator_ok, coordinator_err = background_coordinator.init_worker()
  if not coordinator_ok then
    kong.log.err("waiting-room background coordinator unavailable: ",
      coordinator_err or "initialization failed")
  end
end


local function unavailable_response(conf, reason, message)
  local retry_after = tonumber(conf.retry_after) or 1
  return kong.response.exit(503,
    helpers.cjson.encode(helpers.build_response_body("unavailable",
      reason, message, {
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


-- ============================================================================
-- access
-- ============================================================================

-- Kong validates a plugin config when it is written, but a config stored in
-- the database before the 3.2 removals (or beyond the 3.2 bounds) loads
-- as is. Such a route must not silently run as plain polling, so it fails
-- closed; fail_policy never applies. The verdict is computed once per conf
-- table (Kong builds a new one on every config change) and cached.
local MAX_RETENTION_SECONDS = 86400
local INVALID_CONFIG_LOG_INTERVAL = 60
-- The verdict also holds the per-route last-log times, so they are
-- collected with the conf instead of accumulating across config changes.
local config_verdicts = setmetatable({}, { __mode = "k" })

local function invalid_config_field(conf)
  if conf.payload_cache_enabled == true then
    return "payload_cache_enabled", "the payload cache was removed in 3.2"
  end
  if conf.queue_token_pacing_enabled == true then
    return "queue_token_pacing_enabled", "queue-token pacing was removed in 3.2"
  end
  if conf.wait_mode ~= nil and conf.wait_mode ~= "polling" then
    return "wait_mode", "only 'polling' exists since 3.2"
  end
  if conf.strategy ~= nil and conf.strategy ~= "redis" then
    return "strategy", "only 'redis' exists since 3.2"
  end
  if type(conf.queue_timeout) == "number"
      and conf.queue_timeout > MAX_RETENTION_SECONDS then
    return "queue_timeout", "must be at most 86400 seconds"
  end
  if type(conf.lease_ttl) == "number"
      and conf.lease_ttl > MAX_RETENTION_SECONDS then
    return "lease_ttl", "must be at most 86400 seconds"
  end
  return nil
end

-- Returns the verdict of an invalid config ({ field, reason, logged_at }),
-- or nil for a valid one.
local function config_violation(conf)
  local verdict = config_verdicts[conf]
  if verdict == nil then
    local field, reason = invalid_config_field(conf)
    verdict = field and { field = field, reason = reason, logged_at = {} }
      or false
    config_verdicts[conf] = verdict
  end
  return verdict or nil
end

local function log_invalid_config(verdict, route_key)
  local at = ngx.now()
  local last = verdict.logged_at[route_key]
  if last and at - last < INVALID_CONFIG_LOG_INTERVAL then return end
  verdict.logged_at[route_key] = at
  kong.log.err("waiting-room route ", tostring(route_key),
    " failing closed: invalid stored configuration, field ", verdict.field,
    ": ", verdict.reason, "; update the plugin configuration")
end

function WaitingRoomHandler:access(conf)
  local route_key = get_route_key()
  local request_id = ngx.var.request_id
  local labels = get_metrics_labels()

  metrics.init()

  local violation = config_violation(conf)
  if violation then
    log_invalid_config(violation, route_key)
    metrics.record_request(labels.route, labels.service, conf.strategy,
      "rejected", "invalid_config")
    return unavailable_response(conf, "waiting_room_misconfigured",
      "Waiting room configuration is invalid. Please retry later.")
  end

  local backend, err = get_storage_backend(conf, route_key, labels)
  if not backend then
    kong.log.err("waiting-room Failed to create storage backend: ", err)
    if get_fail_policy(conf) == "fail_open" then
      metrics.record_fail_open(labels.route, labels.service, "backend_init")
      metrics.record_request(labels.route, labels.service, conf.strategy,
        "admitted", "fail_open")
      return
    end

    metrics.record_request(labels.route, labels.service, conf.strategy,
      "rejected", "redis_unavailable")
    return unavailable_response(conf, "waiting_room_unavailable",
      "Waiting room storage is unavailable. Please retry later.")
  end

  local descriptor = backend.background_descriptor
    and backend:background_descriptor() or nil
  local registered, register_err = background_coordinator.touch(descriptor)
  if not registered then
    -- Registration never gates admission (a stalled or respawning leader
    -- must not 503 the pod).  The touch is buffered and retried by this
    -- worker (metrics: coordinator_unready_seconds, touch_buffered events);
    -- hot-path scripts purge expired state meanwhile.
    background_coordinator.buffer_touch(descriptor, register_err)
  end

  local client_id, identity_type = get_identifier(conf)

  -- redis_access tracks an admission in slot_registry so the release stays
  -- reachable if an internal redirect replaces ngx.ctx.
  return handle_redis_access(backend, conf, request_id, labels,
    client_id, identity_type)
end


-- ============================================================================
-- header_filter / body_filter: metrics headers, release at body end.
-- No `response` handler: Kong 3.x would buffer every upstream response.
-- ============================================================================

function WaitingRoomHandler:header_filter(conf)
  return response.set_headers(conf)
end

function WaitingRoomHandler:body_filter(conf)
  if ngx.arg[2] then
    return response.release(conf)
  end
end


-- ============================================================================
-- log: release fallback
-- ============================================================================

function WaitingRoomHandler:log(conf)
  -- body_filter normally released at eof.  Log is the fallback for
  -- aborted/internal paths; release() runs at most once per request.
  response.release(conf)
end


return WaitingRoomHandler
