---
-- Waiting Room Plugin — slot release and metrics headers
--
-- There is no `response` phase handler: in Kong 3.x it buffers the whole
-- upstream response. Headers are set in header_filter (no Redis I/O); the
-- release is enqueued at body end (body_filter eof) with log as the fallback
-- for aborted/internal paths. Redis releases go through the per-worker
-- release queue, which retries until the lease's own expiry.
--

local kong = kong
local ngx = ngx
local now = ngx.now

local helpers = require "kong.plugins.waiting-room.helpers"
local lease_renewal = require "kong.plugins.waiting-room.lease_renewal"
local release_queue = require "kong.plugins.waiting-room.release_queue"
local slot_registry = require "kong.plugins.waiting-room.slot_registry"

local metrics = helpers.metrics

local DEFAULT_LEASE_TTL = helpers.DEFAULT_LEASE_TTL
local set_metrics_headers = helpers.set_metrics_headers
local get_queue_max_size = helpers.get_queue_max_size

local function current_slot_lifetime(ctx)
  local slot_start = ctx.waiting_room_slot_start or ctx.waiting_room_start_time
  if not slot_start then
    return nil
  end

  local duration = now() - slot_start
  if duration > 0 then
    return duration
  end
  return nil
end

-- Where the release queue stops retrying, in its clock domain: the time by
-- which Redis no longer counts the lease (lease_renewal.expires_at: every
-- renewal is capped, so this holds for renewals still in flight). Every
-- admitted slot has a renewal handle; without one, the lease was never
-- renewed and ends within lease_ttl (+1 s skew). A release sent after the
-- expiry is a harmless removed=0.
local function give_up_at(conf, renewal_expires_at)
  if renewal_expires_at then
    return renewal_expires_at
  end
  return release_queue.now() + (tonumber(conf.lease_ttl) or DEFAULT_LEASE_TTL)
    + 1
end

-- ============================================================================
-- header_filter: metrics headers (no Redis I/O)
-- ============================================================================

local function set_headers(conf)
  if not conf.include_metrics or not ngx.ctx.has_slot or not ngx.ctx.metrics then
    return
  end
  if kong.response.get_source() ~= "service" then
    return
  end
  set_metrics_headers(
    ngx.ctx.metrics.inflight,
    ngx.ctx.metrics.queue_size,
    ngx.ctx.metrics.limit
  )
end

local function redis_completion(conf, labels)
  return function(result)
    if labels then
      metrics.update_global_state(labels.route, labels.service,
        result.inflight or 0, result.queue_size or 0, conf.limit or 100,
        result.pending or 0, get_queue_max_size(conf))
    end
  end
end

-- ============================================================================
-- body_filter eof / log: release the slot once
-- ============================================================================

-- Count the slot out of the local inflight gauge once (the release, or the
-- end of its lease's renewal: redis_access's on_end).
local function settle_inflight(ctx, conf)
  if ctx.wr_inflight_settled then return end
  ctx.wr_inflight_settled = true
  local labels = ctx.metrics_labels
  if not labels then return end
  metrics.record_slot_lifetime(labels.route, labels.service)
  metrics.decrement_inflight(labels.route, labels.service,
    (ctx.wr_conf or conf or {}).strategy)
end

-- Release the slot held by `ctx` once. `conf` is the config of the route
-- that admitted it (ctx.wr_conf), not of the location releasing it.
-- `direct`: send the release now and queue it only when Redis does not
-- confirm it (a redirect into another route frees the old slot before it
-- admits there). Returns true when the release is confirmed.
local function release_ctx(ctx, conf, direct)
  if ctx.wr_release_done then
    return
  end
  conf = ctx.wr_conf or conf
  ctx.wr_release_done = true
  slot_registry.forget(ctx.request_id)

  -- Stop future keepalives before the release is queued.  A renewal already
  -- in flight is still safe: renew-before-release is removed by ZREM, while
  -- release-before-renew is fenced by the V7 script's ZADD XX and
  -- active-score check; either way it never writes past its cap, which
  -- expires_at() covers.
  local renewal_expires_at
  if ctx.wr_lease_renewal then
    renewal_expires_at = lease_renewal.expires_at(ctx.wr_lease_renewal)
    lease_renewal.stop(ctx.wr_lease_renewal)
    ctx.wr_lease_renewal = nil
  end

  local lease_id = ctx.wr_lease_id
  if not ctx.has_slot or not lease_id then
    return
  end

  local backend = ctx.backend
  if not backend then
    return
  end

  -- ALWAYS release slot + decrement inflight regardless of response source.
  local labels = ctx.metrics_labels
  local slot_lifetime = current_slot_lifetime(ctx)
  settle_inflight(ctx, conf)

  local on_released = redis_completion(conf, labels)
  if direct and backend.release_slot_only then
    local ok, result = pcall(backend.release_slot_only, backend,
      lease_id, slot_lifetime, ctx.wr_claim_id)
    if ok and type(result) == "table" and not result.error then
      on_released(result)
      return true
    end
  end

  local entry = {
    backend = backend,
    route_key = backend.route_key,
    conf = conf,
    labels = labels,
    lease_id = lease_id,
    claim_id = ctx.wr_claim_id,
    slot_lifetime = slot_lifetime,
    give_up_at = give_up_at(conf, renewal_expires_at),
    on_released = on_released,
  }

  -- A refused entry is already counted in release_abandoned_total.
  local ok, err = release_queue.enqueue(entry)
  if not ok then
    kong.log.warn("waiting-room release enqueue failed: ", err, "; TTL fallback")
  end
  return false
end

local function release(conf)
  local ctx = ngx.ctx
  if not ctx.has_slot and not ctx.wr_release_done then
    -- An internal redirect replaced ngx.ctx: use the admitted request's
    -- (never the parent's from a subrequest: slot_registry.get).
    local saved = slot_registry.get(slot_registry.current_request_id())
    if saved then
      ctx = saved
    end
  end
  return release_ctx(ctx, conf)
end

return {
  set_headers = set_headers,
  release = release,
  release_ctx = release_ctx,
  settle_inflight = settle_inflight,
}
