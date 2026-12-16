---
-- Worker-local index of admitted requests: request id ($request_id) -> the
-- admitted ngx.ctx. An internal redirect replaces ngx.ctx; the index keeps
-- the admitted request's context so that
--   * the body-end/log release still finds the lease, its claim fence, its
--     renewal handle and its own route config (response.release), and
--   * an access phase that runs again for the same request on the same route
--     resumes the held slot instead of admitting again; on another route the
--     held lease is released with its own backend and config first
--     (redis_access).
-- An entry lives as long as its lease's renewal: it is removed when the
-- release is queued (forget) or when renewal itself ends the lease
-- (forget_grant from lease_renewal's on_end: Redis reported it gone, or the
-- local bound passed). Every admission holds a renewal, and lease_renewal's
-- bound fails closed at admission, so the index has no cap, sweep or
-- deadline of its own.
-- Subrequests share the parent's $request_id but never its entry.

local ngx = ngx

-- ngx.ctx fields that make up an admitted request (redis_access, response).
local SLOT_FIELDS = {
  "has_slot", "backend", "request_id", "wr_lease_id", "wr_claim_id",
  "strategy", "limit",
  "metrics_labels", "waiting_room_admit_source", "metrics",
  "wr_lease_renewal", "waiting_room_slot_start", "waiting_room_start_time",
  "wr_release_done", "wr_conf", "wr_inflight_settled",
}

-- request_id -> admitted ctx
local tracked = {}
local count = 0

local function in_subrequest()
  return ngx.is_subrequest == true
end

local function remove(request_id)
  if tracked[request_id] ~= nil then
    tracked[request_id] = nil
    count = count - 1
  end
end

local function current_request_id()
  local ctx_id = ngx.ctx and ngx.ctx.request_id
  if type(ctx_id) == "string" then return ctx_id end
  local var = ngx.var
  local value = var and var.request_id
  if type(value) == "string" and value ~= "" then return value end
  return nil
end

-- Remember ctx when it holds a slot. Returns true when tracked, or when the
-- request is a subrequest, which is never tracked: it has its own ctx and
-- cannot be redirected away from it.
local function track(ctx)
  if type(ctx) ~= "table" or not ctx.has_slot
      or type(ctx.request_id) ~= "string" then
    return false
  end
  if in_subrequest() then return true end
  if tracked[ctx.request_id] == nil then count = count + 1 end
  tracked[ctx.request_id] = ctx
  return true
end

-- The admitted ctx of this request, or nil (subrequest, unknown, ended).
local function get(request_id)
  if not request_id or in_subrequest() then return nil end
  return tracked[request_id]
end

local function forget(request_id)
  if request_id and not in_subrequest() then remove(request_id) end
end

-- Renewal ended the grant `lease_id` of this request (timer context). Removes
-- the entry when it still holds that grant and returns its ctx.
local function forget_grant(request_id, lease_id)
  local ctx = request_id and tracked[request_id]
  if ctx and ctx.wr_lease_id == lease_id then
    remove(request_id)
    return ctx
  end
  return nil
end

-- Access ran again for a request that already holds a slot (internal
-- redirect). Same route keys: copy the slot fields into the new ngx.ctx,
-- track it instead and return true; the held ctx keeps its own backend and
-- config for renewal and release, whatever this location's conf table is.
-- Another route: the held lease must not be reused; return false and the
-- admitted ctx, which the caller releases with its own backend and config.
local function resume(request_id, route_key)
  local saved = get(request_id)
  if not saved or saved.wr_release_done or not saved.has_slot then
    return false
  end
  local ctx = ngx.ctx
  if saved == ctx then return true end
  local held_route = type(saved.backend) == "table"
    and saved.backend.route_key or nil
  if held_route ~= route_key then
    return false, saved
  end
  for _, field in ipairs(SLOT_FIELDS) do
    ctx[field] = saved[field]
  end
  tracked[request_id] = ctx
  return true
end

local function size()
  return count
end

return {
  track = track,
  get = get,
  forget = forget,
  forget_grant = forget_grant,
  resume = resume,
  current_request_id = current_request_id,
  size = size,
}
