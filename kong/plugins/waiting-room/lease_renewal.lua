---
-- Redis lease keepalive lifecycle (V7 scripts, standalone and Cluster).
--
-- Admissions use Redis leases as the distributed concurrency count.  A
-- request can legitimately spend longer than lease_ttl waiting for or reading
-- an upstream response, so every Redis mode keeps its lease alive until the
-- release is queued.  The registry is worker-local and deliberately bounded:
-- losing a worker loses this registry and Redis TTL remains the final cleanup
-- fence.
--
-- One dynamically scheduled timer services all tracked requests in a worker.
-- Renewals are grouped by V7 owner/config and TTL and sent through the bounded
-- Adapter:renew_leases_capped primitive.  No request coroutine or ngx.ctx is
-- retained.
--
-- Expiry bound. Each lease remembers X, the
-- newest Redis time seen in a reply for it (the admission's, then each
-- confirmed renewal's), and r, the local monotonic time that reply arrived.
-- Every renewal carries cap = X + 2*ttl and the script never writes past it,
-- so however many renewals time out and whenever Redis runs them, the lease
-- expires by X + 2*ttl in Redis time. X happened before r, so locally the
-- lease is gone by r + 2*ttl (+1 s for clock skew between Redis nodes):
-- expires_at(), where the release queue gives up. A healthy renewal (every
-- ttl/3) never reaches its cap.

local kong = kong
local ngx = ngx
local metrics = require "kong.plugins.waiting-room.metrics"

-- OpenResty's cached wall time can step independently from Nginx's event
-- timers.  Cache the OpenResty monotonic clock once per worker; Cluster renewal
-- fails closed when the pinned runtime cannot provide it.  Never fall back to
-- wall time because every scheduler deadline and rate bucket must share the
-- same clock domain as ngx.timer.at.
local monotonic_clock
do
  local loaded, core_time = pcall(require, "resty.core.time")
  if loaded and type(core_time) == "table"
      and type(core_time.monotonic_time) == "function" then
    monotonic_clock = core_time.monotonic_time
  end
end

local floor = math.floor
local huge = math.huge
local max = math.max
local min = math.min
local sort = table.sort
local byte = string.byte

local MAX_TRACKED_LEASES = 16384
local MAX_TRACKED_GROUPS = MAX_TRACKED_LEASES
local MAX_RENEW_BATCH = 100
local MAX_RENEW_CALLS_PER_TICK = 64
local MAX_RENEW_CALLS_PER_GROUP_TICK = 16
local MAX_STEADY_RENEW_CALLS_PER_SECOND = 200
local MIN_LEASE_TTL = 10
local MIN_TIMER_DELAY = 0.05
local MAX_TIMER_SLEEP = 1
local MIN_RETRY_DELAY = 0.25
local MAX_RETRY_DELAY = 1
-- Clock skew allowed between Redis nodes (across failover) and this worker's
-- view of when a reply's Redis time happened.
local SKEW_MARGIN = 1

local groups = {}
local group_count = 0
local tracked_count = 0
local steady_renew_calls_per_second = 0
local rate_window_second
local rate_window_calls = 0
local rate_limited_until

local active_timer_token
local active_timer_deadline
local next_due_hint
local tick_running = false
local handle_marker = {}
local unexpected_error_streak = 0

local schedule_at

local function log(level, ...)
  local logger = kong and kong.log and kong.log[level]
  if logger then
    logger(...)
  end
end

local function metric_labels(labels)
  if type(labels) ~= "table" then
    return { route = "unknown", service = "unknown" }
  end
  return {
    route = type(labels.route) == "string" and labels.route or "unknown",
    service = type(labels.service) == "string" and labels.service or "unknown",
  }
end

local function record_eval(group)
  pcall(metrics.record_background_timer_eval, "lease_renewal",
    group.labels.route, group.labels.service, "renew_leases")
end

local function record_error(group, reason)
  pcall(metrics.record_redis_operation_error, group.labels.route,
    group.labels.service, "renew_leases", reason or "unknown")
end

local function finite_number(value)
  local number = tonumber(value)
  if not number or number ~= number or number == huge or number == -huge then
    return nil
  end
  return number
end

local function scheduler_now()
  if not monotonic_clock then return nil end
  local ok, raw_value = pcall(monotonic_clock)
  if not ok then return nil end
  local value = finite_number(raw_value)
  if not value or value < 0 then return nil end
  return value
end

local function scheduler_now_or_error()
  local value = scheduler_now()
  if not value then error("lease_renewal_monotonic_clock_unavailable") end
  return value
end

local function renewal_interval(ttl)
  -- Renew after one third of the lease lifetime.  This leaves room for two
  -- bounded retry windows: every 10 s for the default 30-second lease.
  return max(1, ttl / 3)
end

local function initial_phase(key)
  -- Cheap deterministic spreading, not a security primitive.  Keeping the
  -- value reduced on every byte avoids floating-point precision drift in Lua
  -- 5.1 while distributing simultaneous route admissions across the safe
  -- second half of the first renewal interval.
  local hash = 0
  for index = 1, #key do
    hash = (hash * 131 + byte(key, index)) % 104729
  end
  return 0.5 + ((hash % 1000) / 2000)
end

local function group_steady_cost(count, interval)
  if count <= 0 then return 0 end
  -- Worst-case arrivals inside one route need not align into batches.  Budget
  -- every tracked lease independently; actual grouping can only reduce load.
  return count / interval
end

local function retry_interval(ttl)
  return max(MIN_RETRY_DELAY, min(MAX_RETRY_DELAY, ttl / 10))
end

local function group_identity(backend, ttl)
  -- Group by transport identity (endpoint, database, credentials on
  -- standalone; seeds on Cluster) plus owner/config: two Redis deployments
  -- never share a batch.
  local cache_key = backend and backend._meta_cache_key
  if type(cache_key) ~= "string" or cache_key == "" then
    return nil, "lease_renewal_backend_identity_invalid"
  end

  local route_key = backend and backend.route_key
  if type(route_key) ~= "string" or route_key == "" then
    return nil, "lease_renewal_route_identity_invalid"
  end

  -- V7 capacity groups deliberately share _meta_cache_key, but lease members
  -- remain route-bound.  Exact length-framed route identity therefore belongs
  -- in the private worker grouping key; it is never logged or exported.
  return tostring(#cache_key) .. ":" .. cache_key .. ":"
    .. tostring(#route_key) .. ":" .. route_key .. ":"
    .. string.format("%.17g", ttl)
end

-- Local time by which Redis no longer counts this lease: r + 2*ttl + skew
-- margin (module header). Renewal keeps the entry, and keeps trying, until
-- then: a renewal that timed out may have run and extended the lease up to
-- its cap, so ending it at r + ttl would forget a grant Redis still counts.
local function local_bound(entry)
  return entry.seen_at + 2 * entry.group.ttl + SKEW_MARGIN
end

local function cap_due_at(entry, due)
  due = min(due, local_bound(entry))
  if entry.max_age_at then
    due = min(due, entry.max_age_at)
  end
  return due
end

local function remove_entry(entry)
  if not entry or not entry.active then
    return false
  end

  entry.active = false
  local group = entry.group
  if group and group.entries[entry.lease_id] == entry then
    local old_cost = group_steady_cost(group.count, group.interval)
    group.entries[entry.lease_id] = nil
    group.count = group.count - 1
    tracked_count = tracked_count - 1
    steady_renew_calls_per_second = max(0,
      steady_renew_calls_per_second - old_cost
        + group_steady_cost(group.count, group.interval))
  end

  if group and group.count == 0 and groups[group.key] == group then
    groups[group.key] = nil
    group_count = group_count - 1
  end
  if tracked_count == 0 then
    next_due_hint = nil
  end
  return true
end

-- Renewal itself ends the entry (Redis reported the lease gone, the local
-- bound passed, or the lease reached its maximum age): the owner's
-- on_end(reason) runs once, so the
-- request's index entry and gauge end with it even if the request never
-- reaches the response path. stop() (the release) does not call it.
local function end_entry(entry, reason)
  if not remove_entry(entry) then return end
  local on_end = entry.on_end
  if on_end then
    entry.on_end = nil
    local ok, err = pcall(on_end, reason)
    if not ok then
      log("err", "waiting-room V5 lease renewal end callback failed: ", err)
    end
  end
end

local function clear_registry()
  for _, group in pairs(groups) do
    for _, entry in pairs(group.entries) do
      entry.active = false
    end
  end
  groups = {}
  group_count = 0
  tracked_count = 0
  steady_renew_calls_per_second = 0
  rate_window_second = nil
  rate_window_calls = 0
  rate_limited_until = nil
  active_timer_token = nil
  active_timer_deadline = nil
  next_due_hint = nil
  tick_running = false
  unexpected_error_streak = 0
end

local function earliest_due()
  local earliest
  for _, group in pairs(groups) do
    for _, entry in pairs(group.entries) do
      if entry.active and (not earliest or entry.due_at < earliest) then
        earliest = entry.due_at
      end
    end
  end
  return earliest
end

local function due_groups(current_time)
  local due = {}
  for _, group in pairs(groups) do
    local next_due
    for _, entry in pairs(group.entries) do
      if entry.active and (not next_due or entry.due_at < next_due) then
        next_due = entry.due_at
      end
    end
    if next_due and next_due <= current_time then
      due[#due + 1] = { group = group, due_at = next_due }
    end
  end
  sort(due, function(left, right)
    if left.due_at == right.due_at then
      return left.group.key < right.group.key
    end
    return left.due_at < right.due_at
  end)
  return due
end

local function collect_batch(group, current_time)
  local lease_ids = {}
  local claim_ids = {}
  local caps = {}
  local entries = {}

  for _, entry in pairs(group.entries) do
    if entry.active and entry.due_at <= current_time then
      if entry.max_age_at and entry.max_age_at <= current_time then
        end_entry(entry, "max_age")
        log("warn", "waiting-room lease renewal stopped at lease_max_age; ",
          "the slot is freed by the Redis TTL")
      elseif local_bound(entry) <= current_time then
        end_entry(entry, "local_ttl")
        log("warn", "waiting-room V5 lease renewal stopped after local TTL; ",
          "Redis TTL is the final cleanup fence")
      else
        lease_ids[#lease_ids + 1] = entry.lease_id
        claim_ids[#claim_ids + 1] = entry.claim_id or ""
        caps[#caps + 1] = entry.seen_redis + 2 * group.ttl
        entries[#entries + 1] = entry
        if #lease_ids == MAX_RENEW_BATCH then
          break
        end
      end
    end
  end
  return lease_ids, claim_ids, caps, entries
end

local function tracked_entry(entry)
  return entry.active and entry.group.entries[entry.lease_id] == entry
end

local function mark_retry(entries, current_time, ttl)
  local delay = retry_interval(ttl)
  for _, entry in ipairs(entries) do
    if tracked_entry(entry) then
      entry.due_at = cap_due_at(entry, current_time + delay)
    end
  end
end

-- An unknown outcome (timeout, error) changes nothing locally: Redis may
-- still run that renewal, but never past the cap it carried, which
-- expires_at() already covers.
local function renew_batch(group, lease_ids, claim_ids, caps, entries,
    current_time)
  local ok, result = pcall(group.backend.renew_leases_capped, group.backend,
    lease_ids, group.ttl, claim_ids, caps)
  record_eval(group)
  if not ok then
    mark_retry(entries, current_time, group.ttl)
    record_error(group, "callback_error")
    log("warn", "waiting-room V5 lease renewal raised an error; retrying ",
      "before TTL fallback: ", result or "unknown")
    return
  end
  if type(result) ~= "table" or result.error then
    mark_retry(entries, current_time, group.ttl)
    record_error(group, result and result.error or "invalid_result")
    log("warn", "waiting-room V5 lease renewal failed; retrying before ",
      "TTL fallback: ", result and result.error or "invalid_result")
    return
  end

  local statuses = result.statuses
  local redis_now = finite_number(result.redis_now)
  local valid = type(statuses) == "table" and #statuses == #lease_ids
    and redis_now and redis_now > 0
  if valid then
    for index = 1, #lease_ids do
      if statuses[index] ~= 0 and statuses[index] ~= 1 then valid = false end
    end
  end
  if not valid then
    mark_retry(entries, current_time, group.ttl)
    record_error(group, "malformed_result")
    log("warn", "waiting-room V5 lease renewal returned an invalid result; ",
      "retrying before TTL fallback")
    return
  end

  -- The reply carries the Redis time the script ran at; it arrived no later
  -- than now. An entry stopped while the EVAL was in flight is skipped (its
  -- release, sent after the stop, removes whatever this renewal wrote).
  local reply_at = scheduler_now() or current_time
  local missing = 0
  for index, entry in ipairs(entries) do
    if tracked_entry(entry) then
      if statuses[index] == 1 then
        if redis_now > entry.seen_redis then
          entry.seen_redis = redis_now
          entry.seen_at = reply_at
        end
        entry.due_at = cap_due_at(entry, current_time + group.interval)
      else
        missing = missing + 1
        end_entry(entry, "lease_missing")
      end
    end
  end
  if missing > 0 then
    record_error(group, "lease_missing")
    log("warn", "waiting-room V5 lease renewal found ", missing,
      " lease(s) gone; those requests are untracked and the script did not ",
      "resurrect them")
  end
end

local function backoff_after_unexpected_error(current_time)
  unexpected_error_streak = min(unexpected_error_streak + 1, 6)
  local delay = min(5, MIN_RETRY_DELAY * (2 ^ (unexpected_error_streak - 1)))
  local seen_groups = {}
  for _, group in pairs(groups) do
    for _, entry in pairs(group.entries) do
      if entry.active and entry.due_at <= current_time then
        entry.due_at = cap_due_at(entry, current_time + delay)
        if not seen_groups[group] then
          seen_groups[group] = true
          record_error(group, "timer_callback_error")
        end
      end
    end
  end
end

local function consume_renew_call_budget(current_time)
  local second = floor(current_time)
  if rate_window_second ~= second then
    rate_window_second = second
    rate_window_calls = 0
    rate_limited_until = nil
  end
  if rate_window_calls >= MAX_STEADY_RENEW_CALLS_PER_SECOND then
    rate_limited_until = second + 1
    return false
  end
  rate_window_calls = rate_window_calls + 1
  if rate_window_calls >= MAX_STEADY_RENEW_CALLS_PER_SECOND then
    rate_limited_until = second + 1
  end
  return true
end

local function run_tick()
  local current_time = scheduler_now_or_error()
  local candidates = due_groups(current_time)
  local calls = 0
  local budget_exhausted = false

  for _, candidate in ipairs(candidates) do
    if calls >= MAX_RENEW_CALLS_PER_TICK or budget_exhausted then
      break
    end

    local group = candidate.group
    local group_calls = 0
    while groups[group.key] == group
        and calls < MAX_RENEW_CALLS_PER_TICK
        and group_calls < MAX_RENEW_CALLS_PER_GROUP_TICK do
      current_time = scheduler_now_or_error()
      local lease_ids, claim_ids, caps, entries =
        collect_batch(group, current_time)
      if #lease_ids == 0 then
        break
      end
      if not consume_renew_call_budget(current_time) then
        budget_exhausted = true
        break
      end
      calls = calls + 1
      group_calls = group_calls + 1
      renew_batch(group, lease_ids, claim_ids, caps, entries, current_time)

      -- Normal successful entries move well into the future.  Continue only
      -- when the same group still has an overdue batch (large group or partial
      -- singleton verification).
      local has_due = false
      local scan_time = scheduler_now_or_error()
      for _, entry in pairs(group.entries) do
        if entry.active and entry.due_at <= scan_time then
          has_due = true
          break
        end
      end
      if not has_due then
        break
      end
    end
  end
end

local function on_timer(premature, token)
  if premature then
    -- Worker shutdown cannot safely perform Redis I/O.  Dropping only the
    -- worker registry deliberately leaves Redis leases to their TTL fallback.
    clear_registry()
    return
  end
  if token ~= active_timer_token then
    return
  end

  active_timer_token = nil
  active_timer_deadline = nil
  if tracked_count == 0 then
    next_due_hint = nil
    return
  end

  tick_running = true
  local callback_time = scheduler_now()
  if not callback_time then
    clear_registry()
    log("err", "waiting-room V5 lease renewal monotonic clock became ",
      "unavailable; active leases will use Redis TTL fallback")
    return
  end
  local ok, err = true, nil
  if not next_due_hint or next_due_hint <= callback_time then
    ok, err = pcall(run_tick)
  end
  tick_running = false
  if not ok then
    backoff_after_unexpected_error(callback_time)
    log("err", "waiting-room V5 lease renewal timer failed: ",
      err or "unknown")
  else
    unexpected_error_streak = 0
  end

  if not next_due_hint or next_due_hint <= callback_time then
    next_due_hint = earliest_due()
  end
  local deadline = next_due_hint
  if deadline then
    local schedule_deadline = deadline
    if rate_limited_until and rate_limited_until > schedule_deadline then
      schedule_deadline = rate_limited_until
    end
    local scheduled, schedule_err = schedule_at(schedule_deadline)
    if not scheduled then
      log("err", "waiting-room V5 lease renewal timer could not reschedule: ",
        schedule_err or "unknown",
        "; entries stay tracked until the next successful timer or admission")
      for _, group in pairs(groups) do
        record_error(group, "timer_schedule_failed")
      end
    end
  end
end

schedule_at = function(deadline)
  if tick_running then
    return true
  end
  if not ngx.timer or type(ngx.timer.at) ~= "function" then
    return nil, "lease_renewal_timer_unavailable"
  end

  local current_time = scheduler_now()
  if not current_time then
    return nil, "lease_renewal_monotonic_clock_unavailable"
  end
  local requested_deadline = max(current_time + MIN_TIMER_DELAY,
    min(deadline, current_time + MAX_TIMER_SLEEP))
  if active_timer_token and active_timer_deadline
      and active_timer_deadline <= requested_deadline then
    return true
  end

  local token = {}
  local delay = max(MIN_TIMER_DELAY, requested_deadline - current_time)
  local ok, err = ngx.timer.at(delay, function(premature)
    on_timer(premature, token)
  end)
  if not ok then
    return nil, err or "lease_renewal_timer_schedule_failed"
  end

  -- The older timer, if any, becomes a harmless stale callback.
  active_timer_token = token
  active_timer_deadline = current_time + delay
  return true
end

-- Track one admitted lease. Called right after the admission reply:
--   lease_id  the grant's lease id (redis_access: `<request_id>#<n>`)
--   claim_id  the poll claim fence, nil for a direct admission
--   on_end(reason), optional: called once when renewal itself ends this
--             lease ("lease_missing", "local_ttl", "max_age"); never after
--             stop()
--   grant     { redis_now = Redis time in the admission reply (required),
--               max_age = seconds after which renewal stops (0/nil: off) }
local function start(backend, lease_id, lease_ttl, labels, claim_id, on_end,
    grant)
  if type(backend) ~= "table"
      or type(backend.renew_leases_capped) ~= "function" then
    return nil, "lease_renewal_not_supported"
  end
  if type(lease_id) ~= "string" or lease_id == "" then
    return nil, "lease_renewal_lease_id_invalid"
  end
  if claim_id ~= nil and (type(claim_id) ~= "string" or claim_id == "") then
    return nil, "lease_renewal_claim_id_invalid"
  end
  if on_end ~= nil and type(on_end) ~= "function" then
    return nil, "lease_renewal_on_end_invalid"
  end
  local admitted_redis_now = type(grant) == "table"
    and finite_number(grant.redis_now) or nil
  if not admitted_redis_now or admitted_redis_now <= 0 then
    return nil, "lease_renewal_redis_time_invalid"
  end
  local max_age = type(grant) == "table" and finite_number(grant.max_age) or 0
  if not max_age or max_age < 0 then
    return nil, "lease_renewal_max_age_invalid"
  end

  local ttl = finite_number(lease_ttl)
  if not ttl or ttl < MIN_LEASE_TTL then
    return nil, "lease_renewal_ttl_invalid"
  end
  local current_time = scheduler_now()
  if not current_time then
    return nil, "lease_renewal_monotonic_clock_unavailable"
  end
  if tracked_count >= MAX_TRACKED_LEASES then
    return nil, "lease_renewal_registry_full"
  end

  local key, key_err = group_identity(backend, ttl)
  if not key then
    return nil, key_err
  end
  local group = groups[key]
  local created_group = false
  if not group then
    if group_count >= MAX_TRACKED_GROUPS then
      return nil, "lease_renewal_group_registry_full"
    end
    group = {
      key = key,
      backend = backend,
      ttl = ttl,
      interval = renewal_interval(ttl),
      labels = metric_labels(labels),
      entries = {},
      count = 0,
    }
    group.phase = initial_phase(key)
    groups[key] = group
    group_count = group_count + 1
    created_group = true
  end
  if group.entries[lease_id] then
    return nil, "lease_renewal_lease_already_tracked"
  end


  local old_cost = group_steady_cost(group.count, group.interval)
  local projected_cost = steady_renew_calls_per_second - old_cost
    + group_steady_cost(group.count + 1, group.interval)
  if projected_cost > MAX_STEADY_RENEW_CALLS_PER_SECOND then
    if created_group and groups[key] == group and group.count == 0 then
      groups[key] = nil
      group_count = group_count - 1
    end
    return nil, "lease_renewal_load_budget_exceeded"
  end

  local entry = {
    group = group,
    lease_id = lease_id,
    claim_id = claim_id,
    on_end = on_end,
    active = true,
    -- X and r (module header): the admission reply arrived before now.
    seen_redis = admitted_redis_now,
    seen_at = current_time,
    max_age_at = max_age > 0 and current_time + max_age or nil,
    -- A polling claim remains transferable until the first owner-fenced renew
    -- confirms it. Schedule that one confirmation promptly; steady renewals
    -- return to the normal ttl/3 cadence in renew_batch().
    due_at = current_time + (claim_id and MIN_TIMER_DELAY
      or (group.interval * group.phase)),
  }
  -- The age check runs when the entry comes due: never later than max age.
  if entry.max_age_at and entry.max_age_at < entry.due_at then
    entry.due_at = entry.max_age_at
  end
  local handle = { marker = handle_marker, entry = entry }
  entry.handle = handle
  group.entries[lease_id] = entry
  group.count = group.count + 1
  tracked_count = tracked_count + 1
  steady_renew_calls_per_second = projected_cost
  if not next_due_hint or entry.due_at < next_due_hint then
    next_due_hint = entry.due_at
  end

  local deadline = entry.due_at
  if not active_timer_token then
    -- This also recovers an existing registry whose previous timer creation
    -- failed: the oldest due lease, not merely the new admission, wins.
    deadline = next_due_hint or earliest_due()
  end
  local scheduled, schedule_err = schedule_at(deadline)
  if not scheduled then
    remove_entry(entry)
    if created_group and groups[key] == group and group.count == 0 then
      groups[key] = nil
      group_count = max(0, group_count - 1)
    end
    return nil, schedule_err
  end
  return handle
end

local function stop(handle)
  if type(handle) ~= "table" or handle.marker ~= handle_marker then
    return false
  end
  return remove_entry(handle.entry)
end

-- Local time by which Redis no longer counts the lease, whatever renewals
-- are still in flight or run late: r + 2*ttl + skew margin (module header).
-- The release queue gives up there; a release sent later is a no-op anyway.
local function expires_at(handle)
  if type(handle) ~= "table" or handle.marker ~= handle_marker then
    return nil
  end
  return local_bound(handle.entry)
end

-- Same-route resume and admission recovery: drop entries past max_age or the
-- local Redis bound, and re-arm the worker timer when a failed reschedule left
-- tracked leases without an active callback.
local function touch(handle)
  if type(handle) ~= "table" or handle.marker ~= handle_marker then
    return false
  end
  local entry = handle.entry
  if not tracked_entry(entry) then
    return false
  end
  local current_time = scheduler_now()
  if not current_time then
    return false
  end
  if (entry.max_age_at and entry.max_age_at <= current_time)
      or local_bound(entry) <= current_time then
    end_entry(entry, "expired")
    return false
  end
  if not active_timer_token then
    local deadline = earliest_due()
    if deadline then
      local schedule_deadline = deadline
      if rate_limited_until and rate_limited_until > schedule_deadline then
        schedule_deadline = rate_limited_until
      end
      local scheduled, schedule_err = schedule_at(schedule_deadline)
      if not scheduled then
        log("err", "waiting-room V5 lease renewal timer could not reschedule: ",
          schedule_err or "unknown",
          "; entries stay tracked until the next successful timer or admission")
        for _, group in pairs(groups) do
          record_error(group, "timer_schedule_failed")
        end
      end
    end
  end
  return true
end

return {
  start = start,
  stop = stop,
  touch = touch,
  expires_at = expires_at,
  MAX_TRACKED_LEASES = MAX_TRACKED_LEASES,
  MAX_TRACKED_GROUPS = MAX_TRACKED_GROUPS,
  MAX_RENEW_BATCH = MAX_RENEW_BATCH,
  MAX_STEADY_RENEW_CALLS_PER_SECOND = MAX_STEADY_RENEW_CALLS_PER_SECOND,
}
