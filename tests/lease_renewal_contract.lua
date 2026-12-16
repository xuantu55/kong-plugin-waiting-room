-- Worker-local V5 lease-renewal lifecycle contract.
-- Run with Kong's pinned LuaJIT image from the plugin directory.

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function assert_true(value, message)
  if not value then error(message or "expected true", 2) end
end

local function assert_contains(value, fragment, message)
  if type(value) ~= "string" or not value:find(fragment, 1, true) then
    error((message or "missing fragment") .. ": value=" .. tostring(value)
      .. " fragment=" .. tostring(fragment), 2)
  end
end

-- Success reply of renew_leases_capped: every member live.
local function ok_reply(ids, redis_now)
  local statuses = {}
  for index = 1, #ids do statuses[index] = 1 end
  return { statuses = statuses, redis_now = redis_now, requested = #ids }
end

local function new_harness(options)
  options = options or {}
  local monotonic_time = options.now or 1000
  local wall_time = options.wall_now or monotonic_time
  local redis_time = options.redis_now or 2000000000
  local timers = {}
  local fail_schedules = options.fail_schedules or 0
  local logs = {}

  -- The production module caches this dependency at load time.  Keep wall,
  -- monotonic, and Redis epoch clocks independent so a contract cannot pass by
  -- accidentally using the wrong clock domain.
  package.loaded["resty.core.time"] = nil
  package.preload["resty.core.time"] = nil
  if options.clock_unavailable then
    package.preload["resty.core.time"] = function()
      error("simulated_monotonic_clock_unavailable")
    end
  else
    package.loaded["resty.core.time"] = {
      monotonic_time = function() return monotonic_time end,
    }
  end

  _G.ngx = {
    now = function() return wall_time end,
    timer = {
      at = function(delay, callback)
        if fail_schedules > 0 then
          fail_schedules = fail_schedules - 1
          return nil, "simulated_timer_failure"
        end
        timers[#timers + 1] = { delay = delay, callback = callback }
        return true
      end,
    },
  }
  _G.kong = {
    log = setmetatable({}, {
      __index = function(_, level)
        return function(...)
          if options.log_behavior then
            options.log_behavior(level, ...)
          end
          logs[#logs + 1] = { level = level, values = { ... } }
        end
      end,
    }),
  }

  local metric_evals = {}
  local metric_errors = {}
  package.loaded["kong.plugins.waiting-room.metrics"] = {
    record_background_timer_eval = function(...)
      metric_evals[#metric_evals + 1] = { ... }
    end,
    record_redis_operation_error = function(...)
      metric_errors[#metric_errors + 1] = { ... }
    end,
  }

  local module = assert(loadfile("kong/plugins/waiting-room/lease_renewal.lua"))()
  local renew_calls = {}
  local behavior = options.behavior
  local backend = {
    _meta_cache_key = options.cache_key or "transport:owner:config",
    route_key = options.route_key or "route:service",
  }
  function backend:renew_leases_capped(lease_ids, ttl, claim_ids, caps)
    local copied = {}
    local copied_claims = {}
    local copied_caps = {}
    for index, lease_id in ipairs(lease_ids) do
      copied[index] = lease_id
      copied_claims[index] = claim_ids and claim_ids[index] or nil
      copied_caps[index] = caps and caps[index] or nil
    end
    renew_calls[#renew_calls + 1] = {
      ids = copied,
      claims = copied_claims,
      caps = copied_caps,
      ttl = ttl,
      at = monotonic_time,
      wall_at = wall_time,
      redis_at = redis_time,
    }
    if behavior then
      return behavior(copied, ttl, #renew_calls, copied_caps)
    end
    return ok_reply(copied, redis_time)
  end

  local function fire(index, premature)
    local timer = assert(timers[index], "timer " .. tostring(index) .. " missing")
    if not premature then
      monotonic_time = monotonic_time + timer.delay
      wall_time = wall_time + timer.delay
      redis_time = redis_time + timer.delay
    end
    timer.callback(premature == true)
  end

  local function fire_until(predicate, max_callbacks)
    local index = 1
    local limit = max_callbacks or 10000
    while not predicate() do
      if index > limit then
        error("timer predicate not reached within " .. tostring(limit)
          .. " callbacks", 2)
      end
      fire(index)
      index = index + 1
    end
    return index - 1
  end

  return {
    module = module,
    backend = backend,
    timers = timers,
    renew_calls = renew_calls,
    logs = logs,
    metric_evals = metric_evals,
    metric_errors = metric_errors,
    fire = fire,
    fire_until = fire_until,
    now = function() return monotonic_time end,
    wall_now = function() return wall_time end,
    redis_now = function() return redis_time end,
    -- Admission grant for start(): the Redis time of the admission reply.
    grant = function(max_age)
      return { redis_now = redis_time, max_age = max_age }
    end,
    set_now = function(value)
      local delta = value - monotonic_time
      monotonic_time = value
      wall_time = wall_time + delta
      redis_time = redis_time + delta
    end,
    step_wall = function(delta) wall_time = wall_time + delta end,
    fail_next_schedules = function(count) fail_schedules = count end,
  }
end

-- Polling grants receive a prompt owner-fenced confirmation, then return to
-- the ordinary batched ttl/3 cadence. Direct admissions retain empty claims.
do
  local h = new_harness()
  local claim_handle = assert(h.module.start(h.backend, "claim-owner", 30,
    { route = "route", service = "service" }, "poll-token-v1:claim-a", nil,
    h.grant()))
  assert_true(h.timers[1].delay >= 0.05 and h.timers[1].delay <= 0.051,
    "polling claim confirmation is scheduled promptly")
  h.fire_until(function() return #h.renew_calls >= 1 end)
  assert_equal(h.renew_calls[1].ids[1], "claim-owner",
    "claim confirmation renews its physical owner")
  assert_equal(h.renew_calls[1].claims[1], "poll-token-v1:claim-a",
    "claim confirmation carries logical owner fence")
  assert_true(h.module.stop(claim_handle), "claim confirmation remains stoppable")

  local direct_handle = assert(h.module.start(h.backend, "direct-owner", 30,
    nil, nil, nil, h.grant()))
  h.fire_until(function() return #h.renew_calls >= 2 end)
  assert_equal(h.renew_calls[2].claims[1], "",
    "direct admission keeps an empty claim contract")
  assert_true(h.module.stop(direct_handle), "direct renewal remains stoppable")
end

-- The release queue gives up at the lease's local expiry:
-- r + 2*ttl + 1, r = local time of the reply that delivered X (the start
-- time until a renewal is confirmed). Each renewal carries cap = X + 2*ttl.
do
  local h = new_harness()
  local grant = h.grant()
  local started_at = h.now()
  local handle = assert(h.module.start(h.backend, "expiry-owner", 30,
    nil, nil, nil, grant))
  assert_equal(h.module.expires_at(handle), started_at + 61,
    "expiry starts at admission + 2*ttl + 1")
  h.fire_until(function() return #h.renew_calls >= 1 end)
  local renewed_at = h.renew_calls[1].at
  assert_equal(h.renew_calls[1].caps[1], grant.redis_now + 60,
    "first cap is the grant's Redis time + 2*ttl")
  assert_equal(h.module.expires_at(handle), renewed_at + 61,
    "a confirmed renewal moves the expiry to its reply time")
  h.fire_until(function() return #h.renew_calls >= 2 end)
  assert_equal(h.renew_calls[2].caps[1], h.renew_calls[1].redis_at + 60,
    "next cap follows the confirmed reply's Redis time")
  local second_at = h.renew_calls[2].at
  assert_true(h.module.stop(handle), "stoppable")
  assert_equal(h.module.expires_at(handle), second_at + 61,
    "expiry stays readable after stop")
  assert_equal(h.module.expires_at({}), nil, "foreign handle has no expiry")
end

-- Review finding 7: the request releases while a renewal EVAL is in flight.
-- Redis may apply that renewal (a timeout is ambiguous), but never past its
-- cap, so the expiry the release queue reads is unchanged by it.
do
  local h
  local handle
  local read_in_flight
  h = new_harness({
    behavior = function()
      assert_true(h.module.stop(handle), "release stops tracking mid-EVAL")
      read_in_flight = h.module.expires_at(handle)
      return { error = "timeout" }
    end,
  })
  local grant = h.grant()
  handle = assert(h.module.start(h.backend, "inflight-owner", 30,
    nil, nil, nil, grant))
  local admitted_at = h.now()
  h.fire_until(function() return #h.renew_calls >= 1 end)
  local sent_at = h.renew_calls[1].at
  assert_true(sent_at > admitted_at, "renewal sent after admission")
  assert_equal(h.renew_calls[1].caps[1], grant.redis_now + 60,
    "in-flight renewal carries the capped expiry")
  assert_equal(read_in_flight, admitted_at + 61,
    "expiry during the in-flight renewal is the admission bound")
  assert_equal(h.module.expires_at(handle), admitted_at + 61,
    "unchanged after the ambiguous reply")
end

-- Review (release-fix1) previous finding 7: V7 computes the new expiry from
-- Redis TIME when the script runs, which can be later than the send.
--   * confirmed renewal: X = the reply's Redis time and r = its arrival, so
--     expires_at = r + 2*ttl + 1 and the next cap is X + 2*ttl;
--   * unknown outcome (timeout): nothing changes, the earlier cap still
--     bounds whatever Redis runs late.
do
  local h
  local first_redis_now
  h = new_harness({
    behavior = function(ids, _, call_index)
      h.set_now(h.now() + 2) -- Redis runs the script 2 s after the send
      if call_index == 1 then first_redis_now = h.redis_now() end
      return ok_reply(ids, h.redis_now())
    end,
  })
  local handle = assert(h.module.start(h.backend, "late-owner", 30,
    nil, nil, nil, h.grant()))
  h.fire_until(function() return #h.renew_calls >= 1 end)
  local reply_at = h.now()
  assert_equal(h.module.expires_at(handle), reply_at + 61,
    "confirmed renewal bounded from its reply")
  h.fire_until(function() return #h.renew_calls >= 2 end)
  assert_equal(h.renew_calls[2].caps[1], first_redis_now + 60,
    "next cap is the confirmed reply's Redis time + 2*ttl")
end
do
  local h
  local handle
  local before_send
  h = new_harness({
    behavior = function()
      h.set_now(h.now() + 2)
      return { error = "timeout" }
    end,
  })
  local grant = h.grant()
  handle = assert(h.module.start(h.backend, "unknown-owner", 30,
    nil, nil, nil, grant))
  before_send = h.module.expires_at(handle)
  h.fire_until(function() return #h.renew_calls >= 1 end)
  h.module.stop(handle)
  assert_equal(h.module.expires_at(handle), before_send,
    "unknown renewal does not move the bound")
  assert_equal(h.renew_calls[1].caps[1], grant.redis_now + 60,
    "unknown renewal was capped at the admission bound")
end

-- Interim review (low 2): repeated unknown outcomes during an outage do not
-- add up; the bound and every cap stay at the admission values.
do
  local h
  h = new_harness({
    behavior = function() return { error = "timeout" } end,
  })
  local grant = h.grant()
  local handle = assert(h.module.start(h.backend, "outage-owner", 30,
    nil, nil, nil, grant))
  local bound = h.module.expires_at(handle)
  h.fire_until(function() return #h.renew_calls >= 5 end)
  assert_equal(h.module.expires_at(handle), bound,
    "five timeouts: the bound does not move")
  for index = 1, 5 do
    assert_equal(h.renew_calls[index].caps[1], grant.redis_now + 60,
      "timeouts never raise the cap")
  end
end

-- Capacity-group routes share owner/config keys but hash lease members with
-- their exact route namespace.  They must never share a renewal batch/backend.
do
  local h = new_harness({ route_key = "route-a:service" })
  local second_calls = {}
  local second_backend = {
    _meta_cache_key = h.backend._meta_cache_key,
    route_key = "route-b:service",
    renew_leases_capped = function(_, request_ids, ttl)
      second_calls[#second_calls + 1] = { ids = request_ids, ttl = ttl }
      return ok_reply(request_ids, h.redis_now())
    end,
  }
  local first = assert(h.module.start(h.backend, "shared-owner-a", 30,
    { route = "route-a", service = "service" }, nil, nil, h.grant()))
  local second = assert(h.module.start(second_backend, "shared-owner-b", 30,
    { route = "route-b", service = "service" }, nil, nil, h.grant()))
  h.fire_until(function()
    return #h.renew_calls == 1 and #second_calls == 1
  end)
  assert_equal(#h.renew_calls, 1, "first route has independent batch")
  assert_equal(#second_calls, 1, "second route has independent batch")
  assert_equal(h.renew_calls[1].ids[1], "shared-owner-a",
    "first backend hashes only first route member")
  assert_equal(second_calls[1].ids[1], "shared-owner-b",
    "second backend hashes only second route member")
  h.module.stop(first)
  h.module.stop(second)
end

-- Finding 7: standalone backends with different transport identities (another
-- endpoint or database) never share a renewal batch even for the same route,
-- owner/config and TTL; backends with the same identity do share one batch.
do
  local h = new_harness({ route_key = "route-s:service",
    cache_key = "standalone:redis-a:6379:db0:owner:config" })
  local function make_backend(cache_key, calls)
    return {
      _meta_cache_key = cache_key,
      route_key = "route-s:service",
      renew_leases_capped = function(_, request_ids, ttl)
        local copied = {}
        for index, id in ipairs(request_ids) do copied[index] = id end
        calls[#calls + 1] = { ids = copied, ttl = ttl }
        return ok_reply(copied, h.redis_now())
      end,
    }
  end
  local b_calls, c_calls, a2_calls = {}, {}, {}
  local other_port = make_backend(
    "standalone:redis-a:6380:db0:owner:config", b_calls)
  local other_db = make_backend(
    "standalone:redis-a:6379:db1:owner:config", c_calls)
  local same_identity = make_backend(h.backend._meta_cache_key, a2_calls)

  local handles = {
    assert(h.module.start(h.backend, "id-a1", 30, nil, nil, nil, h.grant())),
    assert(h.module.start(same_identity, "id-a2", 30, nil, nil, nil,
      h.grant())),
    assert(h.module.start(other_port, "id-b", 30, nil, nil, nil, h.grant())),
    assert(h.module.start(other_db, "id-c", 30, nil, nil, nil, h.grant())),
  }
  h.fire_until(function()
    return #h.renew_calls + #a2_calls + #b_calls + #c_calls >= 3
  end)
  assert_equal(#h.renew_calls + #a2_calls, 1,
    "same-identity backends share one batch")
  local shared = h.renew_calls[1] or a2_calls[1]
  assert_equal(#shared.ids, 2, "shared batch carries both leases")
  assert_equal(#b_calls, 1, "other port renews in its own batch")
  assert_equal(#b_calls[1].ids, 1, "other-port batch has one lease")
  assert_equal(b_calls[1].ids[1], "id-b", "other port renews only its lease")
  assert_equal(#c_calls, 1, "other database renews in its own batch")
  assert_equal(#c_calls[1].ids, 1, "other-database batch has one lease")
  assert_equal(c_calls[1].ids[1], "id-c", "other database renews only its lease")
  for _, handle in ipairs(handles) do h.module.stop(handle) end
end

-- One timer services the worker; stopped requests are excluded before the
-- renewal EVAL and stop is idempotent.
do
  local h = new_harness()
  local first = assert(h.module.start(h.backend, "request-a", 30,
    nil, nil, nil, h.grant()))
  local second = assert(h.module.start(h.backend, "request-b", 30,
    nil, nil, nil, h.grant()))
  assert_equal(#h.timers, 1, "same deadline shares one timer")
  assert_true(h.module.stop(first), "first stop succeeds")
  assert_true(not h.module.stop(first), "first stop is idempotent")
  h.fire_until(function() return #h.renew_calls >= 1 end)
  assert_equal(#h.renew_calls, 1, "one renewal call")
  assert_equal(#h.renew_calls[1].ids, 1, "stopped lease excluded")
  assert_equal(h.renew_calls[1].ids[1], "request-b", "remaining lease renewed")
  assert_true(h.module.stop(second), "second stop succeeds")
end

-- The primitive batch bound is never exceeded, while a large same-owner set is
-- drained in bounded calls from one worker timer tick.
do
  local h = new_harness()
  local handles = {}
  for index = 1, 205 do
    handles[index] = assert(h.module.start(
      h.backend, "batch-request-" .. tostring(index), 30,
      nil, nil, nil, h.grant()))
  end
  assert_equal(#h.timers, 1, "large group still has one timer")
  h.fire_until(function() return #h.renew_calls >= 3 end)
  assert_equal(#h.renew_calls, 3, "205 leases use three bounded calls")
  assert_equal(#h.renew_calls[1].ids, 100, "first batch cap")
  assert_equal(#h.renew_calls[2].ids, 100, "second batch cap")
  assert_equal(#h.renew_calls[3].ids, 5, "final batch remainder")
  for _, call in ipairs(h.renew_calls) do
    assert_true(#call.ids <= h.module.MAX_RENEW_BATCH,
      "every renewal respects hard batch cap")
  end
  for _, handle in ipairs(handles) do h.module.stop(handle) end
end

-- A response can stop/release while a renewal is in flight.  The stopped
-- entry is never reinserted; the remaining member continues normally.
do
  local second_handle
  local h
  h = new_harness({
    behavior = function(ids, _, call_index)
      if call_index == 1 then
        assert_true(h.module.stop(second_handle), "race stop succeeds")
      end
      return ok_reply(ids, h.redis_now())
    end,
  })
  local first_handle = assert(h.module.start(h.backend, "race-a", 30,
    nil, nil, nil, h.grant()))
  second_handle = assert(h.module.start(h.backend, "race-b", 30,
    nil, nil, nil, h.grant()))
  local last_timer = h.fire_until(function() return #h.renew_calls >= 1 end)
  assert_equal(#h.renew_calls[1].ids, 2, "race begins as one batch")
  local next_timer = last_timer
  while #h.renew_calls < 2 do
    next_timer = next_timer + 1
    h.fire(next_timer)
  end
  assert_equal(#h.renew_calls[2].ids, 1, "stopped race member stays removed")
  assert_equal(h.renew_calls[2].ids[1], "race-a", "active race member remains")
  h.module.stop(first_handle)
end

-- Per-member statuses: in one batch a status-0 member is ended (on_end
-- lease_missing) and never sent again; the status-1 member keeps renewing.
-- No singleton verification calls.
do
  local ended = {}
  local h
  h = new_harness({
    behavior = function(ids)
      local statuses = {}
      for index, id in ipairs(ids) do
        statuses[index] = id == "partial-live" and 1 or 0
      end
      return { statuses = statuses, redis_now = h.redis_now(),
        requested = #ids }
    end,
  })
  local live = assert(h.module.start(h.backend, "partial-live", 30,
    nil, nil, nil, h.grant()))
  local missing = assert(h.module.start(h.backend, "partial-missing", 30,
    nil, nil, function(reason) ended[#ended + 1] = reason end, h.grant()))
  h.fire_until(function() return #h.renew_calls >= 2 end)
  assert_equal(#h.renew_calls[1].ids, 2, "first call carries both members")
  assert_equal(#ended, 1, "missing member ended once")
  assert_equal(ended[1], "lease_missing", "missing member reason")
  assert_equal(#h.renew_calls[2].ids, 1, "no singleton verification batch")
  assert_equal(h.renew_calls[2].ids[1], "partial-live",
    "only the live member is sent again")
  assert_true(not h.module.stop(missing), "missing lease is no longer tracked")
  assert_true(h.module.stop(live), "live lease remains tracked")
end

-- Timer creation is part of admission safety: failure does not leave a local
-- registration that could be mistaken for an active keepalive.
do
  local h = new_harness({ fail_schedules = 1 })
  local handle, err = h.module.start(h.backend, "timer-failure", 30,
    nil, nil, nil, h.grant())
  assert_equal(handle, nil, "timer failure rejects lifecycle start")
  assert_contains(err, "simulated_timer_failure", "timer failure reason")
  assert_equal(#h.renew_calls, 0, "timer failure never renews")
end

-- The scheduler independently validates the adapter result contract and emits
-- bounded existing metrics; a malformed success (wrong statuses length, then
-- a non-numeric Redis time) is an unknown outcome: retried, never extends
-- local trust or raises the cap.
do
  local h
  h = new_harness({
    behavior = function(ids, _, call_index)
      if call_index == 1 then
        return { statuses = {}, redis_now = h.redis_now(),
          requested = #ids }
      end
      return ok_reply(ids, 0 / 0)
    end,
  })
  local grant = h.grant()
  local handle = assert(h.module.start(h.backend, "malformed-result", 30,
    { route = "route-label", service = "service-label" }, nil, nil, grant))
  local bound = h.module.expires_at(handle)
  h.fire_until(function() return #h.renew_calls >= 1 end)
  assert_equal(#h.metric_evals, 1, "renew EVAL metric count")
  assert_equal(h.metric_evals[1][1], "lease_renewal", "renew timer metric")
  assert_equal(h.metric_evals[1][2], "route-label", "renew route label")
  assert_true(#h.metric_errors >= 1, "malformed result error metric")
  assert_equal(h.metric_errors[#h.metric_errors][4], "malformed_result",
    "malformed result metric reason")
  h.fire_until(function() return #h.renew_calls >= 2 end)
  assert_equal(h.metric_errors[#h.metric_errors][4], "malformed_result",
    "invalid Redis time is malformed too")
  assert_equal(h.module.expires_at(handle), bound,
    "malformed results never extend local trust")
  assert_equal(h.renew_calls[2].caps[1], grant.redis_now + 60,
    "malformed results never raise the cap")
  assert_true(h.module.stop(handle),
    "malformed result remains bounded for retry before TTL")
end

-- An unexpected callback exception receives exponential bounded backoff; it
-- cannot become a 50ms log/CPU loop over overdue entries.
do
  local h = new_harness({
    behavior = function()
      return { error = "simulated_backend_error" }
    end,
    log_behavior = function(level)
      if level == "warn" then error("simulated_logger_exception") end
    end,
  })
  local handle = assert(h.module.start(h.backend, "callback-error", 30,
    nil, nil, nil, h.grant()))
  local fired = h.fire_until(function() return #h.renew_calls >= 1 end)
  local retry_timer = assert(h.timers[fired + 1], "unexpected-error retry timer")
  assert_true(retry_timer.delay >= 0.249,
    "unexpected callback failure uses >=250ms first backoff")
  h.fire(fired + 1)
  local second_retry = assert(h.timers[fired + 2],
    "second unexpected-error retry timer")
  assert_true(second_retry.delay >= 0.499,
    "repeated callback failure increases backoff")
  assert_true(h.module.stop(handle), "callback-error handle remains stoppable")
end

-- Scheduler safety uses the same monotonic domain as the event timer.  A
-- forward wall-clock correction must neither expire a healthy local lease nor
-- suppress its Redis renewal.
do
  local h = new_harness()
  local handle = assert(h.module.start(h.backend, "wall-forward", 10,
    nil, nil, nil, h.grant()))
  h.step_wall(60)
  h.fire_until(function() return #h.renew_calls >= 1 end, 20)
  local call = h.renew_calls[1]
  assert_true(call.at < 1010,
    "forward wall step renews before monotonic TTL fence")
  assert_true(call.wall_at - call.at > 59.999,
    "forward wall step is visible only in wall-clock observations")
  assert_true(call.redis_at > 1000000000,
    "renew result remains in an independent Redis epoch domain")
  assert_true(h.module.stop(handle),
    "forward wall step leaves the renewed lease tracked")
end

-- A backward wall-clock correction must not delay the timer scheduler until
-- Redis has already expired the member.
do
  local h
  h = new_harness({
    behavior = function(ids)
      local reply = ok_reply(ids, h.redis_now())
      if h.now() >= 1010 then
        for index = 1, #ids do reply.statuses[index] = 0 end
      end
      return reply
    end,
  })
  local handle = assert(h.module.start(h.backend, "wall-backward", 10,
    nil, nil, nil, h.grant()))
  h.step_wall(-60)
  h.fire_until(function() return #h.renew_calls >= 1 end, 100)
  local call = h.renew_calls[1]
  assert_true(call.at < 1010,
    "backward wall step renews before monotonic/Redis TTL")
  assert_true(call.wall_at < 950,
    "backward wall step does not move the scheduler deadline")
  assert_true(h.module.stop(handle),
    "backward wall step leaves the renewed lease tracked")
end

-- Redis returns an absolute epoch, whereas worker deadlines are boot-relative.
-- A successful renewal followed by failures must still stop at the local TTL;
-- copying the Redis epoch into the scheduler would retry effectively forever.
do
  local h
  h = new_harness({
    behavior = function(ids, _, call_index)
      if call_index == 1 then
        return ok_reply(ids, h.redis_now())
      end
      return { error = "simulated_post_renew_timeout" }
    end,
  })
  local handle = assert(h.module.start(h.backend, "redis-epoch-fence", 10,
    nil, nil, nil, h.grant()))
  local last_timer = h.fire_until(function() return #h.renew_calls >= 1 end, 20)
  local renewed_at = h.renew_calls[1].at
  local timer_index = last_timer + 1
  -- Local bound after a confirmed renewal: reply + 2*ttl + 1.
  while h.now() <= renewed_at + 21 and h.timers[timer_index] do
    h.fire(timer_index)
    timer_index = timer_index + 1
  end
  assert_true(#h.renew_calls > 1,
    "post-renew transport failures exercise the local TTL fence")
  local calls_after_fence = #h.renew_calls
  if h.timers[timer_index] then h.fire(timer_index) end
  assert_equal(#h.renew_calls, calls_after_fence,
    "Redis epoch is never reused as a monotonic retry deadline")
  assert_true(not h.module.stop(handle),
    "post-renew local TTL removes the failed lifecycle")
end

-- A wall-clock step during a burst cannot reset the hard EVAL/s window.  Use
-- colliding deterministic phases so all 300 independent groups become due in
-- one monotonic second and the limiter is forced to engage.
do
  local h = new_harness()
  local handles = {}
  local calls = 0
  local calls_by_second = {}
  local target_phase_bucket = 10

  local function phase_bucket(cache_key, route_key, ttl)
    local key = tostring(#cache_key) .. ":" .. cache_key .. ":"
      .. tostring(#route_key) .. ":" .. route_key .. ":"
      .. string.format("%.17g", ttl)
    local hash = 0
    for index = 1, #key do
      hash = (hash * 131 + string.byte(key, index)) % 104729
    end
    return hash % 1000
  end

  local function renew(_, request_ids)
    calls = calls + 1
    local second = math.floor(h.now())
    calls_by_second[second] = (calls_by_second[second] or 0) + 1
    if calls == 1 then h.step_wall(60) end
    return ok_reply(request_ids, h.redis_now())
  end

  local candidate = 0
  while #handles < 300 do
    candidate = candidate + 1
    assert_true(candidate <= 1000000,
      "phase collision search remains deterministically bounded")
    local cache_key = "wall-rate-owner-" .. tostring(candidate)
    local route_key = "wall-rate-route"
    if phase_bucket(cache_key, route_key, 300) == target_phase_bucket then
      local backend = {
        _meta_cache_key = cache_key,
        route_key = route_key,
        renew_leases_capped = renew,
      }
      handles[#handles + 1] = assert(h.module.start(backend,
        "wall-rate-request-" .. tostring(candidate), 300,
        nil, nil, nil, h.grant()))
    end
  end

  h.fire_until(function() return calls >= 300 end, 1000)
  local peak = 0
  for _, count in pairs(calls_by_second) do
    peak = math.max(peak, count)
    assert_true(count <= h.module.MAX_STEADY_RENEW_CALLS_PER_SECOND,
      "wall step cannot exceed the monotonic EVAL/s limit")
  end
  assert_equal(peak, h.module.MAX_STEADY_RENEW_CALLS_PER_SECOND,
    "wall-step contract exercises the hard rate limit")
  assert_true(h.wall_now() - h.now() > 59.999,
    "rate-limit burst includes the simulated wall step")
  for _, handle in ipairs(handles) do h.module.stop(handle) end
end

-- Ten thousand simultaneously active independent queues fit the default-TTL
-- worker envelope.  Deterministic phase spreading plus the whole-second EVAL
-- budget renews every queue before its original TTL without starvation.
do
  local h = new_harness()
  local handles = {}
  local calls = 0
  local calls_by_second = {}
  local function renew(_, request_ids)
    calls = calls + 1
    local second = math.floor(h.now())
    calls_by_second[second] = (calls_by_second[second] or 0) + 1
    return ok_reply(request_ids, h.redis_now())
  end
  for index = 1, 10000 do
    local backend = {
      _meta_cache_key = "shared-10k-owner-config",
      route_key = "route-10k-" .. tostring(index),
      renew_leases_capped = renew,
    }
    handles[index] = assert(h.module.start(backend,
      "request-10k-" .. tostring(index), 300,
      { route = "route-10k", service = "service" }, nil, nil, h.grant()))
  end
  assert_equal(#h.timers, 1, "10k queues share one worker watchdog timer")
  local timer_index = 1
  while calls < 10000 do
    assert_true(timer_index <= 5000, "10k renewal made bounded progress")
    h.fire(timer_index)
    timer_index = timer_index + 1
  end
  assert_true(h.now() < 1300, "all 10k queues renew before original TTL")
  for _, count in pairs(calls_by_second) do
    assert_true(count <= h.module.MAX_STEADY_RENEW_CALLS_PER_SECOND,
      "whole-second renewal EVAL budget is enforced")
  end
  for _, handle in ipairs(handles) do h.module.stop(handle) end
end

-- The minimum TTL cannot admit more independent work than the explicit
-- renewal-rate envelope.  Accepted queues still all renew before TTL.
do
  local h = new_harness()
  local handles = {}
  local calls = 0
  local calls_by_second = {}
  local rejected_err
  local function renew(_, request_ids)
    calls = calls + 1
    local second = math.floor(h.now())
    calls_by_second[second] = (calls_by_second[second] or 0) + 1
    return ok_reply(request_ids, h.redis_now())
  end
  for index = 1, 1000 do
    local backend = {
      _meta_cache_key = "shared-min-ttl-owner-config",
      route_key = "min-ttl-route-" .. tostring(index),
      renew_leases_capped = renew,
    }
    local handle, err = h.module.start(backend,
      "min-ttl-request-" .. tostring(index), 10, nil, nil, nil, h.grant())
    if not handle then
      rejected_err = err
      break
    end
    handles[#handles + 1] = handle
  end
  assert_equal(rejected_err, "lease_renewal_load_budget_exceeded",
    "minimum TTL overflow fails closed")
  assert_true(#handles >= 600 and #handles < 1000,
    "minimum TTL envelope is explicit and nontrivial")
  local timer_index = 1
  while calls < #handles do
    assert_true(timer_index <= 1000, "minimum TTL renewal made bounded progress")
    h.fire(timer_index)
    timer_index = timer_index + 1
  end
  assert_true(h.now() < 1010,
    "every accepted minimum-TTL queue renews before expiry")
  for _, count in pairs(calls_by_second) do
    assert_true(count <= h.module.MAX_STEADY_RENEW_CALLS_PER_SECOND,
      "minimum TTL respects whole-second EVAL budget")
  end
  for _, handle in ipairs(handles) do h.module.stop(handle) end
end

-- Repeated transport errors are retried only while Redis may still count the
-- lease (admission + 2*ttl + 1: a timed-out renewal may have run, up to its
-- cap).  Once that elapses, tracking stops; the script never resurrects an
-- expired member anyway.
do
  local h = new_harness({
    behavior = function()
      return { error = "simulated_cluster_timeout" }
    end,
  })
  local handle = assert(h.module.start(h.backend, "ttl-fallback", 10,
    nil, nil, nil, h.grant()))
  local timer_index = 1
  while h.now() < 1021 and h.timers[timer_index] do
    h.fire(timer_index)
    timer_index = timer_index + 1
  end
  assert_true(#h.renew_calls > 0, "renewal errors were attempted")
  local calls_after_expiry = #h.renew_calls
  if h.timers[timer_index] then h.fire(timer_index) end
  assert_equal(#h.renew_calls, calls_after_expiry,
    "no Redis renewal occurs after trusted TTL")
  assert_true(not h.module.stop(handle), "expired lifecycle was removed")
end

-- Worker exit callbacks must not perform Redis I/O or release remotely; memory
-- is discarded and the already-written Redis lease expires by TTL.
do
  local h = new_harness()
  local handle = assert(h.module.start(h.backend, "worker-exit", 30,
    nil, nil, nil, h.grant()))
  h.fire(1, true)
  assert_equal(#h.renew_calls, 0, "premature timer does no Redis I/O")
  assert_true(not h.module.stop(handle), "worker-exit registry was discarded")
  assert(h.module.start(h.backend, "new-worker-lifecycle", 30,
    nil, nil, nil, h.grant()),
    "registry can initialize after deterministic exit simulation")
end

-- Hard worker bounds reject overflow rather than evicting a live lease.
do
  local h = new_harness()
  local handles = {}
  for index = 1, h.module.MAX_TRACKED_LEASES do
    handles[index] = assert(h.module.start(h.backend,
      "bounded-request-" .. tostring(index), 300, nil, nil, nil, h.grant()))
  end
  local overflow, overflow_err = h.module.start(
    h.backend, "bounded-overflow", 300, nil, nil, nil, h.grant())
  assert_equal(overflow, nil, "registry overflow is rejected")
  assert_equal(overflow_err, "lease_renewal_registry_full",
    "registry overflow reason")
  for _, handle in ipairs(handles) do h.module.stop(handle) end
end

-- The production source has no wall-clock fallback and preserves the public
-- hard caps covered above.
do
  local file = assert(io.open("kong/plugins/waiting-room/lease_renewal.lua", "rb"))
  local source = assert(file:read("*a"))
  file:close()
  assert_true(source:find("resty.core.time", 1, true) ~= nil,
    "scheduler loads the pinned monotonic clock module")
  assert_true(source:find("monotonic_time", 1, true) ~= nil,
    "scheduler caches the monotonic clock function")
  assert_true(source:find("ngx.now", 1, true) == nil,
    "scheduler source contains no wall-clock fallback")
  assert_true(source:find("MAX_RENEW_BATCH = 100", 1, true) ~= nil,
    "hard batch bound remains 100")
  assert_true(source:find(
    "MAX_STEADY_RENEW_CALLS_PER_SECOND = 200", 1, true) ~= nil,
    "hard steady EVAL/s bound remains 200")
end

-- If the pinned monotonic API cannot be loaded, admission fails before any
-- group/entry mutation or timer creation.  Repeating the same request proves
-- the failed attempt left no duplicate registration behind.
do
  local h = new_harness({ clock_unavailable = true })
  local first, first_err = h.module.start(
    h.backend, "clock-unavailable", 30, nil, nil, nil, h.grant())
  local second, second_err = h.module.start(
    h.backend, "clock-unavailable", 30, nil, nil, nil, h.grant())
  assert_equal(first, nil, "missing monotonic clock rejects admission")
  assert_equal(second, nil,
    "missing monotonic clock rejects repeated admission")
  assert_equal(first_err, "lease_renewal_monotonic_clock_unavailable",
    "missing monotonic clock has a stable fail-closed reason")
  assert_equal(second_err, first_err,
    "failed clock admission creates no duplicate registry state")
  assert_equal(#h.timers, 0,
    "missing monotonic clock creates no worker timer")
end

-- max_age: once start + max_age has passed, renewal ends the lease with
-- on_end("max_age") when it next comes due and sends nothing more for it;
-- max_age 0 never ends it. A missing/invalid grant Redis time is rejected.
do
  local ended = {}
  local h = new_harness()
  assert(h.module.start(h.backend, "aged", 30, nil, nil,
    function(reason) ended[#ended + 1] = reason end, h.grant(25)))
  h.fire_until(function() return #ended >= 1 end)
  assert_equal(ended[1], "max_age", "max_age ends renewal")
  assert_true(h.now() >= 1025, "not before start + max_age")
  assert_true(#h.renew_calls >= 1, "renewed while young")
  for _, call in ipairs(h.renew_calls) do
    assert_true(call.at < 1025, "no renewal sent after max_age")
  end
  local calls = #h.renew_calls
  if h.timers[#h.timers] then h.fire(#h.timers) end
  assert_equal(#h.renew_calls, calls, "no renewal after max_age")
  assert_equal(#ended, 1, "on_end ran once")

  local h0 = new_harness()
  local ended0 = {}
  local forever = assert(h0.module.start(h0.backend, "ageless", 30, nil, nil,
    function(reason) ended0[#ended0 + 1] = reason end, h0.grant(0)))
  h0.fire_until(function() return h0.now() >= 1200 end, 5000)
  assert_equal(#ended0, 0, "max_age 0 never ends the lease")
  assert_true(h0.module.stop(forever), "still tracked after 200 s")

  local h1 = new_harness()
  local none, err = h1.module.start(h1.backend, "no-grant", 30)
  assert_equal(none, nil, "grant is required")
  assert_equal(err, "lease_renewal_redis_time_invalid", "missing grant reason")
  _, err = h1.module.start(h1.backend, "bad-grant", 30, nil, nil, nil,
    { redis_now = 0 })
  assert_equal(err, "lease_renewal_redis_time_invalid", "zero Redis time")
end

-- on_end(reason) runs once when renewal itself ends a lease (Redis reports
-- it gone, or the local bound passes), never after stop(): the owner's index
-- entry and gauge end with the renewal (release-identity step 2).
do
  local ended = {}
  local function on_end_for(id)
    return function(reason) ended[#ended + 1] = { id = id, reason = reason } end
  end
  local h
  h = new_harness({
    behavior = function(ids)
      if ids[1] == "gone" then
        return { statuses = { 0 }, redis_now = h.redis_now(), requested = 1 }
      end
      return { error = "timeout" }
    end,
  })
  assert(h.module.start(h.backend, "gone", 30, nil, nil, on_end_for("gone"),
    h.grant()))
  local stopped = assert(h.module.start(h.backend, "stopped", 30, nil, nil,
    on_end_for("stopped"), h.grant()))
  h.module.stop(stopped)
  h.fire_until(function() return #ended >= 1 end)
  assert_equal(ended[1].id, "gone", "missing lease ends its renewal")
  assert_equal(ended[1].reason, "lease_missing", "reason")

  local h2 = new_harness({ behavior = function() return { error = "timeout" } end })
  assert(h2.module.start(h2.backend, "outage", 30, nil, nil,
    on_end_for("outage"), h2.grant()))
  h2.fire_until(function() return #ended >= 2 end)
  assert_equal(ended[2].id, "outage", "renewal gives up after the local bound")
  assert_equal(ended[2].reason, "local_ttl", "reason")
  assert_true(h2.now() >= 1000 + 30, "not before the bound")
  assert_equal(#ended, 2, "stop() never calls on_end")

  -- Review fix: a renewal that timed out may still have run in Redis and
  -- extended the lease up to its cap X + 2*ttl, so renewal keeps the entry
  -- (and keeps trying) until expires_at() = r + 2*ttl + 1, not r + ttl.
  local h4 = new_harness({ behavior = function() return { error = "timeout" } end })
  local ended4 = {}
  local held = assert(h4.module.start(h4.backend, "late-renewed", 30, nil, nil,
    function(reason) ended4[#ended4 + 1] = { reason = reason, at = h4.now() } end,
    h4.grant()))
  local bound = h4.module.expires_at(held)
  h4.fire_until(function() return #ended4 >= 1 end)
  assert_equal(ended4[1].reason, "local_ttl", "outage ends at the local bound")
  assert_true(ended4[1].at >= bound,
    "entry kept while Redis may count the grant: ended at "
      .. tostring(ended4[1].at) .. " before bound " .. tostring(bound))
  assert_true(ended4[1].at < bound + 2, "ended promptly after the bound")

  -- Failed timer reschedule must not drop registry entries: Redis may still
  -- count the lease and a same-route redirect must still resume it.
  local h5 = new_harness()
  local ended5 = {}
  local orphan = assert(h5.module.start(h5.backend, "orphan", 30, nil, nil,
    function(reason) ended5[#ended5 + 1] = reason end, h5.grant()))
  h5.fail_next_schedules(1)
  h5.fire(1)
  assert_equal(#ended5, 0, "failed reschedule does not end the entry")
  assert_true(h5.module.stop(orphan), "entry remains tracked and stoppable")
  assert_equal(h5.metric_errors[1] and h5.metric_errors[1][4],
    "timer_schedule_failed", "schedule failure is counted")

  -- Fix round 1: touch() ends stranded entries past max_age / local bound and
  -- re-arms the timer after a failed reschedule while still within bounds.
  do
    local h = new_harness()
    local ended = {}
    local on_end = function(reason) ended[#ended + 1] = reason end
    local orphan = assert(h.module.start(h.backend, "touch-expired", 30, nil,
      nil, on_end, h.grant(900)))
    h.fail_next_schedules(1)
    h.fire(1)
    assert_equal(#ended, 0, "failed reschedule alone does not end the entry")
    -- max_age deadline is 1900: only the local bound (1000 + 2*30 + skew)
    -- can end the entry at 1062.
    h.set_now(1062)
    assert_true(not h.module.touch(orphan),
      "touch false after local bound (no further start)")
    assert_equal(#ended, 1, "on_end runs once")
    assert_equal(ended[1], "expired", "expired reason settles the grant")

    local h2 = new_harness()
    local ended2 = {}
    local stranded = assert(h2.module.start(h2.backend, "touch-max-age", 30, nil,
      nil, function(reason) ended2[#ended2 + 1] = reason end, h2.grant(40)))
    h2.fail_next_schedules(1)
    h2.fire(1)
    h2.set_now(1041)
    assert_true(not h2.module.touch(stranded),
      "touch false after lease_max_age deadline")
    assert_equal(#ended2, 1, "max_age strand ends via touch")
    assert_equal(ended2[1], "expired", "same expired reason")
  end

  do
    local h = new_harness()
    local ended = {}
    local orphan = assert(h.module.start(h.backend, "touch-rearm", 30, nil, nil,
      function(reason) ended[#ended + 1] = reason end, h.grant(900)))
    h.fail_next_schedules(1)
    h.fire(1)
    assert_equal(#ended, 0, "entry kept after failed reschedule")
    local timers_before = #h.timers
    assert_true(h.module.touch(orphan),
      "touch true while still within bounds")
    assert_true(#h.timers > timers_before,
      "touch schedules the worker timer again")
    h.fire_until(function() return #h.renew_calls >= 1 end)
    assert_equal(#ended, 0, "rearmed timer renews the entry")
    assert_equal(h.renew_calls[1].ids[1], "touch-rearm", "the stranded lease")
  end

  -- Review fix: lease_max_age is enforced on time even when the TTL
  -- puts the first renewal hours away (86,400 s TTL, 900 s max age).
  local h6 = new_harness()
  local ended6 = {}
  assert(h6.module.start(h6.backend, "long-ttl", 86400, nil, nil,
    function(reason) ended6[#ended6 + 1] = { reason = reason, at = h6.now() } end,
    h6.grant(900)))
  h6.fire_until(function() return #ended6 >= 1 or h6.now() > 3000 end, 5000)
  assert_equal(ended6[1] and ended6[1].reason, "max_age",
    "max_age ends a long-TTL lease")
  assert_true(ended6[1].at >= 1900 and ended6[1].at < 1902,
    "ended at start + max_age: " .. tostring(ended6[1].at))
  assert_equal(#h6.renew_calls, 0, "no renewal was due before max_age")

  -- Renewal-error retries must not push due past lease_max_age (otherwise the
  -- entry stays resumable after max age until the slipped due time).
  local h7 = new_harness({ behavior = function() return { error = "timeout" } end })
  local ended7 = {}
  assert(h7.module.start(h7.backend, "retry-past-max-age", 30, nil, nil,
    function(reason) ended7[#ended7 + 1] = { reason = reason, at = h7.now() } end,
    h7.grant(25)))
  h7.fire_until(function() return #ended7 >= 1 end, 5000)
  assert_equal(ended7[1] and ended7[1].reason, "max_age",
    "max_age ends renewal despite error retries")
  assert_true(ended7[1].at <= 1025.001,
    "ended by max_age deadline, not after a slipped due_at: "
      .. tostring(ended7[1].at))

  local h3 = new_harness()
  local _, err = h3.module.start(h3.backend, "bad", 30, nil, nil, "not-a-fn",
    h3.grant())
  assert_equal(err, "lease_renewal_on_end_invalid", "on_end must be a function")
end

io.stdout:write("lease_renewal_contract: PASS\n")
