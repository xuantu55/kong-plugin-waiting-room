-- Lease identity per grant: the release path
-- against a "late-execution" Redis. Each EVAL is captured as it is sent;
-- the test decides whether it runs now, runs with its reply lost, or runs
-- later (net.apply), so a timed-out command can execute after its retry and
-- after the request was admitted again. Cases use the real script text and
-- the real access, response, slot registry, release queue, lease renewal
-- and storage adapter (tests/support/stack.lua).
-- Run with Kong's pinned LuaJIT image from the plugin directory.

local stack = assert(loadfile("tests/support/stack.lua"))()

local function fail(message) error(message, 3) end

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    fail((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual))
  end
end

local function assert_true(value, message)
  if not value then fail(message or "expected true") end
end

local ROUTE = "route-a:svc"
local OTHER_ROUTE = "route-b:svc"

local function new_conf(overrides)
  local conf = {
    strategy = "redis", redis_mode = "cluster", wait_mode = "polling",
    limit = 4, lease_ttl = 30, queue_max_size = 100, retry_after = 1,
    polling_idle_timeout = 210,
  }
  for key, value in pairs(overrides or {}) do conf[key] = value end
  return conf
end

local function copy(conf)
  local out = {}
  for key, value in pairs(conf) do out[key] = value end
  return out
end

local function is_renew(call)
  return call.name == "renew_leases" or call.name == "renew_leases_capped"
end

-- Each successful admission operation gets its own grant; adapter replays of
-- the same operation keep the same lease member.
local function assert_distinct_grant_members(log, where)
  local grant_for_op = {}
  local member_for_grant = {}
  local grants = 0
  for _, call in ipairs(log) do
    if call.name == "try_admit_or_enqueue_polling"
        and call.applied and type(call.result) == "table"
        and call.result[1] == 1 then
      local member = call.args[7]
      local op = call.op_id
      if op == nil then
        fail(where .. ": admission call missing explicit operation id")
      end
      local grant = grant_for_op[op]
      if not grant then
        grants = grants + 1
        grant = grants
        grant_for_op[op] = grant
        if member_for_grant[member] then
          fail(where .. ": grant " .. grant .. " reuses the member of grant "
            .. tostring(member_for_grant[member]))
        end
        member_for_grant[member] = grant
      elseif member_for_grant[member] ~= grant then
        fail(where .. ": replay of grant " .. grant
          .. " changed member to " .. tostring(member))
      end
    end
  end
  return grants, member_for_grant
end

-- Lease members created by applied admissions and poll claims, in order.
local function granted_members(s)
  local out = {}
  for _, call in ipairs(s.net.log) do
    if call.applied and type(call.result) == "table"
        and call.result[1] == 1 then
      if call.name == "try_admit_or_enqueue_polling" then
        out[#out + 1] = call.args[7]
      elseif call.name == "polling_check_and_claim" then
        out[#out + 1] = call.args[5]
      end
    end
  end
  return out
end

local function leases_key(s, conf) return s.backend(ROUTE, conf).leases_key end

local function live(s, conf)
  return s.model.zlive(leases_key(s, conf), s.redis_now())
end

-- Renewal status of member `index` in a renew reply: the capped script
-- returns { now, s1, ..., sn }; the previous script returns the renewed
-- count first (a status only for a batch of one).
local function renew_status(call, index)
  if type(call.result) ~= "table" then return nil end
  if call.name == "renew_leases_capped" then return call.result[1 + index] end
  if call.name == "renew_leases" and call.args[2] == 1 and index == 1 then
    return call.result[1]
  end
  return nil
end

-- Cases whose design step has not landed yet: run, reported, not counted.
-- A pending case that passes is an error (remove it from this list).
local PENDING = {}

local failures = {}
local function case(name, fn)
  local pending = PENDING[name:match("^(T%d+)")]
  local ok, err = pcall(fn)
  if pending then
    if ok then
      failures[#failures + 1] = name
      io.stdout:write("FAIL ", name, ": passes, remove it from PENDING\n")
    else
      io.stdout:write("pend ", name, " (", pending, "): ", tostring(err), "\n")
    end
  elseif ok then
    io.stdout:write("ok   ", name, "\n")
  else
    failures[#failures + 1] = name
    io.stdout:write("FAIL ", name, ": ", tostring(err), "\n")
  end
end

-- T1 (defect 1): the release is sent and times out unexecuted; its retry
-- executes; an internal redirect admits the request again; then the
-- original release executes. It must not remove the second lease.
case("T1 late original release after retry and re-admission", function()
  local s = stack.new()
  local conf = new_conf()
  local releases = 0
  s.net.policy = function(call)
    if call.name == "release_slot_only" then
      releases = releases + 1
      if releases == 1 then return "hold" end
    end
    return "apply"
  end
  local first, ctx = s.access("req-t1", ROUTE, conf)
  assert_equal(first, true, "grant 1 admitted")
  s.finish(ctx, conf, "req-t1")
  s.advance(5)
  local sent = s.net.calls("release_slot_only")
  assert_equal(#sent, 2, "original release and one retry")
  assert_equal(sent[2].result and sent[2].result[1], 1, "retry released grant 1")

  local again = s.access("req-t1", ROUTE, conf)
  assert_equal(again, true, "redirect admitted again")
  local members = granted_members(s)
  assert_equal(#members, 2, "two grants")
  s.net.apply(sent[1])
  assert_equal(sent[1].result[1], 0, "late original release removes nothing")
  assert_true(s.model.zscore(leases_key(s, conf), members[2]),
    "second lease still present")
  assert_equal(live(s, conf), 1, "one live lease")
end)

-- T2 (old A5): the release commits but its reply is lost; the request runs
-- access again at once; the release is replayed afterwards.
case("T2 re-access while a committed release is replayed", function()
  local s = stack.new()
  local conf = new_conf()
  local releases = 0
  s.net.policy = function(call)
    if call.name == "release_slot_only" then
      releases = releases + 1
      if releases == 1 then return "lose" end
    end
    return "apply"
  end
  local first, ctx = s.access("req-t2", ROUTE, conf)
  assert_equal(first, true, "grant 1 admitted")
  s.finish(ctx, conf, "req-t2")
  s.advance(0.05)
  assert_equal(#s.net.calls("release_slot_only"), 1, "first release sent")

  local again = s.access("req-t2", ROUTE, conf)
  assert_equal(again, true, "admitted at once, no 503")
  s.advance(5)
  local sent = s.net.calls("release_slot_only")
  assert_equal(#sent, 2, "one replay")
  assert_equal(sent[2].result[1], 0, "replay removes nothing")
  local members = granted_members(s)
  assert_true(s.model.zscore(leases_key(s, conf), members[2]),
    "lease 2 present after the replay")
  assert_equal(s.release_queue.size(), 0, "queue drained")
end)

-- T3: a renewal of grant 1 is delayed; grant 1 is released; grant 2 is
-- admitted; then the delayed renewal executes.
case("T3 delayed renew of grant 1 after re-grant", function()
  local s = stack.new()
  local conf = new_conf()
  local hold_renewals = true
  s.net.policy = function(call)
    if is_renew(call) and hold_renewals then return "hold" end
    return "apply"
  end
  local first, ctx = s.access("req-t3", ROUTE, conf)
  assert_equal(first, true, "grant 1 admitted")
  s.advance(11)
  local delayed = s.net.held[1]
  assert_true(delayed and is_renew(delayed), "renewal of grant 1 in flight")
  s.finish(ctx, conf, "req-t3")
  s.advance(0.5)
  hold_renewals = false

  local again = s.access("req-t3", ROUTE, conf)
  assert_equal(again, true, "grant 2 admitted")
  local g2 = granted_members(s)[2]
  local before = s.model.zscore(leases_key(s, conf), g2)
  s.advance(1)
  s.net.apply(delayed)
  assert_true(delayed.result, "delayed renewal ran: " .. tostring(delayed.err))
  assert_equal(s.model.zscore(leases_key(s, conf), g2), before,
    "grant 2 score unchanged")
  assert_equal(renew_status(delayed, 1), 0, "grant 1 reported missing")
end)

-- T4 (defect 5): k renewals time out and execute later, at random times
-- while the lease is live. Whatever the order and timing, the Redis expiry
-- stays within the cap and the cap within the release queue's give-up time.
case("T4 timed-out renewals never outrun the give-up time", function()
  for trial = 0, 24 do
    math.randomseed(1000 + trial)
    local s = stack.new()
    local conf = new_conf()
    local confirmed = false
    s.net.policy = function(call)
      if is_renew(call) then
        if not confirmed then
          confirmed = true
          return "apply"
        end
        return "hold"
      end
      if call.name == "release_slot_only" then return "fail" end
      return "apply"
    end
    local admitted, ctx = s.access("req-t4", ROUTE, conf)
    assert_equal(admitted, true, "admitted")
    local member = granted_members(s)[1]
    local k = trial == 0 and 2 or math.random(2, 6)
    local guard = s.now() + 40
    while #s.net.held < k and s.now() < guard do s.advance(0.25) end
    assert_true(#s.net.held >= 2, "renewals timed out: " .. #s.net.held)

    local give_up = s.lease_renewal.expires_at(ctx.wr_lease_renewal)
    s.finish(ctx, conf, "req-t4")
    local key = leases_key(s, conf)
    local highest = s.model.zscore(key, member)
    for _, call in ipairs(s.net.held) do
      local expiry_local = (s.model.zscore(key, member) or 0)
        - stack.REDIS_OFFSET
      local room = expiry_local - s.now() - 0.002
      if room > 0 then
        -- trial 0: each one just before the current expiry (defect 5:
        -- t=29 then t=31); otherwise anywhere in the live window.
        local wait = trial == 0 and room or (math.random() * room)
        s.run(s.now() + wait)
      end
      s.net.apply(call)
      local score = s.model.zscore(key, member)
      if score and score > highest then highest = score end
      if call.name == "renew_leases_capped" then
        assert_true(score == nil or score <= tonumber(call.args[9]),
          "expiry within the cap")
      end
    end
    assert_true(highest - stack.REDIS_OFFSET <= give_up,
      "trial " .. trial .. ": Redis expiry " .. (highest - stack.REDIS_OFFSET)
        .. " past the local give-up time " .. give_up)
  end
end)

-- Queue a client behind a full route and return its poll token.
local function queued_token(s, conf, client_id, claim_id)
  local holder, holder_ctx = s.access("req-holder", ROUTE, conf,
    { client_id = "client-holder" })
  assert_equal(holder, true, "holder admitted")
  local queued = s.access("req-queued", ROUTE, conf, { client_id = client_id })
  assert_equal(type(queued) == "table" and queued.status, 429, "client queued")
  local issued = s.issued[#s.issued]
  s.finish(holder_ctx, conf, "req-holder")
  s.advance(0.1)
  return { client_id = client_id, claim_id = claim_id,
    qs = string.format("%.0f", issued.queue_score) }
end

-- T5 (defect 2): a poll grant, then a same-route internal redirect under a
-- rebuilt config (any config change replaces the conf table).
case("T5 same-route redirect under a rebuilt conf resumes a poll grant", function()
  local s = stack.new()
  local conf = new_conf({ limit = 1 })
  s.poll_token = queued_token(s, conf, "client-b", "claim-b")
  local granted, ctx = s.access("req-t5", ROUTE, conf)
  assert_equal(granted, true, "poll granted")
  local releases = #s.net.calls("release_slot_only")

  local rebuilt = copy(conf)
  local again, resumed_ctx = s.access("req-t5", ROUTE, rebuilt)
  assert_equal(again, true, "resumed, no 410")
  assert_equal(#s.net.calls("release_slot_only"), releases,
    "no release on resume")
  assert_true(resumed_ctx.has_slot, "slot held by the new ctx")
  s.advance(0.1)
  s.poll_token = nil
  -- Log runs once, in the redirected location's ctx.
  s.finish(resumed_ctx, rebuilt, "req-t5")
  s.advance(1)
  local sent = s.net.calls("release_slot_only")
  assert_equal(#sent, releases + 1, "one release at log")
  assert_equal(sent[#sent].result[1], 1, "it removed the poll grant")
  assert_equal(live(s, conf), 0, "nothing left")
end)

local function wrap_fail_schedules(stack)
  local fail_schedules = 0
  local base_at = ngx.timer.at
  ngx.timer.at = function(delay, callback, ...)
    if fail_schedules > 0 then
      fail_schedules = fail_schedules - 1
      return nil, "simulated_timer_failure"
    end
    return base_at(delay, callback, ...)
  end
  return {
  fail_next = function(count) fail_schedules = count end,
  restore = function() ngx.timer.at = base_at end,
  }
end

-- Fix round 1: after a failed timer reschedule, same-route resume must not
-- succeed past lease_max_age / local bound; within bounds touch re-arms renewal.
case("T5d stranded renewal timer blocks stale resume", function()
  local s = stack.new()
  local conf = new_conf({ limit = 2, lease_max_age = 50 })
  local timer = wrap_fail_schedules(s)
  local granted, first_ctx = s.access("req-strand", ROUTE, conf)
  assert_equal(granted, true, "admitted")
  local first_lease = first_ctx.wr_lease_id
  local admits = #s.net.calls("try_admit_or_enqueue_polling")
  timer.fail_next(1)
  s.advance(12)
  s.run(s.now() + 55)
  local again, stale_ctx = s.access("req-strand", ROUTE, conf, { ctx = {} })
  assert_equal(again, true, "re-admits after expiry, not resume")
  assert_true(stale_ctx.wr_lease_id ~= first_lease, "a new grant")
  assert_equal(#s.net.calls("try_admit_or_enqueue_polling"), admits + 1,
    "normal admission path")
  assert_equal(s.gauge.inflight, 1, "only the new grant counts locally")
  timer.restore()
end)

case("T5e failed reschedule resumes and renews within bounds", function()
  local s = stack.new()
  local conf = new_conf({ limit = 2, lease_max_age = 900 })
  local timer = wrap_fail_schedules(s)
  local granted, first_ctx = s.access("req-rearm", ROUTE, conf)
  assert_equal(granted, true, "admitted")
  local admits = #s.net.calls("try_admit_or_enqueue_polling")
  local renewals_before = #s.net.calls("renew_leases_capped")
  timer.fail_next(1)
  s.advance(12)
  local again, resumed_ctx = s.access("req-rearm", ROUTE, conf, { ctx = {} })
  assert_equal(again, true, "same-route resume within bounds")
  assert_equal(resumed_ctx.wr_lease_id, first_ctx.wr_lease_id, "same grant")
  assert_equal(#s.net.calls("try_admit_or_enqueue_polling"), admits,
    "no second admission")
  s.advance(12)
  assert_true(#s.net.calls("renew_leases_capped") > renewals_before,
    "touch on resume re-armed renewal")
  timer.restore()
end)

-- T6 (defect 4): renewal finds the lease gone (status 0) and the request
-- never reaches the response path. The registry entry ends with the
-- renewal; the local gauge is settled.
case("T6 renewal end clears the registry and the gauge", function()
  local s = stack.new()
  local conf = new_conf()
  local admitted = s.access("req-t6", ROUTE, conf)
  assert_equal(admitted, true, "admitted")
  assert_equal(s.gauge.inflight, 1, "gauge counts the slot")
  s.model.data[leases_key(s, conf)] = nil -- the lease is gone in Redis
  s.advance(11)
  assert_true(#s.net.calls("renew_leases") + #s.net.calls("renew_leases_capped")
    >= 1, "renewal ran")
  assert_equal(s.registry.size(), 0, "registry entry ended with the renewal")
  assert_equal(s.gauge.inflight, 0, "gauge settled")
end)

-- T6 at the bound: 16,384 leases whose renewal ended without response
-- cleanup. Renewal has room again, so the registry must accept the next one.
case("T6 the registry never rejects what renewal accepts", function()
  local s = stack.new()
  local conf = new_conf({ limit = 20000, lease_ttl = 86400 })
  local cap = s.lease_renewal.MAX_TRACKED_LEASES
  for index = 1, cap do
    local admitted = s.access("req-fill-" .. index, ROUTE, conf)
    assert_true(admitted == true, "fill admission " .. index)
  end
  s.model.data[leases_key(s, conf)] = nil
  s.advance(86400 / 3 + 60)
  local fresh = s.access("req-after", ROUTE, conf)
  assert_equal(fresh, true, "admitted once renewal has room")
end)

-- T7 (defect 8): worker exit at the 10,000-entry cap with a send in flight.
case("T7 shutdown drain at the cap accepts a new release", function()
  local s = stack.new()
  local conf = new_conf()
  local backend = s.backend(ROUTE, conf)
  local exiting, tried, late_ok, late_err = false, false, nil, nil
  s.net.policy = function(call)
    if call.name == "release_slot_only" then
      if not exiting then return "fail" end
      if not tried then
        -- the first send of the final drain is in flight
        tried = true
        late_ok, late_err = s.release_queue.enqueue({
          backend = backend, route_key = ROUTE, conf = conf,
          labels = { route = "r", service = "s" },
          request_id = "late", lease_id = "late",
          give_up_at = s.release_queue.now() + 60,
        })
      end
    end
    return "apply"
  end
  for index = 1, s.release_queue.MAX_ENTRIES do
    assert_true(s.release_queue.enqueue({
      backend = backend, route_key = ROUTE, conf = conf,
      labels = { route = "r", service = "s" },
      request_id = "fill-" .. index, lease_id = "fill-" .. index,
      give_up_at = s.release_queue.now() + 60,
    }), "fill " .. index)
  end
  s.advance(0.05)
  exiting = true
  s.set_exiting(true)
  s.advance(5)
  assert_equal(late_ok, true, "enqueue during the final send accepted: "
    .. tostring(late_err))
end)

-- T7 (A3): overflow while a release is in flight; the request is admitted
-- again and the in-flight release executes afterwards.
case("T7 overflow mid-send loses no lease", function()
  local s = stack.new()
  local conf = new_conf()
  local backend = s.backend(ROUTE, conf)
  local first, ctx = s.access("req-t7", ROUTE, conf)
  assert_equal(first, true, "grant 1 admitted")
  local g1 = granted_members(s)[1]
  local in_flight
  s.net.policy = function(call)
    if call.name == "release_slot_only" and call.args[1] == g1
        and not in_flight then
      in_flight = call
      for index = 1, s.release_queue.MAX_ENTRIES do
        s.release_queue.enqueue({
          backend = backend, route_key = ROUTE, conf = conf,
          labels = { route = "r", service = "s" },
          request_id = "over-" .. index, lease_id = "over-" .. index,
          give_up_at = s.release_queue.now() + 60,
        })
      end
      return "hold"
    end
    return "apply"
  end
  s.finish(ctx, conf, "req-t7")
  s.advance(0.02)
  assert_true(in_flight, "release of grant 1 in flight during the overflow")
  local again = s.access("req-t7", ROUTE, conf)
  assert_equal(again, true, "admitted again")
  local g2 = granted_members(s)[2]
  s.advance(5)
  s.net.apply(in_flight)
  assert_true(s.model.zscore(leases_key(s, conf), g2), "grant 2 intact")
end)

-- T8: the claim moved from grant 1 to a successor (grant 1's pending claim
-- lapsed, the same request polled the token again). A late release of
-- grant 1 with the claim changes nothing.
case("T8 late release of grant 1 after the claim moved", function()
  local s = stack.new()
  local conf = new_conf({ limit = 1 })
  s.poll_token = queued_token(s, conf, "client-c", "claim-c")
  s.net.policy = function(call)
    if is_renew(call) then return "hold" end
    return "apply"
  end
  local granted, ctx = s.access("req-t8", ROUTE, conf)
  assert_equal(granted, true, "grant 1 claimed")
  local g1 = granted_members(s)[2]
  -- Held renewals may still run (up to the cap X + 2*ttl), so the worker
  -- keeps grant 1 until r + 2*ttl + 1 (review fix).
  s.advance(65)
  local again = s.access("req-t8", ROUTE, conf)
  assert_equal(again, true, "successor claimed the token")
  local members = granted_members(s)
  local g2 = members[#members]
  assert_true(g2 ~= g1, "successor holds its own member")

  local backend = s.backend(ROUTE, conf)
  local late = backend:release_slot_only(ctx.wr_lease_id or "req-t8", nil,
    "claim-c")
  assert_equal(late.released, false, "late release removes nothing")
  assert_true(late.error == nil, "definite reply: " .. tostring(late.error))
  local marker = s.model.hget(backend.claims_key,
    assert(s.keys.claim_member(ROUTE, "claim-c")))
  assert_true(marker and marker:find("|" .. g2 .. "|", 1, true),
    "successor's claim marker intact: " .. tostring(marker))
  assert_true(s.model.zscore(backend.leases_key, g2), "successor's lease intact")
end)

-- T9: mixed fleet. Nodes running the previous scripts (fixture) and this
-- release share one keyspace: members are opaque to each other, each node
-- renews and releases only its own, cleanup by either sweeps both.
case("T9 previous and new nodes on one keyspace", function()
  local old = assert(loadfile(
    "tests/fixtures/storage_redis_scripts_v7_older.lua"))()
  local s = stack.new()
  local conf = new_conf({ limit = 3 })
  local backend = s.backend(ROUTE, conf)
  local unchanged = {
    "ensure_meta", "try_admit_or_enqueue_polling",
    "release_slot_only", "cleanup_polling", "remove_from_queue_polling",
    "get_detailed_state_polling", "eta_sample",
  }
  for _, name in ipairs(unchanged) do
    assert_equal(s.scripts[name], old[name], name .. " byte-identical")
  end
  assert_true(s.scripts.renew_leases_capped, "new renew script")
  assert_equal(s.scripts.renew_leases, nil, "old renew script retired")

  local function old_eval(name, keys, args)
    local result, err = s.model.eval(old[name], keys, args)
    assert_true(result, "old " .. name .. ": " .. tostring(err))
    return result
  end
  local b = backend
  local function old_admit(rid, client)
    return old_eval("try_admit_or_enqueue_polling",
      { b.queue_key, b.leases_key, b.poll_times_key, b.meta_key, b.eta_key },
      { 0, b.limit, assert(s.keys.queue_member(ROUTE, client)), 30,
        b.queue_max_size, "header", s.member(ROUTE, rid), b.idle_threshold, 2,
        1, 1, b.owner_digest, b.tuning_digest, 0, b.owner_kind })
  end
  local function old_renew(rid, claim)
    return old_eval("renew_leases",
      { b.leases_key, b.meta_key, b.claims_key, b.claim_expiries_key },
      { 30, 1, 1, b.owner_digest, b.tuning_digest, b.owner_kind,
        s.member(ROUTE, rid),
        claim and assert(s.keys.claim_member(ROUTE, claim)) or "" })
  end
  local function old_release(rid, claim)
    return old_eval("release_slot_only",
      { b.leases_key, b.queue_key, b.meta_key, b.eta_key, b.claims_key,
        b.claim_expiries_key },
      { s.member(ROUTE, rid), 0, "", 0.2, 120, 0, 1, b.owner_digest,
        b.tuning_digest,
        claim and assert(s.keys.claim_member(ROUTE, claim)) or "",
        b.owner_kind })
  end
  local function old_poll(rid, token)
    return old_eval("polling_check_and_claim",
      { b.queue_key, b.leases_key, b.poll_times_key, b.meta_key, b.eta_key,
        b.claims_key, b.claim_expiries_key },
      { assert(s.keys.queue_member(ROUTE, token.client_id)), 0, b.limit, 30,
        s.member(ROUTE, rid), b.idle_threshold, b.claim_window, 15, 0,
        0, 0, 1, 1, 0, 0, 0, 1, b.owner_digest, b.tuning_digest, 0,
        s.redis_now() + 3600, token.qs,
        assert(s.keys.claim_member(ROUTE, token.claim_id)), b.owner_kind })
  end
  local function cleanup(scripts)
    local result, err = s.model.eval(scripts.cleanup_polling,
      { b.queue_key, b.leases_key, b.poll_times_key, b.meta_key,
        b.claims_key, b.claim_expiries_key },
      { 0, 120, 100, b.idle_threshold, 1, b.owner_digest, b.tuning_digest,
        b.owner_kind })
    assert_true(result, "cleanup: " .. tostring(err))
    return result
  end
  local key = b.leases_key

  -- A new node and a previous node each admit "req-m".
  local admitted, ctx = s.access("req-m", ROUTE, conf)
  assert_equal(admitted, true, "new node admits")
  local new_member = granted_members(s)[1]
  assert_equal(old_admit("req-m", "client-old")[1], 1, "old node admits")
  local old_member = s.member(ROUTE, "req-m")
  assert_true(new_member ~= old_member, "distinct members")
  assert_equal(live(s, conf), 2, "both count")

  -- Each renews only its own.
  s.advance(2)
  local new_before = s.model.zscore(key, new_member)
  assert_equal(old_renew("req-m")[1], 1, "old node renews its lease")
  assert_equal(s.model.zscore(key, new_member), new_before,
    "old renew leaves the new lease")
  local old_before = s.model.zscore(key, old_member)
  s.advance(10)
  local renewals = s.net.calls("renew_leases_capped")
  assert_true(#renewals >= 1 and renew_status(renewals[1], 1) == 1,
    "new node renews its lease")
  assert_equal(s.model.zscore(key, old_member), old_before,
    "new renew leaves the old lease")

  -- Each releases only its own.
  assert_equal(old_release("req-m")[1], 1, "old node releases its lease")
  assert_true(s.model.zscore(key, new_member), "new lease kept")
  s.finish(ctx, conf, "req-m")
  s.advance(1)
  assert_equal(live(s, conf), 0, "both released")

  -- Claim transfer, previous node -> new node -> previous node.
  local full = { "holder-1", "holder-2", "holder-3" }
  local holders = {}
  for _, rid in ipairs(full) do
    local ok, holder_ctx = s.access(rid, ROUTE, conf, { client_id = rid })
    assert_equal(ok, true, "holder " .. rid)
    holders[#holders + 1] = holder_ctx
  end
  local queued = s.access("req-q", ROUTE, conf, { client_id = "client-q" })
  assert_equal(type(queued) == "table" and queued.status, 429, "queued")
  local token = { client_id = "client-q", claim_id = "claim-q",
    qs = string.format("%.0f", s.issued[#s.issued].queue_score) }
  s.finish(holders[1], conf, full[1])
  s.advance(0.1)
  assert_equal(old_poll("req-old-claim", token)[1], 1, "old node claims")
  local claims_field = assert(s.keys.claim_member(ROUTE, "claim-q"))
  assert_true(s.model.hget(b.claims_key, claims_field):find(
    s.member(ROUTE, "req-old-claim"), 1, true), "old member owns the claim")
  s.advance(31) -- the old pending claim lapses unconfirmed
  s.net.policy = function(call)
    if is_renew(call) then return "hold" end
    return "apply"
  end
  s.poll_token = token
  local claimed = s.access("req-new-claim", ROUTE, conf)
  assert_equal(claimed, true, "new node takes the lapsed claim over")
  local members = granted_members(s)
  local new_claim_member = members[#members]
  assert_true(s.model.hget(b.claims_key, claims_field):find(
    new_claim_member, 1, true), "new member owns the claim")
  s.advance(35) -- the new pending claim lapses (renewals held)
  assert_equal(old_poll("req-old-again", token)[1], 1,
    "old node takes the lapsed claim back")
  assert_true(s.model.hget(b.claims_key, claims_field):find(
    s.member(ROUTE, "req-old-again"), 1, true), "old member owns it again")

  -- Cleanup by either node sweeps expired members of both kinds.
  for _, scripts in ipairs({ old, s.scripts }) do
    s.access("req-new-x", ROUTE, conf)
    old_admit("req-old-x", "client-old-x")
    s.advance(40) -- renewals held: both expire
    cleanup(scripts)
    local left = 0
    for _ in pairs(s.model.zmembers(key)) do left = left + 1 end
    assert_equal(left, 0, "cleanup swept both kinds")
    s.advance(1)
  end
end)

-- T10b: the grant-member oracle must catch member reuse across operations
-- even when the duplicate admissions are not adjacent in the net log.
case("T10b grant oracle rejects non-adjacent member reuse", function()
  local filler = { name = "renew_leases_capped", applied = false, args = {} }
  local function admit(tuning_digest, op_id)
    return { name = "try_admit_or_enqueue_polling", applied = true,
      result = { 1 }, op_id = op_id, args = { 0, 50, "client", 30, 100,
        "connection", "req-p#1", 1, 1, 1, 1, "o", tuning_digest, 0, "k" } }
  end
  local log = { admit("digest-a", 1), filler, admit("digest-b", 2) }
  local ok, err = pcall(assert_distinct_grant_members, log, "T10b")
  assert_true(not ok, "oracle must reject reuse across operations")
  assert_true(type(err) == "string" and err:find("reuses the member", 1, true),
    "reason mentions member reuse: " .. tostring(err))
end)

case("T10c grant oracle rejects identical Redis args across operations",
  function()
  local args = { 0, 50, "client", 30, 100, "connection",
    "req-p#1", 1, 1, 1, 1, "o", "digest", 0, "k" }
  local log = {
    { name = "try_admit_or_enqueue_polling", applied = true, result = { 1 },
      op_id = 1, args = args },
    { name = "try_admit_or_enqueue_polling", applied = true, result = { 1 },
      op_id = 2, args = args },
  }
  local ok, err = pcall(assert_distinct_grant_members, log, "T10c")
  assert_true(not ok, "oracle must not merge operations by Redis args alone")
  assert_true(type(err) == "string" and err:find("reuses the member", 1, true),
    "reason mentions member reuse: " .. tostring(err))
end)

-- T10: property. Random interleavings of admission, release and renewal
-- (each applied, reply lost, or held and applied later: a delayed admission
-- replay included) and time, for several grants of one request id. Every
-- grant has its own member. The check does not read the expected state
-- back from the model: an oracle applies the design's contract (1.2) to
-- each command in the order Redis runs it, and every member's model score
-- must match it, so a command for one grant that changes another grant's
-- lease, or a renewal past its cap, fails the case.
--   admit   granted: a lease already live is kept (idempotent replay),
--           otherwise expiry = now + ttl
--   renew   per member, only while live: expiry = max(expiry,
--           min(now + ttl, cap))
--   release the member is gone
case("T10 random interleavings for one request id", function()
  local EPS = 1e-5
  local TTL = 30
  for run = 1, 40 do
    math.randomseed(run)
    local s = stack.new()
    local conf = new_conf({ limit = 50, lease_ttl = TTL })
    local access_op = 0
    local active_op
    local base_access = s.access
    function s.access(request_id, route_key, conf_arg, opts)
      access_op = access_op + 1
      active_op = access_op
      local ok, ctx = base_access(request_id, route_key, conf_arg, opts)
      active_op = nil
      return ok, ctx
    end
    local fates = { "apply", "apply", "lose", "hold" }
    local base_policy = function(call)
      if call.name == "release_slot_only" or is_renew(call)
          or call.name == "try_admit_or_enqueue_polling" then
        return fates[math.random(#fates)]
      end
      return "apply"
    end
    s.net.policy = function(call)
      if active_op and call.name == "try_admit_or_enqueue_polling" then
        call.op_id = active_op
      end
      return base_policy(call)
    end

    -- Redis TIME as the scripts read it (seconds + whole microseconds).
    local function script_now()
      local value = s.redis_now()
      local seconds = math.floor(value)
      local micro = math.min(math.floor((value - seconds) * 1000000), 999999)
      return seconds + micro / 1000000
    end
    local expiry = {}
    local apply = s.net.apply
    s.net.apply = function(call)
      local now = script_now()
      local result, err = apply(call)
      if type(result) == "table" then
        if call.name == "try_admit_or_enqueue_polling" and result[1] == 1 then
          local member = call.args[7]
          if not (expiry[member] and expiry[member] > now) then
            expiry[member] = now + tonumber(call.args[4])
          end
        elseif call.name == "release_slot_only" then
          expiry[call.args[1]] = nil
        elseif call.name == "renew_leases_capped" then
          local ttl = tonumber(call.args[1])
          for index = 1, tonumber(call.args[2]) do
            local base = 6 + 3 * (index - 1)
            local member, cap = call.args[base + 1], tonumber(call.args[base + 3])
            local current = expiry[member]
            if current and current > now then
              expiry[member] = math.max(current, math.min(now + ttl, cap))
            end
          end
        end
      end
      return result, err
    end

    local key = leases_key(s, conf)
    local ctx
    local seen_lease_ids = {}
    local function assert_fresh_lease_id(lease_id, where)
      assert_true(lease_id and not seen_lease_ids[lease_id],
        where .. ": access reused lease id " .. tostring(lease_id))
      seen_lease_ids[lease_id] = true
    end
    for step = 1, 30 do
      local where = "run " .. run .. " step " .. step
      local action = math.random(5)
      if action == 1 and not ctx then
        local ok, new_ctx = s.access("req-p", ROUTE, conf)
        local lease_id = new_ctx and new_ctx.wr_lease_id
        if not lease_id then
          for index = #s.net.log, 1, -1 do
            local call = s.net.log[index]
            if call.name == "try_admit_or_enqueue_polling" and call.op_id then
              lease_id = call.args[7]
              break
            end
          end
        end
        if lease_id then
          assert_fresh_lease_id(lease_id, where)
        end
        if ok == true then
          ctx = new_ctx
        end
      elseif action == 2 and ctx then
        s.finish(ctx, conf, "req-p")
        ctx = nil
      elseif action == 3 and #s.net.held > 0 then
        local index = math.random(#s.net.held)
        local call = table.remove(s.net.held, index)
        s.net.apply(call)
      else
        s.advance(math.random() * 6)
      end

      local grants, seen = assert_distinct_grant_members(s.net.log, where)

      local now = s.redis_now()
      local members = {}
      for member in pairs(s.model.zmembers(key)) do members[member] = true end
      for member in pairs(expiry) do members[member] = true end
      local expected, boundary = 0, false
      for member in pairs(members) do
        local want = expiry[member]
        local score = s.model.zscore(key, member)
        if want and math.abs(want - now) < EPS then
          boundary = true
        else
          local want_live = want ~= nil and want >= now
          local is_live = score ~= nil and score >= now
          assert_equal(is_live, want_live, where .. ": member "
            .. tostring(seen[member]) .. " liveness (score "
            .. tostring(score) .. ", contract " .. tostring(want) .. ")")
          if want_live then
            expected = expected + 1
            assert_true(math.abs(score - want) < EPS, where .. ": member "
              .. tostring(seen[member]) .. " score " .. tostring(score)
              .. " differs from the contract's " .. tostring(want))
          end
        end
      end
      if not boundary then
        assert_equal(s.model.zlive(key, now), expected,
          where .. ": live leases are exactly the grants' own")
      end
    end
  end
end)

if #failures > 0 then
  error("release_identity_contract: " .. #failures .. " failing: "
    .. table.concat(failures, ", "))
end
io.stdout:write("release_identity_contract: PASS\n")
