-- Stale-head claim skip (2a) and the claim_pending response (2b), against
-- the real poll script over the in-process Redis model (tests/support).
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

local function new_conf(overrides)
  local conf = {
    strategy = "redis", redis_mode = "cluster", wait_mode = "polling",
    limit = 3, lease_ttl = 30, queue_max_size = 100, retry_after = 1,
    polling_idle_timeout = 210,
  }
  for key, value in pairs(overrides or {}) do conf[key] = value end
  return conf
end

local passed = 0
local function case(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    io.stderr:write("FAIL " .. name .. ": " .. tostring(err) .. "\n")
    os.exit(1)
  end
  passed = passed + 1
end

-- Fill `holders` slots of the route, queue `ids` in order, then release the
-- slots. Returns { [id] = queue score } and the held contexts that stay.
local function queue_clients(s, conf, holders, ids, keep)
  local ctxs = {}
  for index = 1, holders do
    local ok, ctx = s.access("hold-" .. index, ROUTE, conf,
      { client_id = "holder-" .. index })
    assert_equal(ok, true, "holder admitted")
    ctxs[index] = ctx
  end
  local clients = {}
  for _, id in ipairs(ids) do
    local queued = s.access("req-" .. id, ROUTE, conf, { client_id = id })
    assert_equal(type(queued) == "table" and queued.status, 429, id .. " queued")
    clients[id] = { id = id,
      qs = string.format("%.0f", s.issued[#s.issued].queue_score) }
    s.advance(0.1)
  end
  for index = (keep or 0) + 1, holders do
    s.finish(ctxs[index], conf, "hold-" .. index)
  end
  s.advance(0.1)
  return clients, ctxs
end

local seq = 0
local function poll(s, conf, client)
  seq = seq + 1
  return s.backend(ROUTE, conf):polling_check_and_claim(client.id,
    "poll-" .. client.id .. "-" .. seq, conf.lease_ttl, conf.polling_idle_timeout,
    false, s.redis_now() + 3600, client.qs, { claim_id = "claim-" .. client.id })
end

local function queued(s, conf, id)
  local backend = s.backend(ROUTE, conf)
  return s.model.zscore(backend.queue_key,
    assert(s.keys.queue_member(ROUTE, id))) ~= nil
end

-- Poll the live clients every 2 s (in order) until one is granted or
-- `limit_t` seconds have passed; returns elapsed seconds at the first grant.
local function poll_until_grant(s, conf, live, limit_t)
  local start = s.clock.now
  while s.clock.now - start < limit_t do
    s.advance(2)
    for _, client in ipairs(live) do
      local result = poll(s, conf, client)
      if result.granted then return s.clock.now - start, client end
    end
  end
  return nil
end

case("stale heads at ranks 0..2 do not block live followers", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4", "c5" })
  local took, who = poll_until_grant(s, conf, { c.c4, c.c5 }, 30)
  assert_true(took, "a live follower claimed")
  assert_true(took >= 10, "not before the head grace (10 s): " .. took)
  -- The first poll of a queue counts as a gap end: grace counts from there.
  assert_true(took <= 14, "claimed within a poll of the grace: " .. took)
  -- The skip needs a queue poll after the grace, so the first poller of a
  -- round sees the previous round's time: c5 may claim one poll ahead of c4.
  assert_true(who.id == "c4" or who.id == "c5", "a live entry claims: " .. who.id)
  assert_true(queued(s, conf, "c1") and queued(s, conf, "c2")
    and queued(s, conf, "c3"), "stale entries are skipped, not evicted")
end)

case("no skip before the grace has passed", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  for _ = 1, 4 do
    s.advance(2)
    assert_equal(poll(s, conf, c.c4).granted, false, "c4 waits within grace")
  end
end)

case("only free capacity is claimed while heads are stale", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4", "c5", "c6" }, 1)
  local live = { c.c4, c.c5, c.c6 }
  local took = poll_until_grant(s, conf, live, 30)
  assert_true(took, "claimed")
  for _, client in ipairs(live) do poll(s, conf, client) end
  assert_equal(s.model.zlive(s.backend(ROUTE, conf).leases_key,
    s.redis_now()), 3, "limit 3: one holder plus two claims")
end)

case("claim window still bounds live entries ahead", function()
  local s = stack.new()
  local conf = new_conf({ limit = 5, claim_window = 3 })
  local c = queue_clients(s, conf, 5,
    { "c1", "c2", "c3", "c4", "c5", "c6", "c7" })
  -- Reverse order each round: c7 has three live entries ahead, so it never
  -- claims before c6 does.
  local took, who = poll_until_grant(s, conf, { c.c7, c.c6, c.c5, c.c4 }, 30)
  assert_true(took, "a live entry claimed")
  assert_equal(who.id, "c6", "c7 stays outside the window of live entries")
end)

case("a stale head that returns still claims in order", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  local took = poll_until_grant(s, conf, { c.c4 }, 30)
  assert_true(took, "c4 claimed past the stale heads")
  assert_equal(poll(s, conf, c.c1).granted, true, "c1 returns and claims")
  assert_equal(poll(s, conf, c.c2).granted, true, "c2 returns and claims")
  assert_equal(queued(s, conf, "c1"), false, "c1 left the queue by claiming")
end)

case("no eviction before polling_idle_timeout", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4", "c5" })
  local took = poll_until_grant(s, conf, { c.c4, c.c5 }, 30)
  assert_true(took, "skip happened")
  for _ = 1, 20 do
    s.advance(2)
    poll(s, conf, c.c5)
  end
  assert_true(queued(s, conf, "c1") and queued(s, conf, "c2")
    and queued(s, conf, "c3"), "stale entries still queued at ~55 s")
end)

case("claim_pending has its own reason and a Retry-After from the lease", function()
  local s = stack.new()
  local conf = new_conf({ limit = 1 })
  local c = queue_clients(s, conf, 1, { "q1" })
  s.poll_token = { client_id = "q1", qs = c.q1.qs, claim_id = "claim-q1" }
  local granted = s.access("req-claim", ROUTE, conf)
  assert_equal(granted, true, "claim granted")
  s.advance(10)
  local rejected = {}
  local metrics = package.loaded["kong.plugins.waiting-room.metrics"]
  metrics.record_request = function(_, _, _, status, mode)
    rejected[#rejected + 1] = status .. " " .. mode
  end
  local response = s.access("req-again", ROUTE, conf)
  assert_equal(response.status, 503, "stays 503")
  assert_equal(response.body.reason, "claim_pending", "own reason")
  assert_equal(response.headers["X-Waiting-Room-Reason"], "claim_pending",
    "reason header")
  assert_equal(rejected[#rejected], "rejected claim_pending", "own metric label")
  local retry = tonumber(response.headers["Retry-After"])
  assert_true(retry >= 20 and retry <= 21, "remaining lease: " .. tostring(retry))
end)

-- A head is stale only if it was silent for head_grace while the queue was
-- being polled by others: an outage (nobody polls) is not silence.
case("an outage longer than the grace does not skip any head", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  for _, id in ipairs({ "c1", "c2", "c3", "c4" }) do
    assert_equal(poll(s, conf, c[id]).granted, false, id .. " waits")
  end
  s.advance(15)
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  s.advance(0.1)
  assert_equal(poll(s, conf, c.c4).granted, false, "first client back waits")
  assert_equal(poll(s, conf, c.c1).granted, true, "head claims first (FIFO kept)")
  assert_equal(queued(s, conf, "c1"), false, "head left the queue by claiming")
end)

case("an outage after a single follower poll does not skip never-polled heads", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  s.advance(2)
  poll(s, conf, c.c4)
  s.advance(98)
  assert_equal(poll(s, conf, c.c4).granted, false, "first client back waits")
  assert_equal(poll(s, conf, c.c1).granted, true, "head claims in order")
  assert_equal(s.model.zlive(s.backend(ROUTE, conf).leases_key,
    s.redis_now()), 1, "only the head holds a slot")
end)

case("a dead head silent while followers poll is skipped after the grace", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  for _, id in ipairs({ "c1", "c2", "c3", "c4" }) do poll(s, conf, c[id]) end
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  local took, who = poll_until_grant(s, conf, { c.c4 }, 30)
  assert_true(took, "follower claimed past the silent heads")
  assert_true(took >= 10, "not before the grace: " .. took)
  assert_true(took <= 15, "within grace plus a poll interval: " .. took)
  assert_equal(who.id, "c4", "follower claims")
end)

case("missing gap fields (old data) skip nothing on the first poll", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  s.advance(20)
  local b = s.backend(ROUTE, conf)
  local fields = s.model.data[b.meta_key].fields
  fields.last_queue_poll, fields.last_gap_end = nil, nil
  assert_equal(poll(s, conf, c.c4).granted, false, "first poll after upgrade: no skip")
  assert_true(fields.last_queue_poll ~= nil and fields.last_gap_end ~= nil,
    "the poll records itself as a gap end")
end)

-- HF-4: the gap marker is seeded apart from the heads' own timestamps, and
-- the capacity is free (released leases outlive a small step back, so the
-- heads' times are seeded ahead of Redis time instead of stepping the clock):
-- only the scan's reading of a head time ahead of the clock keeps them live. A
-- scan that ignored head timestamps would see an old gap end and skip.
case("a head time ahead of the clock never makes a head stale", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  s.advance(31)
  local b = s.backend(ROUTE, conf)
  local now = s.redis_now()
  for _, id in ipairs({ "c1", "c2", "c3" }) do
    s.model.data[b.poll_times_key].scores[assert(s.keys.queue_member(ROUTE, id))] = now + 20
  end
  local fields = s.model.data[b.meta_key].fields
  fields.last_queue_poll = string.format("%.6f", now - 1) -- not ahead: no step gap
  fields.last_gap_end = string.format("%.6f", now - 100)  -- old: no help to the heads
  local ok, result = pcall(poll, s, conf, c.c4)
  assert_true(ok, "no crash on a head time ahead: " .. tostring(result))
  assert_equal(result.error, nil, "no script error on a head time ahead")
  assert_equal(result.granted, false, "heads polled ahead of the clock are live")
  for _, id in ipairs({ "c1", "c2", "c3" }) do
    assert_equal(queued(s, conf, id), true, id .. " not skipped or evicted")
  end
end)

-- HF-3: a poll that reads a time before the last queue poll (the clock stepped
-- back) is a gap: grace counts again from it. Silent heads are skipped later,
-- never earlier. The state is seeded: the last queue poll is 3 s ahead of Redis
-- time, the gap end is old, the heads have been silent far longer than the grace.
case("a clock step back before the last queue poll counts as a gap", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  s.advance(31)
  local b = s.backend(ROUTE, conf)
  local fields = s.model.data[b.meta_key].fields
  local now = s.redis_now()
  fields.last_queue_poll = string.format("%.6f", now + 3)
  fields.last_gap_end = string.format("%.6f", now - 100)
  assert_equal(poll(s, conf, c.c4).granted, false, "the step is a gap: no skip")
  assert_true(math.abs(tonumber(fields.last_gap_end) - now) < 0.01,
    "the gap ends at the poll that saw the step")
  s.advance(5)
  assert_equal(poll(s, conf, c.c4).granted, false, "still within the grace of the gap")
  s.advance(6.5) -- 11.5 s: more than grace + 1 s slack
  assert_equal(poll(s, conf, c.c4).granted, true, "skipped once the grace has passed")
end)

-- HF-1: last_queue_poll is written at most once a second, so a stored time can
-- be up to 1 s old. Polls at 0, 0.9, 10.5, 11.5 with grace 10 are never
-- more than 10 s apart: no gap. The first poll sets the gap end (0); the head
-- is skipped at the first poll where more than grace + 1 s has passed since
-- it: 11.5 (10.5 waits: the cutoff has the same 1 s slack as the gap test).
case("throttled queue poll times do not invent gaps", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  assert_equal(poll(s, conf, c.c4).granted, false, "first poll")
  local start = s.clock.now
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  local fields = s.model.data[s.backend(ROUTE, conf).meta_key].fields
  local written = fields.last_queue_poll
  assert_true(written ~= nil, "the first poll wrote last_queue_poll")
  for _, at in ipairs({ 0.9, 10.5, 11.5 }) do
    s.advance(start + at - s.clock.now)
    local granted = poll(s, conf, c.c4).granted
    assert_equal(granted, at == 11.5, "+" .. at)
    if at == 0.9 then
      assert_equal(fields.last_queue_poll, written, "the +0.9 poll left last_queue_poll at the +0 write")
    end
  end
end)

-- Review fix: the cutoff has the same 1 s slack as the gap test. Heads and the
-- stored queue time are current at +0; no poll reaches Redis until +10.5 (a
-- 10.5 s gap is not more than grace + 1, so the gap end does not move);
-- capacity is free on recovery. A cutoff of now - grace would skip live heads.
case("an outage inside the gap slack skips no live head", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  for _, id in ipairs({ "c1", "c2", "c3", "c4" }) do poll(s, conf, c[id]) end
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  s.advance(10.5)
  assert_equal(poll(s, conf, c.c4).granted, false, "no head skipped inside the slack")
  for _, id in ipairs({ "c1", "c2", "c3" }) do
    assert_equal(queued(s, conf, id), true, id .. " still queued")
  end
end)

case("grace 0 (disabled) never reads or writes the gap fields", function()
  local s = stack.new()
  local conf = new_conf()
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  poll(s, conf, c.c4)
  local sent = s.net.calls("polling_check_and_claim")
  local last = sent[#sent]
  local args = {}
  for index, value in ipairs(last.args) do args[index] = value end
  args[25] = 0
  s.advance(1)
  s.model.trace = {}
  local result, err = s.model.eval(last.script, last.keys, args)
  assert_true(result, "script ran: " .. tostring(err))
  local touched = 0
  for _, entry in ipairs(s.model.trace) do
    for _, arg in ipairs(entry.args) do
      if arg == "last_queue_poll" or arg == "last_gap_end" then touched = touched + 1 end
    end
  end
  s.model.trace = nil
  assert_equal(touched, 0, "commands naming the gap fields")
end)

-- Followers polling after a recovery: neither the first nor the second sees
-- a "previous poll" that makes live heads look silent.
case("two followers polling right after an outage skip no live head", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4", "c5" }, 3)
  for _, id in ipairs({ "c1", "c2", "c3", "c4", "c5" }) do poll(s, conf, c[id]) end
  s.advance(15)
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  assert_equal(poll(s, conf, c.c4).granted, false, "follower A: no skip")
  s.advance(0.01)
  assert_equal(poll(s, conf, c.c5).granted, false, "follower B: no skip")
  assert_equal(poll(s, conf, c.c1).granted, true, "head c1 claims first")
end)

case("after an outage silent heads are skipped at recovery plus the grace", function()
  local s = stack.new()
  local conf = new_conf()
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  for _, id in ipairs({ "c1", "c2", "c3", "c4" }) do poll(s, conf, c[id]) end
  s.advance(15)
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  assert_equal(poll(s, conf, c.c4).granted, false, "recovery poll")
  local recovery = s.clock.now
  while s.clock.now - recovery < 9.5 do
    s.advance(0.5)
    assert_equal(poll(s, conf, c.c4).granted, false,
      "no skip before recovery + grace: " .. (s.clock.now - recovery))
  end
  s.advance(1.5)
  assert_equal(poll(s, conf, c.c4).granted, true,
    "skip after recovery + grace: " .. (s.clock.now - recovery))
end)

case("a dead head with sparse followers is skipped at the grace", function()
  local s = stack.new()
  local conf = new_conf({ retry_after = 30, enable_adaptive_retry_after = false,
    polling_idle_timeout = 100 })
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  -- No poll before the schedule: the first one (+1) sets the gap end, as it
  -- would in production. Expected: the polls at +1, +31, +61 and +91 wait (at
  -- +91 the head's silence is 90 s from the gap end +1: live); +92 waits too
  -- (91 s = grace + 1 s slack, not more); the first poll after it, +93, skips
  -- (the heads were enqueued before +0, so the eviction age of 100 s is not
  -- reached).
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  local start = s.clock.now
  for _, at in ipairs({ 1, 31, 61, 91 }) do
    s.advance(start + at - s.clock.now)
    assert_equal(poll(s, conf, c.c4).granted, false, "waits at +" .. at)
    if at == 1 then
      local sent = s.net.calls("polling_check_and_claim")
      assert_equal(tonumber(sent[#sent].args[25]), 90, "grace 90")
    end
  end
  s.advance(start + 92 - s.clock.now)
  assert_equal(poll(s, conf, c.c4).granted, false, "waits at +92 (grace + 1 s slack)")
  s.advance(1)
  assert_equal(poll(s, conf, c.c4).granted, true, "dead heads skipped at +93")
  assert_true(queued(s, conf, "c1"), "skipped, not evicted")
end)

-- Steady polling must never reset or delay the skip (no livelock): a dead
-- head at rank 0..2 is skipped within head_grace + 1 s slack + one poll.
case("steady polling every 2-5 s skips dead heads within grace plus one poll", function()
  for dead = 1, 3 do
    local s = stack.new()
    local conf = new_conf()
    local ids = {}
    for index = 1, 6 do ids[index] = "c" .. index end
    local c = queue_clients(s, conf, 3, ids, 1)
    -- The first `dead` heads stay silent; the rest poll every 2-5 s.
    local live = {}
    for index = dead + 1, 6 do live[#live + 1] = c["c" .. index] end
    local start, granted = s.clock.now, nil
    local step = 0
    while s.clock.now - start < 30 and not granted do
      step = step + 1
      s.advance(2 + (step % 4))
      for _, client in ipairs(live) do
        if poll(s, conf, client).granted then granted = client break end
      end
    end
    assert_true(granted, "dead=" .. dead .. ": a live client claimed")
    assert_true(s.clock.now - start <= 10 + 1 + 5 + 1.5, -- the 2-5 s grid makes this poll land at 17
      "dead=" .. dead .. ": claimed within grace + one poll: "
        .. (s.clock.now - start))
  end
end)

-- Mixed fleet: heads last polled through the previous script (no meta
-- writes) are skipped by a poll on the new script the same way.
case("mixed old and new scripts still skip", function()
  local old = assert(loadfile(
    "tests/fixtures/storage_redis_scripts_v7_older.lua"))()
  local s = stack.new()
  local conf = new_conf()
  local b = s.backend(ROUTE, conf)
  local c, ctxs = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" }, 3)
  for _, id in ipairs({ "c1", "c2", "c3" }) do
    local result, err = s.model.eval(old.polling_check_and_claim,
      { b.queue_key, b.leases_key, b.poll_times_key, b.meta_key, b.eta_key,
        b.claims_key, b.claim_expiries_key },
      { assert(s.keys.queue_member(ROUTE, id)), 0, b.limit, 30,
        s.member(ROUTE, "old-" .. id), b.idle_threshold, b.claim_window, 15, 0,
        0, 0, 1, 1, 0, 0, 0, 1, b.owner_digest, b.tuning_digest, 0,
        s.redis_now() + 3600, c[id].qs,
        assert(s.keys.claim_member(ROUTE, "claim-" .. id)), b.owner_kind })
    assert_true(result, "old poll: " .. tostring(err))
  end
  for index = 1, 3 do s.finish(ctxs[index], conf, "hold-" .. index) end
  local took = poll_until_grant(s, conf, { c.c4 }, 30)
  -- Silence is measured at the previous poll of the queue: grace + 2 poll gaps.
  assert_true(took and took >= 10 and took <= 14, "skipped after grace: " .. tostring(took))
end)

case("head grace follows the largest hint a client can get", function()
  local s = stack.new()
  local conf = new_conf({ retry_after = 5, enable_adaptive_retry_after = true,
    adaptive_retry_after_max = 3, adaptive_retry_after_jitter = 0 })
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  poll(s, conf, c.c4)
  local call = s.net.calls("polling_check_and_claim")
  assert_equal(tonumber(call[#call].args[25]), 15, "3 x retry_after fallback")
end)

case("head grace is never shorter than 3 x a long poll hint", function()
  -- A live head polling every 20 s must not look silent after 15 s.
  local s = stack.new()
  local conf = new_conf({ retry_after = 20, enable_adaptive_retry_after = false })
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  poll(s, conf, c.c4)
  local call = s.net.calls("polling_check_and_claim")
  assert_equal(tonumber(call[#call].args[25]), 60, "3 x retry_after, no 15 s cap")
end)

case("head grace follows the hint clients are actually sent", function()
  -- retry_after 300 is capped to idle 70 - margin 60 = 10 s on the wire.
  local s = stack.new()
  local conf = new_conf({ retry_after = 300, enable_adaptive_retry_after = false,
    polling_idle_timeout = 70, poll_hint_idle_safety_margin = 60 })
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  poll(s, conf, c.c4)
  local call = s.net.calls("polling_check_and_claim")
  assert_equal(tonumber(call[#call].args[25]), 30, "3 x the capped 10 s hint")
end)

case("head grace uses the whole-second Retry-After", function()
  local s = stack.new()
  local conf = new_conf({ retry_after = 4.1, enable_adaptive_retry_after = false })
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  poll(s, conf, c.c4)
  local call = s.net.calls("polling_check_and_claim")
  assert_equal(tonumber(call[#call].args[25]), 15, "3 x Retry-After 5")
end)

case("a small cleanup_batch still lets a poller see past a few dead heads", function()
  local s = stack.new()
  local conf = new_conf({ limit = 1, cleanup_batch = 1 })
  local c = queue_clients(s, conf, 1, { "d1", "d2", "d3", "live" })
  local took = poll_until_grant(s, conf, { c.live }, 30)
  assert_true(took, "the live poller claimed past three dead heads")
end)

case("head grace stays below polling_idle_timeout", function()
  local s = stack.new()
  local conf = new_conf({ retry_after = 100, enable_adaptive_retry_after = false,
    polling_idle_timeout = 210 })
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  poll(s, conf, c.c4)
  local call = s.net.calls("polling_check_and_claim")
  local grace = tonumber(call[#call].args[25])
  assert_true(grace <= 210, "grace " .. grace .. " must not exceed polling_idle_timeout")
end)

case("head grace is never shorter than the hint sent, even near the idle timeout", function()
  -- idle 10.5 - margin 0.5 = 10 s hint on the wire; grace must not be 9.5.
  local s = stack.new()
  local conf = new_conf({ retry_after = 10, enable_adaptive_retry_after = false,
    polling_idle_timeout = 10.5, poll_hint_idle_safety_margin = 0.5 })
  local c = queue_clients(s, conf, 3, { "c1", "c2", "c3", "c4" })
  poll(s, conf, c.c4)
  local call = s.net.calls("polling_check_and_claim")
  local grace = tonumber(call[#call].args[25])
  assert_true(grace >= 10, "grace " .. grace .. " must be >= the 10 s hint")
end)

case("a deep-tail poll does no skip scan when unscanned entries decide", function()
  local s = stack.new()
  local ids = {}
  for index = 1, 24 do ids[index] = "d" .. index end
  local conf = new_conf({ limit = 5, claim_window = 2 })
  local c = queue_clients(s, conf, 5, ids)
  s.advance(12)
  poll(s, conf, c.d24)
  local before = s.model.commands.ZSCORE or 0
  poll(s, conf, c.d24)
  local used = (s.model.commands.ZSCORE or 0) - before
  assert_true(used <= 6, "ZSCORE calls on the second poll: " .. used)
end)

case("-4 with no lease left keeps the outage response", function()
  local s = stack.new()
  local conf = new_conf({ limit = 1 })
  local c = queue_clients(s, conf, 1, { "q1" })
  s.poll_token = { client_id = "q1", qs = c.q1.qs, claim_id = "claim-q1" }
  assert_equal(s.access("req-claim", ROUTE, conf), true, "claim granted")
  -- The claim's lease and its pending fence have ended; mimic that state.
  local backend = s.backend(ROUTE, conf)
  local claims = s.model.data[backend.claims_key].fields
  for field, value in pairs(claims) do
    claims[field] = "p|" .. value:match("^[pc]|([^|]+)|") .. "|1"
  end
  local leases = s.model.data[backend.leases_key].scores
  for member in pairs(leases) do leases[member] = nil end
  -- Another request takes the capacity.
  local token = s.poll_token
  s.poll_token = nil
  local other = s.access("other", ROUTE, conf, { client_id = "o" })
  assert_equal(other, true, "other request holds the capacity")
  s.poll_token = token
  local response = s.access("req-again", ROUTE, conf)
  assert_equal(s.last_poll.claim_retry_after, 0, "script reports no lease left")
  assert_true(response.body.reason ~= "claim_pending",
    "no claim_pending without a running claim: " .. tostring(response.body.reason))
end)

print("poll_stale_head_contract: " .. passed .. " cases passed")
