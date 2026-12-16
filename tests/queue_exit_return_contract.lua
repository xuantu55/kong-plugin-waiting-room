-- The queued (429) responses must not depend on the return value of
-- kong.response.exit: in Kong it may return nil. A successful 429 must stay
-- the only response, and the queue entry and ngx.ctx.queued must stay.
-- Run with Kong's pinned LuaJIT image from the plugin directory.

local stack = assert(loadfile("tests/support/stack.lua"))()

local function fail(message) error(message, 3) end

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    fail((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual))
  end
end

local ROUTE = "route-a:svc"
local conf = {
  strategy = "redis", redis_mode = "cluster", wait_mode = "polling",
  limit = 1, lease_ttl = 30, queue_max_size = 100, retry_after = 1,
  polling_idle_timeout = 210,
}

local s = stack.new()
local held = s.access("hold-1", ROUTE, conf, { client_id = "holder" })
assert_equal(held, true, "holder admitted")

local exits = {}
_G.kong.response.exit = function(status)
  exits[#exits + 1] = status
  return nil
end

-- New enqueue.
local _, ctx = s.access("req-q1", ROUTE, conf, { client_id = "q1" })
assert_equal(#exits, 1, "enqueue sends exactly one response")
assert_equal(exits[1], 429, "enqueue response is the 429")
assert_equal(ctx.queued, true, "enqueued request stays queued")
assert_equal(#s.issued, 1, "one queue token issued")

-- Dedup (same client again).
exits = {}
s.advance(0.1)
s.access("req-q1b", ROUTE, conf, { client_id = "q1" })
assert_equal(#exits, 1, "dedup sends exactly one response")
assert_equal(exits[1], 429, "dedup response is the 429")

print("queue_exit_return_contract: PASS")
