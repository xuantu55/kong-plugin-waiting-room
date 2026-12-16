-- Contract for the waiting-room patches of the vendored kong-redis-cluster
-- library (vendor/README.md, changes 3 and 4). resty.redis, resty.lock and
-- the ngx API are fakes: each fake node answers connect, AUTH, CLUSTER INFO,
-- INFO server, CLUSTER NODES and CLUSTER SLOTS, and each step may cost time on
-- a fake clock.
--
-- Run from the plugin directory: luajit tests/vendor_rediscluster_contract.lua

-- lua-cjson lives with OpenResty's bundled C modules, which a direct `luajit`
-- run does not search.
package.cpath = "/usr/local/openresty/lualib/?.so;" .. package.cpath

local function fail(message)
  error(message, 2)
end

local function assert_true(value, message)
  if not value then fail(message or "expected true") end
end

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    fail((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual))
  end
end

-- Every test runs; the file exits 1 at the end when one failed.
local passed, failed = 0, 0
local function test(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    io.stderr:write("FAIL ", name, ": ", tostring(err), "\n")
    failed = failed + 1
    return
  end
  passed = passed + 1
end

local clock = 1000 -- seconds
local function spend(ms) clock = clock + (ms or 0) / 1000 end

_G.ngx = {
  null = {},
  ERR = 4, WARN = 5, NOTICE = 6, INFO = 7, DEBUG = 8,
  log = function() end,
  now = function() return clock end,
  update_time = function() end,
  -- a stand-in digest: same input, same 32 hex characters
  md5 = function(value)
    local h1, h2 = 5381, 52711
    for i = 1, #value do
      local b = value:byte(i)
      h1 = (h1 * 33 + b) % 4294967296
      h2 = (h2 * 31 + b) % 4294967291
    end
    return string.format("%08x%08x%08x%08x", h1, h2, #value % 4294967296, (h1 + h2) % 4294967296)
  end,
  crc32_long = function(value)
    local h = 5381
    for i = 1, #value do h = (h * 33 + value:byte(i)) % 4294967296 end
    return h
  end,
  worker = { id = function() return 0 end, pid = function() return 42 end },
  re = {
    match = function(subject, regex)
      if regex:find("cluster_state", 1, true) then
        local state = subject:match("cluster_state:(%a+)\r\n")
        return state and { state } or nil
      end
      if regex:find("redis_version", 1, true) then
        local version = subject:match("redis_version:(%d+%.%d+)")
        return version and { version } or nil
      end
      error("unexpected regex " .. regex)
    end,
  },
}

-- Fake nodes -------------------------------------------------------------------
local nodes = {}
local log = {}
-- timeouts of each connection, in connect order: { ip, connect, send, read }
local conn_timeouts = {}
local sock_ends = {}
-- "ip:port" of each connect, in order
local connects = {}

-- `spec.slots` replaces the reply; otherwise `spec.owner` (default: the node
-- itself) owns every slot. `spec.epoch` adds cluster_current_epoch to INFO.
-- `spec.paused`: the node accepts TCP and never replies; every later step
-- costs the read timeout of the connection and fails with "timeout".
local function slots_reply(owner)
  return { { 0, 16383, { owner, 6379, "node-id-" .. owner } } }
end

local function node(ip, spec)
  spec = spec or {}
  spec.state = spec.state or "ok"
  nodes[ip] = spec
  return spec
end

local FakeRedis = {}
FakeRedis.__index = FakeRedis

-- Every step goes through a fake cosocket (`_sock`), as resty.redis does, so a
-- test sees which socket calls the library makes and when they end.
-- A reply is a queue of chunks, one byte each, with a cost in ms per chunk. As
-- in OpenResty, every chunk re-arms the read timeout: one `receive(n)` can take
-- n chunks, each just under the timeout, and end long after it. `receiveany`
-- returns after the first chunk.
local function new_sock(owner)
  local sock = { t = {}, queue = {} }
  function sock:settimeouts(connect, send, read) self.t = { connect, send, read } end
  function sock:connect(ip, port)
    local t = self.t
    conn_timeouts[#conn_timeouts + 1] = {
      ip = ip, port = port, connect = t[1], send = t[2], read = t[3], clock = clock,
    }
    owner.ip = ip
    owner.port = port
    local spec = nodes[ip]
    log[#log + 1] = ip .. " connect"
    connects[#connects + 1] = tostring(ip) .. ":" .. tostring(port)
    if not spec then
      return nil, "connection refused"
    end
    self.spec = spec
    if spec.drop_syn then
      -- partitioned: every connect attempt costs the connect timeout
      spend(t[1] or 1000)
      return nil, "timeout"
    end
    local cost = spec.connect_cost
    if spec.honour_timeouts and cost and t[1] and cost > t[1] then
      spend(t[1])
      return nil, "timeout"
    end
    spend(cost)
    if spec.on_step then spec.on_step("connect", ip) end
    if spec.connect_err then return nil, spec.connect_err end
    return true
  end
  function sock:sslhandshake() return true end
  function sock:send() return true end
  function sock:load(chunks) self.queue = chunks end
  -- A paused node never answers. `honour_timeouts`: a chunk that costs more
  -- than the read timeout ends at the timeout, as a real socket does.
  local function chunk(self)
    local spec = self.spec
    local limit = self.t[3]
    local cost = table.remove(self.queue, 1) or 0
    if spec.paused then
      spend(limit or 1000)
      return nil, "timeout"
    end
    if spec.honour_timeouts and limit and cost > limit then
      spend(limit)
      return nil, "timeout"
    end
    spend(cost)
    return true
  end
  function sock:receive(...)
    -- like ngx cosocket: `receive()` reads a line, an explicit nil is an error
    if select("#", ...) > 0 and (...) == nil then
      error("bad argument #1 to 'receive' (bad argument)", 2)
    end
    if select("#", ...) == 0 then
      return "+header" -- the reply header line: free, it does not use a chunk
    end
    local n = ...
    n = type(n) == "number" and n or 1
    for _ = 1, n do
      local ok, err = chunk(self)
      if not ok then return nil, err, "" end
    end
    return string.rep("x", n)
  end
  function sock:receiveany()
    local ok, err = chunk(self)
    if not ok then return nil, err end
    return "x"
  end
  function sock:setkeepalive() return true end
  function sock:close() return true end
  -- the time at which each connect and read ended
  for _, method in ipairs({ "connect", "receive", "receiveany" }) do
    local raw = sock[method]
    sock[method] = function(...)
      local a, b, c = raw(...)
      sock_ends[#sock_ends + 1] = clock
      return a, b, c
    end
  end
  return sock
end

local function step(self, what)
  local spec = nodes[self.ip]
  local sock = self._sock
  local ok, err = sock:send()
  if not ok then return spec, err end
  -- the log lists the commands that were sent: a send the library refuses is not one
  log[#log + 1] = self.ip .. " " .. what
  -- `<what>_parts`: the reply arrives in several chunks, each with its own
  -- cost, and the library reads it with one `receive`
  -- like resty.redis: the reply header is a line read, `receive()` with no
  -- argument (free here), then the body is one sized read
  ok, err = sock:receive()
  if not ok then return spec, err end
  local chunks = {}
  for index, cost in ipairs(spec[what .. "_parts"] or { spec[what .. "_cost"] or 0 }) do
    chunks[index] = cost
  end
  sock:load(chunks)
  ok, err = sock:receive(#chunks)
  if not ok then return spec, err end
  if spec.on_step then spec.on_step(what, self.ip) end
  return spec
end

function FakeRedis:set_timeouts(connect, send, read)
  self._sock:settimeouts(connect, send, read)
end

function FakeRedis:connect(ip, port)
  return self._sock:connect(ip, port)
end

function FakeRedis:get_reused_times() return 0 end

function FakeRedis:auth()
  local spec, terr = step(self, "auth")
  if terr then return nil, terr end
  if spec.auth_err then return nil, spec.auth_err end
  return "OK"
end

function FakeRedis:cluster(sub)
  -- the reply is what the node knew when the request arrived
  local known = nodes[self.ip]
  local reply
  if known then
    if sub == "info" then
      reply = "cluster_state:" .. known.state .. "\r\n"
        .. (known.epoch and ("cluster_current_epoch:" .. known.epoch .. "\r\n") or "")
    elseif sub == "nodes" then
      reply = "node-id " .. (known.owner or self.ip)
        .. ":6379@16379 myself,master - 0 0 1 connected 0-16383\n"
    elseif sub == "slots" then
      reply = known.slots or slots_reply(known.owner or self.ip)
    end
  end
  local spec, terr = step(self, "cluster_" .. sub)
  if terr then return nil, terr end
  if spec.refuse_cluster then return nil, "network disabled" end
  return reply
end

function FakeRedis:info()
  local spec, terr = step(self, "info")
  if terr then return nil, terr end
  return "redis_version:" .. (spec.version or "7.2.4") .. "\r\n"
end

function FakeRedis:init_pipeline() self.pipe = {} end

function FakeRedis:commit_pipeline()
  local _, terr = step(self, "pipeline")
  if terr then return nil, terr end
  local replies = self.pipe
  self.pipe = nil
  return replies
end

function FakeRedis:get(key)
  if self.pipe then
    local node_spec = nodes[self.ip]
    local reply = "value-of-" .. tostring(key)
    if node_spec.moved_to then
      reply = { false, "MOVED 0 " .. node_spec.moved_to .. ":6379" }
    elseif node_spec.reply_err then
      reply = { false, node_spec.reply_err }
    end
    self.pipe[#self.pipe + 1] = reply
    return true
  end
  local spec, terr = step(self, "get")
  if terr then return nil, terr end
  if spec.moved_to then return nil, "MOVED 0 " .. spec.moved_to .. ":6379" end
  -- a MOVED text of any shape, sent by the default port only
  if spec.moved_raw and tostring(self.port) == "6379" then return nil, spec.moved_raw end
  -- an error reply: resty.redis returns false and the text
  if spec.reply_err then return false, spec.reply_err end
  return "value-of-" .. tostring(key)
end

function FakeRedis:scan()
  local _, terr = step(self, "scan")
  if terr then return nil, terr end
  return { "0", { "key-of-" .. self.ip } }
end

function FakeRedis:flushall()
  local _, terr = step(self, "flushall")
  if terr then return nil, terr end
  return "OK"
end

function FakeRedis:close() end
function FakeRedis:set_keepalive() return true end

package.loaded["resty.redis"] = {
  new = function()
    local red = setmetatable({}, FakeRedis)
    red._sock = new_sock(red)
    return red
  end,
}

-- Fake lock: records the timeout; `on_lock` lets a test run code "while this
-- request waits" (another request of the worker finishing its refresh).
-- Locks are held per key; `held` says whether any key is held.
local lock_state = { timeouts = {}, exptimes = {}, on_lock = nil, fail_with = nil, keys = {} }
package.loaded["resty.lock"] = {
  new = function(_, dict, opts)
    lock_state.timeouts[#lock_state.timeouts + 1] = opts and opts.timeout
    lock_state.exptimes[#lock_state.exptimes + 1] = opts and opts.exptime
    -- a wait that never ends would spin on the fake clock: fail instead of hanging
    if #lock_state.timeouts > 500 then error("the lock wait loop never ends") end
    local exptime = opts and opts.exptime
    -- like resty.lock: the wait is clamped to the exptime
    local timeout = opts and opts.timeout or 5
    if exptime and exptime < timeout then timeout = exptime end
    return {
      lock = function(self, key)
        local hook = lock_state.on_lock
        lock_state.on_lock = nil
        if hook then hook(key) end
        if lock_state.fail_with then
          -- a real lock that times out has waited for its whole timeout
          if lock_state.fail_with == "timeout" then clock = clock + timeout end
          return nil, lock_state.fail_with
        end
        -- coroutine-driven tests: a second caller waits while one holds it,
        -- up to its timeout; a lock with an exptime frees itself on the fake clock
        local began = clock
        -- (resty.lock v0.08 tries once more after its last sleep, then gives up;
        -- 1e-6 absorbs float drift of the fake clock)
        while lock_state.keys[key] and clock < lock_state.keys[key] - 1e-6 do
          if clock - began >= timeout - 1e-6 then return nil, "timeout" end
          coroutine.yield()
        end
        lock_state.keys[key] = clock + (exptime or 1e9)
        lock_state.held = true
        self.key = key
        return 0
      end,
      unlock = function(self)
        if self.key then lock_state.keys[self.key] = nil end
        self.key = nil
        lock_state.held = next(lock_state.keys) ~= nil
        return true
      end,
    }
  end,
}
package.loaded["table.new"] = function() return {} end
package.loaded["resty.openssl.digest"] = {
  new = function()
    return {
      final = function(_, value) return "h:" .. tostring(value) end,
      reset = function() return true end,
    }
  end,
}
package.loaded["resty.string"] = { to_hex = function(value) return value end }

package.path = "./?.lua;" .. package.path
package.preload["kong.plugins.waiting-room.vendor.resty.xmodem"] = function()
  return assert(loadfile("kong/plugins/waiting-room/vendor/resty/xmodem.lua"))()
end
local lib = assert(loadfile("kong/plugins/waiting-room/vendor/resty/rediscluster.lua"))()

local name_seq = 0
local function config(seeds, overrides)
  name_seq = name_seq + 1
  local serv_list = {}
  for index, ip in ipairs(seeds) do
    serv_list[index] = { ip = ip, port = 6379 }
  end
  local conf = {
    name = "contract-" .. name_seq,
    serv_list = serv_list,
    dict_name = "kong_locks",
    password = "contract-secret",
    connect_timeout = 1000, send_timeout = 1000, read_timeout = 1000,
    max_connection_timeout = 1000,
    max_connection_attempts = 1,
    max_redirection = 3,
  }
  for key, value in pairs(overrides or {}) do conf[key] = value end
  return conf
end

local function reset()
  nodes = {}
  log = {}
  lock_state.timeouts = {}
  lock_state.exptimes = {}
  lock_state.on_lock = nil
  lock_state.fail_with = nil
  lock_state.held = false
  lock_state.keys = {}
  conn_timeouts = {}
  sock_ends = {}
  connects = {}
end

local function count(pattern)
  local total = 0
  for _, line in ipairs(log) do
    if line:find(pattern, 1, true) then total = total + 1 end
  end
  return total
end

-- Change 3: the slot walk continues past a node that fails a check ---------
test("walk continues after a node whose AUTH times out", function()
  reset()
  node("10.0.0.1", { auth_err = "timeout", auth_cost = 100 })
  node("10.0.0.2")
  local client, err = lib:new(config({ "10.0.0.1", "10.0.0.2" }))
  assert_true(client ~= nil, "client built from the second seed: " .. tostring(err))
  assert_equal(count("10.0.0.2 cluster_slots"), 1, "slots read from the second seed")
end)

test("walk continues after cluster state fail and a version error", function()
  reset()
  node("10.0.0.1", { state = "fail" })
  node("10.0.0.2", { version = "garbage" })
  node("10.0.0.3")
  local client, err = lib:new(config({ "10.0.0.1", "10.0.0.2", "10.0.0.3" }))
  assert_true(client ~= nil, "client built from the third seed: " .. tostring(err))
  assert_equal(count("10.0.0.3 cluster_slots"), 1, "slots read from the third seed")
end)

test("every node failing a check returns all errors", function()
  reset()
  node("10.0.0.1", { auth_err = "WRONGPASS invalid username-password pair" })
  node("10.0.0.2", { state = "fail" })
  local client, err = lib:new(config({ "10.0.0.1", "10.0.0.2" }))
  assert_equal(client, nil, "no client")
  assert_true(err:find("WRONGPASS", 1, true) ~= nil, "first error kept: " .. err)
  assert_true(err:find("cluster state: fail", 1, true) ~= nil, "second error kept: " .. err)
end)

test("the walk budget is checked after a failed check too", function()
  reset()
  node("10.0.0.1", { auth_err = "timeout", auth_cost = 1500 })
  node("10.0.0.2")
  local client, err = lib:new(config({ "10.0.0.1", "10.0.0.2" },
    { max_connection_timeout = 1000 }))
  assert_equal(client, nil, "budget spent on the first node")
  assert_true(err:find("max_connection_timeout of 1000ms reached", 1, true) ~= nil,
    "budget error reported: " .. err)
  assert_equal(count("10.0.0.2"), 0, "second node not contacted after the budget")
end)

test("a refresh walk also passes a frozen first node", function()
  reset()
  node("10.0.0.1")
  node("10.0.0.2")
  local client = assert(lib:new(config({ "10.0.0.1", "10.0.0.2" })))
  nodes["10.0.0.1"].auth_err = "timeout"
  log = {}
  spend(300) -- walk starts are at least 250 ms apart
  local _, err = client:refresh_slots()
  assert_equal(err, nil, "refresh succeeds from the second seed")
  assert_equal(count("10.0.0.2 cluster_slots"), 1, "second seed answered the refresh")
end)

test("a doubled walk budget passes one frozen sole seed to a cached peer", function()
  reset()
  local walk = 1000
  local frozen_cost = 1100
  node("10.0.0.1", { owner = "10.0.0.2" })
  node("10.0.0.2")
  local client = assert(lib:new(config({ "10.0.0.1" },
    { max_connection_timeout = frozen_cost * 2 })))
  nodes["10.0.0.1"].auth_err = "timeout"
  nodes["10.0.0.1"].auth_cost = frozen_cost
  log = {}
  spend(300) -- walk starts are at least 250 ms apart
  client.config.max_connection_timeout = walk
  local _, tight_err = client:refresh_slots()
  assert_true(tight_err ~= nil and tight_err:find("max_connection_timeout", 1, true) ~= nil,
    "single budget stops before the cached peer: " .. tostring(tight_err))
  log = {}
  spend(2500) -- past the failed-walk backoff (review fix)
  client.config.max_connection_timeout = frozen_cost * 2
  local _, err = client:refresh_slots()
  assert_equal(err, nil, "doubled budget reaches the cached peer")
  assert_equal(count("10.0.0.2 cluster_slots"), 1, "cached peer answered the refresh")
end)

-- Change 4: refresh lock wait and single-flight refresh -----------------------
test("refresh lock wait defaults to 5 s and follows refresh_lock_timeout", function()
  reset()
  node("10.0.0.1")
  local plain = assert(lib:new(config({ "10.0.0.1" })))
  lock_state.timeouts = {}
  spend(300) -- walk starts are at least 250 ms apart
  plain:refresh_slots()
  -- one attempt waits at most the exptime (walk budget 1 s + 1 s); N31 covers the repeats
  assert_equal(lock_state.timeouts[1], 2, "upstream default kept: first attempt clamped to the exptime")

  local short = assert(lib:new(config({ "10.0.0.1" }, { refresh_lock_timeout = 0.25 })))
  lock_state.timeouts = {}
  spend(300)
  short:refresh_slots()
  assert_equal(lock_state.timeouts[1], 0.25, "configured lock wait")
end)

test("single-flight reuses a refresh that started in the same tick as the wait", function()
  reset()
  node("10.0.0.1")
  local client = assert(lib:new(config({ "10.0.0.1" })))
  spend(300)
  lock_state.on_lock = function()
    client:refresh_slots()
  end
  log = {}
  spend(10)
  client:refresh_slots()
  assert_equal(count("cluster_slots"), 1,
    "waiter reuses a refresh that started when the wait began, not only after")
end)

-- Review fix: a walk that lasts over 250 ms lets the next caller start in
-- the very tick the walk finished without breaking the start gap. That call
-- waited for no one: reusing the finished result would be wrong.
test("an uncontended refresh in the same tick as a finished one fetches again", function()
  reset()
  node("10.0.0.1", { cluster_slots_cost = 300 })
  local client = assert(lib:new(config({ "10.0.0.1" }))) -- the init walk ends at this tick
  log = {}
  client:refresh_slots()
  assert_equal(count("cluster_slots"), 1,
    "a call that waited for no one never reuses an earlier refresh")
end)

test("an uncontended refresh right after a costly fetch fetches again", function()
  reset()
  node("10.0.0.1", { cluster_slots_cost = 300 })
  local client = assert(lib:new(config({ "10.0.0.1" })))
  -- a hint walk that confirms the map is no miss, so no backoff stands in the way
  client:refresh_slots({ reason = "hint" }) -- completes at the tick the next call starts waiting
  log = {}
  client:refresh_slots({ reason = "hint" })
  assert_equal(count("cluster_slots"), 1,
    "completion time equal to the wait start is not a reuse")
  log = {}
  client:refresh_slots({ reason = "hint" })
  assert_equal(count("cluster_slots"), 1, "and again")
end)

test("a waiter reuses a fetch that started before it waited and finished while it waited", function()
  reset()
  local spec = node("10.0.0.1")
  local client = assert(lib:new(config({ "10.0.0.1" })))
  spend(300)
  log = {}
  spec.on_step = function(what)
    if what == "cluster_slots" then
      spec.on_step = nil
      coroutine.yield()
    end
  end
  local first = coroutine.create(function() return client:refresh_slots() end)
  assert(coroutine.resume(first))
  assert_true(lock_state.held, "first refresh holds the lock mid-fetch")
  spend(1) -- the waiter arrives one tick after the fetch started
  local second_result, second_err
  local second = coroutine.create(function()
    second_result, second_err = client:refresh_slots()
  end)
  assert(coroutine.resume(second))
  assert_equal(coroutine.status(second), "suspended", "waiter blocks on the lock")
  assert(coroutine.resume(first))
  assert(coroutine.resume(second))
  assert_equal(coroutine.status(second), "dead", "waiter finished")
  assert_equal(second_err, nil, "waiter reports the shared result")
  assert_equal(count("cluster_slots"), 1, "one CLUSTER SLOTS for both callers")
end)

test("a refresh that finished while this one waited skips the fetch", function()
  reset()
  node("10.0.0.1")
  local client = assert(lib:new(config({ "10.0.0.1" })))
  log = {}
  spend(300)
  lock_state.on_lock = function()
    -- another request of this worker refreshes while we wait for the lock
    spend(5)
    assert(client:refresh_slots() == nil or true)
    spend(5)
  end
  local _, err = client:refresh_slots()
  assert_equal(err, nil, "the waiter reports the other refresh's success")
  assert_equal(count("cluster_slots"), 1, "one CLUSTER SLOTS for two refreshes")

  log = {}
  spend(300)
  client:refresh_slots()
  assert_equal(count("cluster_slots"), 1, "a later refresh fetches again")
end)

test("a background view with refresh_reuse_failed=false walks after a failed request refresh", function()
  reset()
  local frozen_cost = 1100
  node("10.0.0.1", { owner = "10.0.0.2" })
  node("10.0.0.2")
  local client = assert(lib:new(config({ "10.0.0.1" },
    { max_connection_timeout = 1000 })))
  nodes["10.0.0.1"].auth_err = "timeout"
  nodes["10.0.0.1"].auth_cost = frozen_cost
  local view = setmetatable({
    config = setmetatable({
      max_connection_timeout = frozen_cost * 2,
      refresh_reuse_failed = false,
    }, { __index = client.config }),
  }, getmetatable(client))
  log = {}
  spend(300)
  lock_state.on_lock = function()
    lock_state.on_lock = nil
    spend(5)
    local _, short_err = client:refresh_slots()
    assert_true(short_err ~= nil, "short-budget request refresh fails")
    spend(300) -- the background walk is under the 250 ms hard cap too
  end
  local _, err = view:refresh_slots()
  assert_equal(err, nil, "background view reaches the healthy peer")
  assert_equal(count("10.0.0.2 cluster_slots"), 1, "peer answered the background walk")
  -- patch (e): the background walk puts the node that just failed last, so
  -- it reaches the peer without paying the frozen seed again
  assert_equal(count("10.0.0.1 auth"), 1, "the background walk skips the node that just failed")
end)

test("request waiters share one failed refresh result", function()
  reset()
  node("10.0.0.1")
  local client = assert(lib:new(config({ "10.0.0.1" })))
  nodes["10.0.0.1"].state = "fail"
  log = {}
  spend(300)
  client:refresh_slots()
  local one_walk = count("cluster_info")
  assert_true(one_walk >= 1, "a failing walk reads the cluster state")
  log = {}
  spend(2500) -- past the failed-walk backoff (review fix)
  lock_state.on_lock = function()
    spend(5)
    client:refresh_slots()
    spend(5)
  end
  local _, err = client:refresh_slots()
  assert_true(err ~= nil and err:find("cluster state: fail", 1, true) ~= nil,
    "waiter reports the shared failure: " .. tostring(err))
  assert_equal(count("cluster_info"), one_walk,
    "the failed walk is shared, the waiter does not walk again")
end)

test("a lock timeout returns an error without fetching", function()
  reset()
  node("10.0.0.1")
  local client = assert(lib:new(config({ "10.0.0.1" }, { refresh_lock_timeout = 0.1 })))
  log = {}
  spend(300)
  lock_state.fail_with = "timeout"
  local _, err = client:refresh_slots()
  assert_equal(err, "timeout", "lock timeout reported")
  assert_equal(count("cluster_slots"), 0, "no fetch without the lock")
end)

-- Slot-map generation shared between workers ----------------------------------
-- Each worker loads its own copy of the library (its own slot cache); the
-- workers share only the lock dict, as nginx workers share lua_shared_dict.
-- `hooks.fail_set(key, value)` true: set fails with "no memory".
-- `hooks.after_write(key)`: runs after a set or incr stored its value.
local function fake_dict(hooks)
  hooks = hooks or {}
  local data = {}
  local function written(key)
    local after = hooks.after_write
    if after then after(key) end
  end
  return {
    hooks = hooks,
    get = function(_, key) return data[key] end,
    set = function(_, key, value)
      if hooks.fail_set and hooks.fail_set(key, value) then
        return false, "no memory"
      end
      data[key] = value
      written(key)
      return true
    end,
    delete = function(_, key) data[key] = nil end,
    flush_all = function() data = {} end,
    incr = function(_, key, by, init)
      if hooks.fail_incr then return nil, "no memory" end
      local value = data[key]
      if value == nil then
        if init == nil then return nil, "not found" end
        value = init
      end
      data[key] = value + by
      written(key)
      return data[key]
    end,
  }
end

local function load_worker()
  return assert(loadfile("kong/plugins/waiting-room/vendor/resty/rediscluster.lua"))()
end

local function as_worker(id, fn)
  local saved = ngx.worker.id
  ngx.worker.id = function() return id end
  local results = { pcall(fn) }
  ngx.worker.id = saved
  if not results[1] then error(results[2], 0) end
  return unpack(results, 2)
end

local function with_shared_dict(fn, dict)
  local saved = ngx.shared
  ngx.shared = { kong_locks = dict or fake_dict() }
  local ok, err = pcall(fn)
  ngx.shared = saved
  if not ok then error(err, 0) end
end

test("without the shared dict a worker keeps its own slot map", function()
  reset()
  node("10.0.0.1")
  node("10.0.0.2")
  local conf = config({ "10.0.0.1", "10.0.0.2" })
  local worker_a, worker_b = load_worker(), load_worker()
  local client_a = as_worker(0, function() return assert(worker_a:new(conf)) end)
  local client_b = as_worker(1, function() return assert(worker_b:new(conf)) end)
  nodes["10.0.0.1"].owner = "10.0.0.2"
  nodes["10.0.0.1"].moved_to = "10.0.0.2"
  as_worker(0, function() client_a:get("k") end)
  log = {}
  as_worker(1, function()
    assert_equal(client_b:get("k"), "value-of-k", "B still answered after MOVED")
  end)
  assert_equal(count("10.0.0.1 get"), 1, "old behaviour: B learns from its own MOVED")
end)


-- Per-worker slot maps ------------------------------------------
-- Each worker owns its map. The workers share only the lock dict, which holds
-- one counter per cluster, rediscluster:slot_hint:<name>: "someone saw a
-- change, fetch on your next use". `_slot_state` returns the hint value this
-- worker has acted on, the signature and the epoch of its map, and the map.
local function make_workers(n, conf)
  local libs, clients = {}, {}
  for id = 0, n - 1 do
    libs[id] = load_worker()
    clients[id] = as_worker(id, function() return assert(libs[id]:new(conf)) end)
  end
  return libs, clients
end

local function slot_pair(worker_lib, client)
  local fn = rawget(worker_lib, "_slot_state")
  if not fn then return nil, nil end
  return fn(client)
end

local function hint_of(conf)
  return ngx.shared.kong_locks:get("rediscluster:slot_hint:" .. conf.name)
end

local function resume_as(id, co)
  local saved = ngx.worker.id
  ngx.worker.id = function() return id end
  local ok, err = coroutine.resume(co)
  ngx.worker.id = saved
  if not ok then error(err, 0) end
  return coroutine.status(co)
end

local function drain(list)
  for _ = 1, 50 do
    local live = false
    for _, entry in ipairs(list) do
      if coroutine.status(entry.co) == "suspended" then
        live = true
        resume_as(entry.id, entry.co)
      end
    end
    if not live then return end
  end
  fail("coroutines never finished")
end

-- `new` takes every slot at `epoch`; the old primary answers MOVED.
local function fail_over(old, new, epoch)
  nodes[old].owner = new
  nodes[old].moved_to = new
  nodes[old].epoch = epoch
  nodes[new].owner = new
  nodes[new].epoch = epoch
end

local function hostname_slots(ip)
  return { { 0, 16383, { "rc-a", 6379, "node-a", { "ip", ip } } } }
end

-- Run `fn` with a deterministic jitter: `math.random()` is 0.5 when the
-- library is loaded (it keeps the function in a local).
local function load_worker_fixed_random()
  local saved = math.random
  math.random = function(a) if a then return 1 end return 0.5 end
  local worker = load_worker()
  math.random = saved
  return worker
end

test("N1 an idle worker walks once before it routes, sends nothing to the old primary and never bumps", function()
  with_shared_dict(function()
    reset()
    local n1, n2 = "10.20.0.1", "10.20.0.2"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    local conf = config({ n1, n2 })
    local libs, c = make_workers(2, conf)
    as_worker(1, function() assert_equal(c[1]:get("k"), "value-of-k", "B warm") end)
    fail_over(n1, n2, 2)
    spend(300)
    as_worker(0, function() assert_equal(c[0]:get("k"), "value-of-k", "A follows MOVED") end)
    assert_equal(hint_of(conf), 1, "A announced the change once")

    log = {}
    spend(300)
    as_worker(1, function() assert_equal(c[1]:get("k"), "value-of-k", "B answered") end)
    assert_equal(count(n1 .. " get"), 0, "B sends no command to the old primary")
    assert_equal(count(n2 .. " get"), 1, "B sends the command to the new primary")
    assert_equal(count("cluster_slots"), 1, "B walked once before routing")
    assert_equal(hint_of(conf), 1, "B did not bump")
    assert_equal((slot_pair(libs[1], c[1])), 1, "B has acted on the hint")

    log = {}
    as_worker(1, function() c[1]:get("k") end)
    as_worker(0, function() c[0]:get("k") end)
    assert_equal(count("cluster_"), 0, "no further walk")
  end)
end)

test("S5 a paused first node gets one time slice and the walk reaches the next", function()
  with_shared_dict(function()
    reset()
    local n1, n2, n3 = "10.5.0.1", "10.5.0.2", "10.5.0.3"
    node(n1, { owner = n3, epoch = 1 })
    node(n2, { owner = n3, epoch = 1 })
    node(n3, { owner = n3, epoch = 1 })
    local conf = config({ n1, n2 }, { max_connection_timeout = 900 })
    local _, c = make_workers(1, conf)
    as_worker(0, function() assert_equal(c[0]:get("k"), "value-of-k", "warm") end)
    -- the owner and the first seed pause; n2 is promoted
    nodes[n1].paused = true
    nodes[n3].paused = true
    nodes[n2].owner = n2
    nodes[n2].epoch = 2
    local reached
    nodes[n2].on_step = function(what)
      if what == "cluster_slots" then reached = clock end
    end
    conn_timeouts = {}
    spend(300) -- walk starts are at least 250 ms apart
    -- the transport's background refresh after the timeout
    as_worker(0, function() c[0]:refresh_slots() end)
    local first
    for _, t in ipairs(conn_timeouts) do
      if t.ip == n1 and not first then first = t end
    end
    assert_true(first ~= nil, "the walk tried the paused seed")
    assert_true(reached ~= nil, "the walk reached the next node")
    assert_true(first.connect <= 300 and first.send <= 300 and first.read <= 300,
      "per-node slice is total/3: read=" .. tostring(first.read))
    local walk_ms = (reached - first.clock) * 1000
    assert_true(walk_ms <= 900 + 1e-6, "walk within the 900 ms budget: " .. walk_ms)
  end)
end)

-- Interim review (fable) finding 1: a node that drops SYNs. Each of the
-- library's connect attempts used to get the whole slice, so three attempts
-- spent the whole budget on the first node. The slice is per node. (The
-- transport sets max_connection_attempts = 1; this case uses the library
-- default of 3.)
test("S5b a partitioned first node (connect timeouts) gets one slice in total", function()
  with_shared_dict(function()
    reset()
    local n1, n2, n3 = "10.5.1.1", "10.5.1.2", "10.5.1.3"
    node(n1, { owner = n3, epoch = 1 })
    node(n2, { owner = n3, epoch = 1 })
    node(n3, { owner = n3, epoch = 1 })
    local conf = config({ n1, n2 }, { max_connection_timeout = 900,
      max_connection_attempts = 3 })
    local _, c = make_workers(1, conf)
    as_worker(0, function() assert_equal(c[0]:get("k"), "value-of-k", "warm") end)
    nodes[n1].drop_syn = true
    nodes[n3].paused = true
    nodes[n2].owner = n2
    nodes[n2].epoch = 2
    local reached
    nodes[n2].on_step = function(what)
      if what == "cluster_slots" then reached = clock end
    end
    conn_timeouts = {}
    spend(300) -- walk starts are at least 250 ms apart
    local walk_start = clock
    as_worker(0, function() c[0]:refresh_slots() end)
    local spent_on_n1 = 0
    for _, t in ipairs(conn_timeouts) do
      if t.ip == n1 then spent_on_n1 = spent_on_n1 + (t.connect or 0) end
    end
    assert_true(spent_on_n1 > 0, "the walk tried the partitioned seed")
    assert_true(spent_on_n1 <= 300 + 1e-6,
      "connect attempts on one node share its slice: " .. spent_on_n1)
    assert_true(reached ~= nil, "the walk reached the next node")
    assert_true((reached - walk_start) * 1000 <= 900 + 1e-6, "within the budget")
  end)
end)

-- Review fix: a slow node whose every step succeeds within its slice
-- (connect, AUTH, CLUSTER INFO, INFO, CLUSTER SLOTS: 250 ms each, slice
-- 300 ms) must not take the walk past its 900 ms budget.
test("S5c slow successful steps of one node stay inside the walk budget", function()
  with_shared_dict(function()
    reset()
    local n1, n2 = "10.5.2.1", "10.5.2.2"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    local conf = config({ n1, n2 }, { max_connection_timeout = 900 })
    local _, c = make_workers(1, conf)
    local slow = nodes[n1]
    slow.honour_timeouts = true
    for _, what in ipairs({ "connect", "auth", "cluster_info", "info", "cluster_slots" }) do
      slow[what .. "_cost"] = 250
    end
    spend(300) -- walk starts are at least 250 ms apart
    local walk_start = clock
    as_worker(0, function() c[0]:refresh_slots() end)
    local walk_ms = (clock - walk_start) * 1000
    assert_true(walk_ms <= 900 + 1e-6, "walk within the 900 ms budget: " .. walk_ms)
  end)
end)

-- Review fix: a hostname cluster (Redis 7 announces the hostname and the
-- IP; routing prefers the IP). The master's IP changes, its hostname does
-- not. The fetched map must replace the old one: the signature covers the
-- IP that routing uses.
test("S10 a master IP change under a stable hostname reaches the routing map", function()
  with_shared_dict(function()
    reset()
    local old_ip, new_ip = "10.10.0.1", "10.10.0.2"
    local function hostname_slots(ip)
      return { { 0, 16383, { "rc-a", 6379, "node-a", { "ip", ip } } } }
    end
    node(old_ip, { epoch = 1, slots = hostname_slots(old_ip) })
    local conf = config({ old_ip, new_ip })
    local libs, c = make_workers(1, conf)
    local _, sig_before = slot_pair(libs[0], c[0])
    -- the pod restarts with a new IP; the old IP no longer answers
    nodes[old_ip] = nil
    node(new_ip, { epoch = 1, slots = hostname_slots(new_ip) })
    log = {}
    spend(300) -- walk starts are at least 250 ms apart
    local value, err = as_worker(0, function() return c[0]:get("k") end)
    assert_equal(value, "value-of-k", "answered at the new IP (" .. tostring(err) .. ")")
    local _, sig_after = slot_pair(libs[0], c[0])
    assert_true(sig_after ~= sig_before, "the new IP gives a new signature")
    log = {}
    as_worker(0, function() c[0]:get("k") end)
    assert_equal(count(new_ip .. " get"), 1, "routes to the new IP")
    assert_equal(count(old_ip), 0, "never tries the old IP again")
  end)
end)

-- A pipeline groups its requests with the IP-only map of the moment; while its
-- first group waits on the network, another coroutine of the worker installs a
-- hostname map through its own walk. The second group's node fails to connect:
-- its retry must use the routing mode of the map the group came from (one
-- address per node), not the hostname mode, which indexes a second entry that
-- the saved list does not have.
test("S11 a pipeline retries with the map it started with", function()
  with_shared_dict(function()
    reset()
    local xmodem = require "kong.plugins.waiting-room.vendor.resty.xmodem"
    local low, high
    for i = 1, 1000 do
      local key = "p" .. i
      local slot = xmodem.redis_crc(key)
      if slot < 8192 and not low then low = key end
      if slot >= 8192 and not high then high = key end
      if low and high then break end
    end
    local a, b = "10.11.0.1", "10.11.0.2"
    local ip_only = { { 0, 8191, { a, 6379, "id-a" } }, { 8192, 16383, { b, 6379, "id-b" } } }
    node(a, { epoch = 1, slots = ip_only })
    node(b, { epoch = 1, slots = ip_only })
    local conf = config({ a, b })
    local _, c = make_workers(1, conf)
    -- the first group to connect waits there
    local waited
    local function on_step(what, ip)
      if what == "connect" and not waited and coroutine.running() then
        waited = ip
        coroutine.yield()
      end
    end
    nodes[a].on_step = on_step
    nodes[b].on_step = on_step
    local pipeline_ok, pipeline_err
    local co = coroutine.create(function()
      c[0]:init_pipeline()
      c[0]:get(low)
      c[0]:get(high)
      pipeline_ok, pipeline_err = pcall(c[0].commit_pipeline, c[0])
    end)
    assert_equal(resume_as(0, co), "suspended", "first group waits on connect")
    local other = waited == a and b or a
    local hostname = {
      { 0, 8191, { "rc-a", 6379, "id-a", { "ip", a } } },
      { 8192, 16383, { "rc-b", 6379, "id-b", { "ip", b } } },
    }
    for _, ip in ipairs({ a, b }) do
      nodes[ip].slots = hostname
      nodes[ip].epoch = 2
    end
    -- the worker's own walk, in another coroutine, installs the hostname map
    spend(300)
    as_worker(0, function() assert_true(c[0]:refresh_slots(), "walk installed the map") end)
    nodes[other] = nil
    resume_as(0, co)
    assert_equal(coroutine.status(co), "dead", "pipeline finished")
    assert_true(pipeline_ok, "pipeline raised: " .. tostring(pipeline_err))
  end)
end)

test("N11 a command and a pipeline suspended across an install finish with the map they started with", function()
  with_shared_dict(function()
    reset()
    local xmodem = require "kong.plugins.waiting-room.vendor.resty.xmodem"
    local low, high
    for i = 1, 1000 do
      local key = "q" .. i
      local slot = xmodem.redis_crc(key)
      if slot < 8192 and not low then low = key end
      if slot >= 8192 and not high then high = key end
      if low and high then break end
    end
    local a, b = "10.21.0.1", "10.21.0.2"
    local ip_only = { { 0, 8191, { a, 6379, "id-a" } }, { 8192, 16383, { b, 6379, "id-b" } } }
    node(a, { epoch = 1, slots = ip_only })
    node(b, { epoch = 1, slots = ip_only })
    local conf = config({ a, b })
    local _, c = make_workers(1, conf)
    local parked = {}
    local function park(what)
      if (what == "get" or what == "pipeline") and not parked[what] and coroutine.running() then
        parked[what] = true
        coroutine.yield()
      end
    end
    nodes[a].on_step = park
    nodes[b].on_step = park
    local cmd_value
    local cmd = coroutine.create(function() cmd_value = c[0]:get(low) end)
    assert_equal(resume_as(0, cmd), "suspended", "the command waits on its node")
    local pipe_result
    local pipe = coroutine.create(function()
      c[0]:init_pipeline()
      c[0]:get(low)
      c[0]:get(high)
      pipe_result = c[0]:commit_pipeline()
    end)
    assert_equal(resume_as(0, pipe), "suspended", "the pipeline waits on its first group")
    -- Review fix: the replacement map names other IPs, so a read of the new
    -- map by suspended work is visible in the log
    local a2, b2 = "10.21.1.1", "10.21.1.2"
    local hostname = {
      { 0, 8191, { "rc-a", 6379, "id-a", { "ip", a2 } } },
      { 8192, 16383, { "rc-b", 6379, "id-b", { "ip", b2 } } },
    }
    node(a2, { epoch = 2, slots = hostname })
    node(b2, { epoch = 2, slots = hostname })
    for _, ip in ipairs({ a, b }) do
      nodes[ip].slots = hostname
      nodes[ip].epoch = 2
    end
    spend(300)
    as_worker(0, function() assert_true(c[0]:refresh_slots(), "another coroutine installed a map") end)
    drain({ { id = 0, co = cmd }, { id = 0, co = pipe } })
    assert_equal(cmd_value, "value-of-" .. low, "the command finished")
    assert_true(type(pipe_result) == "table" and #pipe_result == 2, "the pipeline finished")
    assert_equal(count(a2), 0, "nothing suspended was routed by the new map (first node)")
    assert_equal(count(b2), 0, "nothing suspended was routed by the new map (second node)")
    assert_equal(count(a .. " pipeline"), 1, "the pipeline's first group went where the old map said")
    assert_equal(count(b .. " pipeline"), 1, "and its second group too")
    -- the replacement does change the routing of a later command
    log = {}
    as_worker(0, function() c[0]:get(low) end)
    assert_equal(count(a2 .. " get"), 1, "a new command uses the new map")
  end)
end)

test("N2 overlapping evidence walks announce once and every worker ends on one map", function()
  with_shared_dict(function()
    reset()
    local n1, n2 = "10.22.0.1", "10.22.0.2"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    local conf = config({ n1, n2 })
    local libs, c = make_workers(4, conf)
    for id = 0, 3 do as_worker(id, function() c[id]:get("k") end) end
    fail_over(n1, n2, 2)
    local walks, parked = {}, {}
    local function on_step(what)
      if what ~= "cluster_slots" then return end
      local id = ngx.worker.id()
      walks[id] = (walks[id] or 0) + 1
      if not parked[id] then
        parked[id] = true
        coroutine.yield()
      end
    end
    nodes[n1].on_step = on_step
    nodes[n2].on_step = on_step
    spend(300)
    local list = {}
    for id = 0, 3 do
      local co = coroutine.create(function()
        assert_equal(c[id]:get("k"), "value-of-k", "worker " .. id .. " answered")
      end)
      list[#list + 1] = { id = id, co = co }
      resume_as(id, co)
    end
    drain(list)
    spend(300)
    for id = 0, 3 do
      as_worker(id, function() assert_equal(c[id]:get("k"), "value-of-k", "next command") end)
    end
    local bumps = hint_of(conf)
    assert_true(bumps ~= nil and bumps >= 1 and bumps <= 4, "between one and four bumps: " .. tostring(bumps))
    local sig0
    for id = 0, 3 do
      assert_true((walks[id] or 0) <= 1 + bumps,
        "worker " .. id .. " walked " .. tostring(walks[id]) .. " times, bumps " .. bumps)
      local _, sig = slot_pair(libs[id], c[id])
      sig0 = sig0 or sig
      assert_equal(sig, sig0, "worker " .. id .. " is on the common map")
    end
    log = {}
    for id = 0, 3 do as_worker(id, function() c[id]:get("k") end) end
    assert_equal(count("cluster_"), 0, "the walks have settled")
  end)
end)

test("N3 no socket call ends after the walk deadline and a late reply is not installed", function()
  reset()
  local n1 = "10.23.0.1"
  node(n1, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n1 }, { max_connection_timeout = 900 })))
  local _, sig_before = slot_pair(lib, client)
  -- CLUSTER SLOTS arrives in four chunks of 250 ms, each inside the read
  -- timeout, and the library reads it with ONE receive: the socket re-arms the
  -- timeout after every chunk, so that one call would end at 1 s
  nodes[n1].honour_timeouts = true
  nodes[n1].cluster_slots_parts = { 250, 250, 250, 250 }
  nodes[n1].owner = "10.23.0.9"
  nodes[n1].epoch = 2
  spend(300)
  sock_ends = {}
  local start = clock
  local ok = client:refresh_slots()
  assert_true(not ok, "the walk failed")
  for _, at in ipairs(sock_ends) do
    assert_true(at <= start + 0.9 + 1e-9, "a socket call ended " .. (at - start) .. " s into a 0.9 s walk")
  end
  assert_equal((select(2, slot_pair(lib, client))), sig_before, "the partial reply was not installed")

  -- a reply that arrives whole, but after the deadline
  nodes[n1].honour_timeouts = nil
  nodes[n1].cluster_slots_parts = nil
  nodes[n1].cluster_slots_cost = 950
  spend(300)
  sock_ends = {}
  start = clock
  ok = client:refresh_slots()
  assert_true(not ok, "the late walk failed")
  assert_equal((select(2, slot_pair(lib, client))), sig_before, "a map that arrives late is never installed")
end)

-- The walk's node slice is a third of the budget: 200 ms here. The first AUTH
-- is rejected quickly, the hook (a credential fetch) takes 100 ms, and the
-- retry is slow: it must be sent, with what is left of the slice, and end
-- inside the deadline.
test("N4 a slow AUTH retry after the reconfigure hook is sent and stays inside the walk deadline", function()
  reset()
  local n1 = "10.24.0.1"
  node(n1, { owner = n1, epoch = 1 })
  local reconfigured = 0
  local conf = config({ n1 }, {
    max_connection_timeout = 600,
    auth_config_reconfigurer = function()
      reconfigured = reconfigured + 1
      spend(100)
      nodes[n1].auth_err = nil
      nodes[n1].auth_cost = 5000
      nodes[n1].honour_timeouts = true
      return true
    end,
  })
  nodes[n1].auth_err = "WRONGPASS invalid username-password pair"
  nodes[n1].auth_cost = 50
  local start = clock
  local client, err = lib:new(conf)
  assert_equal(client, nil, "no client: " .. tostring(err))
  assert_equal(reconfigured, 1, "the hook ran")
  assert_equal(count(n1 .. " auth"), 2, "the slow retry was sent")
  for _, at in ipairs(sock_ends) do
    assert_true(at <= start + 0.6 + 1e-9, "a socket call ended " .. (at - start) .. " s into a 0.6 s walk")
  end
end)

-- Review fix: the hook is inside the deadline guard. It does not run when
-- the node's slice is already spent, and when it overruns, the retry is not sent.
test("N26 the AUTH hook runs only while time is left and its overrun ends the node", function()
  local n1, n2 = "10.24.1.1", "10.24.1.2"
  local reconfigured = 0
  local hook_cost = 0
  local function conf()
    return config({ n1, n2 }, {
      max_connection_timeout = 600,
      auth_config_reconfigurer = function()
        reconfigured = reconfigured + 1
        spend(hook_cost)
        return true
      end,
    })
  end
  -- the first AUTH is rejected at the end of the 200 ms slice: no time for a hook
  reset()
  node(n1, { owner = n1, epoch = 1, auth_err = "WRONGPASS invalid username-password pair", auth_cost = 200 })
  node(n2, { owner = n1, epoch = 1 })
  local client = assert(lib:new(conf()))
  assert_equal(reconfigured, 0, "no hook when the slice is spent")
  assert_equal(count(n2 .. " cluster_slots"), 1, "the walk went on to the next node")

  -- the hook overruns the slice: the retry is not sent
  reset()
  hook_cost = 400
  node(n1, { owner = n1, epoch = 1, auth_err = "WRONGPASS invalid username-password pair", auth_cost = 10 })
  node(n2, { owner = n1, epoch = 1 })
  client = assert(lib:new(conf()))
  assert_equal(reconfigured, 1, "the hook ran once")
  assert_equal(count(n1 .. " auth"), 1, "no retry after the overrun")
  assert_equal(count(n2 .. " cluster_slots"), 1, "the walk went on to the next node")
end)

test("N5 a refused primary: walks follow the backoff, a promotion is found within a second", function()
  reset()
  local n1, n2 = "10.25.0.1", "10.25.0.2"
  node(n1, { owner = n1, epoch = 1 })
  node(n2, { owner = n1, epoch = 1 })
  local starts = {}
  nodes[n2].on_step = function(what)
    if what == "cluster_info" then starts[#starts + 1] = clock end
  end
  local worker = load_worker_fixed_random()
  local client = assert(worker:new(config({ n1, n2 })))
  nodes[n1] = nil -- the primary refuses connections
  local promoted_at, answered_at
  for i = 1, 600 do
    if i == 251 then
      promoted_at = clock
      nodes[n2].owner = n2
      nodes[n2].epoch = 2
    end
    local value = client:get("k")
    if promoted_at and value == "value-of-k" and not answered_at then answered_at = clock end
    spend(10)
  end
  assert_true(#starts >= 4, "walks happened: " .. #starts)
  for i = 2, #starts do
    local gap = starts[i] - starts[i - 1]
    assert_true(gap >= 0.25 - 1e-6, "walk starts are 250 ms apart at least: " .. gap)
    if starts[i] < promoted_at then
      assert_true(gap <= 1.0 + 0.02, "walk starts follow the backoff, at most 1 s apart: " .. gap)
    end
  end
  for i = 1, #starts do
    local in_window = 0
    for j = i, #starts do
      if starts[j] < starts[i] + 1 - 1e-6 then in_window = in_window + 1 end
    end
    assert_true(in_window <= 4, "never more than 4 starts in a second: " .. in_window)
  end
  assert_true(answered_at ~= nil, "the promotion was found")
  assert_true(answered_at - promoted_at <= 1.0 + 0.05,
    "found within 1 s of the promotion: " .. tostring(answered_at - promoted_at))
  -- Review fix: the gaps grow (a walk every 250 ms would not do) and carry
  -- the configured jitter. The jitter is fixed at 0.5 + 0.5 * 0.5 = 0.75, so
  -- the delay is 75, 150, 300, 600 ms, then the 1 s cap times 0.75 = 750 ms;
  -- the calls come every 10 ms, so a gap is the delay rounded up to a call.
  local gaps = {}
  for i = 2, #starts do
    if starts[i] < promoted_at then gaps[#gaps + 1] = starts[i] - starts[i - 1] end
  end
  assert_true(#gaps >= 4, "enough walks before the promotion to see the growth: " .. #gaps)
  assert_true(gaps[1] <= 0.26, "the first gap is the hard cap: " .. gaps[1])
  assert_true(gaps[3] >= 0.29 and gaps[3] <= 0.32, "the third gap follows 300 ms: " .. gaps[3])
  assert_true(gaps[4] >= 0.59 and gaps[4] <= 0.62, "the fourth gap follows 600 ms: " .. gaps[4])
  for i = 5, #gaps do
    assert_true(gaps[i] >= 0.74 and gaps[i] <= 0.77,
      "the later gaps sit at the capped, jittered delay of 750 ms: " .. gaps[i])
  end
end)

test("N6 a lower-epoch candidate from the first node is not installed and the walk goes on", function()
  with_shared_dict(function()
    reset()
    local n1, n2, n3 = "10.26.0.1", "10.26.0.2", "10.26.0.3"
    node(n1, { owner = n1, epoch = 5 })
    node(n2, { owner = n1, epoch = 5 })
    local conf = config({ n1, n2 })
    local libs, c = make_workers(1, conf)
    local _, sig, epoch = slot_pair(libs[0], c[0])
    assert_equal(epoch, 5, "map at epoch 5")
    -- the node the map came from restarts with an older view
    nodes[n1].epoch = 4
    nodes[n1].slots = slots_reply(n3)
    log = {}
    spend(300)
    local ok = as_worker(0, function() return c[0]:refresh_slots() end)
    assert_true(ok, "the walk succeeded")
    assert_equal(count(n1 .. " cluster_slots"), 1, "the lagging node answered first")
    assert_equal(count(n2 .. " cluster_slots"), 1, "the walk went on")
    local _, sig_after, epoch_after = slot_pair(libs[0], c[0])
    assert_equal(sig_after, sig, "the map is kept")
    assert_equal(epoch_after, 5, "at its epoch")
    assert_equal(hint_of(conf), nil, "nothing was announced")
  end)
end)

test("N7 every node reports a lower epoch: installed on evidence once all nodes were tried, not on a hint", function()
  reset()
  local n1, n2, n3 = "10.27.0.1", "10.27.0.2", "10.27.0.3"
  node(n1, { owner = n1, epoch = 7 })
  node(n2, { owner = n1, epoch = 7 })
  local client = assert(lib:new(config({ n1, n2 })))
  local _, sig = slot_pair(lib, client)
  -- the cluster was rebuilt: every node has a small epoch
  for _, ip in ipairs({ n1, n2 }) do
    nodes[ip].epoch = 1
    nodes[ip].slots = slots_reply(n3)
  end
  spend(300)
  client:refresh_slots({ reason = "hint" })
  assert_equal((select(2, slot_pair(lib, client))), sig, "a hint walk keeps the map")
  spend(300)
  local ok = client:refresh_slots({ reason = "conn" })
  assert_true(ok, "evidence walk succeeded")
  local _, sig_after, epoch_after = slot_pair(lib, client)
  assert_true(sig_after ~= sig, "two nodes agree the epoch went down: installed")
  assert_equal(epoch_after, 1, "at the new epoch")
end)

test("N8 a master IP that goes A -> B -> A under one hostname at one epoch is followed back", function()
  with_shared_dict(function()
    reset()
    local ip_a, ip_b = "10.28.0.1", "10.28.0.2"
    node(ip_a, { epoch = 1, slots = hostname_slots(ip_a) })
    local conf = config({ ip_a, ip_b })
    local _, c = make_workers(1, conf)
    -- A -> B
    nodes[ip_a] = nil
    node(ip_b, { epoch = 1, slots = hostname_slots(ip_b) })
    spend(300)
    assert_equal(as_worker(0, function() return c[0]:get("k") end), "value-of-k", "answered at B")
    log = {}
    as_worker(0, function() c[0]:get("k") end)
    assert_equal(count(ip_b .. " get"), 1, "routes to B")
    -- B -> A
    nodes[ip_b] = nil
    node(ip_a, { epoch = 1, slots = hostname_slots(ip_a) })
    spend(1500)
    assert_equal(as_worker(0, function() return c[0]:get("k") end), "value-of-k", "answered at A again")
    log = {}
    as_worker(0, function() c[0]:get("k") end)
    assert_equal(count(ip_a .. " get"), 1, "routing reaches A again")
    assert_equal(count(ip_b), 0, "and never tries B again")
  end)
end)

test("N9 a hint walk keeps its map at the same epoch, however many nodes show another map", function()
  reset()
  local n1, n2, n3 = "10.29.0.1", "10.29.0.2", "10.29.0.3"
  node(n1, { owner = n1, epoch = 3 })
  node(n2, { owner = n1, epoch = 3 })
  node(n3, { owner = n1, epoch = 3 })
  local client = assert(lib:new(config({ n3, n1, n2 })))
  local _, sig = slot_pair(lib, client)
  -- n3 (the node the map came from) shows another owner at the same epoch
  nodes[n3].owner = n2
  spend(300)
  log = {}
  client:refresh_slots({ reason = "hint" })
  assert_equal(count(n3 .. " cluster_slots"), 1, "the lagging node answered first")
  assert_equal(count(n1 .. " cluster_slots"), 1, "a second node was asked")
  assert_equal((select(2, slot_pair(lib, client))), sig, "the map is kept")
  -- now a second node agrees with n3 (section 4b: no votes): M is still kept,
  -- the walk is confirmed. Evidence (MOVED, a connection error) would install.
  nodes[n1].owner = n2
  nodes[n2] = nil
  spend(300)
  assert_true(client:refresh_slots({ reason = "hint" }), "the walk is confirmed")
  assert_equal((select(2, slot_pair(lib, client))), sig, "two nodes agree on another map: M is kept")
  spend(300)
  assert_true(client:refresh_slots({ reason = "conn" }), "a walk with evidence")
  assert_true((select(2, slot_pair(lib, client))) ~= sig, "evidence installs the map the nodes agree on")
end)

test("N10 the same map at a higher epoch keeps the tables, raises the epoch and does not bump", function()
  with_shared_dict(function()
    reset()
    local n1, n2 = "10.40.0.1", "10.40.0.2"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    local conf = config({ n1, n2 })
    local libs, c = make_workers(1, conf)
    local _, sig, epoch, map = slot_pair(libs[0], c[0])
    assert_equal(epoch, 1, "epoch 1")
    nodes[n1].epoch = 2
    nodes[n2].epoch = 2
    spend(300)
    assert_true(as_worker(0, function() return c[0]:refresh_slots() end), "confirmed")
    local _, sig_after, epoch_after, map_after = slot_pair(libs[0], c[0])
    assert_equal(sig_after, sig, "same signature")
    assert_equal(epoch_after, 2, "epoch raised")
    assert_true(map ~= nil and rawequal(map, map_after), "same tables")
    assert_equal(hint_of(conf), nil, "no bump")
  end)
end)

test("N12 a persistent cold-init failure costs one walk per window, not one per constructor", function()
  reset()
  local n1 = "10.30.0.1"
  node(n1, { state = "fail" })
  local starts = {}
  nodes[n1].on_step = function(what)
    if what == "cluster_info" then starts[#starts + 1] = clock end
  end
  local worker = load_worker_fixed_random()
  local conf = config({ n1 })
  for _ = 1, 20 do
    local client, err = worker:new(conf)
    assert_equal(client, nil, "init failed")
    assert_true(type(err) == "string", "with an error")
  end
  assert_equal(#starts, 1, "one walk for 20 constructors in one tick")
  for _ = 1, 60 do
    spend(50)
    local client, err = worker:new(conf)
    assert_equal(client, nil, "init failed")
    assert_true(type(err) == "string", "with an error")
  end
  assert_true(#starts >= 4 and #starts <= 13, "walks follow the limiter: " .. #starts)
  for i = 2, #starts do
    assert_true(starts[i] - starts[i - 1] >= 0.25 - 1e-6, "250 ms apart at least")
  end
  assert_true(starts[#starts] - starts[#starts - 1] >= 0.5, "the backoff has grown")
end)

test("N13 a cold init that only gets an empty or master-less reply fails", function()
  local replies = {
    {},
    { { 0, 16383 } },
    { { 0, 100, { "10.31.0.1", 6379, "id" } }, { 101, 16383 } },
  }
  for index, slots in ipairs(replies) do
    reset()
    node("10.31.0.1", { slots = slots })
    local client, err = lib:new(config({ "10.31.0.1" }))
    assert_equal(client, nil, "reply " .. index .. ": init fails")
    assert_true(type(err) == "string", "reply " .. index .. ": with an error")
  end
end)

test("N14 a legacy record and generation are ignored and removed", function()
  with_shared_dict(function()
    reset()
    local n1, n2 = "10.32.0.1", "10.32.0.2"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    local conf = config({ n1, n2 })
    local dict = ngx.shared.kong_locks
    local map_key = "rediscluster:slot_map:" .. conf.name
    local gen_key = "rediscluster:slot_gen:" .. conf.name
    local stale = '{"gen":9,"epoch":9,"sig":"stale","slots":[[0,16383,["10.32.9.9",6379,"x"]]]}'
    dict:set(map_key, stale)
    dict:set(gen_key, 9)
    log = {}
    local _, c = make_workers(1, conf)
    assert_true(count("cluster_slots") >= 1, "the cold worker walked instead of adopting")
    assert_equal(as_worker(0, function() return c[0]:get("k") end), "value-of-k", "routes with its own map")
    assert_equal(count("10.32.9.9"), 0, "the stale map was never used")
    assert_equal(dict:get(map_key), nil, "the record is gone after cold init")
    assert_equal(dict:get(gen_key), nil, "the generation is gone after cold init")
    -- an old worker republishes while only new code runs; the next changed install removes it
    dict:set(map_key, stale)
    dict:set(gen_key, 10)
    fail_over(n1, n2, 2)
    spend(300)
    assert_equal(as_worker(0, function() return c[0]:get("k") end), "value-of-k", "follows MOVED")
    assert_equal(dict:get(map_key), nil, "the record is gone after a changed install")
    assert_equal(dict:get(gen_key), nil, "the generation is gone after a changed install")
  end)
end)

test("N16 a failed dict write or a flushed counter never affects routing", function()
  local hooks = { fail_incr = true }
  with_shared_dict(function()
    reset()
    local n1, n2 = "10.33.0.1", "10.33.0.2"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    local conf = config({ n1, n2 })
    local _, c = make_workers(1, conf)
    fail_over(n1, n2, 2)
    spend(300)
    assert_equal(as_worker(0, function() return c[0]:get("k") end), "value-of-k", "follows MOVED")
    assert_equal(hint_of(conf), nil, "the bump failed")
    log = {}
    as_worker(0, function() assert_equal(c[0]:get("k"), "value-of-k") end)
    assert_equal(count("cluster_"), 0, "routing is unaffected")
    -- the dict works again; the next change is announced, then the dict is flushed
    hooks.fail_incr = false
    nodes[n1].moved_to = nil
    fail_over(n2, n1, 3)
    spend(300)
    assert_equal(as_worker(0, function() return c[0]:get("k") end), "value-of-k", "follows the second MOVED")
    assert_equal(hint_of(conf), 1, "announced")
    ngx.shared.kong_locks:flush_all()
    log = {}
    spend(300)
    assert_equal(as_worker(0, function() return c[0]:get("k") end), "value-of-k", "answered after the flush")
    assert_true(count("cluster_slots") <= 1, "at most one extra walk")
    log = {}
    as_worker(0, function() c[0]:get("k") end)
    assert_equal(count("cluster_"), 0, "and it settled")
  end, fake_dict(hooks))
end)

test("N17 a MOVED while the limiter refuses a walk is followed to its target", function()
  reset()
  local n1, n2 = "10.34.0.1", "10.34.0.2"
  node(n1, { owner = n1, epoch = 1 })
  node(n2, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n1, n2 })))
  fail_over(n1, n2, 2)
  spend(10) -- inside the 250 ms gap after the init walk
  log = {}
  assert_equal(client:get("k"), "value-of-k", "answered by the MOVED target")
  assert_equal(count("cluster_"), 0, "no walk")
  assert_equal(count(n1 .. " get"), 1, "one MOVED")
  assert_equal(count(n2 .. " get"), 1, "one command at the target")
end)

test("N18 a walker killed while it holds the lock frees it after the walk budget plus one second", function()
  reset()
  local n1 = "10.35.0.1"
  local spec = node(n1, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n1 }, { max_connection_timeout = 1000 })))
  spend(300)
  spec.on_step = function(what)
    if what == "cluster_slots" then
      spec.on_step = nil
      coroutine.yield()
    end
  end
  local killed = coroutine.create(function() return client:refresh_slots() end)
  assert(coroutine.resume(killed))
  assert_true(lock_state.held, "the killed walker holds the lock")
  for key in pairs(lock_state.keys) do
    assert_true(key:find(":42", 1, true) ~= nil, "the lock key names the pid: " .. key)
  end
  local killed_at = clock
  local walked_at
  spec.on_step = function(what)
    if what == "cluster_slots" then walked_at = walked_at or clock end
  end
  local second = coroutine.create(function() return client:refresh_slots() end)
  for _ = 1, 40 do
    if coroutine.status(second) ~= "suspended" then break end
    assert(coroutine.resume(second))
    spend(100)
  end
  assert_equal(coroutine.status(second), "dead", "the next walker got the lock")
  assert_equal(lock_state.exptimes[#lock_state.exptimes], 2, "exptime is the walk budget plus 1 s")
  assert_true(walked_at ~= nil and walked_at - killed_at <= 2.2 + 1e-6,
    "the next walk started by budget + 1 s: " .. tostring(walked_at and walked_at - killed_at))
end)

test("N31 the lock wait outlasts the exptime: attempts repeat until the configured wait has passed", function()
  reset()
  local n1 = "10.36.0.1"
  node(n1, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n1 }, { max_connection_timeout = 1000 })))
  spend(300)
  -- a longer walk holds the lock for 4 s (the exptime of its own lock is not ours)
  local key
  lock_state.on_lock = function(k) key = k end
  assert(client:refresh_slots())
  lock_state.keys[key] = clock + 4
  spend(300)
  local began = clock
  local got_at
  local waiter = coroutine.create(function()
    local ok, err = client:refresh_slots()
    got_at = clock
    return ok, err
  end)
  local ok, err
  for _ = 1, 80 do
    if coroutine.status(waiter) ~= "suspended" then break end
    ok, err = select(2, assert(coroutine.resume(waiter)))
    spend(100)
  end
  assert_equal(coroutine.status(waiter), "dead", "the waiter finished")
  assert_true(got_at and got_at - began > 2.2, "kept waiting past the 2 s exptime: " .. tostring(got_at and got_at - began))
  assert_true(got_at - began <= 5 + 0.2, "and not past the 5 s wait")
  assert_true(ok ~= nil, "took the lock once it was free (" .. tostring(err) .. ")")
  assert_equal(lock_state.exptimes[#lock_state.exptimes], 2, "exptime stays the walk budget plus 1 s")
end)

test("S6 a failed walk leaves the map and seen_hint unchanged and is retried on the limiter schedule", function()
  with_shared_dict(function()
    reset()
    local n1 = "10.6.0.1"
    node(n1, { owner = n1, epoch = 1 })
    local conf = config({ n1 })
    local libs, c = make_workers(2, conf)
    as_worker(1, function() c[1]:get("k") end)
    local hint_before, sig_before = slot_pair(libs[1], c[1])
    -- another worker saw a change
    ngx.shared.kong_locks:incr("rediscluster:slot_hint:" .. conf.name, 1, 0)
    nodes[n1].state = "fail"
    spend(300)
    log = {}
    as_worker(1, function()
      assert_equal(c[1]:get("k"), "value-of-k", "B keeps routing with its map")
    end)
    assert_true(count("cluster_info") >= 1, "B tried to walk")
    local hint_after, sig_after = slot_pair(libs[1], c[1])
    assert_equal(hint_after, hint_before, "seen_hint unchanged")
    assert_equal(sig_after, sig_before, "map unchanged")
    log = {}
    spend(100)
    as_worker(1, function() c[1]:get("k") end)
    assert_equal(count("cluster_info"), 0, "no retry inside the hard cap")
    log = {}
    spend(300)
    as_worker(1, function() c[1]:get("k") end)
    assert_true(count("cluster_info") >= 1, "retry after the gap")
    nodes[n1].state = "ok"
    spend(300)
    as_worker(1, function() c[1]:get("k") end)
    assert_equal((slot_pair(libs[1], c[1])), 1, "the walk confirmed the map and recorded the hint")
  end)
end)

-- Review fix: a definite application error from Redis (a script's
-- WR_V7_* error, a WRONGTYPE) says nothing about the slot map: no walk.
-- A cluster-level reply (READONLY after a failover) still refreshes.
test("S12 an application error reply does not start a slot walk", function()
  reset()
  node("10.12.0.1")
  local client = assert(lib:new(config({ "10.12.0.1" })))
  for _, text in ipairs({
    "ERR user_script:12: WR_V7_IDENTITY_CONFLICT script: 1a2b",
    "WRONGTYPE Operation against a key holding the wrong kind of value",
  }) do
    nodes["10.12.0.1"].reply_err = text
    log = {}
    local value, err = client:get("k")
    assert_equal(value, nil, "error returned")
    assert_equal(err, text, "the reply text")
    assert_equal(count("cluster_"), 0, "no slot walk for: " .. text)
  end
  nodes["10.12.0.1"].reply_err = "READONLY You can't write against a read only replica."
  log = {}
  spend(300) -- walk starts are at least 250 ms apart
  client:get("k")
  assert_true(count("cluster_slots") >= 1, "READONLY refreshes the map")
end)

-- A reply is cluster-level only when it starts with the code, or is the
-- Redis 6 script wrapper that carries it; a code inside a message is an
-- application error. LOADING is new.
test("N15 the reply classifier: LOADING and the script wrapper walk, a quoted code does not", function()
  reset()
  node("10.12.1.1")
  local client = assert(lib:new(config({ "10.12.1.1" })))
  local cases = {
    { "LOADING Redis is loading the dataset in memory", true },
    { "ERR Error running script (call to f_1a2b): @user_script:3: -READONLY You can't write", true },
    { "WR_V7_X: READONLY mode text", false },
    { "ERR user_script:1: the text mentions CLUSTERDOWN in the middle", false },
  }
  for _, case in ipairs(cases) do
    nodes["10.12.1.1"].reply_err = case[1]
    spend(1500) -- clear the backoff of the walk before
    log = {}
    local value, err = client:get("k")
    assert_equal(value, nil, "error returned")
    assert_equal(err, case[1], "the reply text")
    if case[2] then
      assert_true(count("cluster_slots") >= 1, "walk for: " .. case[1])
    else
      assert_equal(count("cluster_"), 0, "no walk for: " .. case[1])
    end
  end
end)

test("S9 after MOVED to X a candidate that maps the slot elsewhere is rejected", function()
  with_shared_dict(function()
    reset()
    local n1, n2, n3 = "10.9.0.1", "10.9.0.2", "10.9.0.3"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    node(n3, { owner = n1, epoch = 1 })
    local conf = config({ n3, n1, n2 })
    local _, c = make_workers(1, conf)
    fail_over(n1, n2, 2)
    -- the walk after MOVED starts at the node that answered it: that node has
    -- the new epoch but still reports the old ownership
    nodes[n1].slots = { { 0, 16383, { n1, 6379, "node-id" } } }
    spend(300) -- walk starts are at least 250 ms apart
    log = {}
    local value, err = as_worker(0, function() return c[0]:get("k") end)
    assert_equal(value, "value-of-k", "A answered after one MOVED (" .. tostring(err) .. ")")
    assert_equal(count(n1 .. " cluster_slots"), 1, "the stale candidate was fetched once")
    assert_equal(count(n2 .. " cluster_slots"), 1, "then the MOVED target")
    assert_equal(count(n3 .. " cluster_slots"), 0, "and no further node")
    assert_equal(count(n1 .. " get"), 1, "one MOVED")
    assert_equal(hint_of(conf), 1, "the new map is announced once")
  end)
end)

-- Fix round 1---------------------------
local function first_slots_node()
  for _, line in ipairs(log) do
    local ip = line:match("^(%S+) cluster_slots$")
    if ip then return ip end
  end
end

-- #2: walk A reads epoch 6 against a map of epoch 5 and waits; its lock
-- disappears (a dict flush); walk B installs epoch 7. A must not put 6 over 7.
test("N19 a walk never installs a lower epoch than the one installed while it ran", function()
  reset()
  local n1 = "10.41.0.1"
  node(n1, { owner = "10.41.0.5", epoch = 5 })
  local client = assert(lib:new(config({ n1 })))
  assert_equal(select(3, slot_pair(lib, client)), 5, "map at epoch 5")
  nodes[n1].owner = "10.41.0.6"
  nodes[n1].epoch = 6
  spend(300)
  nodes[n1].on_step = function(what)
    if what == "cluster_slots" then
      nodes[n1].on_step = nil
      coroutine.yield()
    end
  end
  local a = coroutine.create(function() return client:refresh_slots() end)
  assert(coroutine.resume(a))
  assert_true(lock_state.held, "walk A holds the lock mid-fetch")
  -- the lock is gone and a newer map appears
  lock_state.keys = {}
  lock_state.held = false
  nodes[n1].owner = "10.41.0.7"
  nodes[n1].epoch = 7
  spend(300)
  assert_true(client:refresh_slots(), "walk B installed")
  assert_equal(select(3, slot_pair(lib, client)), 7, "epoch 7 installed")
  local _, sig7 = slot_pair(lib, client)
  assert(coroutine.resume(a))
  assert_equal(coroutine.status(a), "dead", "walk A finished")
  local _, sig_after, epoch_after = slot_pair(lib, client)
  assert_equal(epoch_after, 7, "A did not put epoch 6 over epoch 7")
  assert_equal(sig_after, sig7, "the newer map is kept")
end)

-- #3: a node reports epoch 6 against a map of 5 but disagrees with the MOVED
-- target; two later nodes report epoch 4 and agree with it. The walk has heard
-- epoch 6, so the lower epochs are not a rebuilt cluster.
test("N20 the lower-epoch veto counts epochs of candidates the MOVED check rejected", function()
  reset()
  local a, t, s = "10.42.0.1", "10.42.0.2", "10.42.0.3"
  node(a, { owner = a, epoch = 5 })
  node(t, { owner = a, epoch = 5 })
  node(s, { owner = a, epoch = 5 })
  local client = assert(lib:new(config({ a, s })))
  local _, sig = slot_pair(lib, client)
  nodes[a].moved_to = t
  nodes[a].epoch = 6 -- still lists itself as the owner: rejected by the MOVED check
  nodes[t].owner = t
  nodes[t].epoch = 4
  nodes[s].owner = t
  nodes[s].epoch = 4
  spend(300)
  assert_equal(client:get("k"), "value-of-k", "the command is served at the MOVED target")
  local _, sig_after, epoch_after = slot_pair(lib, client)
  assert_equal(epoch_after, 5, "epoch 4 was not installed")
  assert_equal(sig_after, sig, "the map is kept")
end)

-- Epoch reset (section 4b): two nodes report a lower epoch, but the list is not
-- exhausted when the deadline ends the walk (five paused nodes make sure the
-- budget is spent first): nothing is installed. N7 covers the exhausted list.
test("N22 two lower-epoch nodes are not enough while the list is not exhausted", function()
  reset()
  local paused = { "10.46.0.3", "10.46.0.4", "10.46.0.5", "10.46.0.6", "10.46.0.7" }
  local ip_a, ip_b = "10.46.0.1", "10.46.0.2"
  node(ip_a, { owner = ip_a, epoch = 7 })
  node(ip_b, { owner = ip_a, epoch = 7 })
  local seeds = { ip_a, ip_b }
  for _, ip in ipairs(paused) do seeds[#seeds + 1] = ip end
  local client = assert(lib:new(config(seeds, { max_connection_timeout = 900 })))
  local _, sig = slot_pair(lib, client)
  for _, ip in ipairs({ ip_a, ip_b }) do
    nodes[ip].epoch = 1
    nodes[ip].slots = slots_reply("10.46.0.9")
  end
  for _, ip in ipairs(paused) do node(ip, { paused = true }) end
  spend(300)
  log = {}
  client:refresh_slots({ reason = "conn" })
  assert_equal(count(ip_a .. " cluster_slots"), 1, "the first lower-epoch node answered")
  assert_equal(count(ip_b .. " cluster_slots"), 1, "the second one too")
  assert_equal((select(2, slot_pair(lib, client))), sig, "the deadline came first: epoch 1 not installed")
end)

-- #5: a worker that only scans, or only flushes, still learns the new map first.
local function failed_over_pair(first, second)
  local n1, n2 = first, second
  node(n1, { owner = n1, epoch = 1 })
  node(n2, { owner = n1, epoch = 1 })
  local conf = config({ n1, n2 })
  local _, c = make_workers(2, conf)
  as_worker(1, function() c[1]:get("k") end)
  fail_over(n1, n2, 2)
  spend(300)
  as_worker(0, function() assert_equal(c[0]:get("k"), "value-of-k", "A follows MOVED") end)
  assert_equal(hint_of(conf), 1, "A announced the change")
  log = {}
  spend(300)
  return c, n1, n2
end

test("N23 scan_all runs the hint check before it picks its masters", function()
  with_shared_dict(function()
    reset()
    local c, n1, n2 = failed_over_pair("10.48.0.1", "10.48.0.2")
    local res, err = as_worker(1, function() return c[1]:scan_all("0") end)
    assert_true(res ~= nil, "scan_all answered: " .. tostring(err))
    assert_equal(count(n1 .. " scan"), 0, "no SCAN to the demoted primary")
    assert_equal(count(n2 .. " scan"), 1, "SCAN to the new primary")
    assert_equal(count("cluster_slots"), 1, "one walk before the scan")
  end)
end)

test("N24 the all-master command path runs the hint check", function()
  with_shared_dict(function()
    reset()
    local c, n1, n2 = failed_over_pair("10.49.0.1", "10.49.0.2")
    local ok, err = as_worker(1, function() return c[1]:flushall() end)
    assert_true(ok, "flushall answered: " .. tostring(err))
    assert_equal(count(n1 .. " flushall"), 0, "no FLUSHALL to the demoted primary")
    assert_equal(count(n2 .. " flushall"), 1, "FLUSHALL to the new primary")
    assert_equal(count("cluster_slots"), 1, "one walk before the command")
  end)
end)

-- #9: a pipeline redirected inside the limiter gap goes to the MOVED target,
-- with max_redirection = 1 too (the single-command path of N17).
test("N27 a pipeline MOVED inside the limiter gap is followed to its target", function()
  reset()
  local n1, n2 = "10.51.0.1", "10.51.0.2"
  node(n1, { owner = n1, epoch = 1 })
  node(n2, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n1, n2 }, { max_redirection = 1 })))
  fail_over(n1, n2, 2)
  spend(10) -- inside the 250 ms gap after the init walk
  log = {}
  client:init_pipeline()
  client:get("k")
  local res, err = client:commit_pipeline()
  assert_true(res ~= nil, "the pipeline finished: " .. tostring(err))
  assert_equal(res[1], "value-of-k", "served by the MOVED target")
  assert_equal(count("cluster_"), 0, "no walk")
  assert_equal(count(n2 .. " get"), 1, "one command at the target")
end)

-- #9: the walk after a pipeline's MOVED starts at the node that answered it.
test("N28 a pipeline MOVED starts the walk at the answering node", function()
  reset()
  local n1, n2, n3 = "10.52.0.1", "10.52.0.2", "10.52.0.3"
  node(n1, { owner = n1, epoch = 1 })
  node(n2, { owner = n1, epoch = 1 })
  node(n3, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n3, n1, n2 })))
  fail_over(n1, n2, 2)
  spend(300)
  log = {}
  client:init_pipeline()
  client:get("k")
  local res, err = client:commit_pipeline()
  assert_true(res ~= nil and res[1] == "value-of-k", "the pipeline finished: " .. tostring(err))
  assert_equal(first_slots_node(), n1, "the answering node is read first")
end)

-- #10: pipeline replies go through the classifier of single commands.
test("N29 pipeline replies use the reply classifier", function()
  reset()
  local n1 = "10.53.0.1"
  node(n1, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n1 })))
  nodes[n1].reply_err = "LOADING Redis is loading the dataset in memory"
  spend(300)
  log = {}
  client:init_pipeline()
  client:get("k")
  client:commit_pipeline()
  assert_true(count("cluster_slots") >= 1, "LOADING in a pipeline walks")
  nodes[n1].reply_err = "CLUSTERDOWN_CUSTOM an application error"
  spend(1500)
  log = {}
  client:init_pipeline()
  client:get("k")
  local res, err = client:commit_pipeline()
  assert_equal(count("cluster_"), 0, "a code without its boundary is an application error")
  assert_true(res ~= nil, "and the replies come back: " .. tostring(err))
end)

-- #11: MOVED targets of any shape (REDIS cluster spec): an empty host means the
-- answering node's own host, IPv6 comes bracketed or bare.
test("N30 a MOVED target with IPv6 or no host is followed inside the limiter gap", function()
  local cases = {
    { "MOVED 0 :6380", "10.50.0.1:6380" },
    { "MOVED 0 [::1]:6380", "::1:6380" },
    { "MOVED 0 ::1:6380", "::1:6380" },
  }
  for _, case in ipairs(cases) do
    reset()
    node("10.50.0.1", { epoch = 1, moved_raw = case[1] })
    node("::1", { epoch = 1 })
    local client = assert(lib:new(config({ "10.50.0.1" })))
    spend(10) -- inside the 250 ms gap after the init walk
    connects = {}
    log = {}
    local value, err = client:get("k")
    assert_equal(value, "value-of-k", case[1] .. ": answered (" .. tostring(err) .. ")")
    local reached = false
    for _, addr in ipairs(connects) do
      if addr == case[2] then reached = true end
    end
    assert_true(reached, case[1] .. ": retried at " .. case[2])
    assert_equal(count("cluster_"), 0, case[1] .. ": no walk")
  end
end)

-- Fix round 3 (no votes, no node identity) --
-- N32: the first node shows map B, two peers show map C, all at M's epoch, and
-- the hint walk has no evidence. M is kept and the walk is confirmed: the hint
-- counts as seen, so the same hint starts no second walk. The old node still
-- answers commands but refuses the cluster steps.
test("N32 a hint walk meets B and C at M's epoch: M is kept, confirmed, the hint is seen", function()
  with_shared_dict(function()
    reset()
    local n0, b, c1, c2, p = "10.61.0.1", "10.61.0.2", "10.61.0.3", "10.61.0.4", "10.61.0.9"
    node(n0, { owner = n0, epoch = 3 })
    local conf = config({ n0, b, c1, c2 })
    local libs, c = make_workers(2, conf)
    local _, sig = slot_pair(libs[1], c[1])
    nodes[n0].refuse_cluster = true
    node(b, { epoch = 3, slots = { { 0, 16383, { p, 6379, "id-p" }, { "10.61.0.5", 6379, "id-r1" } } } })
    for _, ip in ipairs({ c1, c2 }) do
      node(ip, { epoch = 3, slots = { { 0, 16383, { p, 6379, "id-p" }, { "10.61.0.6", 6379, "id-r2" } } } })
    end
    ngx.shared.kong_locks:incr("rediscluster:slot_hint:" .. conf.name, 1, 0)
    spend(300)
    log = {}
    local ok, err = as_worker(1, function() return c[1]:refresh_slots({ reason = "hint" }) end)
    assert_true(ok, "the walk is confirmed: " .. tostring(err))
    assert_equal(count(b .. " cluster_slots"), 1, "B answered")
    assert_equal(count(c1 .. " cluster_slots"), 1, "the first C answered")
    assert_equal(count(c2 .. " cluster_slots"), 1, "the second C answered")
    local seen, sig_after, epoch_after = slot_pair(libs[1], c[1])
    assert_equal(sig_after, sig, "M is kept")
    assert_equal(epoch_after, 3, "at its epoch")
    assert_equal(seen, 1, "the hint is seen")
    assert_equal(hint_of(conf), 1, "no bump")
    spend(300)
    log = {}
    assert_equal(as_worker(1, function() return c[1]:get("k") end), "value-of-k", "the command is answered")
    assert_equal(count("cluster_"), 0, "no repeat walk for the same hint")
  end)
end)

-- N33: a confirmed hint walk is never a miss: three of them in a row leave no
-- backoff, so the next hint walk starts as soon as the 250 ms gap has passed.
-- (With a fixed jitter of 0.75 the third miss would wait 300 ms.)
test("N33 a hint walk that keeps M is confirmed and never backs off", function()
  reset()
  local n1, n2 = "10.62.0.1", "10.62.0.2"
  node(n1, { owner = n1, epoch = 3 })
  node(n2, { owner = n1, epoch = 3 })
  local worker = load_worker_fixed_random()
  local client = assert(worker:new(config({ n1, n2 })))
  local _, sig = slot_pair(worker, client)
  nodes[n1].owner = "10.62.0.8" -- B; n2 still shows M
  for round = 1, 3 do
    spend(300)
    log = {}
    local ok, err = client:refresh_slots({ reason = "hint" })
    assert_true(ok, "round " .. round .. ": confirmed (" .. tostring(err) .. ")")
    assert_equal((select(2, slot_pair(worker, client))), sig, "round " .. round .. ": M kept")
  end
  spend(260) -- past the gap, inside what a third miss would add
  log = {}
  client:refresh_slots({ reason = "hint" })
  assert_true(count("cluster_slots") >= 1, "the next hint walk starts: no backoff")
end)

-- N38 (review finding): B at M's epoch first, then M's own map at a higher
-- epoch. The same-map reply raises M's epoch and confirms; B does not hide it.
test("N38 a hint walk with B@5 then M@6 keeps M, raises the epoch to 6 and confirms", function()
  with_shared_dict(function()
    reset()
    local n1, n2, o = "10.68.0.1", "10.68.0.2", "10.68.0.9"
    node(n1, { owner = o, epoch = 5 })
    node(n2, { owner = o, epoch = 5 })
    local conf = config({ n1, n2 })
    local libs, c = make_workers(1, conf)
    local _, sig, _, map = slot_pair(libs[0], c[0])
    nodes[n1].owner = "10.68.0.8" -- B at epoch 5, asked first (last_good)
    nodes[n2].epoch = 6
    ngx.shared.kong_locks:incr("rediscluster:slot_hint:" .. conf.name, 1, 0)
    spend(300)
    local ok, err = as_worker(0, function() return c[0]:refresh_slots({ reason = "hint" }) end)
    assert_true(ok, "confirmed: " .. tostring(err))
    local seen, sig_after, epoch_after, map_after = slot_pair(libs[0], c[0])
    assert_equal(sig_after, sig, "M kept")
    assert_equal(epoch_after, 6, "epoch raised to 6")
    assert_true(rawequal(map, map_after), "same tables")
    assert_equal(seen, 1, "the hint is seen")
  end)
end)

-- N36: a node whose CLUSTER INFO says cluster_state:fail still reports an
-- epoch. Epoch 6 against a map of 5 means the lower epochs of two peers are no
-- rebuilt cluster.
test("N36 the epoch of a CLUSTER INFO with cluster_state:fail vetoes a lower-epoch install", function()
  reset()
  local a, b, c = "10.65.0.1", "10.65.0.2", "10.65.0.3"
  node(a, { owner = a, epoch = 5 })
  node(b, { owner = a, epoch = 5 })
  node(c, { owner = a, epoch = 5 })
  local client = assert(lib:new(config({ a, b, c })))
  local _, sig = slot_pair(lib, client)
  nodes[a].state = "fail"
  nodes[a].epoch = 6
  for _, ip in ipairs({ b, c }) do
    nodes[ip].owner = ip
    nodes[ip].epoch = 2
  end
  spend(300)
  log = {}
  client:refresh_slots({ reason = "conn" })
  assert_equal(count(b .. " cluster_slots"), 1, "the lower-epoch peers answered")
  assert_equal(count(c .. " cluster_slots"), 1, "both of them")
  local _, sig_after, epoch_after = slot_pair(lib, client)
  assert_equal(epoch_after, 5, "epoch 2 was not installed")
  assert_equal(sig_after, sig, "M kept")
end)

-- N37: two slots of one pipeline group answer MOVED. The limiter refuses the
-- first refresh and the retry goes to the MOVED target. While that retry is
-- in flight another coroutine installs a map that routes to C, and the old
-- target goes away. The second retry follows the new map, not the queued reply.
test("N37 a pipeline retry reads the map again before it forces a queued MOVED target", function()
  reset()
  local n1, n2, c = "10.66.0.1", "10.66.0.2", "10.66.0.3"
  node(n1, { owner = n1, epoch = 1 })
  node(n2, { owner = n1, epoch = 1 })
  node(c, { owner = c, epoch = 2 })
  local client = assert(lib:new(config({ n1 }, { max_redirection = 1 })))
  nodes[n1].moved_to = n2
  spend(10) -- inside the 250 ms gap after the init walk: the first refresh is limited
  nodes[n2].on_step = function(what)
    if what == "get" then
      nodes[n2].on_step = nil
      coroutine.yield()
    end
  end
  log = {}
  local pipe = coroutine.create(function()
    client:init_pipeline()
    client:get("k1")
    client:get("k2")
    return client:commit_pipeline()
  end)
  assert(coroutine.resume(pipe))
  assert_equal(coroutine.status(pipe), "suspended", "the first retry is at the MOVED target")
  -- another coroutine installs the map that routes to C; the old target is gone
  nodes[n1].owner = c
  nodes[n1].epoch = 2
  spend(300)
  assert_true(client:refresh_slots({ reason = "conn" }), "the other walk installed the new map")
  nodes[n2] = nil
  local _, res, err = assert(coroutine.resume(pipe))
  assert_equal(coroutine.status(pipe), "dead", "the pipeline finished")
  assert_true(res ~= nil, "the pipeline succeeded: " .. tostring(err))
  assert_equal(res[2], "value-of-k2", "the second retry was answered")
  assert_equal(count(c .. " get"), 1, "by C")
end)

-- Fix round 3 (section 4b): the retry handler's own hint check installs a new
-- map. The group was routed by the old map, its queued MOVED target is old: the
-- retry goes to the new owner. The old target refuses connections by then.
test("N39 a pipeline retry whose own hint check installs a map goes to the new owner", function()
  with_shared_dict(function()
    reset()
    local n1, n2, c = "10.67.0.1", "10.67.0.2", "10.67.0.3"
    node(n1, { owner = n1, epoch = 1 })
    node(n2, { owner = n1, epoch = 1 })
    node(c, { owner = c, epoch = 2 })
    local conf = config({ n1 }, { max_redirection = 1 })
    local client = assert(lib:new(conf))
    nodes[n1].moved_to = n2
    spend(10) -- inside the 250 ms gap after the init walk: the MOVED refresh is limited
    nodes[n2].on_step = function(what)
      if what == "get" then
        nodes[n2].on_step = nil
        -- while the first retry is served: the cluster moves on, a hint is
        -- bumped, time passes and the old target goes away
        nodes[n1].owner = c
        nodes[n1].epoch = 2
        nodes[n2].connect_err = "connection refused"
        ngx.shared.kong_locks:incr("rediscluster:slot_hint:" .. conf.name, 1, 0)
        spend(300)
      end
    end
    log = {}
    client:init_pipeline()
    client:get("k1")
    client:get("k2")
    local res, err = client:commit_pipeline()
    assert_true(res ~= nil, "the pipeline finished: " .. tostring(err))
    assert_equal(res[1], "value-of-k1", "the first retry was served at the MOVED target")
    assert_equal(res[2], "value-of-k2", "the second retry was answered")
    assert_equal(count(c .. " get"), 1, "by the new owner")
  end)
end)

-- N31b (review finding): a lock held past the whole wait ends the wait at 5 s: not at
-- the 2 s exptime, not at 4 s.
test("N31b a lock held past 5 s makes the waiter give up at the 5 s wait", function()
  reset()
  local n1 = "10.36.1.1"
  node(n1, { owner = n1, epoch = 1 })
  local client = assert(lib:new(config({ n1 }, { max_connection_timeout = 1000 })))
  spend(300)
  local key
  lock_state.on_lock = function(k) key = k end
  assert(client:refresh_slots())
  lock_state.keys[key] = clock + 20
  spend(300)
  local began = clock
  local ended_at
  local waiter = coroutine.create(function()
    local ok, err = client:refresh_slots()
    ended_at = clock
    return ok, err
  end)
  local ok, err
  for _ = 1, 80 do
    if coroutine.status(waiter) ~= "suspended" then break end
    ok, err = select(2, assert(coroutine.resume(waiter)))
    spend(100)
  end
  assert_equal(coroutine.status(waiter), "dead", "the waiter finished")
  assert_equal(ok, nil, "the lock was not taken")
  assert_equal(err, "timeout", "the wait timed out")
  local waited = ended_at - began
  assert_true(waited >= 4.9 and waited <= 5.3, "gave up at the 5 s wait: " .. tostring(waited))
end)

-- Fix round 4 (epoch reset across walks) --
-- A rebuilt cluster whose retired addresses drop silently: five paused nodes
-- end every walk on the deadline, so "every node tried" never holds. Two
-- reachable nodes report a lower epoch with the same sig X.
local function rebuilt_cluster(prefix, budget)
  reset()
  local paused = {}
  for i = 3, 7 do paused[#paused + 1] = prefix .. i end
  local ip_a, ip_b = prefix .. "1", prefix .. "2"
  node(ip_a, { owner = ip_a, epoch = 7 })
  node(ip_b, { owner = ip_a, epoch = 7 })
  local seeds = { ip_a, ip_b }
  for _, ip in ipairs(paused) do seeds[#seeds + 1] = ip end
  local client = assert(lib:new(config(seeds, { max_connection_timeout = budget or 900 })))
  local _, sig = slot_pair(lib, client)
  for _, ip in ipairs({ ip_a, ip_b }) do
    nodes[ip].epoch = 1
    nodes[ip].slots = slots_reply(prefix .. "9")
  end
  for _, ip in ipairs(paused) do node(ip, { paused = true }) end
  return client, sig, ip_a, ip_b
end

local function evidence_walk(client)
  spend(300)
  client:refresh_slots({ reason = "conn" })
end

test("N40 two evidence walks that end on the deadline with the same lower sig install it at the second", function()
  local client, sig = rebuilt_cluster("10.70.0.")
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig, "the first walk installs nothing")
  evidence_walk(client)
  local _, sig_after, epoch_after = slot_pair(lib, client)
  assert_true(sig_after ~= sig, "the second walk installs the rebuilt map")
  assert_equal(epoch_after, 1, "at its epoch")
end)

test("N40b a walk that hears an epoch >= M's clears the memory: the next lower walk installs nothing", function()
  local client, sig, ip_a = rebuilt_cluster("10.71.0.")
  evidence_walk(client) -- lower sig X remembered
  nodes[ip_a].state = "fail"
  nodes[ip_a].epoch = 7 -- heard: M's epoch, not usable
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig, "walk 2 installs nothing")
  nodes[ip_a].state = "ok"
  nodes[ip_a].epoch = 1
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig, "walk 3 starts over: nothing installed")
  evidence_walk(client)
  assert_true((select(2, slot_pair(lib, client))) ~= sig, "walk 4 is the second in a row: installed")
end)

test("N40c a different lower sig in the second walk is not installed; the memory follows the newest", function()
  local client, sig, ip_a, ip_b = rebuilt_cluster("10.72.0.")
  evidence_walk(client) -- X remembered
  for _, ip in ipairs({ ip_a, ip_b }) do
    nodes[ip].slots = slots_reply("10.72.0.8")
  end
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig, "Y after X: nothing installed")
  evidence_walk(client)
  assert_true((select(2, slot_pair(lib, client))) ~= sig, "Y twice: installed")
end)

test("N40d a hint walk neither uses nor feeds the memory", function()
  local client, sig = rebuilt_cluster("10.73.0.")
  spend(300)
  client:refresh_slots({ reason = "hint" })
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig, "one evidence walk after a hint walk: nothing installed")
  -- SM-3: X is remembered now. A hint walk that meets X does not consume it
  -- (no install) and does not clear it: the next evidence walk is the second.
  spend(300)
  client:refresh_slots({ reason = "hint" })
  assert_equal((select(2, slot_pair(lib, client))), sig, "a hint walk after a remembered sig installs nothing")
  evidence_walk(client)
  assert_true((select(2, slot_pair(lib, client))) ~= sig, "the memory of the evidence walk survived the hint walk")
end)

-- SM-1 (review finding): a walk that ends without a candidate is an evidence walk
-- that did not end on X: the memory is gone, the next walk on X is the first.
test("N40e an evidence walk without a candidate clears the memory", function()
  local client, sig, ip_a, ip_b = rebuilt_cluster("10.75.0.")
  evidence_walk(client) -- X remembered
  nodes[ip_a].state = "fail"
  nodes[ip_b].state = "fail" -- epoch 1 heard: nothing >= 7, and no candidate
  evidence_walk(client)
  nodes[ip_a].state = "ok"
  nodes[ip_b].state = "ok"
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig, "X after a walk without a candidate is a first sighting")
  evidence_walk(client)
  assert_true((select(2, slot_pair(lib, client))) ~= sig, "X twice in a row: installed")
end)

-- SM-2 (review finding): the memory belongs to the installed map it was written
-- against. Walk A (against M1) is parked; walk B installs M2 (epoch 9); A ends
-- on X (epoch 1) and remembers it. X must not count against M2.
test("N40f a memory written against another installed map is ignored", function()
  local client, _, ip_a, ip_b = rebuilt_cluster("10.76.0.", 3000)
  local x_slots = nodes[ip_a].slots
  local yielded = false
  local function park(what)
    if what == "connect" and not yielded then
      yielded = true
      coroutine.yield()
    end
  end
  nodes[ip_a].on_step = park
  nodes[ip_b].on_step = park
  spend(300)
  local a = coroutine.create(function() return client:refresh_slots({ reason = "conn" }) end)
  assert(coroutine.resume(a))
  assert_true(yielded, "walk A is parked")
  nodes[ip_a].on_step = nil
  nodes[ip_b].on_step = nil
  lock_state.keys = {}
  lock_state.held = false
  for _, ip in ipairs({ ip_a, ip_b }) do
    nodes[ip].epoch = 9
    nodes[ip].slots = slots_reply("10.76.0.8")
  end
  spend(300)
  assert_true(client:refresh_slots({ reason = "conn" }), "walk B installed M2")
  local _, sig2, epoch2 = slot_pair(lib, client)
  assert_equal(epoch2, 9, "M2 is installed")
  for _, ip in ipairs({ ip_a, ip_b }) do
    nodes[ip].epoch = 1
    nodes[ip].slots = x_slots
  end
  assert(coroutine.resume(a))
  assert_equal(coroutine.status(a), "dead", "walk A finished")
  assert_equal((select(2, slot_pair(lib, client))), sig2, "walk A installed nothing")
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig2, "X against M2 is a first sighting")
  evidence_walk(client)
  assert_true((select(2, slot_pair(lib, client))) ~= sig2, "X twice against M2: installed")
end)

-- SM-2b (review finding): the memory carries the epoch captured at the walk
-- start, not the mutable M.epoch at write time. Walk A starts at epoch 7, sees
-- X (epoch 1) and parks; walk B raises the same map to 9 in place; A then
-- writes its memory. X must not count against the map now at epoch 9.
test("N40g a memory written after an in-place epoch raise is ignored", function()
  local client, sig, ip_a, ip_b = rebuilt_cluster("10.77.0.", 3000)
  local x_slots = nodes[ip_a].slots
  local yielded = false
  local function park(what)
    if what == "connect" and not yielded then
      yielded = true
      coroutine.yield()
    end
  end
  nodes[ip_a].on_step = park
  nodes[ip_b].on_step = park
  spend(300)
  local a = coroutine.create(function() return client:refresh_slots({ reason = "conn" }) end)
  assert(coroutine.resume(a))
  assert_true(yielded, "walk A is parked")
  nodes[ip_a].on_step = nil
  nodes[ip_b].on_step = nil
  lock_state.keys = {}
  lock_state.held = false
  for _, ip in ipairs({ ip_a, ip_b }) do
    nodes[ip].epoch = 9
    nodes[ip].slots = slots_reply(ip_a) -- the installed map again, at epoch 9
  end
  spend(300)
  client:refresh_slots({ reason = "conn" })
  local _, sig2, epoch2 = slot_pair(lib, client)
  assert_equal(sig2, sig, "walk B kept the same map")
  assert_equal(epoch2, 9, "walk B raised it in place")
  for _, ip in ipairs({ ip_a, ip_b }) do
    nodes[ip].epoch = 1
    nodes[ip].slots = x_slots
  end
  assert(coroutine.resume(a))
  assert_equal(coroutine.status(a), "dead", "walk A finished")
  spend(1000) -- the misses of A (and the walk before it) have set a backoff
  evidence_walk(client)
  assert_equal((select(2, slot_pair(lib, client))), sig, "X against the raised map is a first sighting")
  spend(1000)
  evidence_walk(client)
  assert_true((select(2, slot_pair(lib, client))) ~= sig, "X twice: installed")
end)

-- N41 (review finding): a background walk that keeps M after a same-epoch
-- disagreement is confirmed and no miss. Three of them leave no backoff: the
-- conn walk after 260 ms starts. (Fixed jitter 0.75: a third miss waits 300 ms.)
test("N41 a background walk that keeps M is no miss: a conn walk starts at the normal gap", function()
  reset()
  local n1, n2 = "10.74.0.1", "10.74.0.2"
  node(n1, { owner = n1, epoch = 3 })
  node(n2, { owner = n1, epoch = 3 })
  local worker = load_worker_fixed_random()
  local client = assert(worker:new(config({ n1, n2 })))
  local _, sig = slot_pair(worker, client)
  nodes[n1].owner = "10.74.0.8"
  nodes[n2].owner = "10.74.0.8"
  for round = 1, 3 do
    spend(300)
    local ok, err = client:refresh_slots({ reason = "background" })
    assert_true(ok, "round " .. round .. ": confirmed (" .. tostring(err) .. ")")
    assert_equal((select(2, slot_pair(worker, client))), sig, "round " .. round .. ": M kept")
  end
  spend(260)
  log = {}
  client:refresh_slots({ reason = "conn" })
  assert_true(count("cluster_slots") >= 1, "the conn walk starts: no backoff")
end)

if failed > 0 then
  io.stderr:write("vendor_rediscluster_contract: ", failed, " failed, ", passed, " passed\n")
  os.exit(1)
end
print("vendor_rediscluster_contract: " .. passed .. " tests passed")
