-- Contract for the Redis Cluster transport adapter (redis_transport.lua) on
-- the vendored kong-redis-cluster library. The library is replaced by a fake
-- so every outcome, the NOSCRIPT fallback, the client cache, the config
-- mapping and the slot-refresh throttle are checked without Redis.
--
-- Run from the plugin directory: luajit tests/redis_transport_contract.lua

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

local passed = 0
local function test(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    io.stderr:write("FAIL ", name, ": ", tostring(err), "\n")
    os.exit(1)
  end
  passed = passed + 1
end

-- Plugin modules are loaded from the plugin directory under their Kong names.
package.path = "./?.lua;" .. package.path
local function preload(name, file)
  package.preload[name] = function() return assert(loadfile(file))() end
end
preload("kong.plugins.waiting-room.redis_identity", "kong/plugins/waiting-room/redis_identity.lua")
preload("kong.plugins.waiting-room.vendor.resty.xmodem", "kong/plugins/waiting-room/vendor/resty/xmodem.lua")
local nest_redis_config = assert(loadfile("tests/support/nest_redis_config.lua"))()

local clock = 1000
local timers = {}
local function md5(value)
  local state = { 2166136261, 1315423911, 2654435761, 374761393 }
  for index = 1, #value do
    local byte = value:byte(index)
    for slot = 1, 4 do
      state[slot] = (state[slot] * (33 + slot * 2) + byte + index * slot)
        % 4294967296
    end
  end
  return string.format("%08x%08x%08x%08x",
    state[1], state[2], state[3], state[4])
end

_G.ngx = {
  null = {},
  ERR = 4, WARN = 5, NOTICE = 6, INFO = 7, DEBUG = 8,
  log = function() end,
  now = function() return clock end,
  update_time = function() end,
  md5 = md5,
  -- 20 raw bytes: enough for the adapter's hex SHA-1 formatting.
  sha1_bin = function(value)
    local hex = md5(value) .. md5("x" .. value):sub(1, 8)
    return (hex:gsub("..", function(pair)
      return string.char(tonumber(pair, 16))
    end))
  end,
  worker = { id = function() return 0 end, pid = function() return 42 end },
  timer = {
    at = function(delay, callback, ...)
      timers[#timers + 1] = { delay = delay, callback = callback,
        args = { ... } }
      return true
    end,
  },
}

local metric_calls = {}
package.loaded["kong.plugins.waiting-room.metrics"] = {
  record_redis_transport_call = function(outcome, seconds)
    metric_calls[#metric_calls + 1] = { outcome = outcome, seconds = seconds }
  end,
}

-- Fake library ------------------------------------------------------------
local lib_state = {
  new_calls = {},
  calls = {},
  responses = {},
  refresh_calls = 0,
  new_error = nil,
}

local function next_response(cmd)
  local queue = lib_state.responses
  if #queue == 0 then fail("unexpected library " .. cmd) end
  local response = table.remove(queue, 1)
  assert_equal(response.cmd, cmd, "library command order")
  return response.res, response.err
end

local FakeClient = {}
FakeClient.__index = FakeClient

function FakeClient:evalsha(...)
  lib_state.calls[#lib_state.calls + 1] = { cmd = "evalsha", args = { ... },
    client = self }
  return next_response("evalsha")
end

function FakeClient:eval(...)
  lib_state.calls[#lib_state.calls + 1] = { cmd = "eval", args = { ... },
    client = self }
  return next_response("eval")
end

function FakeClient:refresh_slots()
  lib_state.refresh_calls = lib_state.refresh_calls + 1
  lib_state.refresh_serv_first = self.config.serv_list[1].ip
  lib_state.refresh_walk_bound = self.config.max_connection_timeout
  if lib_state.refresh_hook then lib_state.refresh_hook(self) end
  return nil
end

package.loaded["kong.plugins.waiting-room.vendor.resty.rediscluster"] = {
  new = function(_, config)
    lib_state.new_calls[#lib_state.new_calls + 1] = config
    if lib_state.new_error then
      return nil, lib_state.new_error
    end
    -- The real library mutates the table it is given.
    config.base_pool = "mutated"
    return setmetatable({ config = config }, FakeClient)
  end,
}

local function reset()
  lib_state.new_calls = {}
  lib_state.calls = {}
  lib_state.responses = {}
  lib_state.refresh_calls = 0
  lib_state.new_error = nil
  metric_calls = {}
  timers = {}
end

local function respond(cmd, res, err)
  lib_state.responses[#lib_state.responses + 1] = {
    cmd = cmd, res = res, err = err,
  }
end

local function run_timers()
  local pending = timers
  timers = {}
  for _, timer in ipairs(pending) do
    timer.callback(false, unpack(timer.args))
  end
  return #pending
end

local transport_module = assert(loadfile("kong/plugins/waiting-room/redis_transport.lua"))()
local identity = require "kong.plugins.waiting-room.redis_identity"

local function base_conf(overrides)
  local conf = {
    strategy = "redis",
    redis_mode = "cluster",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    redis_password = "contract-secret",
    redis_cluster_seeds = {
      { host = "10.0.0.1", port = 6379 },
      { host = "10.0.0.2", port = 6380 },
      { host = "10.0.0.3", port = 6381 },
    },
    redis_timeout = 2000,
    redis_pool_size = 100,
    redis_pool_backlog = 0,
    redis_keepalive_timeout = 60000,
    redis_cluster_max_redirects = 5,
    redis_cluster_topology_ttl = 60,
  }
  for key, value in pairs(overrides or {}) do conf[key] = value end
  return nest_redis_config(conf)
end

local TAG = "{0123456789abcdef0123456789abcdef}"
local KEYS = {
  "wr:v7:" .. TAG .. ":queue", "wr:v7:" .. TAG .. ":leases",
  "wr:v7:" .. TAG .. ":poll_times", "wr:v7:" .. TAG .. ":meta",
  "wr:v7:" .. TAG .. ":eta", "wr:v7:" .. TAG .. ":claims",
  "wr:v7:" .. TAG .. ":claim_expiries",
}
local ARGS = { 0, 5, "q:member", 300 }
local SCRIPT = "return {1, 2, 3}"

local function new_transport(overrides)
  transport_module._reset_worker_state()
  local transport, err = transport_module.new(base_conf(overrides))
  assert_true(transport ~= nil, "transport constructs: " .. tostring(err))
  return transport
end

-- Construction ---------------------------------------------------------------
test("new performs no Redis I/O and exposes pure identity fields", function()
  reset()
  local transport = new_transport()
  assert_equal(#lib_state.new_calls, 0, "library client is created lazily")
  assert_equal(transport.timeout_ms, 2000, "timeout_ms from redis_timeout")
  assert_true(type(transport.cache_key) == "string"
    and transport.cache_key:match("^[0-9a-f]+$") ~= nil
    and #transport.cache_key >= 16, "cache_key is opaque hex")
  assert_equal(transport.cache_key,
    identity.cache_key(base_conf()), "cache_key comes from redis_identity")
  assert_true(not transport.cache_key:find("contract-secret", 1, true),
    "cache_key excludes the secret")
end)

test("new rejects invalid configuration", function()
  transport_module._reset_worker_state()
  local cases = {
    { redis_mode = "standalone" },
    { redis_cluster_seeds = {} },
    { redis_password = "" },
    { redis_database = 1 },
    { redis_timeout = 0 },
    { redis_cluster_seeds = { { host = "a b", port = 1 } } },
    { redis_cluster_seeds = { { host = "h", port = 1 }, { host = "H", port = 1 } } },
  }
  for index, overrides in ipairs(cases) do
    local transport, err = transport_module.new(base_conf(overrides))
    assert_equal(transport, nil, "invalid config " .. index)
    assert_true(type(err) == "string", "invalid config error " .. index)
  end
end)

-- Config mapping -------------------------------------------------------------
test("library config maps every transport field", function()
  reset()
  local transport = new_transport({
    redis_username = "acl-user",
    redis_ssl = true,
    redis_ssl_verify = true,
    redis_server_name = "redis.internal",
    redis_pool_size = 30,
    redis_pool_backlog = 7,
    redis_keepalive_timeout = 45000,
    redis_timeout = 750,
    redis_cluster_max_redirects = 5,
  })
  respond("evalsha", { 1 })
  assert_true(transport:eval(SCRIPT, KEYS, ARGS) ~= nil, "eval succeeds")
  local config = lib_state.new_calls[1]
  assert_true(config ~= nil, "library client created on first eval")
  assert_true(type(config.name) == "string" and config.name ~= ""
    and not config.name:find("contract-secret", 1, true),
    "library name is set and has no secret")
  assert_equal(#config.serv_list, 3, "every seed in serv_list")
  assert_equal(config.serv_list[1].ip, "10.0.0.1", "seed 1 host")
  assert_equal(config.serv_list[2].port, 6380, "seed 2 port")
  assert_equal(config.dict_name, "kong_locks", "lock dict")
  assert_equal(config.connect_timeout, 500, "connect timeout capped")
  assert_equal(config.send_timeout, 750, "send timeout")
  assert_equal(config.read_timeout, 750, "read timeout")
  assert_equal(config.max_connection_timeout, 750, "refresh walk bound")
  assert_equal(config.max_connection_attempts, 1, "one connect per node in a refresh walk")
  assert_equal(config.refresh_lock_timeout, 0.75,
    "refresh lock wait follows redis_timeout when below 5 s")
  assert_equal(config.max_redirection, 2, "redirects clamped to 2")
  assert_equal(config.keepalive_timeout, 45000, "keepalive timeout")
  assert_equal(config.keepalive_cons, 30, "keepalive pool size")
  assert_equal(config.username, "acl-user", "username")
  assert_equal(config.password, "contract-secret", "password")
  assert_equal(config.auth, nil, "legacy auth field unused")
  assert_equal(config.connect_opts.ssl, true, "ssl")
  assert_equal(config.connect_opts.ssl_verify, true, "ssl_verify")
  assert_equal(config.connect_opts.server_name, "redis.internal", "server name")
  assert_equal(config.connect_opts.pool_size, 30, "pool size")
  assert_equal(config.connect_opts.backlog, 7, "pool backlog")
  assert_equal(config.enable_slave_read, nil, "primary reads only")
  assert_true(type(config.refresh_lock_key) == "string"
    and config.refresh_lock_key ~= "", "refresh lock is per cluster name")
end)

test("refresh lock wait is capped at the library 5 s default", function()
  reset()
  local transport = new_transport({ redis_timeout = 60000 })
  respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(lib_state.new_calls[1].refresh_lock_timeout, 5,
    "redis_timeout above 5 s does not extend refresh lock wait")
end)

test("library config defaults: plain TCP, backlog = pool size, redirects kept below 2", function()
  reset()
  local transport = new_transport({ redis_cluster_max_redirects = 2 })
  respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  local config = lib_state.new_calls[1]
  assert_equal(config.max_redirection, 2, "a smaller redirect limit is kept")
  assert_equal(config.connect_opts.ssl, false, "no TLS by default")
  assert_equal(config.connect_opts.ssl_verify, false, "no verify by default")
  assert_equal(config.connect_opts.server_name, nil, "no SNI by default")
  assert_equal(config.connect_opts.backlog, 100, "backlog 0 means pool size")
  assert_equal(config.username, nil, "no username by default")
end)

-- Client cache ---------------------------------------------------------------
test("one library client per worker and transport identity", function()
  reset()
  transport_module._reset_worker_state()
  local first = assert(transport_module.new(base_conf()))
  local second = assert(transport_module.new(base_conf()))
  respond("evalsha", { 1 })
  respond("evalsha", { 2 })
  first:eval(SCRIPT, KEYS, ARGS)
  second:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#lib_state.new_calls, 1, "same identity shares one client")
  assert_true(lib_state.calls[1].client == lib_state.calls[2].client,
    "same client object used")

  local other = assert(transport_module.new(base_conf({ redis_timeout = 900 })))
  respond("evalsha", { 3 })
  other:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#lib_state.new_calls, 2, "a different timeout is a new client")
  assert_true(lib_state.new_calls[1] ~= lib_state.new_calls[2],
    "config table is built fresh per client")
  assert_equal(lib_state.new_calls[2].read_timeout, 900,
    "fresh config is not the mutated one of the first client")

  local rotated = assert(transport_module.new(
    base_conf({ redis_password = "rotated-secret" })))
  respond("evalsha", { 4 })
  rotated:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#lib_state.new_calls, 3, "a rotated password is a new client")
end)

test("library init failure is rejected and not cached", function()
  reset()
  local transport = new_transport()
  lib_state.new_error = "failed to fetch slots: connection refused"
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(result, nil, "no result")
  assert_true(err:find("failed to fetch slots", 1, true) ~= nil, "error kept")
  assert_equal(outcome, "rejected", "nothing was sent")
  lib_state.new_error = nil
  respond("evalsha", { 1 })
  assert_true(transport:eval(SCRIPT, KEYS, ARGS) ~= nil, "next call retries init")
  assert_equal(#lib_state.new_calls, 2, "failed client was not cached")
end)

test("after a failed client construction the next one starts at the next seed", function()
  reset()
  clock = clock + 100
  local transport = new_transport()
  lib_state.new_error = "failed to fetch slots: timeout"
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(lib_state.new_calls[1].serv_list[1].ip, "10.0.0.1", "first try: seed 1")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(lib_state.new_calls[2].serv_list[1].ip, "10.0.0.2", "second try: seed 2")
  assert_equal(#lib_state.new_calls[2].serv_list, 3, "every seed still listed")
  assert_equal(lib_state.new_calls[2].serv_list[3].ip, "10.0.0.1", "failed seed moved last")
  lib_state.new_error = nil
  respond("evalsha", { 1 })
  assert_true(transport:eval(SCRIPT, KEYS, ARGS) ~= nil, "third try succeeds")
  assert_equal(lib_state.new_calls[3].serv_list[1].ip, "10.0.0.3", "third try: seed 3")
end)

-- EVALSHA / EVAL -------------------------------------------------------------
test("EVALSHA first with numeric key count, keys, then args", function()
  reset()
  local transport = new_transport()
  respond("evalsha", { 1, 2, 3 })
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 5 })
  assert_equal(err, nil, "no error")
  assert_equal(outcome, nil, "no outcome on success")
  assert_equal(result[3], 3, "result returned unchanged")
  assert_equal(#lib_state.calls, 1, "one library call")
  local args = lib_state.calls[1].args
  assert_true(type(args[1]) == "string" and #args[1] == 40
    and args[1]:match("^[0-9a-f]+$") ~= nil, "sha1 hex")
  assert_equal(type(args[2]), "number", "numeric key count")
  assert_equal(args[2], 7, "key count")
  assert_equal(args[3], KEYS[1], "first key routes the call")
  assert_equal(args[9], KEYS[7], "last key")
  assert_equal(args[10], 0, "first argument")
  assert_equal(args[13], 300, "last argument")
  assert_equal(#args, 13, "nothing else sent")
  assert_equal(metric_calls[1].outcome, "success", "success metric")
end)

test("NOSCRIPT: exactly one EVAL with the same keys and args", function()
  reset()
  local transport = new_transport()
  respond("evalsha", nil, "NOSCRIPT No matching script. Please use EVAL.")
  respond("eval", { "ok" })
  local result, err = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(err, nil, "EVAL fallback succeeds")
  assert_equal(result[1], "ok", "EVAL result")
  assert_equal(#lib_state.calls, 2, "EVALSHA then EVAL")
  assert_equal(lib_state.calls[2].cmd, "eval", "fallback is EVAL")
  assert_equal(lib_state.calls[2].args[1], SCRIPT, "EVAL sends the script body")
  assert_equal(lib_state.calls[2].args[2], 7, "same key count")
  assert_equal(lib_state.calls[2].args[3], KEYS[1], "same keys")
  assert_equal(lib_state.calls[2].args[13], 300, "same args")
  assert_equal(#timers, 0, "NOSCRIPT schedules no slot refresh")
end)

test("NOSCRIPT then a failing EVAL returns the EVAL outcome, no third call", function()
  reset()
  local transport = new_transport()
  respond("evalsha", nil, "NOSCRIPT No matching script. Please use EVAL.")
  respond("eval", nil, "timeout")
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(result, nil, "no result")
  assert_equal(err, "timeout", "EVAL error")
  assert_equal(outcome, "ambiguous", "EVAL timeout is ambiguous")
  assert_equal(#lib_state.calls, 2, "never a third call")
end)

test("ambiguous outcomes are never re-sent", function()
  for _, err_text in ipairs({ "timeout", "closed", "connection reset by peer" }) do
    reset()
    local transport = new_transport()
    respond("evalsha", nil, err_text)
    local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
    assert_equal(result, nil, err_text .. " result")
    assert_equal(err, err_text, err_text .. " error kept")
    assert_equal(outcome, "ambiguous", err_text .. " outcome")
    assert_equal(#lib_state.calls, 1, err_text .. " sent once")
  end
end)

test("rejected and definite outcomes are never re-sent either", function()
  for _, err_text in ipairs({ "READONLY You can't write against a read only replica.",
      "ERR user_script:1: WR_V7_META_MISMATCH" }) do
    reset()
    local transport = new_transport()
    respond("evalsha", nil, err_text)
    transport:eval(SCRIPT, KEYS, ARGS)
    assert_equal(#lib_state.calls, 1, err_text .. " sent once")
  end
end)

-- Classification -------------------------------------------------------------
local CLASSIFICATION = {
  -- WR_V7_* codes: raised by the scripts before their first write (Redis 7
  -- and Redis 6 texts)
  { "ERR user_script:49: WR_V7_META_MISMATCH script: 0123abcd, on @user_script:49.", "definite" },
  { "ERR user_script:1: WR_V7_SEQUENCE_MISMATCH", "definite" },
  { "ERR Error running script (call to f_abc): @user_script:57: WR_V7_META_ARGUMENT_INVALID", "definite" },
  -- the script did not compile: nothing ran
  { "ERR Error compiling script (new function): user_script:1: '=' expected near 'x'", "definite" },
  -- runtime errors of a script that may already have written: ambiguous
  { "ERR Error running script (call to f_abc): @user_script:1: bad", "ambiguous" },
  { "ERR user_script:305: attempt to perform arithmetic on a nil value script: 0123abcd, on @user_script:305.", "ambiguous" },
  { "ERR user_script:1: Script attempted to access a non local key in a cluster node script: 0123abcd, on @user_script:1.", "ambiguous" },
  { "NOPERM User u has no permissions to run the 'hset' command script: 0123abcd, on @user_script:343.", "ambiguous" },
  { "WRONGTYPE Operation against a key holding the wrong kind of value script: 0123abcd, on @user_script:9.", "ambiguous" },
  { "WRONGTYPE Operation against a key holding the wrong kind of value", "ambiguous" },
  { "ERR value is not an integer or out of range", "ambiguous" },
  { "ERR WR_V7_SEQUENCE_MISMATCH", "ambiguous" },
  -- refused by Redis at the script's first write: nothing was written
  { "READONLY You can't write against a read only replica. script: 0123abcd, on @user_script:65.", "rejected" },
  { "NOREPLICAS Not enough good replicas to write. script: 0123abcd, on @user_script:65.", "write_quorum_unavailable" },
  -- the command itself was refused
  { "NOPERM this user has no permissions to run the 'evalsha' command", "rejected" },
  { "Cannot execute eval with keys in different slots for redis cluster", "definite" },
  { "Cannot execute eval: fewer keys than the keys number", "definite" },
  { "Cannot execute eval without keys number", "definite" },
  -- refused before the command ran
  { "READONLY You can't write against a read only replica.", "rejected" },
  { "CLUSTERDOWN The cluster is down", "rejected" },
  { "Cannot executing command, cluster status is failed!", "rejected" },
  { "LOADING Redis is loading the dataset in memory", "rejected" },
  { "TRYAGAIN Multiple keys request during rehashing of slot", "rejected" },
  { "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", "rejected" },
  { "failed to execute command, reaches maximum redirection attempts", "rejected" },
  { "nested asking redirection occurred, client cannot retry", "rejected" },
  { " cannot parse ask redirection host and port: msg is ASK 1 x", "rejected" },
  { "tried 3 times: timeout", "rejected" },
  { "tried 2 times: connection refused", "rejected" },
  { "failed to fetch slots: timeout;max_connection_timeout of 2000ms reached.", "rejected" },
  { "failed to fetch slots: cluster state: fail", "rejected" },
  { "not slots information present, nginx might have never successfully executed cluster(\"slots\")", "rejected" },
  { "serv_list is empty", "rejected" },
  { "failed to acquire the lock in initializing slot cache: timeout", "rejected" },
  { "NOAUTH Authentication required.", "rejected" },
  -- connection-level ERR replies: refused before the command ran
  { "ERR invalid password", "rejected" },
  { "ERR Client sent AUTH, but no password is set", "rejected" },
  { "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?", "rejected" },
  { "ERR max number of clients reached", "rejected" },
  { "WRONGPASS invalid username-password pair or user is disabled.", "rejected" },
  { "BUSY Redis is busy running a script.", "rejected" },
  -- write quorum
  { "NOREPLICAS Not enough good replicas to write.", "write_quorum_unavailable" },
  -- may have run, or unknown
  { "timeout", "ambiguous" },
  { "closed", "ambiguous" },
  { "connection reset by peer", "ambiguous" },
  { "broken pipe", "ambiguous" },
  { "OOM command not allowed when used memory > 'maxmemory'.", "ambiguous" },
  { "something nobody has seen before", "ambiguous" },
  { "", "ambiguous" },
}

test("classification table, unknown strings are ambiguous", function()
  for _, case in ipairs(CLASSIFICATION) do
    assert_equal(transport_module.classify(case[1]), case[2],
      "classify '" .. case[1] .. "'")
  end
  assert_equal(transport_module.classify(nil), "ambiguous", "nil error")
  assert_equal(transport_module.classify({}), "ambiguous", "non-string error")
end)

test("eval reports the classified outcome for every library error", function()
  for _, case in ipairs(CLASSIFICATION) do
    if case[1] ~= "" then
      reset()
      local transport = new_transport()
      respond("evalsha", nil, case[1])
      local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
      assert_equal(result, nil, "no result for " .. case[1])
      assert_equal(err, case[1], "error text kept")
      assert_equal(outcome, case[2], "outcome for " .. case[1])
      assert_equal(metric_calls[1].outcome, case[2], "metric for " .. case[1])
    end
  end
end)

test("nil result without an error is ambiguous", function()
  reset()
  local transport = new_transport()
  respond("evalsha", nil, nil)
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(result, nil, "no result")
  assert_true(type(err) == "string", "error text")
  assert_equal(outcome, "ambiguous", "empty reply is ambiguous")
end)

-- Same-slot check ------------------------------------------------------------
test("keys in different slots are refused locally as definite", function()
  reset()
  local transport = new_transport()
  local keys = { "wr:v7:{aaaa}:queue", "wr:v7:{bbbb}:leases" }
  local result, err, outcome = transport:eval(SCRIPT, keys, ARGS)
  assert_equal(result, nil, "no result")
  assert_true(type(err) == "string" and err:find("slot", 1, true) ~= nil,
    "slot error")
  assert_equal(outcome, "definite", "programming error is definite")
  assert_equal(#lib_state.calls, 0, "nothing sent")
  assert_equal(#lib_state.new_calls, 0, "no client needed to refuse")
end)

test("keys without hash tags in one slot are accepted; empty keys refused", function()
  reset()
  local transport = new_transport()
  respond("evalsha", { 1 })
  assert_true(transport:eval(SCRIPT, { "same", "same" }, {}) ~= nil,
    "identical keys share a slot")
  local result, _, outcome = transport:eval(SCRIPT, {}, {})
  assert_equal(result, nil, "zero keys refused")
  assert_equal(outcome, "definite", "zero keys is a programming error")
  local bad, _, bad_outcome = transport:eval(SCRIPT, { 7 }, {})
  assert_equal(bad, nil, "non-string key refused")
  assert_equal(bad_outcome, "definite", "non-string key outcome")
end)

-- Per-call deadline (fix round 1, item 1) ------------------------------------
test("deadline_ms below redis_timeout bounds this call's library timeouts", function()
  reset()
  clock = clock + 100
  local transport = new_transport({ redis_timeout = 2000 })
  respond("evalsha", { 1 })
  assert_true(transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 300 }) ~= nil,
    "eval succeeds")
  local seen = lib_state.calls[1].client.config
  assert_equal(seen.connect_timeout, 300,
    "connect timeout of this call below the cap")
  assert_equal(seen.send_timeout, 300, "send timeout of this call")
  assert_equal(seen.read_timeout, 300, "read timeout of this call")
  assert_equal(seen.max_connection_timeout, 300, "inline refresh walk bound")
  assert_true(seen.refresh_lock_timeout ~= nil
    and seen.refresh_lock_timeout <= 0.3, "refresh lock wait bounded by the call")
  assert_equal(seen.serv_list, lib_state.new_calls[1].serv_list,
    "the view shares the cached client's seed list")
  assert_equal(seen.name, lib_state.new_calls[1].name, "same library name")
  local shared = lib_state.new_calls[1]
  assert_equal(shared.connect_timeout, 500, "shared client connect cap not mutated by call view")
  assert_equal(shared.read_timeout, 2000, "shared read timeout not mutated")
  assert_equal(shared.max_connection_timeout, 2000, "shared walk bound not mutated")

  respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(lib_state.calls[2].client.config.read_timeout, 2000,
    "a call without a deadline uses redis_timeout")
  respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 5000 })
  assert_equal(lib_state.calls[3].client.config.read_timeout, 2000,
    "a deadline above redis_timeout never extends it")
  respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 0 })
  assert_equal(lib_state.calls[4].client.config.read_timeout, 1,
    "an exhausted deadline is clamped to 1 ms, never 0 (no timeout)")
  assert_equal(#lib_state.new_calls, 1, "one cached library client")

  respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 800 })
  local wide = lib_state.calls[#lib_state.calls].client.config
  assert_equal(wide.read_timeout, 800, "per-call view read timeout 800")
  assert_equal(wide.connect_timeout, 500,
    "per-call view caps connect at 500 when the call timeout is 800")

  respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(lib_state.calls[#lib_state.calls].client.config.connect_timeout, 500,
    "full redis_timeout still caps connect at 500 ms")
end)

test("NOSCRIPT fallback EVAL keeps the same per-call timeouts", function()
  reset()
  clock = clock + 100
  local transport = new_transport({ redis_timeout = 2000 })
  respond("evalsha", nil, "NOSCRIPT No matching script.")
  respond("eval", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 400 })
  assert_equal(lib_state.calls[2].cmd, "eval", "fallback EVAL")
  assert_equal(lib_state.calls[2].client.config.read_timeout, 400,
    "fallback uses the call's timeout")
end)

-- Slot refresh after timeouts (D8) -------------------------------------------
test("timeout schedules one zero-delay refresh, throttled and single-flight", function()
  reset()
  local transport = new_transport()
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 1, "one refresh scheduled")
  assert_equal(timers[1].delay, 0, "zero-delay timer: no delay for the caller")
  assert_equal(lib_state.refresh_calls, 0, "refresh not run inside the call")

  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 1, "pending refresh is not duplicated")

  assert_equal(run_timers(), 1, "timer ran")
  assert_equal(lib_state.refresh_calls, 1, "library refresh_slots called")
  assert_equal(lib_state.refresh_serv_first, "10.0.0.2",
    "refresh walk starts at the next seed")
  -- 2000 ms per step x (3 seeds + 1)
  assert_equal(lib_state.refresh_walk_bound, 8000,
    "background refresh walk budget is per-step timeout x (seeds + 1)")
  assert_equal(lib_state.new_calls[1].max_connection_timeout, 2000,
    "shared client walk bound untouched by the refresh")

  respond("evalsha", nil, "tried 3 times: timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 0, "throttled inside the minimum interval")

  clock = clock + transport_module.REFRESH_MIN_INTERVAL + 0.01
  respond("evalsha", nil, "tried 3 times: timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 1, "after the interval a refresh is scheduled again")
  run_timers()
  assert_equal(lib_state.refresh_calls, 2, "second refresh")
  assert_equal(lib_state.refresh_serv_first, "10.0.0.3",
    "walk start rotates on every forced refresh")
end)

test("non-timeout errors do not schedule a refresh", function()
  for _, err_text in ipairs({ "closed", "READONLY x", "ERR user_script:1: x",
      "NOREPLICAS Not enough good replicas to write.",
      "failed to acquire the lock in initializing slot cache: timeout" }) do
    reset()
    clock = clock + 100
    local transport = new_transport()
    respond("evalsha", nil, err_text)
    transport:eval(SCRIPT, KEYS, ARGS)
    assert_equal(#timers, 0, "no refresh for " .. err_text)
  end
end)

test("an older refresh timer does not clear a replacement timer's inflight flag", function()
  reset()
  clock = clock + 100
  local transport = new_transport()
  local delayed = {}
  local original_at = ngx.timer.at
  ngx.timer.at = function(delay, callback, ...)
    delayed[#delayed + 1] = { callback = callback, args = { ... } }
    return true
  end
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#delayed, 1, "first refresh scheduled")
  clock = clock + transport_module.REFRESH_INFLIGHT_STALE + 0.01
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#delayed, 2, "stale in-flight allows a replacement refresh")
  delayed[1].callback(false, unpack(delayed[1].args))
  assert_true(lib_state.refresh_calls >= 1, "stale callback may run the refresh")
  clock = clock + transport_module.REFRESH_MIN_INTERVAL + 0.01
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#delayed, 2,
    "replacement inflight still blocks a third schedule")
  local calls_after_stale = lib_state.refresh_calls
  delayed[2].callback(false, unpack(delayed[2].args))
  assert_equal(lib_state.refresh_calls, calls_after_stale + 1,
    "replacement refresh runs")
  ngx.timer.at = original_at
end)

test("background refresh never writes the shared config, even when timers overlap", function()
  reset()
  clock = clock + 100
  local transport = new_transport()
  local delayed = {}
  local original_at = ngx.timer.at
  ngx.timer.at = function(delay, callback, ...)
    delayed[#delayed + 1] = { callback = callback, args = { ... } }
    return true
  end
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  clock = clock + transport_module.REFRESH_INFLIGHT_STALE + 0.01
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  ngx.timer.at = original_at
  assert_equal(#delayed, 2, "two overlapping refresh timers")
  local shared = lib_state.new_calls[1]
  local seen_shared, seen_walk = {}, {}
  local depth = 0
  lib_state.refresh_hook = function(view)
    depth = depth + 1
    seen_shared[#seen_shared + 1] = shared.max_connection_timeout
    seen_walk[#seen_walk + 1] = view.config.max_connection_timeout
    assert_true(view.config ~= shared, "refresh runs on a per-call view")
    if depth == 1 then
      -- the first walk yields; the second timer starts meanwhile
      delayed[2].callback(false, unpack(delayed[2].args))
      seen_shared[#seen_shared + 1] = shared.max_connection_timeout
    end
  end
  delayed[1].callback(false, unpack(delayed[1].args))
  lib_state.refresh_hook = nil
  assert_equal(#seen_walk, 2, "both walks ran")
  assert_equal(seen_walk[1], 8000, "first walk budget")
  assert_equal(seen_walk[2], 8000, "second walk budget")
  assert_equal(seen_shared[1], 2000, "shared bound during the first walk")
  assert_equal(seen_shared[2], 2000, "shared bound during the second walk")
  assert_equal(seen_shared[3], 2000, "shared bound after the nested walk")
  assert_equal(shared.max_connection_timeout, 2000, "shared bound afterwards")
end)

test("only the background refresh view declines failed single-flight results", function()
  reset()
  clock = clock + 100
  local transport = new_transport()
  local delayed = {}
  local original_at = ngx.timer.at
  ngx.timer.at = function(delay, callback, ...)
    delayed[#delayed + 1] = { callback = callback, args = { ... } }
    return true
  end
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  ngx.timer.at = original_at
  local shared = lib_state.new_calls[1]
  local seen
  lib_state.refresh_hook = function(view) seen = view.config.refresh_reuse_failed end
  delayed[1].callback(false, unpack(delayed[1].args))
  lib_state.refresh_hook = nil
  assert_equal(seen, false, "background view sets refresh_reuse_failed=false")
  assert_equal(shared.refresh_reuse_failed, nil, "shared config keeps the default")
end)

test("an accepted timer that never runs does not block refreshes for ever", function()
  reset()
  clock = clock + 100
  local transport = new_transport()
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 1, "refresh scheduled")
  timers = {} -- accepted by OpenResty, never run (running-timer limit)

  clock = clock + transport_module.REFRESH_MIN_INTERVAL + 0.01
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 0, "a young in-flight refresh is still honoured")

  clock = clock + transport_module.REFRESH_INFLIGHT_STALE + 0.01
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 1, "a stale in-flight flag is ignored")
  run_timers()
  assert_equal(lib_state.refresh_calls, 1, "the new refresh runs")
end)

test("a failing timer setup never fails the request", function()
  reset()
  clock = clock + 100
  local transport = new_transport()
  local original = ngx.timer.at
  ngx.timer.at = function() return nil, "too many pending timers" end
  respond("evalsha", nil, "timeout")
  local _, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  ngx.timer.at = original
  assert_equal(err, "timeout", "original error kept")
  assert_equal(outcome, "ambiguous", "original outcome kept")
  clock = clock + 0.001
  respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 1, "a failed schedule does not leave the flight stuck")
end)

-- Identity -------------------------------------------------------------------
test("background identity is pure and keyed by secret reference", function()
  local conf = base_conf()
  local first = assert(identity.background_identity(conf))
  local second = assert(identity.background_identity(base_conf()))
  assert_equal(first.transport_digest, second.transport_digest, "deterministic")
  assert_equal(#first.transport_digest, 32, "md5 hex transport digest")
  assert_equal(#first.runtime_digest, 32, "md5 hex runtime digest")
  local timed = assert(identity.background_identity(base_conf({ redis_timeout = 900 })))
  assert_equal(timed.transport_digest, first.transport_digest,
    "timeout is runtime, not transport")
  assert_true(timed.runtime_digest ~= first.runtime_digest, "runtime digest moves")
  local ref_a = base_conf({ redis_password = "value-a" })
  ref_a["$refs"] = { redis = { password = "{vault://env/x}" } }
  local ref_b = base_conf({ redis_password = "value-b" })
  ref_b["$refs"] = { redis = { password = "{vault://env/x}" } }
  assert_equal(assert(identity.background_identity(ref_a)).transport_digest,
    assert(identity.background_identity(ref_b)).transport_digest,
    "a referenced secret is identified by its reference")
  local unresolved = base_conf()
  unresolved.redis_password = nil
  unresolved["$refs"] = { redis = { password = "{vault://env/x}" } }
  assert_true(identity.background_identity(unresolved) ~= nil,
    "background identity works before the reference resolves")
  assert_equal(identity.timeout_ms(base_conf({ redis_timeout = 1234 })), 1234,
    "timeout_ms")
  assert_equal(identity.timeout_ms(base_conf({ redis_timeout = nil })), 2000,
    "timeout_ms default")
end)

test("deprecated fields are accepted and do not change the client", function()
  reset()
  transport_module._reset_worker_state()
  local first = assert(transport_module.new(base_conf()))
  local second = assert(transport_module.new(base_conf({
    redis_cluster_topology_ttl = 300,
    redis_cluster_worker_cache_max_entries = 64,
    redis_cluster_script_cache_max_nodes = 4096,
    redis_cluster_script_cache_max_entries = 256,
  })))
  respond("evalsha", { 1 })
  respond("evalsha", { 1 })
  first:eval(SCRIPT, KEYS, ARGS)
  second:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#lib_state.new_calls, 1, "deprecated no-op fields share the client")
end)

-- Standalone transport --------------------------------------------
-- Same interface and outcomes as Cluster, on resty.redis with pooled
-- connections. The fake records every socket call.
local redis_state = { calls = {}, responses = {}, reused = 0, connect_err = nil }

local function redis_respond(cmd, res, err)
  redis_state.responses[#redis_state.responses + 1] = {
    cmd = cmd, res = res, err = err,
  }
end

local function redis_next(cmd, ...)
  redis_state.calls[#redis_state.calls + 1] = { cmd = cmd, args = { ... } }
  local queue = redis_state.responses
  if #queue == 0 then fail("unexpected resty.redis " .. cmd) end
  local response = table.remove(queue, 1)
  assert_equal(response.cmd, cmd, "resty.redis command order")
  clock = clock + (redis_state.cost and redis_state.cost[cmd] or 0)
  return response.res, response.err
end

local FakeRedis = {}
FakeRedis.__index = FakeRedis
function FakeRedis:set_timeouts(connect, send, read)
  redis_state.calls[#redis_state.calls + 1] = { cmd = "set_timeouts",
    args = { connect, send, read } }
end
function FakeRedis:connect(host, port, opts)
  redis_state.calls[#redis_state.calls + 1] = { cmd = "connect",
    args = { host, port, opts } }
  clock = clock + (redis_state.cost and redis_state.cost.connect or 0)
  if redis_state.connect_err then return nil, redis_state.connect_err end
  return 1
end
function FakeRedis:get_reused_times() return redis_state.reused end
function FakeRedis:auth(...) return redis_next("auth", ...) end
function FakeRedis:select(...) return redis_next("select", ...) end
function FakeRedis:evalsha(...) return redis_next("evalsha", ...) end
function FakeRedis:eval(...) return redis_next("eval", ...) end
function FakeRedis:set_keepalive(idle, size)
  redis_state.calls[#redis_state.calls + 1] = { cmd = "set_keepalive",
    args = { idle, size } }
  return 1
end
function FakeRedis:close()
  redis_state.calls[#redis_state.calls + 1] = { cmd = "close", args = {} }
  return 1
end
package.loaded["resty.redis"] = {
  new = function() return setmetatable({}, FakeRedis) end,
}

-- Override value that removes the field (pairs() skips nil values).
local NONE = {}
local function standalone_conf(overrides)
  local conf = {
    strategy = "redis",
    redis_mode = "standalone",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    redis_host = "Redis.Local",
    redis_port = 6390,
    redis_password = "standalone-secret",
    redis_timeout = 2000,
    redis_pool_size = 30,
    redis_pool_backlog = 0,
    redis_keepalive_timeout = 45000,
  }
  for key, value in pairs(overrides or {}) do
    if value == NONE then value = nil end
    conf[key] = value
  end
  return nest_redis_config(conf)
end

local function standalone_reset()
  reset()
  redis_state.calls = {}
  redis_state.responses = {}
  redis_state.reused = 0
  redis_state.connect_err = nil
  redis_state.cost = nil
end

local function new_standalone(overrides)
  transport_module._reset_worker_state()
  local transport, err = transport_module.new(standalone_conf(overrides))
  assert_true(transport ~= nil, "standalone transport constructs: " .. tostring(err))
  return transport
end

local function cmds()
  local out = {}
  for index, call in ipairs(redis_state.calls) do out[index] = call.cmd end
  return table.concat(out, ",")
end

local function find_call(cmd)
  for _, call in ipairs(redis_state.calls) do
    if call.cmd == cmd then return call end
  end
end

test("standalone: new performs no I/O and exposes the same identity fields", function()
  standalone_reset()
  local transport = new_standalone()
  assert_equal(#redis_state.calls, 0, "no socket at construction")
  assert_equal(transport.mode, "standalone", "mode")
  assert_equal(transport.timeout_ms, 2000, "timeout_ms")
  assert_true(type(transport.cache_key) == "string"
    and transport.cache_key:match("^[0-9a-f]+$") ~= nil
    and #transport.cache_key >= 16, "cache_key is opaque hex")
  assert_equal(transport.cache_key, identity.cache_key(standalone_conf()),
    "cache_key comes from redis_identity")
  assert_true(transport.cache_key ~= identity.cache_key(standalone_conf({ redis_database = 2 })),
    "database is part of the identity")
  assert_true(transport.cache_key ~= identity.cache_key(standalone_conf({ redis_port = 6391 })),
    "endpoint is part of the identity")
  assert_true(not transport.cache_key:find("standalone-secret", 1, true),
    "cache_key excludes the secret")
  assert_equal(transport_module.new(base_conf()).mode, "cluster", "cluster mode")
end)

test("standalone: new rejects invalid configuration", function()
  local cases = {
    { redis_host = NONE },
    { redis_host = "a b" },
    { redis_port = 0 },
    { redis_database = -1 },
    { redis_database = 1.5 },
    { redis_timeout = 0 },
    { redis_pool_size = 0 },
    { redis_mode = "sentinel" },
  }
  for index, overrides in ipairs(cases) do
    transport_module._reset_worker_state()
    local transport, err = transport_module.new(standalone_conf(overrides))
    assert_equal(transport, nil, "invalid standalone config " .. index)
    assert_true(type(err) == "string", "error " .. index)
  end
  assert_true(transport_module.new(standalone_conf({ redis_password = NONE })) ~= nil,
    "a password is optional on standalone")
end)

test("standalone: fresh connection authenticates, selects, EVALSHA, keepalive", function()
  standalone_reset()
  local transport = new_standalone({ redis_username = "svc", redis_database = 3,
    redis_ssl = true, redis_ssl_verify = true, redis_server_name = "redis.tls" })
  redis_respond("auth", "OK")
  redis_respond("select", "OK")
  redis_respond("evalsha", { 1, 2, 3 })
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_true(type(result) == "table" and result[3] == 3, "result passes through")
  assert_equal(err, nil, "no error")
  assert_equal(outcome, nil, "no outcome on success")
  assert_equal(cmds(), "set_timeouts,connect,auth,select,evalsha,set_keepalive",
    "call order")
  local timeouts = find_call("set_timeouts").args
  assert_equal(timeouts[1], 500, "connect capped at 500 ms")
  assert_equal(timeouts[2], 2000, "send timeout")
  assert_equal(timeouts[3], 2000, "read timeout")
  local connect = find_call("connect").args
  assert_equal(connect[1], "redis.local", "normalised host")
  assert_equal(connect[2], 6390, "port")
  local opts = connect[3]
  assert_equal(opts.pool_size, 30, "pool size")
  assert_equal(opts.backlog, 30, "backlog defaults to the pool size")
  assert_equal(opts.ssl, true, "tls")
  assert_equal(opts.ssl_verify, true, "verify")
  assert_equal(opts.server_name, "redis.tls", "sni")
  assert_true(type(opts.pool) == "string" and opts.pool:find(transport.client_key, 1, true),
    "pool name carries the credential-bound client identity")
  assert_true(not opts.pool:find("standalone-secret", 1, true), "pool name has no secret")
  local auth = find_call("auth").args
  assert_equal(auth[1], "svc", "username")
  assert_equal(auth[2], "standalone-secret", "password")
  assert_equal(find_call("select").args[1], 3, "database")
  local evalsha = find_call("evalsha").args
  assert_equal(#evalsha, 2 + #KEYS + #ARGS, "sha, numkeys, keys, args")
  assert_equal(evalsha[2], #KEYS, "numeric key count")
  assert_equal(evalsha[3], KEYS[1], "first key")
  assert_equal(evalsha[2 + #KEYS + 1], ARGS[1], "first arg")
  local keepalive = find_call("set_keepalive").args
  assert_equal(keepalive[1], 45000, "keepalive idle")
  assert_equal(keepalive[2], 30, "keepalive pool size")
  assert_equal(metric_calls[#metric_calls].outcome, "success", "metric")
end)

test("standalone: a reused connection skips AUTH and SELECT; no password, no AUTH", function()
  standalone_reset()
  local transport = new_standalone({ redis_database = 3 })
  redis_state.reused = 2
  redis_respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(cmds(), "set_timeouts,connect,evalsha,set_keepalive", "reused")
  standalone_reset()
  transport = new_standalone({ redis_password = NONE })
  redis_respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(cmds(), "set_timeouts,connect,evalsha,set_keepalive",
    "no password and database 0: no AUTH, no SELECT")
  standalone_reset()
  transport = new_standalone()
  redis_respond("auth", "OK")
  redis_respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#find_call("auth").args, 1, "password-only AUTH without a username")
end)

test("standalone: NOSCRIPT sends exactly one EVAL with the same keys and args", function()
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  redis_respond("evalsha", false, "NOSCRIPT No matching script. Please use EVAL.")
  redis_respond("eval", { 7 })
  local result = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(result[1], 7, "EVAL result")
  local eval = find_call("eval").args
  assert_equal(eval[1], SCRIPT, "script body")
  assert_equal(#eval, 2 + #KEYS + #ARGS, "same argument count")
  assert_equal(eval[3], KEYS[1], "same keys")
  assert_equal(cmds(), "set_timeouts,connect,evalsha,eval,set_keepalive", "order")
end)

test("standalone: connect and AUTH failures are rejected, never sent", function()
  standalone_reset()
  local transport = new_standalone()
  redis_state.connect_err = "connection refused"
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(result, nil, "no result")
  assert_equal(err, "Redis connect failed: connection refused",
    "connect failures carry an anchored, classifiable prefix")
  assert_equal(outcome, "rejected", "connect failure is rejected")
  assert_equal(find_call("evalsha"), nil, "nothing sent")
  assert_equal(metric_calls[#metric_calls].outcome, "rejected", "metric")

  for _, case in ipairs({
    { false, "WRONGPASS invalid username-password pair or user is disabled." },
    { false, "ERR invalid password" },
    { nil, "timeout" },
    { nil, "closed" },
  }) do
    standalone_reset()
    transport = new_standalone()
    redis_respond("auth", case[1], case[2])
    result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
    assert_equal(outcome, "rejected", "AUTH failure is rejected: " .. case[2])
    assert_equal(find_call("evalsha"), nil, "script not sent: " .. case[2])
    assert_true(find_call("close") ~= nil, "connection closed: " .. case[2])
    assert_equal(find_call("set_keepalive"), nil, "not pooled: " .. case[2])
  end

  standalone_reset()
  transport = new_standalone({ redis_database = 2 })
  redis_respond("auth", "OK")
  redis_respond("select", false, "ERR DB index is out of range")
  result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(outcome, "rejected", "SELECT failure is rejected")
  assert_equal(find_call("evalsha"), nil, "script not sent after SELECT failure")
end)

test("standalone: socket error after send is ambiguous, closed, never re-sent", function()
  for _, text in ipairs({ "timeout", "closed", "connection reset by peer" }) do
    standalone_reset()
    local transport = new_standalone({ redis_password = NONE })
    redis_respond("evalsha", nil, text)
    local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
    assert_equal(result, nil, "no result")
    assert_equal(err, text, "error text")
    assert_equal(outcome, "ambiguous", text .. " is ambiguous")
    assert_equal(cmds(), "set_timeouts,connect,evalsha,close", "closed, one send: " .. text)
  end
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  redis_respond("evalsha", false, "NOSCRIPT No matching script.")
  redis_respond("eval", nil, "timeout")
  local _, _, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(outcome, "ambiguous", "EVAL timeout after NOSCRIPT is ambiguous")
  assert_equal(cmds(), "set_timeouts,connect,evalsha,eval,close", "no third send")
end)

test("standalone: error replies use the Cluster classification table", function()
  local cases = {
    { "ERR Error running script (call to f_x): oops", "ambiguous" },
    { "ERR user_script:12: attempt to compare nil with number script: ab, on @user_script:12.", "ambiguous" },
    { "ERR user_script:49: WR_V7_META_MISMATCH script: ab, on @user_script:49.", "definite" },
    { "WRONGTYPE Operation against a key", "ambiguous" },
    { "READONLY You can't write against a read only replica.", "rejected" },
    { "LOADING Redis is loading the dataset in memory", "rejected" },
    { "BUSY Redis is busy running a script.", "rejected" },
    { "MASTERDOWN Link with MASTER is down", "rejected" },
    { "NOREPLICAS Not enough good replicas to write.", "write_quorum_unavailable" },
    { "CLUSTERDOWN The cluster is down", "rejected" },
    { "OOM command not allowed", "ambiguous" },
  }
  for _, case in ipairs(cases) do
    standalone_reset()
    local transport = new_standalone({ redis_password = NONE })
    redis_respond("evalsha", false, case[1])
    local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
    assert_equal(result, nil, "no result: " .. case[1])
    assert_equal(err, case[1], "error text: " .. case[1])
    assert_equal(outcome, case[2], "outcome: " .. case[1])
    assert_equal(outcome, transport_module.classify(case[1]), "same table: " .. case[1])
    assert_true(find_call("set_keepalive") ~= nil,
      "a reply error leaves the connection usable: " .. case[1])
    assert_equal(#redis_state.responses, 0, "never re-sent: " .. case[1])
  end
end)

test("standalone: nil result without error is ambiguous; null reply passes", function()
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  redis_respond("evalsha", nil, nil)
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(result, nil, "nil")
  assert_true(type(err) == "string", "error text")
  assert_equal(outcome, "ambiguous", "ambiguous")
  assert_true(find_call("close") ~= nil, "closed")
  standalone_reset()
  transport = new_standalone({ redis_password = NONE })
  redis_respond("evalsha", ngx.null)
  result = transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(result, ngx.null, "a null bulk reply is a result")
end)

test("standalone: deadline_ms bounds every socket timeout of the call", function()
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  redis_respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 300 })
  local timeouts = find_call("set_timeouts").args
  assert_equal(timeouts[1], 300, "connect")
  assert_equal(timeouts[2], 300, "send")
  assert_equal(timeouts[3], 300, "read")
  standalone_reset()
  redis_respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 0 })
  assert_equal(find_call("set_timeouts").args[3], 1, "clamped to 1 ms")
  standalone_reset()
  redis_respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 9000 })
  assert_equal(find_call("set_timeouts").args[3], 2000, "never extended")
  assert_equal(find_call("set_timeouts").args[1], 500, "connect cap")
end)

-- Each step gets what is left of the call's deadline (seconds of fake clock
-- per command in redis_state.cost); nothing is sent once it has passed.
local function timeouts_before(cmd)
  local last
  for _, call in ipairs(redis_state.calls) do
    if call.cmd == "set_timeouts" then last = call.args end
    if call.cmd == cmd then return last end
  end
end

test("standalone: deadline re-computed before every step", function()
  standalone_reset()
  local transport = new_standalone({ redis_database = 3 })
  redis_state.cost = { connect = 0.1, auth = 0.05, select = 0.05,
    evalsha = 0.04 }
  redis_respond("auth", "OK")
  redis_respond("select", "OK")
  redis_respond("evalsha", false, "NOSCRIPT No matching script.")
  redis_respond("eval", { 1 })
  local result = transport:eval(SCRIPT, KEYS, ARGS, { deadline_ms = 300 })
  assert_equal(result and result[1], 1, "script ran")
  local t = timeouts_before("connect")
  assert_equal(t[1] .. "/" .. t[2] .. "/" .. t[3], "300/300/300", "connect")
  assert_equal(timeouts_before("auth")[3], 200, "AUTH gets the rest")
  assert_equal(timeouts_before("select")[3], 150, "SELECT gets the rest")
  assert_equal(timeouts_before("evalsha")[3], 100, "EVALSHA gets the rest")
  assert_equal(timeouts_before("eval")[3], 60, "EVAL gets the rest")

  -- without deadline_ms the budget is redis_timeout from the call start;
  -- the connect cap stays 500 ms
  standalone_reset()
  transport = new_standalone({ redis_password = NONE })
  redis_state.cost = { connect = 0.4 }
  redis_respond("evalsha", { 1 })
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(timeouts_before("connect")[1], 500, "connect cap")
  assert_equal(timeouts_before("evalsha")[3], 1600, "EVALSHA gets the rest")
end)

test("standalone: deadline miss before EVALSHA returns a clean connection to the pool", function()
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  redis_state.cost = { connect = 0.3 }
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS,
    { deadline_ms = 300 })
  assert_equal(result, nil, "no result")
  assert_equal(outcome, "rejected", "rejected")
  assert_equal(err, "Redis operation deadline exceeded", "deadline error")
  assert_equal(cmds(), "set_timeouts,connect,set_keepalive",
    "nothing sent: pooled, not closed")
end)

test("standalone: one command's send and read share one remaining budget", function()
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  -- resty.redis keeps its socket in _sock and sends then reads inside one
  -- evalsha call; the fake socket advances the clock on send and records the
  -- read timeout in force when the read starts.
  local read_timeout, sock_timeouts = nil, nil
  local sock = {}
  function sock:settimeouts(c, s, r) sock_timeouts = { c, s, r } end
  function sock:send() clock = clock + 0.08; return 1 end
  function sock:receive()
    read_timeout = sock_timeouts and sock_timeouts[3]
    clock = clock + (read_timeout or 100) / 1000
    return nil, "timeout"
  end
  local original_evalsha = FakeRedis.evalsha
  local original_new = package.loaded["resty.redis"].new
  package.loaded["resty.redis"].new = function()
    local red = setmetatable({}, FakeRedis)
    red._sock = sock
    return red
  end
  function FakeRedis:evalsha()
    sock_timeouts = { 100, 100, 100 }  -- what standalone_budget applied
    local ok = self._sock:send("req")
    if not ok then return nil, "send failed" end
    local line, err = self._sock:receive("*l")
    if not line then return nil, err end
    return { 1 }
  end
  local started = clock
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS,
    { deadline_ms = 100 })
  FakeRedis.evalsha = original_evalsha
  package.loaded["resty.redis"].new = original_new
  assert_equal(result, nil, "no result")
  assert_equal(outcome, "ambiguous", "spent after the send: ambiguous")
  assert_equal(read_timeout, 20, "the read gets the remainder, not the budget")
  assert_true(clock - started <= 0.1 + 1e-9,
    "send plus read stay inside the 100 ms budget: " .. (clock - started))
end)

test("standalone: no script is sent after the deadline", function()
  -- setup consumed the deadline: rejected, nothing sent. Closed while setup
  -- is unfinished; pooled once setup completed (clean connection).
  for _, case in ipairs({
      { cost = { connect = 0.3 }, responses = {}, sent = "set_timeouts,connect,close" },
      { cost = { auth = 0.3 }, responses = { "auth" },
        sent = "set_timeouts,connect,auth,close" },
      { cost = { select = 0.3 }, responses = { "select" }, password = NONE,
        sent = "set_timeouts,connect,select,set_keepalive" },
  }) do
    standalone_reset()
    local transport = new_standalone({ redis_database = 1,
      redis_password = case.password })
    redis_state.cost = case.cost
    for _, cmd in ipairs(case.responses) do redis_respond(cmd, "OK") end
    local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS,
      { deadline_ms = 300 })
    assert_equal(result, nil, "no result: " .. case.sent)
    assert_equal(outcome, "rejected", "rejected: " .. case.sent)
    assert_equal(err, "Redis operation deadline exceeded", "error: " .. case.sent)
    assert_equal(find_call("evalsha"), nil, "script not sent: " .. case.sent)
    assert_equal(cmds(), case.sent, "steps: " .. case.sent)
  end

  -- NOSCRIPT reply after the deadline: EVAL is not sent; the script did
  -- not run and the connection is in a clean state
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  redis_state.cost = { evalsha = 0.3 }
  redis_respond("evalsha", false, "NOSCRIPT No matching script.")
  local result, err, outcome = transport:eval(SCRIPT, KEYS, ARGS,
    { deadline_ms = 300 })
  assert_equal(result, nil, "no result after NOSCRIPT")
  assert_equal(outcome, "rejected", "NOSCRIPT past deadline is rejected")
  assert_equal(err, "Redis operation deadline exceeded", "deadline error")
  assert_equal(find_call("eval"), nil, "EVAL not sent after the deadline")
  assert_true(find_call("set_keepalive") ~= nil, "clean connection pooled")
end)

-- Username and server name may contain NUL (the schema does not exclude
-- it). With NUL-joined fields, A's username can carry B's secret
-- fingerprint and B's server name A's, so the two serialize to the same
-- bytes. Length-prefixed fields keep them apart (fix round 1, finding 2).
test("identities: field values cannot shift across field boundaries", function()
  local function colliding(base, fingerprint)
    local a = base({ redis_password = "secret-a",
      redis_username = "u\0" .. fingerprint("secret-b") .. "\0tcp\0noverify\0X" })
    local b = base({ redis_password = "secret-b", redis_username = "u",
      redis_server_name = "X\0" .. fingerprint("secret-a") .. "\0tcp\0noverify\0" })
    return a, b
  end
  local function transport_fp(password)
    return identity.digest("waiting-room.cluster.secret\0" .. password)
  end
  local function background_fp(password)
    return identity.digest(
      "waiting-room.cluster.background-secret-literal\0" .. password)
  end
  for _, mode in ipairs({ { "cluster", base_conf }, { "standalone", standalone_conf } }) do
    local a, b = colliding(mode[2], transport_fp)
    assert_true(identity.cache_key(a) ~= identity.cache_key(b),
      mode[1] .. " cache keys differ")
    assert_true(identity.client_key(a, identity.validate(a))
      ~= identity.client_key(b, identity.validate(b)),
      mode[1] .. " client keys (pool names) differ")
    a, b = colliding(mode[2], background_fp)
    assert_true(identity.background_identity(a).transport_digest
      ~= identity.background_identity(b).transport_digest,
      mode[1] .. " background transport identities differ")
  end
end)

test("standalone: key validation matches Cluster (one slot, non-empty)", function()
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  local _, _, outcome = transport:eval(SCRIPT, { "a", "b" }, ARGS)
  assert_equal(outcome, "definite", "keys in different slots")
  _, _, outcome = transport:eval(SCRIPT, {}, ARGS)
  assert_equal(outcome, "definite", "no keys")
  _, _, outcome = transport:eval("", KEYS, ARGS)
  assert_equal(outcome, "definite", "no script")
  assert_equal(#redis_state.calls, 0, "nothing sent")
end)

test("standalone: timeouts never schedule a Cluster slot refresh", function()
  standalone_reset()
  local transport = new_standalone({ redis_password = NONE })
  redis_respond("evalsha", nil, "timeout")
  transport:eval(SCRIPT, KEYS, ARGS)
  assert_equal(#timers, 0, "no refresh timer")
  assert_equal(#lib_state.new_calls, 0, "the Cluster library is never used")
end)

test("standalone: background identity is pure, distinct from Cluster", function()
  local first = assert(identity.background_identity(standalone_conf()))
  assert_equal(#first.transport_digest, 32, "md5 hex transport digest")
  assert_equal(#first.runtime_digest, 32, "md5 hex runtime digest")
  local other_db = assert(identity.background_identity(standalone_conf({ redis_database = 4 })))
  assert_true(other_db.transport_digest ~= first.transport_digest, "database moves the digest")
  local cluster = assert(identity.background_identity(base_conf()))
  assert_true(cluster.transport_digest ~= first.transport_digest, "distinct from Cluster")
  local open = assert(identity.background_identity(standalone_conf({ redis_password = NONE })))
  assert_true(open.transport_digest ~= first.transport_digest, "no-auth Redis is identified")
  local unresolved = standalone_conf()
  unresolved.redis_password = nil
  unresolved["$refs"] = { redis = { password = "{vault://env/x}" } }
  local by_ref = assert(identity.background_identity(unresolved))
  assert_true(by_ref.transport_digest ~= open.transport_digest,
    "an unresolved reference is not mistaken for no password")
end)

print("redis_transport_contract: " .. passed .. " tests passed")
