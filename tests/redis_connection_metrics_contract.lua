-- Bounded Redis connection metrics contract.
--
-- Run from the plugin directory:
--   luajit tests/redis_connection_metrics_contract.lua

local values = {}
local logs = {}

local metrics_dict = {}

function metrics_dict:incr(key, value, initial)
  if values[key] == nil then
    values[key] = initial or 0
  end
  values[key] = values[key] + (value or 1)
  return values[key]
end

function metrics_dict:set(key, value)
  values[key] = value
  return true
end

_G.ngx = {
  DEBUG = "DEBUG",
  WARN = "WARN",
  INFO = "INFO",
  ctx = {},
  now = function() return 100 end,
  shared = {
    prometheus_metrics = metrics_dict,
  },
  log = function(...)
    logs[#logs + 1] = table.concat({...}, "")
  end,
  worker = {
    id = function() return 0 end,
  },
}

local metrics = assert(loadfile("kong/plugins/waiting-room/metrics.lua"))()

local tests_run = 0

local function fail(message)
  error(message, 2)
end

local function assert_true(value, message)
  if not value then fail(message or "expected true") end
end

local function assert_false(value, message)
  if value then fail(message or "expected false") end
end

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    fail((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual))
  end
end

local function snapshot()
  local copy = {}
  for key, value in pairs(values) do copy[key] = value end
  return copy
end

local function assert_snapshot_equal(actual, expected, message)
  for key, value in pairs(actual) do
    if expected[key] ~= value then
      fail((message or "snapshots differ") .. ": unexpected value for "
        .. key)
    end
  end
  for key, value in pairs(expected) do
    if actual[key] ~= value then
      fail((message or "snapshots differ") .. ": missing value for " .. key)
    end
  end
end

local function test(name, body)
  local ok, err = pcall(body)
  if not ok then error("FAIL " .. name .. ": " .. tostring(err), 0) end
  tests_run = tests_run + 1
  io.stdout:write("PASS ", name, "\n")
end

test("valid connection emits exact counter and histogram", function()
  local accepted = metrics.record_redis_connection(
    "standalone", "command", "new", 0.006)
  assert_true(accepted, "valid observation accepted")

  local labels = '{mode="standalone",role="command",outcome="new"}'
  assert_equal(values["waiting_room_redis_connection_total" .. labels], 1,
    "connection outcome counter")
  assert_equal(values["waiting_room_redis_connection_latency_seconds_count"
    .. labels], 1, "latency count")
  assert_equal(values["waiting_room_redis_connection_latency_seconds_sum"
    .. labels], 0.006, "latency sum")
  assert_equal(values['waiting_room_redis_connection_latency_seconds_bucket{'
    .. 'mode="standalone",role="command",outcome="new",le="0.00500"}'], nil,
    "bucket below observation is absent")
  assert_equal(values['waiting_room_redis_connection_latency_seconds_bucket{'
    .. 'mode="standalone",role="command",outcome="new",le="0.01000"}'], 1,
    "first matching bucket")
  assert_equal(values['waiting_room_redis_connection_latency_seconds_bucket{'
    .. 'mode="standalone",role="command",outcome="new",le="+Inf"}'], 1,
    "infinite bucket")
end)

test("backlog rejection emits one dedicated bounded counter", function()
  local accepted = metrics.record_redis_connection(
    "standalone", "payload", "backlog_rejected", 0.0002)
  assert_true(accepted, "backlog rejection accepted")

  local labels = '{mode="standalone",role="payload",outcome="backlog_rejected"}'
  assert_equal(values["waiting_room_redis_connection_total" .. labels], 1,
    "backlog outcome counter")
  assert_equal(values["waiting_room_redis_connection_latency_seconds_count"
    .. labels], 1, "backlog latency count")
  assert_equal(values['waiting_room_redis_pool_backlog_rejected_total'
    .. '{mode="standalone",role="payload"}'], 1,
    "dedicated backlog counter")

  metrics.record_redis_connection("standalone", "payload", "error", 0.001)
  assert_equal(values['waiting_room_redis_pool_backlog_rejected_total'
    .. '{mode="standalone",role="payload"}'], 1,
    "non-backlog error does not increment dedicated counter")
end)

test("all documented mode-role pairs and outcomes are accepted", function()
  local pairs = {
    {"standalone", "command"},
    {"standalone", "blocking"},
    {"standalone", "subscriber"},
    {"standalone", "payload"},
  }
  local outcomes = {"new", "reused", "timeout", "backlog_rejected", "error"}

  for _, pair in ipairs(pairs) do
    for _, outcome in ipairs(outcomes) do
      assert_true(metrics.record_redis_connection(
        pair[1], pair[2], outcome, 0),
        pair[1] .. "/" .. pair[2] .. "/" .. outcome)
    end
  end
end)

test("invalid dimensions and durations create no series", function()
  local before = snapshot()
  local invalid = {
    {"sentinel", "command", "new", 0},
    -- Cluster connections live inside the vendored library: no series.
    {"cluster", "command", "new", 0},
    {"cluster", "topology", "new", 0},
    {"cluster", "cmd", "new", 0},
    {"cluster", "payload", "new", 0},
    {"standalone", "topology", "new", 0},
    {"cluster", "command", "redis.internal:6379", 0},
    {"cluster", "command", "new", -0.1},
    {"cluster", "command", "new", 0 / 0},
    {"cluster", "command", "new", math.huge},
    {"cluster", "command", "new", -math.huge},
    {"cluster", "command", "new", "not-a-duration"},
    {nil, "command", "new", 0},
    {"cluster", nil, "new", 0},
    {"cluster", "command", nil, 0},
  }

  for _, arguments in ipairs(invalid) do
    assert_false(metrics.record_redis_connection(
      arguments[1], arguments[2], arguments[3], arguments[4]),
      "invalid observation rejected")
  end
  assert_snapshot_equal(values, before, "invalid observations are side-effect free")
end)

test("raw and injected labels never appear in metric keys", function()
  local forbidden = {
    "sentinel",
    "cmd",
    "redis.internal",
  }
  for key in pairs(values) do
    for _, fragment in ipairs(forbidden) do
      assert_false(key:find(fragment, 1, true),
        "metric key contains forbidden raw label: " .. key)
    end
  end
end)

test("transport call metrics: bounded outcome, counter and latency", function()
  for _, outcome in ipairs({ "success", "definite", "rejected",
      "write_quorum_unavailable", "ambiguous" }) do
    assert_true(metrics.record_redis_transport_call(outcome, 0.003), outcome)
    assert_equal(values['waiting_room_redis_transport_outcome_total{outcome="'
      .. outcome .. '"}'], 1, outcome .. " counter")
    assert_equal(values['waiting_room_redis_transport_call_latency_seconds_count{outcome="'
      .. outcome .. '"}'], 1, outcome .. " latency count")
  end
  local before = snapshot()
  assert_false(metrics.record_redis_transport_call("timeout", 0.1),
    "raw error text is not an outcome")
  assert_false(metrics.record_redis_transport_call("success", -1),
    "negative latency rejected")
  assert_false(metrics.record_redis_transport_call("success", 0 / 0),
    "NaN latency rejected")
  assert_snapshot_equal(values, before, "rejected observations are side-effect free")
  assert_true(metrics.record_redis_cluster_topology_leader_success == nil,
    "topology refresh metrics removed")
end)

test("generic Redis error classifier preserves bounded pool saturation", function()
  assert_equal(metrics.classify_redis_error(
    "too many waiting connect operations"), "pool_saturated",
    "pool saturation reason")
end)

test("Redis operation deadline is classified as a timeout", function()
  assert_equal(metrics.classify_redis_error(
    "Redis Cluster operation deadline exceeded"), "timeout",
    "absolute operation deadline reason")
end)

test("write-quorum errors use one bounded no-replicas metric reason", function()
  local accepted = {
    "redis_write_unavailable",
    "NOREPLICAS",
    "NOREPLICAS Not enough good replicas to write.",
    "ERR NOREPLICAS: quorum unavailable",
  }
  for _, err in ipairs(accepted) do
    assert_equal(metrics.classify_redis_error(err), "no_replicas",
      "bounded NOREPLICAS classification for " .. err)
  end
  assert_equal(metrics.classify_redis_error(
    "NOREPLICASX attacker-controlled"), "redis_error",
    "lookalike token cannot expand the bounded classification")

  metrics.record_redis_operation_error(
    "write-route", "write-service", "try_admit_or_enqueue",
    "redis_write_unavailable")
  assert_equal(values['waiting_room_redis_operation_errors_total{'
    .. 'route="write-route",service="write-service",'
    .. 'operation="try_admit_or_enqueue",reason="no_replicas"}'], 1,
    "fixed outward error emits the exact bounded metric series")
end)

io.stdout:write("redis_connection_metrics_contract: ", tests_run,
  " tests passed\n")
