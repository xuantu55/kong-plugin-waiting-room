-- Backend-construction failure policy contract for the access dispatcher.
-- Run from the plugin directory with the pinned Kong runtime:
--   docker run --rm --entrypoint sh -v "$PWD:/work" -w /work \
--     kong@sha256:7512bfa30d96709a9dede46c723b2c57b6fa61f4cbb797adf20f531d3e0266dc \
--     -lc 'luajit tests/handler_backend_failure_contract.lua'

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function assert_true(value, message)
  if not value then error(message or "expected true", 2) end
end

local current_time = 1000
_G.ngx = {
  now = function() return current_time end,
  ctx = {},
  var = { request_id = "request-id" },
  shared = {
    waiting_room_store = {
      get = function() return nil end,
    },
  },
  timer = {
    at = function()
      -- Handler timer callbacks are covered by their own contracts.  Keeping
      -- them dormant here isolates init_worker delegation to the coordinator.
      return true
    end,
    every = function()
      return true
    end,
  },
  worker = {
    id = function() return 0 end,
    pid = function() return 1 end,
  },
}

local exits = {}
_G.kong = {
  log = setmetatable({}, {
    __index = function() return function() end end,
  }),
  response = {
    exit = function(status, body, headers)
      local response = { status = status, body = body, headers = headers }
      exits[#exits + 1] = response
      return response
    end,
  },
}

local request_records = {}
local fail_open_records = {}
local metrics = setmetatable({
  record_request = function(...)
    request_records[#request_records + 1] = { ... }
  end,
  record_fail_open = function(...)
    fail_open_records[#fail_open_records + 1] = { ... }
  end,
}, {
  __index = function() return function() end end,
})

local backend_result
local backend_error
local redis_dispatches = 0

local helpers = {
  metrics = metrics,
  queue_token = {
    redact = function(value) return tostring(value) end,
  },
  get_route_key = function() return route_key_override or "route-id:service-id" end,
  get_metrics_labels = function()
    return { route = "route-label", service = "service-label" }
  end,
  get_queue_max_size = function() return 1000 end,
  get_storage_backend = function()
    return backend_result, backend_error
  end,
  get_identifier = function() return "client-id", "connection" end,
  get_fail_policy = function(conf)
    if conf and conf.fail_policy == "fail_open" then return "fail_open" end
    return "fail_closed"
  end,
  cjson = {
    encode = function(value) return value end,
  },
  build_response_body = function(status, reason, message, extra)
    return {
      status = status,
      reason = reason,
      message = message,
      extra = extra,
    }
  end,
}

package.loaded["kong.plugins.waiting-room.helpers"] = helpers
package.loaded["kong.plugins.waiting-room.lease_renewal"] = {
  stop = function() end,
}
local coordinator_configures = {}
local coordinator_init_workers = 0
local coordinator_touches = {}
local coordinator_touch_result = true
local coordinator_touch_error
local coordinator_buffered = {}
package.loaded["kong.plugins.waiting-room.background_coordinator"] = {
  configure = function(configs)
    coordinator_configures[#coordinator_configures + 1] = configs
    return "configured", "configure-detail"
  end,
  init_worker = function()
    coordinator_init_workers = coordinator_init_workers + 1
    return true
  end,
  touch = function(descriptor)
    coordinator_touches[#coordinator_touches + 1] = descriptor
    return coordinator_touch_result, coordinator_touch_error
  end,
  buffer_touch = function(descriptor, err)
    coordinator_buffered[#coordinator_buffered + 1] = {
      descriptor = descriptor, err = err,
    }
  end,
}
package.loaded["kong.plugins.waiting-room.redis_access"] = function(backend,
    _, request_id)
  redis_dispatches = redis_dispatches + 1
  if type(backend) == "table" and backend.admits then
    ngx.ctx.has_slot = true
    ngx.ctx.request_id = request_id
  end
  return backend
end
package.loaded["kong.plugins.waiting-room.response"] = {
  handle_response = function() end,
}
package.loaded["kong.plugins.waiting-room.slot_registry"] =
  assert(loadfile("kong/plugins/waiting-room/slot_registry.lua"))()

local handler = assert(loadfile("kong/plugins/waiting-room/handler.lua"))()

-- Kong's configure callback must forward the exact configuration collection;
-- the coordinator owns its validation and immutable runtime snapshot.
local configure_input = {
  { route_id = "route-a", strategy = "redis", redis_mode = "cluster" },
  { route_id = "route-b", strategy = "redis", redis_mode = "standalone" },
}
local configure_result, configure_detail = handler:configure(configure_input)
assert_equal(configure_result, "configured", "configure return value")
assert_equal(configure_detail, "configure-detail", "configure detail return value")
assert_equal(#coordinator_configures, 1, "coordinator configure count")
assert_equal(coordinator_configures[1], configure_input,
  "configure forwards exact config collection")

-- init_worker delegates once.  ngx.timer.at is deliberately inert above so
-- the legacy timer bodies do not execute in this access-dispatch contract.
handler:init_worker()
assert_equal(coordinator_init_workers, 1, "coordinator init_worker count")

local function reset_failure(err)
  backend_result = nil
  backend_error = err or "simulated_backend_failure"
  exits = {}
  request_records = {}
  fail_open_records = {}
  ngx.ctx = {}
end

local function assert_redis_fail_closed(conf, label)
  reset_failure()
  local result = handler:access(conf)
  assert_equal(#exits, 1, label .. " response count")
  assert_equal(result, exits[1], label .. " returns response exit")
  assert_equal(exits[1].status, 503, label .. " status")
  assert_equal(exits[1].body.status, "unavailable", label .. " body status")
  assert_equal(exits[1].body.reason, "waiting_room_unavailable", label .. " reason")
  assert_equal(exits[1].headers["X-Waiting-Room-Reason"],
    "waiting_room_unavailable", label .. " reason header")
  assert_equal(exits[1].headers["Retry-After"], "2", label .. " retry header")
  assert_equal(#fail_open_records, 0, label .. " never records fail-open")
  assert_equal(request_records[#request_records][5], "redis_unavailable",
    label .. " rejection reason")
end

assert_redis_fail_closed({
  strategy = "redis",
  redis_mode = "cluster",
  wait_mode = "polling",
  fail_policy = "fail_closed",
  retry_after = 1.25,
}, "Cluster explicit fail-closed")

assert_redis_fail_closed({
  strategy = "redis",
  redis_mode = "standalone",
  wait_mode = "polling",
  retry_after = 1.25,
}, "standalone default fail-closed")

assert_redis_fail_closed({
  strategy = "redis",
  redis_mode = "standalone",
  wait_mode = "polling",
  fail_policy = "unknown",
  retry_after = 1.25,
}, "unknown policy fail-closed")

for _, mode in ipairs({ "standalone", "cluster" }) do
  reset_failure()
  local result = handler:access({
    strategy = "redis",
    redis_mode = mode,
    wait_mode = "polling",
    fail_policy = "fail_open",
  })
  assert_equal(result, nil, mode .. " explicit fail-open bypass result")
  assert_equal(#exits, 0, mode .. " explicit fail-open has no response exit")
  assert_equal(#fail_open_records, 1, mode .. " explicit fail-open metric")
  assert_equal(request_records[#request_records][4], "admitted",
    mode .. " fail-open request outcome")
end

-- Successful standalone dispatch: same Redis handler and the same background
-- coordinator registration as Cluster (one data path).
local standalone_descriptor = {
  version = 1,
  fingerprint = "standalone-background-fingerprint",
}
backend_result = {
  kind = "standalone",
  background_descriptor = function()
    return standalone_descriptor
  end,
}
backend_error = nil
exits = {}
ngx.ctx = {}
local successful = handler:access({
  strategy = "redis",
  redis_mode = "standalone",
  wait_mode = "polling",
  fail_policy = "fail_closed",
})
assert_equal(successful, backend_result, "standalone success dispatch result")
assert_equal(redis_dispatches, 1, "standalone Redis handler dispatch count")
assert_equal(#exits, 0, "successful standalone has no response exit")
assert_equal(#coordinator_touches, 1,
  "standalone success touches the background coordinator")
assert_equal(coordinator_touches[1], standalone_descriptor,
  "standalone forwards exact backend background descriptor")

local cluster_descriptor = {
  version = 1,
  fingerprint = "cluster-background-fingerprint",
}
backend_result = {
  kind = "cluster",
  background_descriptor = function()
    return cluster_descriptor
  end,
}
ngx.ctx = {}
local cluster_successful = handler:access({
  strategy = "redis",
  redis_mode = "cluster",
  wait_mode = "polling",
  fail_policy = "fail_closed",
})
assert_equal(cluster_successful, backend_result, "Cluster success dispatch result")
assert_equal(redis_dispatches, 2, "Cluster uses Redis handler")
assert_equal(#coordinator_touches, 2,
  "Cluster success touches background coordinator exactly once")
assert_equal(coordinator_touches[2], cluster_descriptor,
  "Cluster forwards exact backend background descriptor")

-- Item 3.5: registration never gates admission.  A touch that fails (no ready
-- leader, registry full, ...) is buffered for a retry by the worker's
-- coordinator and the request is admitted normally: a stalled worker 0 or a
-- leader handover must not make the whole pod return 503.
for _, touch_error in ipairs({ "coordinator_not_ready", "registry_full" }) do
  coordinator_touch_result = nil
  coordinator_touch_error = touch_error
  exits = {}
  request_records = {}
  ngx.ctx = {}
  local dispatches = redis_dispatches
  local buffered_before = #coordinator_buffered
  local admitted_despite = handler:access({
    strategy = "redis",
    redis_mode = "cluster",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    retry_after = 1.25,
  })
  assert_equal(#exits, 0, touch_error .. ": no 503")
  assert_equal(admitted_despite, backend_result,
    touch_error .. ": request proceeds to admission")
  assert_equal(redis_dispatches, dispatches + 1,
    touch_error .. ": Redis admission runs")
  assert_equal(#coordinator_buffered, buffered_before + 1,
    touch_error .. ": failed touch is buffered for retry")
  assert_equal(coordinator_buffered[#coordinator_buffered].descriptor,
    cluster_descriptor, touch_error .. ": buffered exact descriptor")
  assert_equal(coordinator_buffered[#coordinator_buffered].err, touch_error,
    touch_error .. ": buffered with its error")
end

-- Review finding 4: an admitted request is tracked by request id so the
-- release survives an internal redirect that replaces ngx.ctx. Since
-- release-fix1 (previous 4) the access handler tracks at admission, where a
-- full registry can still fail closed (lease_renewal_integration_contract);
-- the dispatcher no longer tracks after the fact.
do
  local registry = package.loaded["kong.plugins.waiting-room.slot_registry"]
  backend_result = { admits = true }
  backend_error = nil
  coordinator_touch_result = true
  coordinator_touch_error = nil
  ngx.ctx = {}
  local admitted_ctx = ngx.ctx
  handler:access({
    strategy = "redis",
    redis_mode = "standalone",
    wait_mode = "polling",
  })
  assert_true(admitted_ctx.has_slot, "stub admission ran")
  assert_true(not registry or registry.get("request-id") == nil,
    "the dispatcher does not track (redis_access does)")
end

-- Runtime guard: a stored config (not re-validated on load) with a removed
-- feature on, or a value beyond the schema bounds, fails the route closed
-- even with fail_open, logs once per interval, and never reaches the backend.
do
  local errors = {}
  rawset(kong.log, "err", function(...)
    errors[#errors + 1] = table.concat({ ... })
  end)
  backend_result = { admits = true }
  backend_error = nil
  coordinator_touch_result = true
  fail_open_records = {}
  local function guarded(overrides, label, field)
    local conf = { strategy = "redis", redis_mode = "standalone",
      wait_mode = "polling", fail_policy = "fail_open", queue_timeout = 60,
      lease_ttl = 30 }
    for k, v in pairs(overrides) do conf[k] = v end
    current_time = current_time + 61
    exits, errors, request_records = {}, {}, {}
    ngx.ctx = {}
    local dispatches = redis_dispatches
    handler:access(conf)
    assert_equal(#exits, 1, label .. " fails closed")
    assert_equal(exits[1].status, 503, label .. " status")
    assert_equal(redis_dispatches, dispatches, label .. " no Redis admission")
    assert_equal(#fail_open_records, 0, label .. " not bypassed by fail_open")
    assert_equal(#errors, 1, label .. " one error log")
    assert_true(errors[1]:find(field, 1, true), label .. " log names the field")
    assert_true(errors[1]:find("route-id:service-id", 1, true),
      label .. " log names the route")
  end
  guarded({ payload_cache_enabled = true }, "payload cache", "payload_cache_enabled")
  guarded({ queue_token_pacing_enabled = true }, "pacing", "queue_token_pacing_enabled")
  guarded({ wait_mode = "server_wait" }, "wait_mode", "wait_mode")
  guarded({ strategy = "local" }, "strategy", "strategy")
  guarded({ queue_timeout = 86401 }, "queue_timeout", "queue_timeout")
  guarded({ lease_ttl = 90000 }, "lease_ttl", "lease_ttl")

  -- rate limit: the same stored config logs once per interval, not per request
  current_time = current_time + 1000
  local conf = { strategy = "redis", wait_mode = "polling",
    fail_policy = "fail_open", payload_cache_enabled = true }
  errors, exits = {}, {}
  for _ = 1, 5 do ngx.ctx = {}; handler:access(conf) end
  assert_equal(#exits, 5, "every request fails closed")
  assert_equal(#errors, 1, "one log within the interval")
  current_time = current_time + 61
  ngx.ctx = {}; handler:access(conf)
  assert_equal(#errors, 2, "logs again after the interval")

  -- a clean config is unaffected and never logs
  errors, exits = {}, {}
  ngx.ctx = {}
  handler:access({ strategy = "redis", wait_mode = "polling",
    redis_mode = "standalone", payload_cache_enabled = false,
    queue_token_pacing_enabled = false, queue_timeout = 86400,
    lease_ttl = 86400 })
  assert_equal(#exits, 0, "clean config admitted")
  assert_equal(#errors, 0, "clean config logs nothing")

  -- Review v7sa-owed new 3: the rate-limit state goes with the config.
  -- Route churn with rejected configs (each later fixed or removed) must not
  -- leave one entry per route for the worker's lifetime.
  collectgarbage("collect")
  local before_kb = collectgarbage("count")
  for index = 1, 20000 do
    route_key_override = string.rep("r", 1000) .. index
    ngx.ctx = {}
    handler:access({ strategy = "redis", wait_mode = "polling",
      fail_policy = "fail_open", payload_cache_enabled = true })
  end
  route_key_override = nil
  exits, errors, request_records = {}, {}, {}
  collectgarbage("collect")
  collectgarbage("collect")
  local retained_kb = collectgarbage("count") - before_kb
  assert_true(retained_kb < 5000,
    "guard log state of removed configs is collected: retained "
      .. math.floor(retained_kb) .. " KB")
  rawset(kong.log, "err", nil)
end

io.stdout:write("handler_backend_failure_contract: PASS\n")
