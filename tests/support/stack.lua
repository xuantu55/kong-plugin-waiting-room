-- Release-path test stack: the plugin's real access, response, slot
-- registry, release queue, lease renewal, storage adapter and V7 scripts
-- over an in-process Redis model (tests/support/redis_model.lua).
--
-- Event loop as in tests/release_queue_contract.lua: one cached clock
-- (millisecond precision, moves only between callbacks), ngx.timer.at /
-- ngx.sleep / semaphores as coroutine tasks.
--
-- "Late execution" transport: every EVAL passes through net.policy(call),
-- which returns its fate:
--   "apply"  run now, reply delivered (default)
--   "lose"   run now, reply lost: the caller sees an ambiguous timeout
--   "hold"   not run now, caller sees an ambiguous timeout; the test runs it
--            later with net.apply(call), or never
--   "fail"   not run, definite rejection (CLUSTERDOWN)
-- Redis TIME is the local clock plus REDIS_OFFSET (plus net.skew).

local floor = math.floor

local M = {}

M.REDIS_OFFSET = 1700000000 - 1000

local function copy(list)
  local out = {}
  for index, value in ipairs(list or {}) do out[index] = value end
  return out
end

local MODULES = {
  "redis_v7_keys", "storage_redis_scripts_v7", "redis_transport",
  "redis_identity", "metrics", "storage_redis_v7", "redis_circuit",
  "release_queue", "lease_renewal", "slot_registry", "response",
  "redis_access", "helpers",
}

local function prefix(name) return "kong.plugins.waiting-room." .. name end

-- resty.openssl probes ngx.* helpers when a global ngx exists: load it (and
-- cache it in package.loaded for redis_v7_keys) before any stack sets ngx.
local openssl_digest
do
  local saved = _G.ngx
  _G.ngx = nil
  openssl_digest = require "resty.openssl.digest"
  _G.ngx = saved
end

local function md5_hex(value)
  local digest = openssl_digest.new("md5")
  digest:update(value)
  local binary = digest:final()
  return (binary:gsub(".", function(c) return string.format("%02x", c:byte()) end))
end

function M.new(options)
  options = options or {}
  local s = { gauge = { inflight = 0 }, issued = {} }
  local clock = { now = 1000 }
  s.clock = clock
  local tasks = {}
  local exiting = false

  local function cached()
    return floor(clock.now * 1000 + 1e-6) / 1000
  end
  s.now = cached

  local function native_wake(delay)
    return (floor(cached() * 1000 + 1e-6) + floor(delay * 1000 + 1e-9)) / 1000
  end

  local function add_task(fn, wake, ...)
    local args = { ... }
    local argc = select("#", ...)
    tasks[#tasks + 1] = {
      co = coroutine.create(function() return fn(unpack(args, 1, argc)) end),
      wake = wake, args = {},
    }
  end

  for _, name in ipairs(MODULES) do package.loaded[prefix(name)] = nil end
  package.loaded["resty.core.time"] = { monotonic_time = cached }
  local semaphore = {}
  semaphore.new = function(count)
    local sema = { count = count or 0 }
    function sema:wait(timeout)
      if self.count > 0 then
        self.count = self.count - 1
        return true
      end
      return coroutine.yield({ sema = self, timeout = timeout })
    end
    function sema:post(n)
      self.count = self.count + (n or 1)
      for _, task in ipairs(tasks) do
        if task.sema == self and self.count > 0 then
          self.count = self.count - 1
          task.sema = nil
          task.wake = clock.now
          task.args = { true }
        end
      end
    end
    return sema
  end
  package.loaded["ngx.semaphore"] = semaphore

  local noop = function() end
  local null = setmetatable({}, { __tostring = function() return "null" end })
  _G.ngx = {
    now = cached,
    null = null,
    ctx = {},
    var = { request_id = "req" },
    md5 = md5_hex,
    log = noop, WARN = "WARN", ERR = "ERR", NOTICE = "NOTICE",
    worker = { exiting = function() return exiting end },
    sleep = function(delay) coroutine.yield({ sleep = delay }) end,
    timer = {
      at = function(delay, callback, ...)
        local wake
        if delay == 0 then wake = clock.now
        elseif delay < 0.1 then wake = native_wake(delay)
        else wake = clock.now + delay end
        add_task(callback, wake, exiting, ...)
        return true
      end,
    },
  }
  local logger = setmetatable({}, { __index = function() return noop end })
  _G.kong = {
    log = logger,
    response = {
      exit = function(status, body, headers)
        return { status = status, body = body, headers = headers }
      end,
      get_source = function() return "service" end,
      set_header = noop,
    },
    request = { get_header = noop },
  }

  -- Redis model and the late-execution transport.
  local redis_model = assert(loadfile("tests/support/redis_model.lua"))()
  local net = { held = {}, log = {}, skew = 0 }
  s.net = net
  local model = redis_model.new(function()
    return cached() + M.REDIS_OFFSET + net.skew
  end)
  s.model = model
  s.redis_now = function() return cached() + M.REDIS_OFFSET + net.skew end

  local scripts = assert(loadfile("kong/plugins/waiting-room/storage_redis_scripts_v7.lua"))()
  package.loaded[prefix("storage_redis_scripts_v7")] = scripts
  s.scripts = scripts
  local names = {}
  for name, source in pairs(scripts) do
    if type(source) == "string" then names[source] = name end
  end
  s.script_names = names

  function net.apply(call)
    call.applied_at = cached()
    local result, err = model.eval(call.script, call.keys, call.args)
    call.result, call.err = result, err
    call.applied = true
    return result, err
  end

  -- Calls by script name, in send order.
  function net.calls(name)
    local out = {}
    for _, call in ipairs(net.log) do
      if call.name == name then out[#out + 1] = call end
    end
    return out
  end

  local transport = {
    cache_key = "0123456789abcdef01234567",
    timeout_ms = 1000,
    seeds = {},
  }
  function transport.eval(_, script, keys, arguments)
    local call = {
      name = names[script] or "unknown", script = script,
      keys = copy(keys), args = copy(arguments), sent_at = cached(),
    }
    net.log[#net.log + 1] = call
    local fate = net.policy and net.policy(call) or "apply"
    call.fate = fate
    if fate == "hold" then
      net.held[#net.held + 1] = call
      return nil, "timeout", "ambiguous"
    end
    if fate == "fail" then
      return nil, "CLUSTERDOWN The cluster is down", "rejected"
    end
    local result, err = net.apply(call)
    if fate == "lose" then return nil, "timeout", "ambiguous" end
    if result == nil then return nil, err, "definite" end
    return result
  end
  package.loaded[prefix("redis_transport")] = {
    new = function() return transport end,
  }
  package.loaded[prefix("redis_identity")] = {
    background_identity = function()
      return { transport_digest = string.rep("a", 32),
        runtime_digest = string.rep("b", 32) }
    end,
  }

  local gauge = s.gauge
  local metrics = setmetatable({
    increment_inflight = function() gauge.inflight = gauge.inflight + 1 end,
    decrement_inflight = function() gauge.inflight = gauge.inflight - 1 end,
  }, { __index = function() return noop end })
  package.loaded[prefix("metrics")] = metrics

  package.loaded[prefix("redis_circuit")] = {
    acquire = function() return true, {}, "closed" end,
    record_success = noop, record_failure = noop, record_short_circuit = noop,
    is_open = function() return false end,
  }

  local keys = assert(loadfile("kong/plugins/waiting-room/redis_v7_keys.lua"))()
  package.loaded[prefix("redis_v7_keys")] = keys
  s.keys = keys
  local storage = assert(loadfile("kong/plugins/waiting-room/storage_redis_v7.lua"))()
  package.loaded[prefix("storage_redis_v7")] = storage

  -- Token polling without signed tokens: the test sets s.poll_token =
  -- { client_id, qs, claim_id, exp } for the next access; the claim goes
  -- through the real adapter and script.
  local function handle_polling_token(backend, conf, _, lease_id)
    local poll = s.poll_token
    if not poll then return nil, nil, nil end
    local result = backend:polling_check_and_claim(poll.client_id, lease_id,
      conf.lease_ttl or 30, conf.polling_idle_timeout or 210, false,
      poll.exp or (s.redis_now() + 3600), poll.qs,
      { claim_id = poll.claim_id })
    s.last_poll = result
    if result.error then return nil, poll.client_id, nil, "redis_unavailable" end
    local data = {
      inflight = result.inflight or 0, queue_size = result.queue_size or 0,
      queue_size_exact = result.queue_size_exact, position = result.position,
      redis_now = result.redis_now, source = "redis",
      claim_retry_after = result.claim_retry_after,
    }
    if result.claim_pending then
      return nil, poll.client_id, data, "claim_pending"
    end
    if result.granted then
      return true, poll.client_id, data, nil, poll.claim_id
    end
    if result.not_found or result.expired or result.stale_generation then
      return nil, nil, data, "not_found"
    end
    return false, poll.client_id, data
  end

  local helpers = setmetatable({
    metrics = metrics,
    queue_token = {
      redact = tostring,
      enabled = function() return false end,
      issue = function(_, member_id, queue_score)
        s.issued[#s.issued + 1] = { member_id = member_id,
          queue_score = queue_score }
        return "token:" .. tostring(member_id)
      end,
    },
    redis_circuit = package.loaded[prefix("redis_circuit")],
    cjson = { encode = function(value) return value end },
    get_lease_ttl = function(conf) return conf.lease_ttl or 30 end,
    get_queue_max_size = function(conf) return conf.queue_max_size or 1000 end,
    get_fail_policy = function() return "fail_closed" end,
    get_effective_claim_window = function() return 1 end,
    calculate_eta = function() return 1, "test", 1 end,
    calculate_retry_after = function() return 1, "test" end,
    calculate_display_eta_for_response = function() return 1, 1, 0 end,
    build_response_body = function(status, reason)
      return { status = status, reason = reason }
    end,
    build_waiting_response = function(_, position)
      return { status = 429, body = { position = position }, headers = {} }
    end,
    handle_polling_token = handle_polling_token,
    DEFAULT_LEASE_TTL = 30,
    set_metrics_headers = noop,
  }, { __index = function() return noop end })
  package.loaded[prefix("helpers")] = helpers

  local function load(name)
    local module = assert(loadfile("kong/plugins/waiting-room/" .. name .. ".lua"))()
    package.loaded[prefix(name)] = module
    return module
  end
  s.release_queue = load("release_queue")
  s.lease_renewal = load("lease_renewal")
  s.registry = load("slot_registry")
  s.response = load("response")
  s.access_handler = load("redis_access")

  -- One adapter per (route, conf table), like Kong's per-config backend.
  local adapters = {}
  local nest_redis_config = assert(loadfile("tests/support/nest_redis_config.lua"))()
  function s.backend(route_key, conf)
    nest_redis_config(conf)
    adapters[route_key] = adapters[route_key] or setmetatable({}, { __mode = "k" })
    local backend = adapters[route_key][conf]
    if not backend then
      backend = assert(storage.new(route_key, conf,
        { route = route_key, service = "svc" }))
      adapters[route_key][conf] = backend
    end
    return backend
  end

  -- Access phase for request_id on route_key under conf. ctx is the
  -- ngx.ctx to run with (a fresh table models an internal redirect).
  function s.access(request_id, route_key, conf, opts)
    opts = opts or {}
    ngx.ctx = opts.ctx or {}
    ngx.var.request_id = request_id
    local backend = s.backend(route_key, conf)
    local result = s.access_handler(backend, conf, request_id,
      { route = route_key, service = "svc" }, opts.client_id or request_id,
      "header")
    return result, ngx.ctx
  end

  -- Body end / log for the request whose ngx.ctx is `ctx`.
  function s.finish(ctx, conf, request_id)
    ngx.ctx = ctx
    if request_id then ngx.var.request_id = request_id end
    return s.response.release(conf)
  end

  -- The lease member a lease id maps to on route_key.
  function s.member(route_key, lease_id)
    return assert(keys.lease_member(route_key, lease_id))
  end

  function s.leases_key(route_key)
    return s.backend(route_key, options.conf or {}).leases_key
  end

  local function next_task()
    local best, best_index
    for index, task in ipairs(tasks) do
      if not task.sema or task.timeout_wake then
        local wake = task.sema and task.timeout_wake or task.wake
        if not best or wake < best.at then
          best = { task = task, at = wake }
          best_index = index
        end
      end
    end
    if best then table.remove(tasks, best_index) end
    return best and best.task, best and best.at
  end

  -- Run due callbacks until none is runnable or `until_time` passes; the
  -- clock then rests at until_time.
  function s.run(until_time)
    local still = 0
    while true do
      local task, wake = next_task()
      if not task then
        if until_time then clock.now = math.max(clock.now, until_time) end
        return
      end
      if until_time and wake > until_time then
        tasks[#tasks + 1] = task
        clock.now = math.max(clock.now, until_time)
        return
      end
      local before = cached()
      if task.sema then
        task.sema = nil
        task.args = { false, "timeout" }
      end
      task.timeout_wake = nil
      clock.now = math.max(clock.now, wake)
      if cached() == before then
        still = still + 1
        if still > 10000 then error("worker spin at " .. before, 2) end
      else
        still = 0
      end
      local args = task.args
      task.args = {}
      local ok, yielded = coroutine.resume(task.co, unpack(args))
      if not ok then error(yielded, 0) end
      if coroutine.status(task.co) ~= "dead" then
        if yielded.sleep then
          task.wake = native_wake(yielded.sleep)
        elseif yielded.sema then
          task.sema = yielded.sema
          task.timeout_wake = native_wake(yielded.timeout or 0)
          task.wake = task.timeout_wake
        end
        tasks[#tasks + 1] = task
      end
    end
  end

  function s.advance(seconds) s.run(clock.now + seconds) end
  function s.set_exiting(value) exiting = value end

  return s
end

return M
