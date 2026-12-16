-- Deterministic contract for the V5 pod-local background coordinator.
--
-- Run with:
--   luajit tests/background_coordinator_contract.lua
--
-- This test deliberately keeps wall time, monotonic time, worker identity, the
-- shared dictionary, and Redis calls independent.  It is an offline scheduler
-- contract; it does not claim live Redis or Kong coverage.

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
    error((message or "missing fragment") .. ": fragment="
      .. tostring(fragment) .. " value=" .. tostring(value), 2)
  end
end

local function new_harness(options)
  options = options or {}
  local monotonic_now = options.monotonic_now or 1000
  local wall_now = options.wall_now or 1700000000
  local current_worker_id = options.worker_id or 0
  local current_worker_pid = options.worker_pid or 4100
  local timers = {}
  local logs = {}
  local metric_calls = {}
  local redis_calls = {}
  local redis_calls_by_route = {}
  local detailed_state_calls = 0
  local active_cleanup_calls = 0
  local max_concurrent_cleanup_calls = 0
  local background_behavior
  local digest_sequence = 0
  local digests = {}
  local current_context = options.context or "test"
  local shared_mutations = {}
  local shared_reads = {}
  local shared_read_mutation
  local read_hooks = {}
  local safe_set_failure
  local safe_set_failures
  local expire_failure
  local lock_failure
  local delete_failure
  local vault_password = options.vault_password
  local vault_update_error
  local vault_update_calls = 0

  local function fake_md5(value)
    value = tostring(value)
    local digest = digests[value]
    if digest then return digest end
    digest_sequence = digest_sequence + 1
    digest = string.format("%032x", digest_sequence)
    digests[value] = digest
    return digest
  end

  local shared_values = {}
  local shared_expiry = {}
  local shared = {}

  local function record_mutation(operation, key, value, failed)
    shared_mutations[#shared_mutations + 1] = {
      operation = operation,
      key = key,
      value = value,
      failed = failed == true,
      context = current_context,
      monotonic_at = monotonic_now,
    }
  end

  local function expire(key)
    local deadline = shared_expiry[key]
    if deadline and deadline <= monotonic_now then
      shared_values[key] = nil
      shared_expiry[key] = nil
    end
  end

  function shared:get(key)
    shared_reads[key] = (shared_reads[key] or 0) + 1
    expire(key)
    local value = shared_values[key]
    if shared_read_mutation and shared_read_mutation.key == key then
      shared_values[key] = shared_read_mutation.value
      shared_read_mutation = nil
    end
    -- A read hook models a pause right after this read: other workers run
    -- (and time passes) before the reader continues with the value it read.
    local hook = read_hooks[key]
    if hook then
      read_hooks[key] = nil
      hook()
    end
    return value
  end

  -- Like ngx.shared.DICT:add: stores only while the key is absent or expired.
  function shared:add(key, value, ttl)
    expire(key)
    if shared_values[key] ~= nil then
      record_mutation("add", key, value, true)
      return false, "exists"
    end
    return self:set(key, value, ttl)
  end
  shared.safe_add = shared.add

  function shared:set(key, value, ttl)
    shared_values[key] = value
    if type(ttl) == "number" and ttl > 0 then
      shared_expiry[key] = monotonic_now + ttl
    else
      shared_expiry[key] = nil
    end
    record_mutation("set", key, value, false)
    return true
  end

  function shared:safe_set(key, value, ttl)
    local next_failure = safe_set_failures and safe_set_failures[1]
    if next_failure and key:find(next_failure, 1, true) then
      table.remove(safe_set_failures, 1)
      if #safe_set_failures == 0 then safe_set_failures = nil end
      record_mutation("safe_set", key, value, true)
      return nil, "simulated_safe_set_failure"
    end
    if safe_set_failure and key:find(safe_set_failure.pattern, 1, true) then
      safe_set_failure.remaining = safe_set_failure.remaining - 1
      record_mutation("safe_set", key, value, true)
      if safe_set_failure.remaining <= 0 then safe_set_failure = nil end
      return nil, "simulated_safe_set_failure"
    end
    return self:set(key, value, ttl)
  end

  function shared:expire(key, ttl)
    expire(key)
    if expire_failure and key:find(expire_failure, 1, true) then
      expire_failure = nil
      record_mutation("expire", key, nil, true)
      return nil, "simulated_expire_failure"
    end
    if shared_values[key] == nil then
      record_mutation("expire", key, nil, true)
      return nil, "not found"
    end
    if type(ttl) == "number" and ttl > 0 then
      shared_expiry[key] = monotonic_now + ttl
    else
      shared_expiry[key] = nil
    end
    record_mutation("expire", key, nil, false)
    return true
  end

  function shared:delete(key)
    if delete_failure and key:find(delete_failure, 1, true) then
      delete_failure = nil
      record_mutation("delete", key, nil, true)
      error("simulated_shared_delete_failure")
    end
    shared_values[key] = nil
    shared_expiry[key] = nil
    record_mutation("delete", key, nil, false)
    return true
  end

  function shared:incr(key, delta, initial)
    expire(key)
    local value = shared_values[key]
    if value == nil then value = initial end
    if type(value) ~= "number" then return nil, "not a number" end
    value = value + delta
    shared_values[key] = value
    record_mutation("incr", key, value, false)
    return value
  end

  function shared:ttl(key)
    expire(key)
    if shared_values[key] == nil then return nil end
    local deadline = shared_expiry[key]
    if not deadline then return 0 end
    return deadline - monotonic_now
  end

  function shared:flush_all()
    shared_values = {}
    shared_expiry = {}
  end

  function shared:raw_entries()
    local copied = {}
    for key, value in pairs(shared_values) do
      expire(key)
      if shared_values[key] ~= nil then copied[key] = value end
    end
    return copied
  end

  local metric_methods = setmetatable({}, {
    __index = function(table_value, method)
      local callback = function(...)
        metric_calls[#metric_calls + 1] = {
          method = method,
          values = { ... },
        }
      end
      rawset(table_value, method, callback)
      return callback
    end,
  })

  local function descriptor_for(route_key, conf)
    if conf.background_descriptor_error then
      return nil, "simulated_background_descriptor_error"
    end
    local owner_key = conf.capacity_group or route_key
    local references = type(conf["$refs"]) == "table" and conf["$refs"] or nil
    local redis_refs = references and references.redis or nil
    local reference = type(redis_refs) == "table" and redis_refs.password or nil
    local redis = conf.redis or {}
    local transport = conf.transport_digest
    if not transport then
      if type(reference) == "string" and reference ~= "" then
        transport = fake_md5("background-reference\0" .. reference)
      else
        transport = fake_md5("background-literal\0"
          .. tostring(redis.password or ""))
      end
    end
    local owner = fake_md5("owner-a\0" .. owner_key)
      .. fake_md5("owner-b\0" .. owner_key)
    local capacity = conf.capacity_digest or string.rep("c", 64)
    local runtime = conf.runtime_digest or string.rep("d", 32)
    local retention_ttl = conf.background_retention_ttl
    if not retention_ttl then
      if options.activity_ttl then
        retention_ttl = options.activity_ttl
      else
        retention_ttl = math.max(3600, math.ceil(math.max(
          conf.queue_timeout or 120,
          conf.polling_idle_timeout or 210,
          conf.lease_ttl or 300)) + 360)
      end
    end
    return {
      version = 1,
      fingerprint = table.concat({
        transport, owner, capacity, runtime,
      }, ":"),
      transport_digest = transport,
      owner_digest = owner,
      capacity_config_digest = capacity,
      runtime_digest = runtime,
      route_key = route_key,
      retention_ttl = retention_ttl,
    }
  end

  local storage = {}
  function storage.background_descriptor(route_key, conf)
    return descriptor_for(route_key, conf)
  end
  function storage.new(route_key, conf)
    local backend = {}
    function backend:background_cleanup_state(queue_timeout, idle_timeout)
      active_cleanup_calls = active_cleanup_calls + 1
      if active_cleanup_calls > max_concurrent_cleanup_calls then
        max_concurrent_cleanup_calls = active_cleanup_calls
      end
      redis_calls[#redis_calls + 1] = {
        route_key = route_key,
        queue_timeout = queue_timeout,
        idle_timeout = idle_timeout,
        monotonic_at = monotonic_now,
        wall_at = wall_now,
        context = current_context,
        redis_password = (conf.redis or {}).password,
      }
      redis_calls_by_route[route_key] =
        (redis_calls_by_route[route_key] or 0) + 1
      if background_behavior then
        local ok, state, behavior_err = pcall(background_behavior, {
          route_key = route_key,
          conf = conf,
          call_index = #redis_calls,
          queue_timeout = queue_timeout,
          idle_timeout = idle_timeout,
        })
        active_cleanup_calls = active_cleanup_calls - 1
        if not ok then error(state, 0) end
        if state ~= nil or behavior_err ~= nil then
          return state, behavior_err
        end
      else
        active_cleanup_calls = active_cleanup_calls - 1
      end
      local route_state = conf.route_states and conf.route_states[route_key]
      return route_state or {
        cleaned = 0,
        queue_cleaned = 0,
        leases_cleaned = 0,
        pending = 0,
        queue_remove_seq = 0,
        queue_size = 0,
        inflight = 0,
      }
    end
    function backend:get_detailed_state()
      detailed_state_calls = detailed_state_calls + 1
      error("background coordinator must not call get_detailed_state")
    end
    return backend
  end

  local locks = {}
  package.loaded["resty.lock"] = {
    new = function()
      local held
      return {
        lock = function(_, key)
          if lock_failure and key:find(lock_failure.pattern, 1, true) then
            lock_failure.remaining = lock_failure.remaining - 1
            if lock_failure.remaining <= 0 then lock_failure = nil end
            return nil, "simulated_lock_failure"
          end
          -- Like resty.lock (exptime 2): a busy key fails an immediate
          -- lock.  Lock keys are kept out of the mutation log.
          if locks[key] and locks[key] > monotonic_now then
            return nil, "timeout"
          end
          locks[key] = monotonic_now + 2
          held = key
          return 0
        end,
        unlock = function()
          if held then locks[held] = nil held = nil end
          return true
        end,
      }
    end,
  }
  package.loaded["resty.core.time"] = {
    monotonic_time = function() return monotonic_now end,
  }
  package.loaded["resty.openssl.digest"] = {
    new = function(algorithm)
      assert_equal(algorithm, "sha256", "coordinator digest algorithm")
      local value = ""
      return {
        update = function(_, chunk)
          value = value .. chunk
          return true
        end,
        final = function()
          local hex = fake_md5("sha256-a\0" .. value)
            .. fake_md5("sha256-b\0" .. value)
          return (hex:gsub("..", function(byte)
            return string.char(tonumber(byte, 16))
          end))
        end,
      }
    end,
  }
  package.loaded["kong.plugins.waiting-room.helpers"] = {
    ROUTE_STALE_TTL = options.activity_ttl or 3600,
    metrics = metric_methods,
  }
  package.loaded["kong.plugins.waiting-room.storage_redis_v7"] = storage

  _G.ngx = {
    null = {},
    now = function() return wall_now end,
    md5 = fake_md5,
    shared = { waiting_room_store = shared },
    worker = {
      id = function() return current_worker_id end,
      pid = function() return current_worker_pid end,
    },
    timer = {
      every = function(interval, callback)
        if options.timer_error then
          return nil, options.timer_error
        end
        timers[#timers + 1] = {
          interval = interval,
          callback = callback,
          worker_id = current_worker_id,
          worker_pid = current_worker_pid,
        }
        return true
      end,
    },
  }
  _G.kong = {
    log = setmetatable({}, {
      __index = function(_, level)
        return function(...)
          logs[#logs + 1] = { level = level, values = { ... } }
        end
      end,
    }),
    vault = {
      update = function(conf)
        vault_update_calls = vault_update_calls + 1
        if vault_update_error then error(vault_update_error) end
        local references = type(conf["$refs"]) == "table"
          and conf["$refs"] or nil
        local redis_refs = type(references) == "table" and references.redis or nil
        if type(redis_refs) == "table" and type(redis_refs.password) == "string" then
          conf.redis = conf.redis or {}
          conf.redis.password = vault_password or ""
        end
        if references and type(references.queue_token_secret) == "string" then
          conf.queue_token_secret = "unexpected-background-secret-mutation"
        end
        return conf
      end,
    },
  }

  package.path = "./?.lua;" .. package.path
  package.loaded["kong.plugins.waiting-room.redis_identity"] =
    assert(loadfile("kong/plugins/waiting-room/redis_identity.lua"))()

  local function load_instance()
    return assert(loadfile("kong/plugins/waiting-room/background_coordinator.lua"))()
  end

  local module = load_instance()

  local function set_worker(id, pid)
    current_worker_id = id
    current_worker_pid = pid or (4100 + id)
  end

  local function fire_timer(index)
    local timer = assert(timers[index or 1], "coordinator timer missing")
    timer.callback(false)
  end

  local function assert_dense_ring(expected_count)
    local snapshot = module._snapshot()
    assert_equal(snapshot.count, expected_count, "registry count")
    local entries = shared:raw_entries()
    local slots = 0
    local indexes = 0
    for key in pairs(entries) do
      if key:find("^wr:bg:v1:slot:") then slots = slots + 1 end
      if key:find("^wr:bg:v1:index:") then indexes = indexes + 1 end
    end
    assert_equal(slots, expected_count, "dense ring slot cardinality")
    assert_equal(indexes, expected_count, "dense ring index cardinality")
    for index = 1, expected_count do
      local id = entries["wr:bg:v1:slot:" .. tostring(index)]
      assert_true(type(id) == "string", "dense ring has no slot holes")
      assert_equal(entries["wr:bg:v1:index:" .. id], index,
        "slot and reverse index agree")
    end
  end

  -- Ring consistency through the module's own structural check (slots
  -- 1..count, reverse indexes, boundary).  Unlike assert_dense_ring it
  -- tolerates leftovers of an identity outside the ring, which a crash can
  -- leave and the identity's next touch reclaims.
  local function assert_ring(expected_count)
    local snapshot, err = module._diagnostic_snapshot(0)
    assert_true(snapshot ~= nil, "ring diagnostic: " .. tostring(err))
    assert_equal(snapshot.count, expected_count, "ring count")
  end

  return {
    module = module,
    new_instance = load_instance,
    assert_ring = assert_ring,
    shared = shared,
    storage = storage,
    timers = timers,
    logs = logs,
    metric_calls = metric_calls,
    shared_mutations = shared_mutations,
    shared_read_count = function(key) return shared_reads[key] or 0 end,
    mutate_after_next_read = function(key, value)
      assert_true(shared_read_mutation == nil,
        "only one shared read mutation may be armed")
      shared_read_mutation = { key = key, value = value }
    end,
    on_next_read = function(key, callback) read_hooks[key] = callback end,
    redis_calls = redis_calls,
    redis_calls_by_route = redis_calls_by_route,
    descriptor_for = descriptor_for,
    set_worker = set_worker,
    hold_lock = function(key) locks[key] = monotonic_now + 2 end,
    release_lock = function(key) locks[key] = nil end,
    fire_timer = fire_timer,
    assert_dense_ring = assert_dense_ring,
    advance_monotonic = function(delta) monotonic_now = monotonic_now + delta end,
    step_wall = function(delta) wall_now = wall_now + delta end,
    set_context = function(value) current_context = value end,
    fail_safe_set_once = function(pattern)
      safe_set_failure = { pattern = pattern, remaining = 1 }
    end,
    fail_safe_set_sequence = function(patterns)
      safe_set_failures = {}
      for index, pattern in ipairs(patterns) do
        safe_set_failures[index] = pattern
      end
    end,
    fail_expire_once = function(pattern) expire_failure = pattern end,
    fail_lock_once = function(pattern)
      lock_failure = { pattern = pattern, remaining = 1 }
    end,
    fail_delete_once = function(pattern) delete_failure = pattern end,
    set_vault_password = function(value) vault_password = value end,
    set_vault_error = function(value) vault_update_error = value end,
    vault_update_calls = function() return vault_update_calls end,
    set_background_behavior = function(callback)
      background_behavior = callback
    end,
    max_concurrent_cleanup_calls = function()
      return max_concurrent_cleanup_calls
    end,
    monotonic_now = function() return monotonic_now end,
    wall_now = function() return wall_now end,
    detailed_state_calls = function() return detailed_state_calls end,
  }
end

local nest_redis_config = assert(loadfile("tests/support/nest_redis_config.lua"))()

local function generic_config(overrides)
  local conf = {
    strategy = "redis",
    redis_mode = "cluster",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    redis_timeout = 2000,
    queue_timeout = 120,
    polling_idle_timeout = 30,
    cleanup_batch = 100,
    redis_password = "contract-redis-secret",
    redis_username = "contract-redis-user",
    redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  }
  for key, value in pairs(overrides or {}) do conf[key] = value end
  return nest_redis_config(conf)
end

-- Item 3.2: standalone routes run on V7 too, so the coordinator schedules
-- them like Cluster routes, whatever their fail policy. Consumer-scoped
-- plugin instances stay out.
do
  local h = new_harness({ worker_id = 1, worker_pid = 4010 })
  assert_true(h.module.configure({}), "empty snapshot accepted")
  local empty_generation = h.module._snapshot().configuration_generation
  local standalone = generic_config({ redis_mode = "standalone",
    redis_host = "redis-standalone", fail_policy = "fail_open" })
  assert_true(h.module.configure({ standalone }), "standalone snapshot accepted")
  assert_true(h.module._snapshot().configuration_generation ~= empty_generation,
    "a standalone route is coordinated")
  assert_true(h.module.configure({ generic_config({ consumer_id = "c-1" }) }),
    "consumer-scoped snapshot accepted")
  assert_equal(h.module._snapshot().configuration_generation, empty_generation,
    "a consumer-scoped instance is not coordinated")
end

-- Finding 7: standalone routes, fail_closed and fail_open, side by side with a
-- Cluster route, each reach background cleanup against their own backend with
-- their own queue/idle timeouts (not only a changed snapshot fingerprint).
do
  local h = new_harness({ worker_id = 0, worker_pid = 4530 })
  local closed = generic_config({ redis_mode = "standalone",
    redis_host = "redis-a", fail_policy = "fail_closed",
    route_id = "sa-closed", service_id = "service",
    queue_timeout = 111, polling_idle_timeout = 22 })
  local open = generic_config({ redis_mode = "standalone",
    redis_host = "redis-b", fail_policy = "fail_open",
    route_id = "sa-open", service_id = "service",
    queue_timeout = 133, polling_idle_timeout = 44 })
  local cluster = generic_config({ redis_mode = "cluster",
    route_id = "cluster", service_id = "service",
    queue_timeout = 155, polling_idle_timeout = 66 })
  assert_true(h.module.configure({ closed, open, cluster }),
    "standalone and cluster snapshot accepted")
  assert_true(h.module.init_worker(), "mixed-mode coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local routes = {
    { "sa-closed:service", closed },
    { "sa-open:service", open },
    { "cluster:service", cluster },
  }
  for _, entry in ipairs(routes) do
    assert_true(h.module.touch(h.descriptor_for(entry[1], entry[2])),
      "route registers: " .. entry[1])
  end
  h.advance_monotonic(1)
  h.fire_timer()
  for _, entry in ipairs(routes) do
    assert_equal(h.redis_calls_by_route[entry[1]], 1,
      "background cleanup reaches the route backend: " .. entry[1])
    local found
    for _, call in ipairs(h.redis_calls) do
      if call.route_key == entry[1] then found = call end
    end
    assert_equal(found.queue_timeout, entry[2].queue_timeout,
      "cleanup queue_timeout of " .. entry[1])
    assert_equal(found.idle_timeout, entry[2].polling_idle_timeout,
      "cleanup idle timeout of " .. entry[1])
  end
  assert_equal(#h.redis_calls, 3, "one cleanup per route, no cross-talk")
end

-- Registration is admitted only while a configured worker-0 coordinator is
-- actively heartbeating.  Timer failure/stall is therefore fail-closed, and a
-- replacement generation cannot prune the shared ring before its first valid
-- configure snapshot.
do
  local failed = new_harness({
    worker_id = 0,
    worker_pid = 4050,
    timer_error = "simulated_timer_failure",
  })
  local conf = generic_config()
  assert_true(failed.module.configure({ conf }),
    "timer-failure config snapshot is valid")
  local initialized, init_err = failed.module.init_worker()
  assert_true(not initialized, "timer failure rejects coordinator startup")
  assert_contains(init_err, "simulated_timer_failure",
    "timer startup error is returned")
  local touched, touch_err = failed.module.touch(
    failed.descriptor_for("timer-failure:service", conf))
  assert_true(not touched, "timer failure rejects queue ownership")
  assert_equal(touch_err, "coordinator_not_ready",
    "timer failure is a fail-closed readiness error")

  local h = new_harness({ worker_id = 0, worker_pid = 4100 })
  assert_true(h.module.configure({ conf }), "readiness config accepted")
  local before_ready, before_ready_err = h.module.touch(
    h.descriptor_for("before-ready:service", conf))
  assert_true(not before_ready, "configure without a heartbeat is not ready")
  assert_equal(before_ready_err, "coordinator_not_ready",
    "pre-heartbeat access is fail-closed")
  assert_true(h.module.init_worker(), "readiness timer starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module._snapshot().ready ~= nil,
    "first configured tick publishes readiness")
  assert_equal(h.shared:ttl("wr:bg:v1:leader"), 2,
    "idle leader expires before the readiness handoff window")
  assert_equal(h.shared:ttl("wr:bg:v1:ready"), 3,
    "readiness leaves one second for replacement takeover")
  assert_true(h.module.touch(h.descriptor_for("ready:service", conf)),
    "fresh heartbeat admits registry publication")

  h.shared:set("wr:bg:v1:ready", "stale-generation", 3)
  local mismatched, mismatch_err = h.module.touch(
    h.descriptor_for("wrong-generation:service", conf))
  assert_true(not mismatched,
    "readiness token from another generation is rejected")
  assert_equal(mismatch_err, "coordinator_not_ready",
    "readiness must match the live leader token")
  h.fire_timer()

  h.advance_monotonic(4)
  local stale, stale_err = h.module.touch(
    h.descriptor_for("stale-ready:service", conf))
  assert_true(not stale, "stale heartbeat rejects registry publication")
  assert_equal(stale_err, "coordinator_not_ready",
    "stale heartbeat has an explicit fail-closed error")
  h.fire_timer()
  assert_true(h.module.touch(
    h.descriptor_for("readiness-restored:service", conf)),
    "next healthy tick restores readiness")

  h.set_worker(0, 6100)
  local replacement = h.new_instance()
  assert_true(replacement.init_worker(),
    "replacement timer can start before configure callback")
  h.advance_monotonic(11)
  replacement._tick()
  assert_equal(replacement._snapshot().count, 2,
    "unconfigured replacement does not prune inherited owners")
  assert_true(replacement.configure({ conf }),
    "replacement receives an atomic config snapshot")
  replacement._tick()
  assert_equal(replacement._snapshot().count, 2,
    "configured replacement retains resolvable inherited owners")
end

-- Heartbeat readiness is bound to the complete Cluster config generation on
-- every worker.  A newly configured access worker cannot publish/mutate while
-- worker 0 still owns the preceding generation.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4150 })
  local old_conf = generic_config()
  local new_conf = generic_config({
    route_id = "generation-new",
    service_id = "service",
  })
  assert_true(h.module.configure({ old_conf }),
    "old config generation accepted")
  assert_true(h.module.init_worker(), "old config coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()

  h.set_worker(1, 4151)
  local access_generation = h.new_instance()
  assert_true(access_generation.configure({ new_conf }),
    "new access-worker generation validates locally")
  local mixed, mixed_err = access_generation.touch(
    h.descriptor_for("generation-new:service", new_conf))
  assert_true(not mixed, "mixed config generation is rejected")
  assert_equal(mixed_err, "coordinator_not_ready",
    "mixed generation fails before Redis ownership mutation")
  assert_equal(access_generation._snapshot().count, 0,
    "mixed generation cannot enter the shared ring")

  h.set_worker(0, 4150)
  assert_true(h.module.configure({ new_conf }),
    "worker 0 installs the new config generation")
  assert_equal(h.module._snapshot().ready, nil,
    "worker-0 snapshot swap immediately revokes old readiness")
  h.fire_timer()
  h.set_worker(1, 4151)
  assert_true(access_generation.touch(
    h.descriptor_for("generation-new:service", new_conf)),
    "matching access/coordinator generations admit publication")
end

-- Generation framing is order-independent but multiplicity-sensitive.  An
-- iterator rebuild with the same semantic snapshot must not create a 503
-- heartbeat gap; an actual generation change still revokes immediately.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4160 })
  local conf_a = generic_config({
    route_id = "stable-order-a",
    service_id = "service",
    queue_token_secret = "queue-token-secret-a",
  })
  local conf_b = generic_config({
    route_id = "stable-order-b",
    service_id = "service",
    queue_token_secret = "queue-token-secret-b",
  })
  assert_true(h.module.configure({ conf_a, conf_b }),
    "ordered generation config accepted")
  assert_true(h.module.init_worker(), "ordered generation timer starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local generation = h.module._snapshot().configuration_generation
  local ready = h.module._snapshot().ready

  assert_true(h.module.configure({ conf_b, conf_a }),
    "reversed equivalent snapshot accepted")
  assert_equal(h.module._snapshot().configuration_generation, generation,
    "config generation is independent of iterator order")
  assert_equal(h.module._snapshot().ready, ready,
    "same generation preserves continuous readiness")
  assert_true(h.module.touch(
    h.descriptor_for("stable-order-a:service", conf_a)),
    "same-generation rebuild admits access without a heartbeat gap")

  assert_true(h.module.configure({ conf_a, conf_b, conf_a }),
    "duplicate-bearing snapshot remains structurally valid")
  assert_true(h.module._snapshot().configuration_generation ~= generation,
    "config generation preserves duplicate multiplicity")
  assert_equal(h.module._snapshot().ready, nil,
    "multiplicity change revokes the preceding generation")
  local duplicate_generation = h.module._snapshot().configuration_generation
  assert_true(h.module.configure(nil), "empty generation is accepted")
  assert_true(h.module._snapshot().configuration_generation
      ~= duplicate_generation,
    "empty and nonempty generations are distinct")
end

-- Although OpenResty shared-dict deletion is unconditional, an unexpected
-- exception at the generation fence must still clear local configuration so
-- the worker cannot match and use a stale shared heartbeat.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4165 })
  local old_conf = generic_config({
    route_id = "delete-fence-old",
    service_id = "service",
  })
  local new_conf = generic_config({
    route_id = "delete-fence-new",
    service_id = "service",
  })
  assert_true(h.module.configure({ old_conf }),
    "delete-fence baseline config accepted")
  assert_true(h.module.init_worker(), "delete-fence timer starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module._snapshot().ready ~= nil,
    "delete-fence baseline heartbeat exists")

  h.fail_delete_once("wr:bg:v1:ready")
  local installed, install_err = h.module.configure({ new_conf })
  assert_true(not installed,
    "readiness-delete exception rejects the new snapshot")
  assert_equal(install_err, "config_readiness_invalidation_failed",
    "readiness-delete exception has a fixed error")
  assert_equal(h.module._snapshot().configuration_ready, false,
    "readiness-delete exception clears local readiness")
  assert_equal(h.module._snapshot().configuration_generation, nil,
    "readiness-delete exception clears the local generation")
  local stale, stale_err = h.module.touch(
    h.descriptor_for("delete-fence-old:service", old_conf))
  assert_true(not stale,
    "worker cannot use a stale heartbeat after delete exception")
  assert_equal(stale_err, "coordinator_not_ready",
    "delete exception remains fail-closed")

  assert_true(h.module.configure({ new_conf }),
    "later valid config recovers after delete exception")
  h.fire_timer()
  assert_true(h.module.touch(
    h.descriptor_for("delete-fence-new:service", new_conf)),
    "recovered generation admits only after a fresh heartbeat")
end

-- A worker-0-first reload also closes the preceding generation immediately.
-- This includes transition to an empty snapshot: no old access worker can
-- publish another owner while the coordinator has already discarded its map.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4170 })
  local old_conf = generic_config({
    route_id = "worker0-first-old",
    service_id = "service",
  })
  local new_conf = generic_config({
    route_id = "worker0-first-new",
    service_id = "service",
  })
  assert_true(h.module.configure({ old_conf }),
    "worker-0-first baseline generation accepted")
  assert_true(h.module.init_worker(),
    "worker-0-first coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()

  h.set_worker(1, 4171)
  local old_access = h.new_instance()
  assert_true(old_access.configure({ old_conf }),
    "old access generation validates locally")
  assert_true(old_access.touch(
    h.descriptor_for("worker0-first-old:service", old_conf)),
    "old generation is initially admitted")
  assert_equal(old_access._snapshot().count, 1,
    "baseline generation publishes exactly one owner")

  h.set_worker(0, 4170)
  assert_true(h.module.configure({ new_conf }),
    "worker 0 swaps to the new generation first")
  assert_equal(h.module._snapshot().ready, nil,
    "new worker-0 snapshot revokes old heartbeat before its next tick")

  h.set_worker(1, 4171)
  local stale, stale_err = old_access.touch(
    h.descriptor_for("worker0-first-stale:service", old_conf))
  assert_true(not stale,
    "old access worker is rejected after worker-0-first reload")
  assert_equal(stale_err, "coordinator_not_ready",
    "worker-0-first mismatch fails closed")
  assert_equal(old_access._snapshot().count, 1,
    "rejected old generation cannot mutate the registry")

  h.set_worker(0, 4170)
  h.fire_timer()
  h.set_worker(1, 4171)
  local stale_after_heartbeat, stale_after_heartbeat_err = old_access.touch(
    h.descriptor_for("worker0-first-stale:service", old_conf))
  assert_true(not stale_after_heartbeat,
    "old generation remains rejected after new heartbeat")
  assert_equal(stale_after_heartbeat_err, "coordinator_not_ready",
    "new heartbeat is generation-bound")

  h.set_worker(0, 4170)
  assert_true(h.module.configure(nil),
    "worker 0 accepts Kong's nil empty generation")
  assert_equal(h.module._snapshot().ready, nil,
    "empty snapshot immediately revokes the preceding heartbeat")
  h.set_worker(1, 4171)
  local stale_empty, stale_empty_err = old_access.touch(
    h.descriptor_for("worker0-first-empty:service", old_conf))
  assert_true(not stale_empty,
    "old access worker is rejected after transition to empty config")
  assert_equal(stale_empty_err, "coordinator_not_ready",
    "old-to-empty transition fails closed")
  assert_equal(old_access._snapshot().count, 1,
    "old-to-empty transition admits no registry mutation")

  local invalid, invalid_err = h.module.configure(false)
  assert_true(not invalid,
    "non-nil non-table config snapshots remain invalid")
  assert_equal(invalid_err, "config_snapshot_invalid",
    "only Kong's nil lifecycle value normalizes to empty")
end

-- Any worker may lead: every worker runs its own timer and the
-- shared lock/epoch keep one leader.  A request observed by a non-leader
-- worker is visible to the leader through the shared registry, and due times
-- are driven by monotonic time rather than wall-clock steps.
do
  local h = new_harness({ worker_id = 3, worker_pid = 4303 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "worker 3 accepts config snapshot")
  assert_true(h.module.init_worker(), "nonzero worker init succeeds")
  assert_equal(#h.timers, 1, "nonzero worker creates its own timer")
  assert_equal(h.timers[1].worker_id, 3, "timer belongs to worker 3")

  h.set_worker(0, 4400)
  local worker0 = h.new_instance()
  assert_true(worker0.configure({ conf }), "worker 0 accepts config snapshot")
  assert_true(worker0.init_worker(), "worker 0 starts coordinator")
  assert_equal(#h.timers, 2, "every worker owns one timer")
  h.advance_monotonic(1)
  h.fire_timer(2)
  assert_equal(h.module._snapshot().leader, "4400:1", "worker 0 leads first")

  h.set_worker(3, 4303)
  local descriptor = h.descriptor_for("cross-worker:service", conf)
  assert_true(h.module.touch(descriptor), "nonzero worker publishes activity")
  assert_equal(h.module._snapshot().count, 1,
    "cross-worker route is registered pod-wide")
  assert_true(h.module.init_worker(), "init_worker is idempotent")
  assert_equal(#h.timers, 2, "a worker cannot duplicate its own timer")

  h.set_worker(0, 4400)
  h.fire_timer(2)
  assert_equal(#h.redis_calls, 1,
    "leader processes activity published by another worker")
  assert_equal(h.redis_calls[1].route_key, "cross-worker:service",
    "cross-worker route identity is preserved")
  h.set_worker(3, 4303)
  h.fire_timer(1)
  assert_equal(#h.redis_calls, 1, "the standby worker does no cleanup")
  h.set_worker(0, 4400)

  h.step_wall(86400 * 365)
  h.fire_timer()
  h.step_wall(-86400 * 730)
  h.fire_timer()
  assert_equal(#h.redis_calls, 1,
    "wall-clock jumps do not make an empty queue due")
  h.advance_monotonic(300)
  h.fire_timer()
  assert_equal(#h.redis_calls, 2,
    "monotonic due interval controls the next evaluation")
  assert_equal(h.detailed_state_calls(), 0,
    "coordinator uses the combined cleanup/state primitive only")
end

-- Capacity-group routes with the same owner/config/runtime identity occupy one
-- registry slot.  Shared memory contains only opaque digests and route scope,
-- never the Redis credentials retained in the worker-local config snapshot.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4500 })
  local conf = generic_config({
    capacity_group = "shared-capacity-owner",
    queue_token_secret = "capacity-queue-token-secret",
  })
  assert_true(h.module.configure({ conf }), "capacity config accepted")
  assert_true(h.module.init_worker(), "capacity coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  h.set_worker(2, 4502)
  local first = h.descriptor_for("capacity-a:service", conf)
  local second = h.descriptor_for("capacity-b:service", conf)
  assert_equal(first.fingerprint, second.fingerprint,
    "capacity group has one owner fingerprint")
  assert_true(h.module.touch(first), "first capacity route registers")
  assert_true(h.module.touch(second), "duplicate capacity route deduplicates")
  h.assert_dense_ring(1)

  local serialized = {}
  for key, value in pairs(h.shared:raw_entries()) do
    assert_true(type(value) == "string" or type(value) == "number"
        or type(value) == "boolean",
      "shared registry stores scalar evidence, never a config table")
    serialized[#serialized + 1] = tostring(key) .. "=" .. tostring(value)
  end
  local shared_dump = table.concat(serialized, "\n")
  assert_true(not shared_dump:find(conf.redis_password, 1, true),
    "shared registry excludes Redis password")
  assert_true(not shared_dump:find(conf.redis_username, 1, true),
    "shared registry excludes Redis username")
  assert_true(not shared_dump:find(conf.queue_token_secret, 1, true),
    "shared registry excludes queue-token secret")

  h.set_worker(0, 4500)
  h.fire_timer()
  assert_equal(#h.redis_calls, 1,
    "deduplicated capacity owner uses one Redis operation")
  assert_equal(h.detailed_state_calls(), 0,
    "capacity evaluation never calls get_detailed_state")
end

-- Vault-backed Redis rotation keeps one coordinator owner/generation while
-- every background Redis construction refreshes the resolved credential from
-- Kong's cache.  Refresh failure performs no Redis call and retries boundedly.
do
  local vault_reference = "{vault://env/waiting-room-redis-password}"
  local h = new_harness({
    worker_id = 0,
    worker_pid = 4510,
    vault_password = "vault-value-a",
  })
  local conf = generic_config({
    redis_password = "",
    queue_token_secret = "queue-token-value-before-background-refresh",
  })
  conf["$refs"] = {
    redis = { password = vault_reference },
    queue_token_secret = "{vault://env/waiting-room-queue-token-secret}",
  }
  local descriptor_unresolved = h.descriptor_for(
    "vault-rotation:service", conf)
  assert_true(h.module.configure({ conf }),
    "unresolved Vault reference configures a stable generation")
  assert_true(h.module.init_worker(), "Vault coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local generation = h.module._snapshot().configuration_generation
  local ready = h.module._snapshot().ready

  conf.redis.password = "stale-vault-value-a"
  local descriptor_resolved = h.descriptor_for(
    "vault-rotation:service", conf)
  assert_equal(descriptor_resolved.fingerprint,
    descriptor_unresolved.fingerprint,
    "resolved secret value does not split a reference-backed owner")
  assert_true(h.module.touch(descriptor_resolved),
    "reference-backed owner registers once")
  h.set_vault_password("vault-value-b")
  h.fire_timer()
  assert_equal(#h.redis_calls, 1,
    "Vault-backed background owner performs one Redis operation")
  assert_equal(h.redis_calls[1].redis_password, "vault-value-b",
    "background Redis construction observes the refreshed secret")
  assert_equal(conf.queue_token_secret,
    "queue-token-value-before-background-refresh",
    "background refresh does not mutate unrelated referenceable secrets")
  h.assert_dense_ring(1)
  assert_equal(h.module._snapshot().configuration_generation, generation,
    "resolved rotation preserves coordinator generation")
  assert_equal(h.module._snapshot().ready, ready,
    "resolved rotation preserves heartbeat readiness")

  h.set_vault_error("simulated_vault_cache_failure")
  h.advance_monotonic(300)
  h.fire_timer()
  assert_equal(#h.redis_calls, 1,
    "Vault refresh failure performs no Redis operation")
  h.set_vault_error(nil)
  h.set_vault_password("vault-value-c")
  h.advance_monotonic(30)
  h.fire_timer()
  assert_equal(#h.redis_calls, 2,
    "Vault refresh recovery retries on the bounded hot interval")
  assert_equal(h.redis_calls[2].redis_password, "vault-value-c",
    "recovered background call uses the latest cached secret")

  local serialized = {}
  for key, value in pairs(h.shared:raw_entries()) do
    serialized[#serialized + 1] = tostring(key) .. "=" .. tostring(value)
  end
  local shared_dump = table.concat(serialized, "\n")
  for _, sensitive in ipairs({
    "stale-vault-value-a", "vault-value-b", "vault-value-c",
    vault_reference,
  }) do
    assert_true(not shared_dump:find(sensitive, 1, true),
      "shared coordinator state excludes Vault material")
  end
end

-- A capacity owner survives removal of the route that most recently published
-- it when another exact route with the same full fingerprint remains valid.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4520 })
  local conf_a = generic_config({
    capacity_group = "alias-owner",
    route_id = "alias-a",
    service_id = "service",
  })
  local conf_b = generic_config({
    capacity_group = "alias-owner",
    route_id = "alias-b",
    service_id = "service",
  })
  assert_true(h.module.configure({ conf_a, conf_b }),
    "capacity aliases configure together")
  assert_true(h.module.init_worker(), "capacity alias coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  h.set_worker(2, 4522)
  assert_true(h.module.touch(
    h.descriptor_for("alias-a:service", conf_a)),
    "first capacity alias registers the owner")
  h.set_worker(0, 4520)
  assert_true(h.module.configure({ conf_b }),
    "remaining capacity alias replaces the snapshot")
  h.fire_timer()
  h.assert_dense_ring(1)
  assert_equal(h.redis_calls_by_route["alias-b:service"], 1,
    "full-fingerprint resolution moves cleanup to the valid alias")
  assert_equal(h.redis_calls_by_route["alias-a:service"], nil,
    "removed alias is not used for Redis cleanup")
end

-- One config whose descriptor cannot be built (e.g. a retention beyond the
-- bounded horizon) is left out of the snapshot; it never revokes readiness
-- for the other routes (fix round 1, finding 3).
do
  local h = new_harness({ worker_id = 0, worker_pid = 4520 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "baseline config accepted")
  assert_true(h.module.init_worker(), "coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("good:service", conf)),
    "valid route registers before the bad config arrives")

  local invalid = generic_config({ route_id = "bad",
    background_descriptor_error = true })
  local configured = h.module.configure({ conf, invalid })
  assert_true(configured, "snapshot with one bad descriptor is accepted")
  assert_equal(h.module._snapshot().configuration_ready, true,
    "one bad descriptor keeps local configuration readiness")
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("good:service", conf)),
    "other routes keep admission next to a bad descriptor")
  assert_true(h.redis_calls_by_route["good:service"] ~= nil,
    "other routes keep their background work")

  local bad_valid = generic_config({ route_id = "bad",
    background_retention_ttl = 0 })
  assert_true(h.module.configure({ conf, bad_valid }),
    "snapshot with one invalid descriptor (retention) is accepted")
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("good:service", conf)),
    "invalid descriptor does not revoke the other routes")
end

-- Kong installs a rebuilt plugin iterator regardless of configure's return
-- value.  Therefore every rejected snapshot must discard the old local
-- generation and revoke worker-0 readiness instead of admitting new requests
-- against stale resolver tables.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4530 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "atomic baseline config accepted")
  assert_true(h.module.init_worker(), "atomic config coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()

  local sparse, sparse_err = h.module.configure({
    [1] = conf,
    [3] = conf,
  })
  assert_true(not sparse, "sparse config snapshot is rejected")
  assert_equal(sparse_err, "config_snapshot_invalid",
    "sparse snapshot cannot truncate atomic validation")

  local oversized = {}
  for index = 1, h.module.MAX_REGISTRY + 1 do
    oversized[index] = generic_config({
      route_id = "oversized-" .. tostring(index),
      service_id = "service",
    })
  end
  local bounded, bounded_err = h.module.configure(oversized)
  assert_true(not bounded, "oversized config snapshot is rejected")
  assert_equal(bounded_err, "config_snapshot_capacity_exceeded",
    "config snapshot has an explicit hard-cap error")
  local rejected, rejected_err = h.module.touch(
    h.descriptor_for("atomic-next:service", conf))
  assert_true(not rejected,
    "capacity rejection does not retain the preceding snapshot")
  assert_equal(rejected_err, "coordinator_not_ready",
    "capacity rejection remains fail-closed")
  h.fire_timer()
  assert_equal(h.redis_calls_by_route["atomic-next:service"], nil,
    "capacity rejection performs no stale Redis resolution")

  assert_true(h.module.configure({ conf }),
    "a later valid snapshot recovers local configuration")
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("atomic-recovered:service", conf)),
    "valid reconfigure restores admission after rejection")
end

-- Registry publication is transactional.  A shared-dict write failure or a
-- contended structural lock leaves no partial dense-ring member, and the next
-- request can retry registration without requiring a worker reload.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4550 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "failure-path config accepted")
  assert_true(h.module.init_worker(), "failure-path coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  h.set_worker(2, 4552)

  local write_descriptor = h.descriptor_for("write-retry:service", conf)
  h.fail_safe_set_once(":slot:")
  local written, write_err = h.module.touch(write_descriptor)
  assert_true(not written, "slot write failure rejects registration")
  assert_contains(write_err, "simulated_safe_set_failure",
    "slot write error is returned")
  h.assert_dense_ring(0)
  for key in pairs(h.shared:raw_entries()) do
    assert_true(not key:find(":fingerprint:", 1, true)
        and not key:find(":route:", 1, true)
        and not key:find(":due:", 1, true),
      "failed transaction rolls back registry artifacts")
  end
  assert_true(h.module.touch(write_descriptor),
    "next request retries shared-dict registration")
  h.assert_dense_ring(1)

  local lock_descriptor = h.descriptor_for("lock-retry:service", conf)
  h.fail_lock_once("registry-lock")
  local locked, lock_err = h.module.touch(lock_descriptor)
  assert_true(not locked, "registry lock failure rejects registration")
  assert_contains(lock_err, "simulated_lock_failure",
    "registry lock error is returned")
  h.assert_dense_ring(1)
  assert_true(h.module.touch(lock_descriptor),
    "next request retries after registry lock failure")
  h.assert_dense_ring(2)

  local first_id = h.shared:get("wr:bg:v1:slot:1")
  h.shared:set("wr:bg:v1:due:" .. first_id, h.monotonic_now() + 300)
  h.fail_safe_set_once(":due:")
  local shortened, shorten_err = h.module.touch(write_descriptor)
  assert_true(not shortened, "fast-path due write failure is rejected")
  assert_contains(shorten_err, "simulated_safe_set_failure",
    "fast-path due error is propagated")

  local alias_conf = generic_config({ capacity_group = "rollback-owner" })
  local alias_a = h.descriptor_for("rollback-a:service", alias_conf)
  local alias_b = h.descriptor_for("rollback-b:service", alias_conf)
  assert_true(h.module.touch(alias_a), "rollback owner registers")
  local alias_id = h.shared:get("wr:bg:v1:slot:3")
  h.fail_safe_set_once(":activity:")
  local refreshed, refresh_err = h.module.touch(alias_b)
  assert_true(not refreshed, "activity refresh failure rejects alias update")
  assert_contains(refresh_err, "simulated_safe_set_failure",
    "activity refresh error is returned")
  assert_equal(h.shared:get("wr:bg:v1:route:" .. alias_id),
    "rollback-a:service", "failed alias update restores the previous route")
  assert_true(not h.module._snapshot().poisoned,
    "successful route rollback keeps the registry healthy")
end

-- If a dense-ring rollback itself fails, the duplicated slot it leaves is
-- repaired by the leader; registration keeps working (fix round 1,
-- finding 3: no poison marker that stops cleanup for good).
do
  local h = new_harness({
    worker_id = 0,
    worker_pid = 4580,
    activity_ttl = 5,
  })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "poison-path config accepted")
  assert_true(h.module.init_worker(), "poison-path coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("poison-a:service", conf)),
    "first poison-path owner registers")
  h.advance_monotonic(1)
  assert_true(h.module.touch(h.descriptor_for("poison-b:service", conf)),
    "second poison-path owner registers")
  h.advance_monotonic(4)
  h.fail_safe_set_sequence({ ":index:", ":slot:" })
  h.fire_timer()
  assert_true(not h.module._snapshot().poisoned,
    "failed structural rollback does not poison the shared registry")
  h.fire_timer()
  h.assert_ring(1)
  assert_true(h.module.touch(h.descriptor_for("poison-c:service", conf)),
    "registration works after the repair")
  h.assert_ring(2)
end

-- Expired activity removes a middle member by swapping the last dense slot;
-- the other active members retain valid reverse indexes and are still served.
do
  local h = new_harness({
    worker_id = 0,
    worker_pid = 4700,
    activity_ttl = 5,
  })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "activity config accepted")
  assert_true(h.module.init_worker(), "activity coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  h.set_worker(1, 4701)
  assert_true(h.module.touch(h.descriptor_for("expires:service", conf)),
    "first activity registers")
  h.advance_monotonic(1)
  assert_true(h.module.touch(h.descriptor_for("active-b:service", conf)),
    "second activity registers")
  assert_true(h.module.touch(h.descriptor_for("active-c:service", conf)),
    "third activity registers")
  h.assert_dense_ring(3)
  h.advance_monotonic(4)
  h.set_worker(0, 4700)
  h.fire_timer()
  h.assert_dense_ring(2)
  assert_equal(h.redis_calls_by_route["expires:service"], nil,
    "expired route is removed without Redis")
  assert_equal(h.redis_calls_by_route["active-b:service"], 1,
    "active route B survives dense swap")
  assert_equal(h.redis_calls_by_route["active-c:service"], 1,
    "active route C survives dense swap")
end

-- A backend callback that attempts to re-enter the same scheduler cannot run a
-- second cleanup concurrently.  The worker-local tick guard fails closed.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4750 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "re-entry config accepted")
  assert_true(h.module.init_worker(), "re-entry coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("reenter:service", conf)),
    "re-entry route registers")
  local reentered = false
  h.set_background_behavior(function()
    if not reentered then
      reentered = true
      h.module._tick()
    end
  end)
  h.fire_timer()
  assert_true(reentered, "backend exercised scheduler re-entry")
  assert_equal(#h.redis_calls, 1,
    "re-entered tick cannot start another cleanup")
  assert_equal(h.max_concurrent_cleanup_calls(), 1,
    "maximum concurrent cleanup remains one")
end

-- A healthy background Redis operation may consume two complete transport
-- deadlines.  Readiness follows the same bounded inflight fence so access
-- workers do not fail every owner while worker 0 is legitimately yielded.
-- The extension remains fail-closed: if the operation outlives that fence,
-- leadership, inflight ownership, and readiness all expire together.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4770 })
  local conf = generic_config({ redis_timeout = 2000 })
  assert_true(h.module.configure({ conf }),
    "operation-readiness config accepted")
  assert_true(h.module.init_worker(),
    "operation-readiness coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local descriptor = h.descriptor_for(
    "operation-readiness:service", conf)
  assert_true(h.module.touch(descriptor),
    "operation-readiness owner registers")

  h.set_worker(1, 4771)
  local access = h.new_instance()
  assert_true(access.configure({ conf }),
    "operation-readiness access worker config accepted")
  h.set_worker(0, 4770)

  h.set_background_behavior(function()
    assert_equal(h.shared:ttl("wr:bg:v1:leader"), 9,
      "operation extends leader through two Redis deadlines")
    assert_equal(h.shared:ttl("wr:bg:v1:inflight"), 9,
      "operation publishes the bounded inflight fence")
    assert_equal(h.shared:ttl("wr:bg:v1:ready"), 9,
      "operation readiness follows the bounded inflight fence")
    h.advance_monotonic(4)
    h.set_worker(1, 4771)
    local touched, touch_err = access.touch(descriptor)
    assert_true(touched,
      "access remains ready across two yielded Redis deadlines: "
        .. tostring(touch_err))
    assert_equal(h.shared:ttl("wr:bg:v1:ready"), 5,
      "yield consumes but does not reset the operation readiness fence")
    h.set_worker(0, 4770)
  end)
  h.fire_timer()
  assert_equal(h.shared:ttl("wr:bg:v1:leader"), 2,
    "completed operation restores the idle leader fence")
  assert_equal(h.shared:ttl("wr:bg:v1:ready"), 5,
    "completion never republishes or lengthens operation readiness")
  assert_equal(h.shared:get("wr:bg:v1:inflight"), nil,
    "completed operation removes the inflight fence")

  local expired = new_harness({ worker_id = 0, worker_pid = 4780 })
  assert_true(expired.module.configure({ conf }),
    "expired-operation config accepted")
  assert_true(expired.module.init_worker(),
    "expired-operation coordinator starts")
  expired.advance_monotonic(1)
  expired.fire_timer()
  local expired_descriptor = expired.descriptor_for(
    "expired-operation:service", conf)
  assert_true(expired.module.touch(expired_descriptor),
    "expired-operation owner registers")
  expired.set_background_behavior(function()
    assert_equal(expired.shared:ttl("wr:bg:v1:ready"), 9,
      "expired operation begins with one bounded readiness fence")
    expired.advance_monotonic(10)
  end)
  expired.fire_timer()
  assert_equal(expired.module._snapshot().leader, nil,
    "operation past its fence loses leadership")
  assert_equal(expired.module._snapshot().inflight, nil,
    "operation past its fence loses inflight ownership")
  assert_equal(expired.module._snapshot().ready, nil,
    "operation past its fence cannot retain readiness")
  local admitted, readiness_err = expired.module.touch(expired_descriptor)
  assert_true(not admitted,
    "expired operation fails subsequent access closed")
  assert_equal(readiness_err, "coordinator_not_ready",
    "expired operation reports the readiness failure")
end

-- A readiness extension is renewal-only.  If configuration/poison revokes the
-- heartbeat between the exact-token read and expiry renewal, cleanup is not started,
-- READY stays absent, and the operation fence is rolled back.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4790 })
  local conf = generic_config({ redis_timeout = 2000 })
  assert_true(h.module.configure({ conf }),
    "revoked-readiness config accepted")
  assert_true(h.module.init_worker(),
    "revoked-readiness coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local descriptor = h.descriptor_for("revoked-readiness:service", conf)
  assert_true(h.module.touch(descriptor),
    "revoked-readiness owner registers")
  h.mutate_after_next_read("wr:bg:v1:ready", nil)
  h.fire_timer()
  assert_equal(#h.redis_calls, 0,
    "revoked readiness prevents the Redis cleanup operation")
  assert_equal(h.module._snapshot().ready, nil,
    "renewal-only expiry cannot recreate revoked readiness")
  assert_equal(h.module._snapshot().inflight, nil,
    "failed readiness renewal rolls back inflight ownership")
  assert_equal(h.shared:ttl("wr:bg:v1:leader"), 2,
    "failed readiness renewal restores the idle leader fence")
  local admitted, readiness_err = h.module.touch(descriptor)
  assert_true(not admitted,
    "revoked readiness keeps request access fail-closed")
  assert_equal(readiness_err, "coordinator_not_ready",
    "revoked readiness reports the readiness failure")
end

-- A yielded operation must not resurrect READY after a config generation
-- change.  The next heartbeat is the only path allowed to publish the new
-- generation.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4795 })
  local conf = generic_config({ redis_timeout = 2000 })
  assert_true(h.module.configure({ conf }),
    "generation-revoke config accepted")
  assert_true(h.module.init_worker(),
    "generation-revoke coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local descriptor = h.descriptor_for("generation-revoke:service", conf)
  assert_true(h.module.touch(descriptor),
    "generation-revoke owner registers")
  local changed = generic_config({
    redis_timeout = 2000,
    capacity_digest = string.rep("e", 64),
  })
  local revoked_during_operation = false
  local mutation_floor = #h.shared_mutations
  h.set_background_behavior(function()
    assert_true(h.module.configure({ changed }),
      "yielded coordinator accepts the next config generation")
    assert_equal(h.module._snapshot().ready, nil,
      "generation change revokes readiness during the operation")
    revoked_during_operation = true
  end)
  h.fire_timer()
  assert_true(revoked_during_operation,
    "generation revoke occurred inside the yielded operation")
  assert_equal(h.module._snapshot().ready, nil,
    "operation completion cannot republish an old generation")
  assert_equal(h.module._snapshot().inflight, nil,
    "generation change still closes inflight ownership")
  for index = mutation_floor + 1, #h.shared_mutations do
    local key = h.shared_mutations[index].key
    assert_true(key ~= "wr:bg:v1:cursor"
        and not key:find("wr:bg:v1:due:", 1, true),
      "revoked operation cannot advance due/cursor state")
  end
  local admitted, readiness_err = h.module.touch(descriptor)
  assert_true(not admitted,
    "old-generation request access remains fail-closed")
  assert_equal(readiness_err, "coordinator_not_ready",
    "old generation reports the readiness failure")
end

-- Shared-dict expiry failures are fail-closed and cannot fall back to a
-- creating set operation.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4798 })
  local conf = generic_config({ redis_timeout = 2000 })
  assert_true(h.module.configure({ conf }),
    "expire-failure config accepted")
  assert_true(h.module.init_worker(),
    "expire-failure coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local descriptor = h.descriptor_for("expire-failure:service", conf)
  assert_true(h.module.touch(descriptor),
    "expire-failure owner registers")
  h.fail_expire_once("wr:bg:v1:ready")
  h.fire_timer()
  assert_equal(#h.redis_calls, 0,
    "expire failure prevents the Redis cleanup operation")
  assert_true(h.module._snapshot().ready ~= nil,
    "expire failure does not delete the prior heartbeat")
  assert_equal(h.module._snapshot().inflight, nil,
    "expire failure rolls back inflight ownership")
  assert_equal(h.shared:ttl("wr:bg:v1:leader"), 2,
    "expire failure restores the idle leader fence")
end

-- Failure to shorten the leader fence after a backend call must revoke the
-- exact operation readiness token.  Otherwise the extended LEADER+READY pair
-- could continue admitting requests after coordinator ownership is uncertain.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4799 })
  local conf = generic_config({ redis_timeout = 2000 })
  assert_true(h.module.configure({ conf }),
    "leader-reset-failure config accepted")
  assert_true(h.module.init_worker(),
    "leader-reset-failure coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  local descriptor = h.descriptor_for("leader-reset-failure:service", conf)
  assert_true(h.module.touch(descriptor),
    "leader-reset-failure owner registers")
  local mutation_floor = #h.shared_mutations
  h.set_background_behavior(function()
    h.fail_expire_once("wr:bg:v1:leader")
  end)
  h.fire_timer()
  assert_equal(h.module._snapshot().ready, nil,
    "leader reset failure revokes operation readiness")
  assert_equal(h.module._snapshot().inflight, nil,
    "leader reset failure closes inflight ownership")
  for index = mutation_floor + 1, #h.shared_mutations do
    local key = h.shared_mutations[index].key
    assert_true(key ~= "wr:bg:v1:cursor"
        and not key:find("wr:bg:v1:due:", 1, true),
      "uncertain coordinator cannot advance due/cursor state")
  end
  local admitted, readiness_err = h.module.touch(descriptor)
  assert_true(not admitted,
    "leader reset failure keeps request access fail-closed")
  assert_equal(readiness_err, "coordinator_not_ready",
    "leader reset failure reports the readiness failure")
end

-- Two worker-0 generations share one dictionary during a graceful restart.
-- The new PID cannot overlap the old 60-second Redis operation while its
-- inflight fence is alive.  Once that bounded fence expires it can take over;
-- the old callback is then forbidden from advancing due/cursor state.
do
  local h = new_harness({
    worker_id = 0,
    worker_pid = 4800,
    context = "old",
  })
  local old = h.module
  local conf = generic_config({ redis_timeout = 60000 })
  assert_true(old.configure({ conf }), "old generation config accepted")
  assert_true(old.init_worker(), "old generation timer starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(old.touch(h.descriptor_for("takeover:service", conf)),
    "takeover route registers")

  h.set_worker(0, 5800)
  h.set_context("new")
  local new = h.new_instance()
  assert_true(new.configure({ conf }), "new generation config accepted")
  assert_true(new.init_worker(), "new generation timer starts")
  assert_equal(#h.timers, 2,
    "old and new generations each have their worker-local timer")
  h.advance_monotonic(1)

  local mutation_cutoff
  h.set_background_behavior(function(call)
    if call.call_index ~= 1 then return end

    assert_equal(h.shared:ttl("wr:bg:v1:inflight"), 125,
      "two 60-second Redis deadlines receive the five-second fence margin")
    h.set_worker(0, 5800)
    h.set_context("new")
    new._tick()
    assert_equal(#h.redis_calls, 1,
      "new generation is standby while old inflight fence is live")
    h.advance_monotonic(124)
    new._tick()
    assert_equal(#h.redis_calls, 1,
      "new generation remains fenced through the timeout window")

    h.advance_monotonic(2)
    new._tick()
    assert_equal(#h.redis_calls, 2,
      "new generation takes over only after bounded fence expiry")
    assert_equal(h.redis_calls[2].context, "new",
      "post-expiry cleanup belongs to the new PID")
    mutation_cutoff = #h.shared_mutations
    h.set_worker(0, 4800)
    h.set_context("old")
  end)

  h.set_worker(0, 4800)
  h.set_context("old")
  old._tick()
  assert_true(mutation_cutoff ~= nil, "takeover path was exercised")
  for index = mutation_cutoff + 1, #h.shared_mutations do
    local mutation = h.shared_mutations[index]
    if mutation.context == "old" then
      assert_true(mutation.key ~= "wr:bg:v1:cursor"
          and not mutation.key:find(":due:", 1, true),
        "lease-lost callback cannot write cursor or due state")
    end
  end
  assert_equal(#h.redis_calls, 2,
    "lease loss does not trigger an extra old-generation cleanup")
end

-- Missing-config grace belongs to each owner, not to the global configure
-- timestamp.  Unrelated config churn cannot postpone pruning forever.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4590 })
  local target = generic_config({
    route_id = "missing-target",
    service_id = "service",
  })
  local unrelated = generic_config({
    route_id = "unrelated",
    service_id = "service",
  })
  assert_true(h.module.configure({ target, unrelated }),
    "per-owner grace configs accepted")
  assert_true(h.module.init_worker(), "per-owner grace coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module.touch(
    h.descriptor_for("missing-target:service", target)),
    "owner to prune registers")
  for _ = 1, 3 do
    assert_true(h.module.configure({ unrelated }),
      "unrelated configure churn remains valid")
    h.advance_monotonic(1)
    h.fire_timer()
  end
  h.assert_dense_ring(0)
  assert_equal(#h.redis_calls, 0,
    "missing owner pruning never calls Redis")
end

-- Activity retention covers the longest accepted Cluster queue/lease horizon
-- plus a complete cold scheduler interval, instead of expiring at a fixed hour.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4595 })
  local conf = generic_config({ queue_timeout = 86400 })
  assert_true(h.module.configure({ conf }), "long retention config accepted")
  assert_true(h.module.init_worker(), "long retention coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("long-retention:service", conf)),
    "long-retention owner registers")
  local owner_id = h.shared:get("wr:bg:v1:slot:1")
  assert_equal(h.shared:ttl("wr:bg:v1:activity:" .. owner_id), 86760,
    "activity TTL spans 24 hours plus the cold-scan margin")
end

-- The acceptance-only diagnostic is a module-owned, coherent dense-ring
-- snapshot.  It reads the registry count once under the structural lock,
-- exposes no config/fingerprint/credential material, and separates retryable
-- lock contention from deterministic malformed state.
do
  local empty = new_harness({ worker_id = 0, worker_pid = 4597 })
  local empty_conf = generic_config()
  assert_true(empty.module.configure({ empty_conf }),
    "diagnostic empty config accepted")
  assert_true(empty.module.init_worker(), "diagnostic empty timer starts")
  empty.advance_monotonic(1)
  empty.fire_timer()
  local empty_snapshot, empty_err, empty_retryable =
    empty.module._diagnostic_snapshot()
  assert_true(empty_snapshot ~= nil,
    "diagnostic zero-state snapshot succeeds: " .. tostring(empty_err))
  assert_equal(empty_retryable, nil,
    "successful diagnostic has no retry classification")
  assert_equal(empty_snapshot.count, 0, "diagnostic zero-state count")
  assert_equal(#empty_snapshot.entries, 0,
    "diagnostic zero-state entries is an empty sequence")

  local h = new_harness({ worker_id = 0, worker_pid = 4598 })
  local conf = generic_config({
    redis_password = "diagnostic-redis-secret",
    redis_username = "diagnostic-redis-user",
  })
  assert_true(h.module.configure({ conf }), "diagnostic config accepted")
  assert_true(h.module.init_worker(), "diagnostic coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  h.set_worker(2, 4602)
  local descriptor_a = h.descriptor_for("diagnostic-a:service", conf)
  local descriptor_b = h.descriptor_for("diagnostic-b:service", conf)
  assert_true(h.module.touch(descriptor_a),
    "first diagnostic owner registers")
  assert_true(h.module.touch(descriptor_b),
    "second diagnostic owner registers")

  local count_key = "wr:bg:v1:count"
  local reads_before = h.shared_read_count(count_key)
  local mutations_before = #h.shared_mutations
  local snapshot, snapshot_err, retryable = h.module._diagnostic_snapshot(0.01)
  assert_true(snapshot ~= nil,
    "coherent diagnostic succeeds: " .. tostring(snapshot_err))
  assert_equal(retryable, nil,
    "successful coherent diagnostic has no retry classification")
  assert_equal(h.shared_read_count(count_key) - reads_before, 1,
    "diagnostic reads registry count exactly once")
  assert_equal(#h.shared_mutations, mutations_before,
    "diagnostic snapshot is read-only")
  assert_equal(snapshot.count, 2, "diagnostic state and rows share count")
  assert_equal(#snapshot.entries, snapshot.count,
    "diagnostic enumerates the exact dense ring")
  assert_equal(snapshot.monotonic_now, h.monotonic_now(),
    "diagnostic monotonic reference is captured with the rows")
  assert_equal(snapshot.entries[1].route_key, "diagnostic-a:service",
    "diagnostic preserves first route ordering")
  assert_equal(snapshot.entries[2].route_key, "diagnostic-b:service",
    "diagnostic preserves second route ordering")
  for _, row in ipairs(snapshot.entries) do
    local field_count = 0
    for field in pairs(row) do
      assert_true(field == "opaque_id" or field == "route_key"
          or field == "due" or field == "activity",
        "diagnostic row exposes only its public contract")
      field_count = field_count + 1
    end
    assert_equal(field_count, 4, "diagnostic row contract is exact")
    assert_equal(row.fingerprint, nil,
      "diagnostic row never exposes the stored fingerprint")
  end

  local serialized = {}
  local function serialize(value)
    if type(value) == "table" then
      for key, child in pairs(value) do
        serialized[#serialized + 1] = tostring(key)
        serialize(child)
      end
    else
      serialized[#serialized + 1] = tostring(value)
    end
  end
  serialize(snapshot)
  local dump = table.concat(serialized, "\n")
  for _, private_value in ipairs({
    conf.redis_password, conf.redis_username,
    descriptor_a.fingerprint, descriptor_b.fingerprint,
  }) do
    assert_true(not dump:find(private_value, 1, true),
      "diagnostic snapshot excludes private config material")
  end

  h.fail_lock_once("registry-lock")
  local busy, busy_err, busy_retryable = h.module._diagnostic_snapshot(0)
  assert_equal(busy, nil, "contended diagnostic returns no torn snapshot")
  assert_equal(busy_err, "diagnostic_snapshot_busy",
    "contended diagnostic has a stable public error")
  assert_equal(busy_retryable, true,
    "contended diagnostic is explicitly retryable")
  assert_true(h.module._diagnostic_snapshot(0),
    "diagnostic recovers after transient lock contention")

  local invalid_timeout, timeout_err, timeout_retryable =
    h.module._diagnostic_snapshot(0.3)
  assert_equal(invalid_timeout, nil,
    "unbounded diagnostic timeout is rejected")
  assert_equal(timeout_err, "diagnostic_lock_timeout_invalid",
    "diagnostic timeout error is stable")
  assert_equal(timeout_retryable, false,
    "invalid diagnostic timeout is not retryable")

  local first_id = snapshot.entries[1].opaque_id
  local first_index_key = "wr:bg:v1:index:" .. first_id
  h.shared:set(first_index_key, 2)
  mutations_before = #h.shared_mutations
  local malformed, malformed_err, malformed_retryable =
    h.module._diagnostic_snapshot()
  assert_equal(malformed, nil,
    "malformed reverse index returns no ambiguous snapshot")
  assert_equal(malformed_err, "diagnostic_registry_index_invalid",
    "malformed dense ring has a stable fatal error")
  assert_equal(malformed_retryable, false,
    "malformed dense ring is not hidden by retries")
  assert_equal(#h.shared_mutations, mutations_before,
    "malformed diagnostic inspection remains read-only")
  assert_true(not h.module._snapshot().poisoned,
    "diagnostic inspection does not mutate runtime poison state")
  h.shared:set(first_index_key, 1)

  h.shared:set("wr:bg:v1:slot:3", string.rep("f", 32))
  local boundary, boundary_err, boundary_retryable =
    h.module._diagnostic_snapshot()
  assert_equal(boundary, nil,
    "extra boundary slot returns no ambiguous snapshot")
  assert_equal(boundary_err, "diagnostic_registry_boundary_invalid",
    "dense-ring boundary error is explicit")
  assert_equal(boundary_retryable, false,
    "dense-ring boundary corruption is not retryable")
  h.shared:delete("wr:bg:v1:slot:3")
  assert_true(h.module._diagnostic_snapshot(),
    "diagnostic recovers after fixture corruption is repaired")

  local stale = new_harness({ worker_id = 0, worker_pid = 4599 })
  local stale_conf = generic_config()
  assert_true(stale.module.configure({ stale_conf }),
    "stale diagnostic config accepted")
  assert_true(stale.module.init_worker(),
    "stale diagnostic coordinator starts")
  stale.advance_monotonic(1)
  stale.fire_timer()
  stale.set_worker(2, 4603)
  assert_true(stale.module.touch(
    stale.descriptor_for("diagnostic-stale:service", stale_conf)),
    "stale diagnostic owner registers")
  stale.advance_monotonic(3601)
  mutations_before = #stale.shared_mutations
  local expired, expired_err, expired_retryable =
    stale.module._diagnostic_snapshot()
  assert_equal(expired, nil,
    "expired activity does not produce a misleading registry snapshot")
  assert_equal(expired_err, "diagnostic_registry_activity_stale",
    "expired activity has a stable lifecycle error")
  assert_equal(expired_retryable, true,
    "expired activity is retryable until the coordinator prunes it")
  assert_equal(#stale.shared_mutations, mutations_before,
    "stale diagnostic inspection remains read-only")
  assert_true(not stale.module._snapshot().poisoned,
    "normal activity expiry does not poison the registry")
  stale.set_worker(0, 4599)
  stale.fire_timer()
  local pruned, pruned_err = stale.module._diagnostic_snapshot()
  assert_true(pruned ~= nil,
    "diagnostic recovers after stale lifecycle pruning: "
      .. tostring(pruned_err))
  assert_equal(pruned.count, 0,
    "coordinator prunes the expired diagnostic owner")
  assert_equal(#pruned.entries, 0,
    "post-prune diagnostic registry is exactly empty")

  local race = new_harness({ worker_id = 0, worker_pid = 4604 })
  local race_conf = generic_config()
  assert_true(race.module.configure({ race_conf }),
    "racing diagnostic config accepted")
  assert_true(race.module.init_worker(),
    "racing diagnostic coordinator starts")
  race.advance_monotonic(1)
  race.fire_timer()
  race.set_worker(2, 4605)
  assert_true(race.module.touch(
    race.descriptor_for("diagnostic-race:service", race_conf)),
    "racing diagnostic owner registers")
  race.set_worker(0, 4604)
  race.fire_timer()
  local race_id = race.shared:get("wr:bg:v1:slot:1")
  local race_due_key = "wr:bg:v1:due:" .. race_id
  assert_equal(race.shared:get(race_due_key), 1301,
    "racing diagnostic begins at cold cadence")
  race.mutate_after_next_read(race_due_key, 1031)
  local raced, raced_err, raced_retryable =
    race.module._diagnostic_snapshot()
  assert_equal(raced, nil,
    "concurrent due shortening cannot produce a torn snapshot")
  assert_equal(raced_err, "diagnostic_snapshot_stale",
    "mutable scheduler race has a stable retry error")
  assert_equal(raced_retryable, true,
    "mutable scheduler race is explicitly retryable")
  assert_true(not race.module._snapshot().poisoned,
    "normal due shortening does not poison the registry")
  local race_recovered, race_recovered_err =
    race.module._diagnostic_snapshot()
  assert_true(race_recovered ~= nil,
    "diagnostic recovers after due stabilizes: "
      .. tostring(race_recovered_err))
  assert_equal(race_recovered.entries[1].due, 1031,
    "recovered diagnostic reports the shortened due")
  assert_equal(race_recovered.monotonic_now, 1001,
    "recovered diagnostic preserves its linearization time")

  race.mutate_after_next_read("wr:bg:v1:cursor", 0)
  local cursor_race, cursor_race_err, cursor_race_retryable =
    race.module._diagnostic_snapshot()
  assert_equal(cursor_race, nil,
    "concurrent cursor movement cannot produce a torn snapshot")
  assert_equal(cursor_race_err, "diagnostic_snapshot_stale",
    "cursor race uses the stable retry error")
  assert_equal(cursor_race_retryable, true,
    "cursor race is explicitly retryable")
  local cursor_recovered = race.module._diagnostic_snapshot()
  assert_equal(cursor_recovered.cursor, 0,
    "diagnostic recovers after cursor stabilizes")
end

-- The target 10k active queues complete one scheduler pass in ceil(10000/128)
-- ticks.  Every tick is hard-bounded, every queue is visited exactly once, and
-- a config snapshot removal prunes the same registry in bounded dense batches.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4600 })
  local configs = {}
  for index = 1, 10000 do
    configs[index] = generic_config({
      route_id = "queue-" .. tostring(index),
      service_id = "service",
    })
  end
  assert_true(h.module.configure(configs),
    "10k exact route/service configs accepted")
  assert_true(h.module.init_worker(), "10k coordinator starts")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_equal(h.module.MAX_REGISTRY, 12000,
    "registry capacity leaves headroom above the 10k target")
  assert_equal(h.module.MAX_REDIS_ROUTES_PER_TICK, 128,
    "Redis work has the release bound")

  for index = 1, 10000 do
    h.set_worker((index % 3) + 1, 4600 + (index % 3) + 1)
    local route = "queue-" .. tostring(index) .. ":service"
    assert_true(h.module.touch(h.descriptor_for(route, configs[index])),
      "10k route registration " .. tostring(index))
  end
  h.assert_dense_ring(10000)

  -- Re-registering an identical owner is O(1) and does not consume capacity.
  h.set_worker(2, 4602)
  assert_true(h.module.touch(
    h.descriptor_for("queue-10000:service", configs[10000])),
    "duplicate fingerprint is accepted")
  assert_equal(h.module._snapshot().count, 10000,
    "duplicate fingerprint does not add a registry slot")

  h.set_worker(0, 4600)
  h.advance_monotonic(1)
  for tick = 1, 79 do
    local before = #h.redis_calls
    h.fire_timer()
    local operations = #h.redis_calls - before
    assert_true(operations <= 128,
      "tick " .. tostring(tick) .. " respects Redis operation cap")
    if tick <= 78 then
      assert_equal(operations, 128,
        "full scheduler tick consumes its bounded budget")
    end
  end
  assert_equal(#h.redis_calls, 10000,
    "10k queues complete within 79 bounded ticks")
  for index = 1, 10000 do
    local route = "queue-" .. tostring(index) .. ":service"
    assert_equal(h.redis_calls_by_route[route], 1,
      "queue is not starved or evaluated twice: " .. route)
  end
  assert_equal(h.detailed_state_calls(), 0,
    "10k pass never calls get_detailed_state")

  local before_prune_calls = #h.redis_calls
  assert_true(h.module.configure({}),
    "transient empty config snapshot is accepted")
  h.fire_timer()
  h.assert_dense_ring(10000)
  assert_true(h.module.configure(configs),
    "restored config snapshot is accepted")
  h.fire_timer()
  h.assert_dense_ring(10000)

  assert_true(h.module.configure({}), "empty config snapshot is accepted")
  local prune_ticks = 0
  while h.module._snapshot().count > 0 and prune_ticks < 52 do
    h.advance_monotonic(1)
    h.fire_timer()
    prune_ticks = prune_ticks + 1
    if prune_ticks == 1 or prune_ticks == 10 then
      h.assert_dense_ring(h.module._snapshot().count)
    end
  end
  assert_true(prune_ticks <= 52,
    "10k stale configs prune within grace plus bounded scan")
  h.assert_dense_ring(0)
  assert_equal(#h.redis_calls, before_prune_calls,
    "config pruning performs no Redis operation")
end

-- Item 3.5: worker 0 absent (stalled or respawning): worker 2 leads and the
-- pod becomes ready without it.
do
  local h = new_harness({ worker_id = 2, worker_pid = 4202 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "worker 2 accepts config snapshot")
  assert_true(h.module.init_worker(), "worker 2 starts its timer")
  h.advance_monotonic(1)
  h.fire_timer(1)
  local snapshot = h.module._snapshot()
  assert_equal(snapshot.leader, "4202:1", "worker 2 leads without worker 0")
  assert_true(snapshot.ready ~= nil, "leader publishes readiness")
  assert_true(h.module.touch(h.descriptor_for("lead-2:service", conf)),
    "touch succeeds with a worker-2 leader")
  h.fire_timer(1)
  assert_equal(#h.redis_calls, 1, "worker-2 leader runs the cleanup")
  assert_equal(h.redis_calls[1].redis_password, "contract-redis-secret",
    "worker-2 leader resolves the worker-local config")
end

-- Item 3.5: leader handover on lock expiry, exactly one leader at all times,
-- including a stale ex-leader that wakes up after another worker took over.
do
  local h = new_harness({ worker_id = 1, worker_pid = 4301 })
  local conf = generic_config()
  local a = h.module
  assert_true(a.configure({ conf }), "worker 1 config")
  assert_true(a.init_worker(), "worker 1 timer")
  h.set_worker(2, 4302)
  local b = h.new_instance()
  assert_true(b.configure({ conf }), "worker 2 config")
  assert_true(b.init_worker(), "worker 2 timer")
  h.set_worker(1, 4301)

  h.advance_monotonic(1)
  h.set_worker(1, 4301) h.fire_timer(1)
  h.set_worker(2, 4302) h.fire_timer(2)
  assert_equal(a._snapshot().leader, "4301:1", "first ticker leads")
  assert_equal(a._snapshot().ready, "4301:1:" .. a._snapshot()
    .configuration_generation, "readiness names the leader")

  -- The leader keeps the lease across ticks; the standby never takes it.
  for _ = 1, 5 do
    h.advance_monotonic(1)
    h.set_worker(1, 4301) h.fire_timer(1)
    h.set_worker(2, 4302) h.fire_timer(2)
    assert_equal(a._snapshot().leader, "4301:1", "single stable leader")
  end

  -- Worker 1 stalls past the lease TTL: worker 2 takes over with a new epoch.
  h.advance_monotonic(3)
  h.set_worker(2, 4302) h.fire_timer(2)
  assert_equal(a._snapshot().leader, "4302:2", "standby takes over on expiry")
  assert_true(a._snapshot().ready ~= nil, "new leader republishes readiness")

  -- The stalled ex-leader wakes up: it must not lead, nor run cleanup.
  local calls_before = #h.redis_calls
  h.set_worker(1, 4301) h.fire_timer(1)
  assert_equal(a._snapshot().leader, "4302:2", "stale ex-leader stays standby")
  assert_equal(#h.redis_calls, calls_before, "stale ex-leader does no cleanup")
  local epoch = h.shared:get("wr:bg:v1:epoch")
  assert_equal(epoch, 2, "exactly one epoch per leadership change")
end

-- Item 3.5: no double leader under epoch races.  A worker whose election
-- lock is held by another worker (lock timeout 0) never becomes leader, and
-- three workers ticking at the same instant produce one epoch.
do
  local h = new_harness({ worker_id = 1, worker_pid = 4401 })
  local conf = generic_config()
  local instances = { h.module }
  assert_true(h.module.configure({ conf }), "race worker 1 config")
  assert_true(h.module.init_worker(), "race worker 1 timer")
  for index = 2, 3 do
    h.set_worker(index, 4400 + index)
    instances[index] = h.new_instance()
    assert_true(instances[index].configure({ conf }), "race config")
    assert_true(instances[index].init_worker(), "race timer")
  end
  h.advance_monotonic(1)

  -- Worker 1 is mid-election (lock held); workers 2 and 3 tick.
  h.hold_lock("wr:bg:v1:leader-lock")
  for index = 2, 3 do
    h.set_worker(index, 4400 + index) h.fire_timer(index)
  end
  assert_equal(h.module._snapshot().leader, nil, "held lock: no leader yet")
  assert_equal(h.shared:get("wr:bg:v1:epoch"), nil, "held lock: no epoch burnt")
  h.release_lock("wr:bg:v1:leader-lock")

  for index = 1, 3 do
    h.set_worker(index, 4400 + index) h.fire_timer(index)
  end
  assert_equal(h.module._snapshot().leader, "4401:1", "one winner")
  assert_equal(h.shared:get("wr:bg:v1:epoch"), 1, "one epoch for one election")

  -- Expiry and a simultaneous tick of everyone: still one leader, one epoch.
  h.advance_monotonic(3)
  for index = 3, 1, -1 do
    h.set_worker(index, 4400 + index) h.fire_timer(index)
  end
  assert_equal(h.module._snapshot().leader, "4403:2", "one new winner")
  assert_equal(h.shared:get("wr:bg:v1:epoch"), 2, "one epoch per handover")
end

-- Item 3.5: a touch that fails because no leader is ready is buffered per
-- worker (bounded), the unready time is exported, and the next tick of that
-- worker registers it once a leader is ready.
do
  local h = new_harness({ worker_id = 2, worker_pid = 4502 })
  local conf = generic_config()
  local m = h.module
  assert_true(m.configure({ conf }), "buffer config")
  assert_true(m.init_worker(), "buffer timer")
  local descriptor = h.descriptor_for("buffered:service", conf)
  local ok, err = m.touch(descriptor)
  assert_true(not ok and err == "coordinator_not_ready", "no leader yet")
  m.buffer_touch(descriptor, err)
  h.advance_monotonic(1)
  m.buffer_touch(descriptor, err)
  assert_equal(m._snapshot().count, 0, "nothing registered while unready")

  h.fire_timer(1)  -- becomes leader, publishes readiness, drains the buffer
  h.fire_timer(1)
  assert_equal(m._snapshot().count, 1, "buffered touch registered on retry")
  local last
  for _, call in ipairs(h.metric_calls) do
    if call.method == "set_coordinator_unready_seconds" then last = call end
  end
  assert_true(last ~= nil, "unready seconds exported by the timer")
  assert_equal(#last.values, 1, "unready gauge is pod-level")
  assert_equal(last.values[1], 0, "unready gauge zero with a ready leader")

  -- The buffer is bounded and keeps the latest descriptor per identity.
  local other = new_harness({ worker_id = 2, worker_pid = 4503 })
  assert_true(other.module.configure({ conf }), "bound config")
  for index = 1, 5000 do
    other.module.buffer_touch(other.descriptor_for(
      "bound-" .. index .. ":service", conf), "coordinator_not_ready")
  end
  assert_true(other.module._snapshot().pending_touches <= 1024,
    "touch buffer is bounded")
  other.module.buffer_touch(other.descriptor_for("bound-1:service", conf),
    "coordinator_not_ready")
end

-- Fix round 1, finding 1: exactly one leader does not depend on the election
-- lock outliving the critical section.  A candidate that pauses after reading
-- an empty lease, until the lock and lease expire, cannot overwrite the leader
-- elected meanwhile; nor can a leader paused inside its renewal.
do
  local h = new_harness({ worker_id = 1, worker_pid = 4901 })
  local conf = generic_config()
  local a = h.module
  assert_true(a.configure({ conf }), "pause worker 1 config")
  assert_true(a.init_worker(), "pause worker 1 timer")
  h.set_worker(2, 4902)
  local b = h.new_instance()
  assert_true(b.configure({ conf }), "pause worker 2 config")
  assert_true(b.init_worker(), "pause worker 2 timer")
  h.advance_monotonic(1)
  local generation = a._snapshot().configuration_generation

  -- Worker 1 read the empty lease and pauses before the inflight read; its
  -- lock expires and worker 2 is elected.
  h.on_next_read("wr:bg:v1:inflight", function()
    h.advance_monotonic(3)
    h.set_worker(2, 4902) h.fire_timer(2)
    h.set_worker(1, 4901)
  end)
  h.set_worker(1, 4901) h.fire_timer(1)
  assert_equal(a._snapshot().leader, "4902:1",
    "a candidate resuming after lock expiry cannot overwrite the leader")
  assert_equal(a._snapshot().ready, "4902:1:" .. generation,
    "readiness keeps naming the elected leader")

  -- Worker 2 (leader) reads its own lease and pauses inside the renewal;
  -- the lease expires and worker 1 is elected.
  h.advance_monotonic(1)
  h.on_next_read("wr:bg:v1:leader", function()
    h.advance_monotonic(3)
    h.set_worker(1, 4901) h.fire_timer(1)
    h.set_worker(2, 4902)
  end)
  h.set_worker(2, 4902) h.fire_timer(2)
  local leader = a._snapshot().leader
  assert_true(leader ~= nil and leader:match("^4901:") ~= nil,
    "a renewal resuming after lease expiry cannot take the lease back: "
      .. tostring(leader))
  assert_equal(a._snapshot().ready, leader .. ":" .. generation,
    "the superseded leader does not republish readiness")
end

-- Fix round 1, finding 2: a leader that obtained its operation fence and
-- then paused (here inside the Vault refresh, before any Redis call) until a
-- successor took over makes no Redis call when it resumes.
do
  local h = new_harness({
    worker_id = 1,
    worker_pid = 4911,
    vault_password = "vault-value",
    context = "a",
  })
  local conf = generic_config({ redis_password = "" })
  conf["$refs"] = { redis = { password = "{vault://env/wr-redis-password}" } }
  local a = h.module
  assert_true(a.configure({ conf }), "fence worker 1 config")
  assert_true(a.init_worker(), "fence worker 1 timer")
  h.set_worker(2, 4912)
  local b = h.new_instance()
  assert_true(b.configure({ conf }), "fence worker 2 config")
  assert_true(b.init_worker(), "fence worker 2 timer")
  h.set_worker(1, 4911)
  h.advance_monotonic(1)
  h.fire_timer(1)
  assert_equal(a._snapshot().leader, "4911:1", "worker 1 leads")
  assert_true(a.touch(h.descriptor_for("fence:service", conf)),
    "fenced route registers")

  local update = kong.vault.update
  local paused = false
  kong.vault.update = function(credential)
    if not paused then
      paused = true
      -- Past the operation TTL (2 * 2 s + 5 s): worker 2 takes over and
      -- runs the route's cleanup itself.
      h.advance_monotonic(10)
      h.set_worker(2, 4912) h.set_context("b") h.fire_timer(2)
      h.set_worker(1, 4911) h.set_context("a")
    end
    return update(credential)
  end
  h.fire_timer(1)
  kong.vault.update = update
  assert_true(paused, "worker 1 paused inside its operation")
  assert_equal(a._snapshot().leader, "4912:2", "worker 2 took over")
  assert_equal(#h.redis_calls, 1, "one cleanup for the route")
  assert_equal(h.redis_calls[1].context, "b",
    "the superseded leader makes no Redis call after its fence")
end

-- Fix round 1, finding 3: the dense ring repairs itself.  A crash between the
-- compaction writes, leftovers of an interrupted append and a stale count
-- neither poison the registry nor stop cleanup.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4930 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "repair config")
  assert_true(h.module.init_worker(), "repair timer")
  h.advance_monotonic(1)
  h.fire_timer()
  local descriptors = {}
  for index = 1, 5 do
    descriptors[index] = h.descriptor_for(
      "repair-" .. index .. ":service", conf)
  end
  local function id_of(descriptor)
    return ngx.md5("waiting-room.background-registry\0"
      .. descriptor.fingerprint)
  end
  for index = 1, 3 do
    assert_true(h.module.touch(descriptors[index]), "repair owner registers")
  end
  h.assert_dense_ring(3)

  -- Crash after the first write of compacting slot 1 away: slot 1 already
  -- holds the last identity, nothing else was written.
  h.shared:set("wr:bg:v1:slot:1", h.shared:get("wr:bg:v1:slot:3"))
  h.advance_monotonic(1)
  h.fire_timer()
  h.fire_timer()
  assert_true(not h.module._snapshot().poisoned,
    "a torn compaction does not poison the registry")
  h.assert_ring(2)
  assert_true(h.module.touch(descriptors[1]),
    "the identity dropped from the ring registers again")
  h.assert_dense_ring(3)

  -- Leftovers of an interrupted append: identity keys without an index, and
  -- a next slot already written with its reverse index.
  local orphan = id_of(descriptors[4])
  h.shared:set("wr:bg:v1:fingerprint:" .. orphan, descriptors[4].fingerprint)
  h.shared:set("wr:bg:v1:route:" .. orphan, "repair-4:service")
  h.shared:set("wr:bg:v1:due:" .. orphan, 1)
  assert_true(h.module.touch(descriptors[4]),
    "identity leftovers are reclaimed")
  h.assert_dense_ring(4)
  local stray = string.rep("f", 32)
  h.shared:set("wr:bg:v1:slot:5", stray)
  h.shared:set("wr:bg:v1:index:" .. stray, 5)
  assert_true(h.module.touch(descriptors[5]),
    "an interrupted append's slot is reclaimed")
  h.assert_dense_ring(5)

  -- A count above the ring is trimmed by the leader.
  h.shared:set("wr:bg:v1:count", 99)
  h.advance_monotonic(1)
  h.fire_timer()
  h.fire_timer()
  h.assert_dense_ring(5)

  -- Cleanup still runs for every owner.
  local before = #h.redis_calls
  h.advance_monotonic(400)
  h.fire_timer()
  assert_equal(#h.redis_calls - before, 5, "cleanup runs after repairs")
end

-- Fix round 1, finding 3: an entry the scan rejects (corrupt activity value)
-- is repaired, not skipped forever with every later slot starved.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4934 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "corrupt-entry config")
  assert_true(h.module.init_worker(), "corrupt-entry timer")
  h.advance_monotonic(1)
  h.fire_timer()
  for index = 1, 3 do
    assert_true(h.module.touch(h.descriptor_for(
      "corrupt-" .. index .. ":service", conf)), "corrupt-entry registers")
  end
  local corrupt = h.shared:get("wr:bg:v1:slot:1")
  h.shared:set("wr:bg:v1:activity:" .. corrupt, "garbage")
  h.fire_timer()
  h.fire_timer()
  h.assert_dense_ring(2)
  assert_equal(#h.redis_calls, 2, "the other owners are still cleaned")
end

-- Fix round 1, finding 3: a former leader that resumes mid-scan, after its
-- successor removed slots, does not poison the valid registry.
do
  local h = new_harness({ worker_id = 1, worker_pid = 4931, activity_ttl = 5 })
  local conf = generic_config()
  local a = h.module
  assert_true(a.configure({ conf }), "stale-scan worker 1 config")
  assert_true(a.init_worker(), "stale-scan worker 1 timer")
  h.set_worker(2, 4932)
  local b = h.new_instance()
  assert_true(b.configure({ conf }), "stale-scan worker 2 config")
  assert_true(b.init_worker(), "stale-scan worker 2 timer")
  h.set_worker(1, 4931)
  h.advance_monotonic(1)
  h.fire_timer(1)
  local descriptors = {}
  for index = 1, 3 do
    descriptors[index] = h.descriptor_for(
      "stale-scan-" .. index .. ":service", conf)
    assert_true(a.touch(descriptors[index]), "stale-scan owner registers")
  end
  for _ = 1, 3 do
    h.advance_monotonic(1)
    h.fire_timer(1)
  end
  local first = h.shared:get("wr:bg:v1:slot:1")
  -- Worker 1 read slot 1 up to its due time, then pauses: its lease and the
  -- owners' activity expire and worker 2 removes them.
  h.advance_monotonic(1)
  h.on_next_read("wr:bg:v1:due:" .. first, function()
    h.advance_monotonic(3)
    h.set_worker(2, 4932) h.fire_timer(2)
    h.set_worker(1, 4931)
  end)
  h.fire_timer(1)
  assert_equal(a._snapshot().leader, "4932:2", "worker 2 took over")
  assert_true(not a._snapshot().poisoned,
    "a stale scan does not poison the registry")
  h.assert_dense_ring(0)
  h.set_worker(2, 4932)
  assert_true(b.touch(descriptors[1]), "registration works after the stale scan")
  h.assert_dense_ring(1)
end

-- Fix round 1, finding 3: a poison marker left in the dictionary (older
-- release) does not stop cleanup; the leader clears it.
do
  local h = new_harness({ worker_id = 0, worker_pid = 4933 })
  local conf = generic_config()
  assert_true(h.module.configure({ conf }), "legacy poison config")
  assert_true(h.module.init_worker(), "legacy poison timer")
  h.advance_monotonic(1)
  h.fire_timer()
  assert_true(h.module.touch(h.descriptor_for("legacy:service", conf)),
    "legacy poison owner registers")
  h.shared:set("wr:bg:v1:poisoned", 1)
  h.fire_timer()
  assert_equal(#h.redis_calls, 1, "cleanup runs despite a legacy marker")
  assert_equal(h.shared:get("wr:bg:v1:poisoned"), nil,
    "the leader clears the legacy marker")
end

-- Fix round 1, finding 5: a request that buffers a newer descriptor while the
-- tick's retry of the older one is registering (the registry lock yields)
-- keeps its descriptor: the retry removes only the entry it retried.
do
  local h = new_harness({ worker_id = 2, worker_pid = 4952 })
  local alias_conf = generic_config({ capacity_group = "retry-owner" })
  local m = h.module
  assert_true(m.configure({ alias_conf }), "retry race config")
  assert_true(m.init_worker(), "retry race timer")
  local older = h.descriptor_for("retry-a:service", alias_conf)
  local newer = h.descriptor_for("retry-b:service", alias_conf)
  local id = ngx.md5("waiting-room.background-registry\0" .. older.fingerprint)
  assert_true(m.buffer_touch(older, "coordinator_not_ready"),
    "older alias buffered")
  h.on_next_read("wr:bg:v1:index:" .. id, function()
    assert_true(m.buffer_touch(newer, "coordinator_not_ready"),
      "newer alias buffered during the retry")
  end)
  h.advance_monotonic(1)
  h.fire_timer()
  assert_equal(h.shared:get("wr:bg:v1:route:" .. id), "retry-a:service",
    "the older retry registered")
  assert_equal(m._snapshot().pending_touches, 1,
    "the newer descriptor stays buffered")
  h.fire_timer()
  assert_equal(h.shared:get("wr:bg:v1:route:" .. id), "retry-b:service",
    "the newer descriptor is registered by the next retry")
  assert_equal(m._snapshot().pending_touches, 0, "buffer drained")
end

-- Fix round 1, finding 6: during an outage, expired buffered touches are
-- dropped even when fresh entries (refreshed by traffic) keep failing, so the
-- bounded buffer frees room for new identities.
do
  local h = new_harness({ worker_id = 2, worker_pid = 4962 })
  local conf = generic_config()
  local m = h.module
  assert_true(m.configure({ conf }), "starvation config")
  assert_true(m.init_worker(), "starvation timer")
  local descriptors = {}
  for index = 1, 1024 do
    descriptors[index] = h.descriptor_for(
      "starve-" .. index .. ":service", conf)
    assert_true(m.buffer_touch(descriptors[index], "coordinator_not_ready"),
      "buffered")
  end
  h.advance_monotonic(61)
  for index = 2, 1024, 2 do
    m.buffer_touch(descriptors[index], "coordinator_not_ready")
  end
  -- No leader can be elected during the outage.
  h.hold_lock("wr:bg:v1:leader-lock")
  h.fire_timer()
  assert_equal(m._snapshot().pending_touches, 512,
    "every expired entry is dropped")
  assert_true(m.buffer_touch(h.descriptor_for("starve-new:service", conf),
    "coordinator_not_ready"), "a new identity fits in the buffer")
end

-- Fix round 1, finding 7: the unready gauge follows the coordinator itself
-- (age of the last leader heartbeat), is exported by every worker's timer
-- without traffic, and has no per-worker series a dead worker could leave
-- behind.
do
  local function last_series(h)
    local series = {}
    for _, call in ipairs(h.metric_calls) do
      if call.method == "set_coordinator_unready_seconds" then
        local values = call.values
        local labels = {}
        for index = 1, #values - 1 do labels[index] = tostring(values[index]) end
        series[table.concat(labels, ",")] = values[#values]
      end
    end
    return series
  end

  -- Quiet pod: no request ever touches, no leader can be elected.
  local quiet = new_harness({ worker_id = 1, worker_pid = 4971 })
  assert_true(quiet.module.configure({ generic_config() }), "quiet config")
  assert_true(quiet.module.init_worker(), "quiet timer")
  for _ = 1, 40 do
    quiet.advance_monotonic(1)
    quiet.hold_lock("wr:bg:v1:leader-lock")
    quiet.fire_timer()
  end
  local quiet_series = last_series(quiet)
  local exported = false
  for _, value in pairs(quiet_series) do
    exported = true
    assert_true(value >= 30, "quiet pod reports its unready time: "
      .. tostring(value))
  end
  assert_true(exported, "a quiet pod exports the unready gauge")

  -- Worker 1 reports a high value, then dies; worker 2 leads.
  local h = new_harness({ worker_id = 1, worker_pid = 4972 })
  local conf = generic_config()
  local a = h.module
  assert_true(a.configure({ conf }), "dead worker config")
  assert_true(a.init_worker(), "dead worker timer")
  local descriptor = h.descriptor_for("dead-worker:service", conf)
  a.buffer_touch(descriptor, "coordinator_not_ready")
  for _ = 1, 40 do
    h.advance_monotonic(1)
    h.hold_lock("wr:bg:v1:leader-lock")
    h.fire_timer(1)
  end
  a.buffer_touch(descriptor, "coordinator_not_ready")
  h.release_lock("wr:bg:v1:leader-lock")
  h.set_worker(2, 4973)
  local b = h.new_instance()
  assert_true(b.configure({ conf }), "replacement config")
  assert_true(b.init_worker(), "replacement timer")
  h.advance_monotonic(1)
  h.fire_timer(2)
  h.fire_timer(2)
  assert_equal(b._snapshot().leader, "4973:1", "replacement leads")
  for labels, value in pairs(last_series(h)) do
    assert_equal(value, 0, "no stale unready series after recovery ["
      .. labels .. "]")
  end
end

-- Fix round 1, finding 8: worker-local resolution caches do not outlive a
-- leadership term, so entries another leader evicted cannot pile up.
do
  local h = new_harness({ worker_id = 1, worker_pid = 4981, activity_ttl = 5 })
  local conf = generic_config()
  local a = h.module
  assert_true(a.configure({ conf }), "cache worker 1 config")
  assert_true(a.init_worker(), "cache worker 1 timer")
  h.set_worker(2, 4982)
  local b = h.new_instance()
  assert_true(b.configure({ conf }), "cache worker 2 config")
  assert_true(b.init_worker(), "cache worker 2 timer")
  h.set_worker(1, 4981)
  h.advance_monotonic(1)
  h.fire_timer(1)
  for index = 1, 5 do
    assert_true(a.touch(h.descriptor_for("cache-" .. index .. ":service",
      conf)), "cache owner registers")
  end
  h.fire_timer(1)
  assert_equal(a._snapshot().resolved_configs, 5, "leader resolved owners")

  -- Worker 1 stalls; worker 2 takes over and evicts the idle owners.
  h.advance_monotonic(6)
  h.set_worker(2, 4982) h.fire_timer(2)
  assert_equal(b._snapshot().count, 0, "successor evicted the owners")
  h.advance_monotonic(1)
  h.set_worker(1, 4981) h.fire_timer(1)
  assert_equal(a._snapshot().resolved_configs, 0,
    "a worker that lost the lease drops its resolution cache")
  assert_equal(a._snapshot().missing_configs, 0,
    "a worker that lost the lease drops its missing-config marks")
end

-- Fix round 1: TLS/password gauge via configure() — labels, max, reset, one warning.
do
  local function tls_gauge_calls(h)
    local calls = {}
    for _, call in ipairs(h.metric_calls) do
      if call.method == "set_redis_tls_disabled_with_password" then
        calls[#calls + 1] = call
      end
    end
    return calls
  end

  local function last_gauge_value(calls, label)
    local value
    for _, call in ipairs(calls) do
      if call.values[1] == label then value = call.values[2] end
    end
    return value
  end

  local function insecure_cluster(overrides)
    return generic_config({
      redis_password = "sixteen-char-secret",
      redis_ssl = false,
      route_id = nil,
      service_id = nil,
      route_name = nil,
    })
  end

  local h = new_harness({ worker_id = 1, worker_pid = 4101 })
  local secure = generic_config({
    redis_password = "sixteen-char-secret",
    redis_ssl = true,
    service_id = "svc-a",
    route_id = nil,
  })
  local insecure = generic_config({
    redis_password = "sixteen-char-secret",
    redis_ssl = false,
    service_id = "svc-a",
    route_id = nil,
  })
  assert_true(h.module.configure({ secure, insecure }), "same service label max")
  assert_equal(last_gauge_value(tls_gauge_calls(h), "svc-a"), 1,
    "insecure wins over secure for the same label")

  local route_labeled = generic_config({
    redis_password = "sixteen-char-secret",
    redis_ssl = false,
    route_id = "route-77",
    service_id = "svc-b",
  })
  assert_true(h.module.configure({ route_labeled }), "route-scoped label")
  assert_equal(last_gauge_value(tls_gauge_calls(h), "route-77"), 1,
    "route id is the gauge label when present")

  local global_only = insecure_cluster({})
  assert_true(h.module.configure({ global_only }), "global label")
  assert_equal(last_gauge_value(tls_gauge_calls(h), "global"), 1,
    "global label without route or service ids")

  assert_true(h.module.configure({}), "removal resets stale labels")
  local after_clear = tls_gauge_calls(h)
  assert_equal(last_gauge_value(after_clear, "route-77"), 0,
    "removed route label resets to zero")
  assert_equal(last_gauge_value(after_clear, "global"), 0,
    "removed global label resets to zero")

  local warn_count = 0
  for _, entry in ipairs(h.logs) do
    if entry.level == "warn" then
      for _, value in ipairs(entry.values) do
        if type(value) == "string"
            and value:find("redis.password is set while redis.ssl is false", 1, true) then
          warn_count = warn_count + 1
        end
      end
    end
  end
  assert_equal(warn_count, 1, "TLS/password warning once per worker")

  local h2 = new_harness({ worker_id = 2, worker_pid = 4102 })
  assert_true(h2.module.configure({ insecure_cluster() }), "second worker configures")
  assert_true(h2.module.configure({ insecure_cluster() }), "second worker reconfigures")
  warn_count = 0
  for _, entry in ipairs(h2.logs) do
    if entry.level == "warn" then
      for _, value in ipairs(entry.values) do
        if type(value) == "string"
            and value:find("redis.password is set while redis.ssl is false", 1, true) then
          warn_count = warn_count + 1
        end
      end
    end
  end
  assert_equal(warn_count, 1, "warning stays once per worker across reconfigures")
end

io.stdout:write("background_coordinator_contract: PASS\n")
