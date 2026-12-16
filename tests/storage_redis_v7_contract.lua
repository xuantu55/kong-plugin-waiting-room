-- Mock contract for the isolated V7 Redis Cluster polling adapter.
-- Run with: luajit tests/storage_redis_v7_contract.lua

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

local function assert_array(actual, expected, message)
  assert_equal(type(actual), "table", (message or "array") .. " type")
  assert_equal(#actual, #expected, (message or "array") .. " length")
  for index = 1, #expected do
    assert_equal(actual[index], expected[index],
      (message or "array") .. "[" .. index .. "]")
  end
end

local module_file = assert(io.open("kong/plugins/waiting-room/storage_redis_v7.lua", "rb"))
local module_source = assert(module_file:read("*a"))
module_file:close()
assert(assert(loadfile("kong/plugins/waiting-room/storage_redis_v7.lua")), "adapter compiles")

local clock = 1000
local function mock_md5(value)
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
local warn_logs = {}
_G.ngx = {
  null = {},
  now = function() return clock end,
  md5 = mock_md5,
  WARN = 5,
  log = function(level, ...)
    if level == 5 then warn_logs[#warn_logs + 1] = table.concat({ ... }) end
  end,
}
local metric_calls = {}

local script_names = {
  ensure_meta = "SCRIPT_ENSURE_META",
  try_admit_or_enqueue_polling = "SCRIPT_TRY_ADMIT",
  polling_check_and_claim = "SCRIPT_POLL_CLAIM",
  release_slot_only = "SCRIPT_RELEASE",
  renew_leases_capped = "SCRIPT_RENEW_LEASES_CAPPED",
  remove_from_queue_polling = "SCRIPT_REMOVE",
  cleanup_polling = "SCRIPT_CLEANUP",
  get_detailed_state_polling = "SCRIPT_STATE",
  eta_sample = "SCRIPT_ETA_SAMPLE",
}

local raw_route_key = "route-raw:service-raw"
local synthetic_cache_mode = false
local synthetic_ensure_calls = 0
local synthetic_execute_calls = 0
local synthetic_redis_clock = 2000000000
local owner_digest = string.rep("a", 64)
local config_digest = string.rep("b", 64)
local tuning_digest = string.rep("e", 64)
local conflict_tuning_digest = string.rep("f", 64)
local conflict_digest = string.rep("c", 64)
local owner_tag = string.rep("1", 32)
local registry = {
  meta = "wr:v7:{" .. owner_tag .. "}:meta",
  queue = "wr:v7:{" .. owner_tag .. "}:queue",
  leases = "wr:v7:{" .. owner_tag .. "}:leases",
  poll_times = "wr:v7:{" .. owner_tag .. "}:poll_times",
  eta = "wr:v7:{" .. owner_tag .. "}:eta",
  claims = "wr:v7:{" .. owner_tag .. "}:claims",
  claim_expiries = "wr:v7:{" .. owner_tag .. "}:claim_expiries",
}

local key_calls = {
  meta_identity = 0,
  keys_for_owner_tag = 0,
  queue_member = {},
  lease_member = {},
  claim_member = {},
}
local queue_hashes = {}
local lease_hashes = {}
local claim_hashes = {}
local queue_hash_count = 0
local lease_hash_count = 0
local claim_hash_count = 0

local keys_mock = {
  meta_identity = function(route_key, capacity_group, conf)
    key_calls.meta_identity = key_calls.meta_identity + 1
    if synthetic_cache_mode then
      local index = tonumber(route_key:match("^synthetic%-raw%-route%-(%d+)$"))
      assert_true(index ~= nil, "synthetic route index")
      local digest = string.format("%064x", index)
      return {
        layout_version = "7",
        contract = "polling-mvp-1",
        owner_kind = "route",
        owner_digest = digest,
        capacity_config_digest = config_digest,
        tuning_digest = tuning_digest,
      }, {
        kind = "route",
        tag = string.format("%032x", index),
        digest = digest,
      }
    end
    assert_equal(route_key, raw_route_key, "meta identity route")
    assert_equal(capacity_group, nil, "route-owned metadata")
    return {
      layout_version = "7",
      contract = "polling-mvp-1",
      owner_kind = "route",
      owner_digest = owner_digest,
      capacity_config_digest = conf.limit == 6 and conflict_digest or config_digest,
      tuning_digest = conf.limit == 6 and conflict_tuning_digest or tuning_digest,
    }, {
      kind = "route",
      tag = owner_tag,
      digest = owner_digest,
    }
  end,
  keys_for_owner_tag = function(tag)
    key_calls.keys_for_owner_tag = key_calls.keys_for_owner_tag + 1
    if synthetic_cache_mode then
      local prefix = "wr:v7:{" .. tag .. "}:"
      return {
        meta = prefix .. "meta",
        queue = prefix .. "queue",
        leases = prefix .. "leases",
        poll_times = prefix .. "poll_times",
        eta = prefix .. "eta",
        claims = prefix .. "claims",
        claim_expiries = prefix .. "claim_expiries",
      }
    end
    assert_equal(tag, owner_tag, "registry owner tag")
    return registry
  end,
  queue_member = function(route_key, original)
    assert_equal(route_key, raw_route_key, "queue member route binding")
    key_calls.queue_member[original] = (key_calls.queue_member[original] or 0) + 1
    if type(original) ~= "string" or original == "" then return nil, "invalid" end
    if not queue_hashes[original] then
      queue_hash_count = queue_hash_count + 1
      queue_hashes[original] = "q:opaque-" .. queue_hash_count
    end
    return queue_hashes[original]
  end,
  lease_member = function(route_key, original)
    assert_equal(route_key, raw_route_key, "lease member route binding")
    key_calls.lease_member[original] = (key_calls.lease_member[original] or 0) + 1
    if type(original) ~= "string" or original == "" then return nil, "invalid" end
    if not lease_hashes[original] then
      lease_hash_count = lease_hash_count + 1
      lease_hashes[original] = "l:opaque-" .. lease_hash_count
    end
    return lease_hashes[original]
  end,
  claim_member = function(route_key, original)
    assert_equal(route_key, raw_route_key, "claim member route binding")
    key_calls.claim_member[original] = (key_calls.claim_member[original] or 0) + 1
    if type(original) ~= "string" or original == "" then return nil, "invalid" end
    if not claim_hashes[original] then
      claim_hash_count = claim_hash_count + 1
      claim_hashes[original] = "c:opaque-" .. claim_hash_count
    end
    return claim_hashes[original]
  end,
}

local eval_calls = {}
local execute_calls = {}
local eval_responses = {}
local execute_responses = {}

local function queue_eval(script, result, err, outcome, advance)
  local queue = eval_responses[script]
  if not queue then
    queue = {}
    eval_responses[script] = queue
  end
  queue[#queue + 1] = {
    result = result,
    err = err,
    outcome = outcome,
    advance = advance,
  }
end

local function queue_execute(result, err)
  execute_responses[#execute_responses + 1] = { result = result, err = err }
end

local transport = {
  cache_key = string.rep("d", 32),
  seeds = { { host = "redis-1", port = 6379, id = "redis-1:6379" } },
  timeout_ms = 2000,
}

function transport:eval(script, keys, arguments, options)
  if synthetic_cache_mode then
    if script == script_names.ensure_meta then
      synthetic_ensure_calls = synthetic_ensure_calls + 1
      return { 0, 0, 0, 0 }
    end
    if script == script_names.eta_sample then
      synthetic_execute_calls = synthetic_execute_calls + 1
      assert_equal(#keys, 1, "synthetic ETA script has one key")
      return { "2.5", "4", tostring(synthetic_redis_clock),
        tostring(math.floor(synthetic_redis_clock)), "0" }
    end
    return nil, "unexpected_synthetic_eval_" .. tostring(script)
  end
  eval_calls[#eval_calls + 1] = {
    script = script,
    keys = keys,
    arguments = arguments,
    options = options,
    at = clock,
  }
  local queue = eval_responses[script]
  if not queue or #queue == 0 then
    return nil, "unexpected_eval_" .. tostring(script)
  end
  local response = table.remove(queue, 1)
  if response.advance == "deadline" then
    -- A transport that honours deadline_ms times out exactly at its budget.
    assert_true(type(options) == "table" and type(options.deadline_ms) == "number",
      "deadline-consuming call receives deadline_ms")
    clock = clock + options.deadline_ms / 1000
  else
    clock = clock + (response.advance or 0)
  end
  return response.result, response.err, response.outcome
end

function transport:execute(routing_key, command, arguments)
  if synthetic_cache_mode then
    synthetic_execute_calls = synthetic_execute_calls + 1
    if command == "HMGET" then
      assert_equal(routing_key, arguments[1], "synthetic ETA routing key")
      return { "2.5", "4", tostring(synthetic_redis_clock) }
    end
    assert_equal(command, "TIME", "synthetic ETA time command")
    assert_equal(#arguments, 0, "synthetic TIME has no arguments")
    return { tostring(math.floor(synthetic_redis_clock)), "0" }
  end
  execute_calls[#execute_calls + 1] = {
    routing_key = routing_key,
    command = command,
    arguments = arguments,
  }
  if #execute_responses == 0 then return nil, "unexpected_execute" end
  local response = table.remove(execute_responses, 1)
  return response.result, response.err
end

local cluster_new_calls = 0
local cluster_mock = {
  new = function(conf)
    cluster_new_calls = cluster_new_calls + 1
    assert_true(conf.redis_password ~= nil, "transport receives original config")
    return setmetatable({
      cache_key = mock_md5("value-bound-transport\0"
        .. tostring(conf.redis_password or "")),
      seeds = transport.seeds,
      timeout_ms = tonumber(conf.redis_timeout or 2000),
    }, { __index = transport })
  end,
  pool_fingerprint = function(conf, endpoint, role)
    return mock_md5(table.concat({
      role or "command",
      endpoint.id or (endpoint.host .. ":" .. tostring(endpoint.port)),
      conf.redis_password or "",
      tostring(conf.redis_pool_size or 100),
      tostring(conf.redis_pool_backlog or 0),
    }, "\0"))
  end,
  background_identity = function(conf)
    local references = type(conf["$refs"]) == "table" and conf["$refs"] or nil
    local reference = references and references.redis_password or nil
    local credential
    if type(reference) == "string" and reference ~= "" then
      credential = "reference:" .. reference
    else
      credential = "literal:" .. tostring(conf.redis_password or "")
    end
    local transport_digest = mock_md5(
      "background-transport\0" .. credential)
    return {
      transport_digest = transport_digest,
      runtime_digest = mock_md5(table.concat({
        "background-runtime",
        transport_digest,
        tostring(conf.redis_pool_size or 100),
        tostring(conf.redis_pool_backlog or 0),
        tostring(conf.redis_timeout or 2000),
      }, "\0")),
    }
  end,
}

package.loaded["kong.plugins.waiting-room.redis_v7_keys"] = keys_mock
package.loaded["kong.plugins.waiting-room.storage_redis_scripts_v7"] = script_names
package.loaded["kong.plugins.waiting-room.redis_transport"] = cluster_mock
package.loaded["kong.plugins.waiting-room.redis_identity"] = cluster_mock
package.loaded["kong.plugins.waiting-room.metrics"] = {
  record_config_disagreement = function(route, service)
    metric_calls[#metric_calls + 1] = {
      "record_config_disagreement", route, service,
    }
  end,
}

local nest_redis_config = assert(loadfile("tests/support/nest_redis_config.lua"))()

local adapter_module = assert(loadfile("kong/plugins/waiting-room/storage_redis_v7.lua"))()
local raw_adapter_new = adapter_module.new
function adapter_module.new(route_key, cfg, labels)
  nest_redis_config(cfg)
  return raw_adapter_new(route_key, cfg, labels)
end
local adapter = adapter_module
assert_equal(adapter.ETA_SAMPLE_SCRIPT, nil,
  "the ETA sample script lives in storage_redis_scripts_v7")

local conf = {
  strategy = "redis",
  redis_mode = "cluster",
  wait_mode = "polling",
  fail_policy = "fail_closed",
  redis_password = "raw-super-secret",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  limit = 5,
  queue_max_size = 50,
  polling_idle_timeout = 30,
  cleanup_batch = 20,
  claim_window = 3,
  fifo_mode = "relaxed",
  include_metrics = true,
  enable_adaptive_eta = true,
  adaptive_eta_shared_redis_enabled = true,
  adaptive_eta_ewma_alpha = 0.25,
  adaptive_eta_sample_ttl = 30,
  adaptive_eta_cache_ttl = 0,
}
nest_redis_config(conf)

local backend, new_err = adapter.new(raw_route_key, conf)
assert_true(backend ~= nil, "adapter constructs: " .. tostring(new_err))
assert_equal(#eval_calls, 0, "metadata preflight is lazy")
assert_equal(backend.meta_key, registry.meta, "direct meta registry field")
assert_equal(backend.queue_key, registry.queue, "direct queue registry field")
assert_equal(backend.leases_key, registry.leases, "direct leases registry field")
assert_equal(backend.poll_times_key, registry.poll_times, "direct poll registry field")
assert_equal(backend.eta_key, registry.eta, "direct ETA registry field")
assert_equal(backend.claims_key, registry.claims, "direct claims registry field")
assert_equal(backend.claim_expiries_key, registry.claim_expiries,
  "direct claim expiry registry field")
assert_equal(backend.circuit_scope, nil,
  "breaker scope is the queue owner, not a transport shard")
assert_equal(backend.circuit_recovery_anchor, nil,
  "no recovery anchor hook")
assert_true(not backend._meta_cache_key:find(raw_route_key, 1, true),
  "worker cache key excludes raw route")
assert_true(not backend._meta_cache_key:find(conf.redis_password, 1, true),
  "worker cache key excludes secret")
local descriptor = backend:background_descriptor()
assert_equal(descriptor.version, 1, "background descriptor version")
assert_equal(descriptor.owner_digest, owner_digest,
  "background descriptor owner")
assert_equal(descriptor.capacity_config_digest, config_digest,
  "background descriptor capacity config")
assert_equal(descriptor.route_key, raw_route_key,
  "background descriptor route")
assert_equal(descriptor.retention_ttl, 3600,
  "background descriptor retains default owners for the stale-route floor")
assert_true(descriptor.fingerprint:match(
  "^[0-9a-f]+:[0-9a-f]+:[0-9a-f]+:[0-9a-f]+$") ~= nil,
  "background descriptor is opaque hex components")
assert_true(not descriptor.fingerprint:find(conf.redis_password, 1, true),
  "background descriptor excludes plaintext secret")
assert_true(not descriptor.fingerprint:find(raw_route_key, 1, true),
  "background descriptor excludes raw route")
local descriptor_again = assert(adapter.background_descriptor(raw_route_key, conf))
assert_equal(descriptor_again.fingerprint, descriptor.fingerprint,
  "background descriptor is deterministic")
local timeout_conf = {}
for key, value in pairs(conf) do timeout_conf[key] = value end
timeout_conf.redis_timeout = 3000
local timeout_descriptor = assert(adapter.background_descriptor(
  raw_route_key, timeout_conf))
assert_true(timeout_descriptor.fingerprint ~= descriptor.fingerprint,
  "background runtime timeout changes identity")
local long_retention_conf = {}
for key, value in pairs(conf) do long_retention_conf[key] = value end
long_retention_conf.queue_timeout = 86400
local long_retention_descriptor = assert(adapter.background_descriptor(
  raw_route_key, long_retention_conf))
assert_equal(long_retention_descriptor.retention_ttl, 86760,
  "24-hour Cluster timeout retains the registry through a cold scan margin")
local excessive_retention_conf = {}
for key, value in pairs(conf) do excessive_retention_conf[key] = value end
excessive_retention_conf.queue_timeout = 90000
local excessive_descriptor, excessive_err = adapter.background_descriptor(
  raw_route_key, excessive_retention_conf)
assert_equal(excessive_descriptor, nil,
  "adapter rejects retention beyond its defensive bound")
assert_true(type(excessive_err) == "string",
  "adapter returns a bounded-retention error")
local secret_conf = {}
for key, value in pairs(conf) do secret_conf[key] = value end
secret_conf.redis_password = "rotated-super-secret"
local secret_descriptor = assert(adapter.background_descriptor(
  raw_route_key, secret_conf))
assert_true(secret_descriptor.fingerprint ~= descriptor.fingerprint,
  "literal background secret rotation changes identity")

local referenced_a = {}
for key, value in pairs(conf) do referenced_a[key] = value end
referenced_a.redis_password = "vault-value-a"
referenced_a["$refs"] = {
  redis_password = "{vault://env/redis-password}",
}
local referenced_descriptor_a = assert(adapter.background_descriptor(
  raw_route_key, referenced_a))
local referenced_b = {}
for key, value in pairs(referenced_a) do referenced_b[key] = value end
referenced_b.redis_password = "vault-value-b"
local referenced_descriptor_b = assert(adapter.background_descriptor(
  raw_route_key, referenced_b))
assert_equal(referenced_descriptor_b.fingerprint,
  referenced_descriptor_a.fingerprint,
  "resolved rotation behind one Vault reference preserves owner identity")
assert_true(cluster_mock.pool_fingerprint(referenced_a, transport.seeds[1],
  "command") ~= cluster_mock.pool_fingerprint(referenced_b,
  transport.seeds[1], "command"),
  "resolved Vault rotation still changes the value-bound Redis pool")

local changed_reference = {}
for key, value in pairs(referenced_b) do changed_reference[key] = value end
changed_reference["$refs"] = {
  redis_password = "{vault://env/other-redis-password}",
}
local changed_reference_descriptor = assert(adapter.background_descriptor(
  raw_route_key, changed_reference))
assert_true(changed_reference_descriptor.fingerprint
  ~= referenced_descriptor_b.fingerprint,
  "changing the Vault reference changes background identity")
assert_equal(cluster_mock.pool_fingerprint(changed_reference,
    transport.seeds[1], "command"),
  cluster_mock.pool_fingerprint(referenced_b, transport.seeds[1], "command"),
  "reference URI alone does not split equal resolved Redis pools")
assert_true(not referenced_descriptor_a.fingerprint:find(
  referenced_a["$refs"].redis_password, 1, true),
  "background descriptor excludes the plaintext Vault reference")

local unresolved_reference = {}
for key, value in pairs(referenced_a) do unresolved_reference[key] = value end
unresolved_reference.redis_password = ""
assert_true(adapter.background_descriptor(raw_route_key, unresolved_reference)
  ~= nil, "configure identity accepts an unresolved valid Vault reference")

-- First hot operation performs exact ensure_meta then exact try EVAL.
queue_eval(script_names.ensure_meta, { 1, 0, 0, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  { 0, 2, 4, 3, 1, 0, 0, 123456789, 7, "2.5", 4, 5, "1000.25", 0 })
local admitted = backend:try_admit_or_enqueue(
  "raw-client-1", "raw-request-1", 60, "consumer")
assert_equal(admitted.admitted, false, "try mapping admitted")
assert_equal(admitted.enqueued, true, "try mapping enqueued")
assert_equal(admitted.inflight, 2, "try mapping inflight")
assert_equal(admitted.queue_size, 4, "try mapping queue size")
assert_equal(admitted.position, 3, "try mapping position")
assert_equal(admitted.queue_score, 123456789, "try mapping queue score")
assert_equal(admitted.redis_now, 1000.25, "try mapping Redis observation time")
assert_equal(admitted.queue_remove_seq, 7, "try mapping sequence")
assert_equal(admitted.zombie_skipped, 1, "try mapping zombie count")
assert_equal(admitted.zombie_skip_hit_cap, false, "try mapping cap")
assert_equal(key_calls.queue_member["raw-client-1"], 1, "queue ID hashed once")
assert_equal(key_calls.lease_member["raw-request-1"], 1, "lease ID hashed once")
local inline_avg, inline_count, inline_age = backend:get_shared_eta_sample(30, 0)
assert_equal(inline_avg, 2.5, "try EVAL inline ETA avg")
assert_equal(inline_count, 4, "try EVAL inline ETA count")
assert_equal(inline_age, 5, "try EVAL inline Redis-time age")
assert_equal(#execute_calls, 0, "try common path performs no ETA HMGET")

assert_equal(eval_calls[1].script, script_names.ensure_meta, "ensure script")
assert_array(eval_calls[1].keys, {
  registry.meta, registry.queue, registry.leases, registry.poll_times, registry.eta,
  registry.claims, registry.claim_expiries,
}, "ensure KEYS")
assert_array(eval_calls[1].arguments, {
  "7", "polling-mvp-1", "route", owner_digest, config_digest, tuning_digest,
}, "ensure ARGV")
assert_equal(eval_calls[2].script, script_names.try_admit_or_enqueue_polling,
  "try script")
assert_array(eval_calls[2].keys, {
  registry.queue, registry.leases, registry.poll_times, registry.meta, registry.eta,
}, "try KEYS")
assert_array(eval_calls[2].arguments, {
  0, 5, queue_hashes["raw-client-1"], 60, 50, "consumer",
  lease_hashes["raw-request-1"], 30, 2, 1, 1, owner_digest, tuning_digest, 1, "route",
}, "try ARGV")

-- Poll reuses preflight cache, hashes each original ID exactly once for this call,
-- and preserves the existing caller-facing result table.
queue_eval(script_names.polling_check_and_claim,
  { 0, 2, 4, 3, 0, 0, 0, 1, 1, 0, 3, -1, 0, 0, 0, 0,
    "", 0, -1, "1000.5", 0 })
local poll = backend:polling_check_and_claim(
  "raw-client-1", "raw-request-2", 60, 30, false, 1120,
  "1700000000123457")
assert_equal(poll.granted, false, "poll mapping grant")
assert_equal(poll.position, 3, "poll mapping position")
assert_equal(poll.queue_size_exact, true, "metrics require exact queue size")
assert_equal(poll.queue_remove_seq, nil, "unfetched sequence stays nil")
assert_equal(poll.redis_now, 1000.5, "poll mapping Redis observation time")
assert_equal(key_calls.queue_member["raw-client-1"], 2,
  "poll hashes queue original once")
assert_equal(key_calls.lease_member["raw-request-2"], 1,
  "poll hashes lease original once")
local poll_call = eval_calls[3]
assert_equal(poll_call.script, script_names.polling_check_and_claim, "poll script")
assert_array(poll_call.keys, {
  registry.queue, registry.leases, registry.poll_times, registry.meta, registry.eta,
  registry.claims, registry.claim_expiries,
}, "poll KEYS")
assert_array(poll_call.arguments, {
  queue_hashes["raw-client-1"], 0, 5, 60,
  lease_hashes["raw-request-2"], 30, 3, 15, 0,
  0, 0, 1, 1, 0, 1, 0, 1, owner_digest, tuning_digest, 1,
  1120, "1700000000123457", "", "route", 10,
}, "poll ARGV")

queue_eval(script_names.release_slot_only, { 1, 1, 3, 8 })
local release = backend:release_slot_only("raw-request-2", 1.5)
assert_equal(release.released, true, "release mapping")
assert_equal(release.inflight, 1, "release inflight")
assert_equal(release.queue_size, 3, "release queue size")
assert_equal(release.queue_remove_seq, 8, "release sequence")
assert_equal(release.num_granted, 0, "release never grants inline")
assert_equal(key_calls.lease_member["raw-request-2"], 2,
  "release hashes lease original once")
local release_call = eval_calls[4]
assert_array(release_call.keys, {
  registry.leases, registry.queue, registry.meta, registry.eta,
  registry.claims, registry.claim_expiries,
}, "release KEYS")
assert_array(release_call.arguments, {
  lease_hashes["raw-request-2"], 0, 1.5, 0.25, 300, 1, 1,
  owner_digest, tuning_digest, "", "route",
}, "release ARGV")

queue_eval(script_names.release_slot_only, { 0 })
local released, release_err = backend:release_slot("raw-request-3")
assert_equal(released, false, "release_slot fallback not found")
assert_equal(release_err, nil, "release_slot fallback error")
assert_equal(key_calls.lease_member["raw-request-3"], 1,
  "release fallback hashes once")
assert_equal(eval_calls[5].arguments[6], 0, "ETA flag explicit off without lifetime")

queue_eval(script_names.remove_from_queue_polling, { 1, 2, 1, 0, 9 })
local removal = backend:remove_from_queue("raw-client-1")
assert_equal(removal.removed, 1, "remove mapping")
assert_equal(removal.queue_size, 2, "remove queue size")
assert_equal(removal.inflight, 1, "remove inflight")
assert_equal(removal.pending, 0, "remove compatibility field")
assert_equal(removal.queue_remove_seq, 9, "remove sequence")
assert_equal(removal.source, "redis", "remove source")
assert_equal(key_calls.queue_member["raw-client-1"], 3,
  "remove hashes original once")
assert_array(eval_calls[6].keys, {
  registry.queue, registry.leases, registry.poll_times, registry.meta,
}, "remove KEYS")
assert_array(eval_calls[6].arguments, {
  queue_hashes["raw-client-1"], 0, 1, owner_digest, tuning_digest, "route",
}, "remove ARGV")

queue_eval(script_names.cleanup_polling, { 2, 1, 0, 10, 4, 1, 0 })
local cleanup_state, cleanup_state_err = backend:background_cleanup_state(120, 30)
assert_equal(cleanup_state_err, nil, "background cleanup state error")
assert_equal(cleanup_state.cleaned, 3, "background cleanup total")
assert_equal(cleanup_state.queue_cleaned, 2, "background cleanup queue")
assert_equal(cleanup_state.leases_cleaned, 1, "background cleanup leases")
assert_equal(cleanup_state.queue_remove_seq, 10, "background cleanup sequence")
assert_equal(cleanup_state.queue_size, 4, "background cleanup queue size")
assert_equal(cleanup_state.inflight, 1, "background cleanup inflight")
assert_equal(cleanup_state.pending, 0, "background cleanup compatibility")
assert_equal(cleanup_state.source, "redis", "background cleanup source")
assert_array(eval_calls[7].keys, {
  registry.queue, registry.leases, registry.poll_times, registry.meta,
  registry.claims, registry.claim_expiries,
}, "cleanup KEYS")
assert_array(eval_calls[7].arguments, {
  0, 120, 20, 30, 1, owner_digest, tuning_digest, "route",
}, "cleanup ARGV")

queue_eval(script_names.cleanup_polling, { 2, 1, 0, 11, 3, 1, 0 })
local cleaned, cleanup_err = backend:cleanup_stale(120, 30)
assert_equal(cleaned, 3, "cleanup total")
assert_equal(cleanup_err, nil, "cleanup error")

queue_eval(script_names.get_detailed_state_polling, { 1, 0, 0, 10 })
local state = backend:get_detailed_state()
assert_equal(state.inflight, 1, "state inflight")
assert_equal(state.queue_size, 0, "state queue")
assert_equal(state.pending, 0, "state compatibility field")
assert_equal(state.queue_remove_seq, 10, "state sequence")
assert_array(eval_calls[9].keys, {
  registry.queue, registry.leases, registry.meta,
}, "state KEYS")
assert_array(eval_calls[9].arguments, {
  0, 1, owner_digest, tuning_digest, "route",
}, "state ARGV")

-- Lease renewal is one fixed-slot bounded EVAL. Every raw ID is converted to
-- an opaque lease member; each input position carries a (lease, claim, cap)
-- triple and duplicates stay visible so the script can fence them itself.
queue_eval(script_names.renew_leases_capped, { "1120.25", 1, 0, 1 })
local renewed_batch = backend:renew_leases_capped({
  "raw-request-2", "raw-request-2", "raw-request-4",
}, 120, nil, { 1500, 1500, 1400.123456789 })
assert_equal(renewed_batch.error, nil, "renew batch error")
assert_array(renewed_batch.statuses, { 1, 0, 1 }, "renew batch statuses per position")
assert_equal(renewed_batch.requested, 3, "renew batch request count")
assert_equal(renewed_batch.redis_now, 1120.25, "renew Redis clock mapping")
assert_equal(key_calls.lease_member["raw-request-2"], 4,
  "renew hashes each duplicate occurrence once")
assert_equal(key_calls.lease_member["raw-request-4"], 1,
  "renew hashes the second lease once")
local renew_call = eval_calls[10]
assert_equal(renew_call.script, script_names.renew_leases_capped, "renew script")
assert_array(renew_call.keys, {
  registry.leases, registry.meta, registry.claims, registry.claim_expiries,
}, "renew KEYS")
assert_array(renew_call.arguments, {
  120, 3, 1, owner_digest, tuning_digest, "route",
  lease_hashes["raw-request-2"], "", "1500.000000",
  lease_hashes["raw-request-2"], "", "1500.000000",
  lease_hashes["raw-request-4"], "", "1400.123457",
}, "renew ARGV")

queue_eval(script_names.cleanup_polling, { 1, 0, 1, 12, 0, 0, 0 })
local invalid_cleanup, invalid_cleanup_err = backend:background_cleanup_state(120, 30)
assert_equal(invalid_cleanup, nil,
  "background cleanup rejects legacy pending-grant field")
assert_equal(invalid_cleanup_err, "cleanup_invalid_compatibility_field",
  "background cleanup compatibility error")
queue_eval(script_names.cleanup_polling, { 1, 0, 0, 12, 0, 0, 1 })
local invalid_pending, invalid_pending_err = backend:background_cleanup_state(120, 30)
assert_equal(invalid_pending, nil,
  "background cleanup rejects nonzero pending field")
assert_equal(invalid_pending_err, "cleanup_invalid_compatibility_field",
  "background cleanup pending error")

-- A single lease is the batch form with one entry; missing is status 0, not
-- a transport error.
queue_eval(script_names.renew_leases_capped, { "1180.5", 1 })
local renewed_one = backend:renew_leases_capped({ "raw-request-5" }, 180, nil, { 1300 })
assert_equal(renewed_one.error, nil, "single lease renewal error")
assert_equal(renewed_one.statuses[1], 1, "single lease renewal status")
assert_equal(renewed_one.redis_now, 1180.5, "single lease Redis now")
assert_equal(renewed_one.requested, 1, "single lease request count")

queue_eval(script_names.renew_leases_capped, { "1181", 0 })
local missing_renewed = backend:renew_leases_capped(
  { "raw-request-missing" }, 180, nil, { 1300 })
assert_equal(missing_renewed.error, nil, "single missing lease is not transport error")
assert_equal(missing_renewed.statuses[1], 0, "single missing lease stays missing")
assert_equal(missing_renewed.redis_now, 1181, "single missing result keeps Redis now")

-- Malformed Redis replies fail closed and cannot be interpreted as a renewal.
local invalid_renew_results = {
  { result = { "1200" }, expected = "renew_invalid_result_shape" },
  { result = { "1200", 1, 1 }, expected = "renew_invalid_result_shape" },
  { result = { "1200", 2 }, expected = "renew_invalid_status" },
  { result = { "1200", -1 }, expected = "renew_invalid_field_2" },
  { result = { "0", 1 }, expected = "renew_invalid_redis_now" },
  { result = { "-1", 1 }, expected = "renew_invalid_redis_now" },
  { result = { "nan", 1 }, expected = "renew_invalid_field_1" },
  { result = { "inf", 1 }, expected = "renew_invalid_field_1" },
  { result = { "soon", 1 }, expected = "renew_invalid_field_1" },
  { result = { "1200", 0.5 }, expected = "renew_invalid_field_2" },
}
for index, fixture in ipairs(invalid_renew_results) do
  queue_eval(script_names.renew_leases_capped, fixture.result)
  local invalid = backend:renew_leases_capped(
    { "raw-request-invalid-" .. index }, 60, nil, { 2000 })
  assert_equal(invalid.statuses, nil, "invalid renewal has no statuses")
  assert_equal(invalid.error, fixture.expected, "invalid renewal result fails closed")
end

local evals_before_bound = #eval_calls
local oversized, oversized_caps = {}, {}
for index = 1, 101 do
  oversized[index] = "raw-request-bound-" .. index
  oversized_caps[index] = 2000
end
local bound_result = backend:renew_leases_capped(oversized, 60, nil, oversized_caps)
assert_equal(bound_result.statuses, nil, "oversized renewal returns no statuses")
assert_true(bound_result.error:find("1 to 100", 1, true) ~= nil,
  "oversized renewal is rejected by adapter bound")
assert_equal(#eval_calls, evals_before_bound,
  "oversized renewal performs no metadata or hot EVAL")
assert_equal(key_calls.lease_member["raw-request-bound-1"], nil,
  "oversized renewal hashes no raw ID")

local nonarray_result = backend:renew_leases_capped(
  { [1] = "raw-request-array", extra = true }, 60, nil, { 2000 })
assert_equal(nonarray_result.statuses, nil, "non-array renewal returns no statuses")
assert_true(nonarray_result.error:find("dense bounded array", 1, true) ~= nil,
  "non-array renewal fails closed before hashing")
assert_equal(#eval_calls, evals_before_bound, "non-array renewal performs no EVAL")

local hole_result = backend:renew_leases_capped({
  [1] = "raw-request-hole-a", [3] = "raw-request-hole-b",
}, 60, nil, { 2000, 2000, 2000 })
assert_equal(hole_result.statuses, nil, "holey renewal returns no statuses")
assert_true(hole_result.error:find("dense bounded array", 1, true) ~= nil,
  "holey renewal is rejected before EVAL")

local invalid_member_result = backend:renew_leases_capped({
  "raw-request-member-valid", "",
}, 60, nil, { 2000, 2000 })
assert_equal(invalid_member_result.statuses, nil, "invalid member returns no statuses")
assert_equal(invalid_member_result.error, "invalid_lease_member",
  "invalid raw member fails closed")
assert_equal(#eval_calls, evals_before_bound,
  "invalid member renewal performs no EVAL")

for _, invalid_ttl in ipairs({ 0, -1, math.huge }) do
  local invalid_ttl_result = backend:renew_leases_capped(
    { "raw-request-invalid-ttl" }, invalid_ttl, nil, { 2000 })
  assert_equal(invalid_ttl_result.statuses, nil, "invalid TTL returns no statuses")
  assert_true(invalid_ttl_result.error:find("positive", 1, true) ~= nil,
    "invalid TTL fails closed")
end
assert_equal(#eval_calls, evals_before_bound,
  "invalid TTL renewal performs no EVAL")

-- Poll claim IDs are hashed once, passed only as fixed-key HASH/ZSET members,
-- and map the script's active/ambiguous owner fence to a non-transport result.
local logical_claim = "poll-token-v1:exact-token-a"
queue_eval(script_names.polling_check_and_claim,
  { -4, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, 0, 0, 0, 0,
    "", 0, -1, "1000.75", 0 })
local claim_pending = backend:polling_check_and_claim(
  "raw-client-claim", "raw-request-claim-owner", 60, 30, false,
  1120, "1700000000123458", { claim_id = logical_claim })
assert_equal(claim_pending.error, nil,
  "pending claim is not a transport error")
assert_equal(claim_pending.granted, false, "pending claim is not granted")
assert_equal(claim_pending.claim_pending, true, "pending claim status maps exactly")
local claim_poll_call = eval_calls[#eval_calls]
assert_array(claim_poll_call.keys, {
  registry.queue, registry.leases, registry.poll_times, registry.meta,
  registry.eta, registry.claims, registry.claim_expiries,
}, "claim poll fixed KEYS")
assert_equal(claim_poll_call.arguments[23], claim_hashes[logical_claim],
  "poll hashes and forwards logical claim")
assert_equal(key_calls.claim_member[logical_claim], 1,
  "poll claim identity is hashed once")

queue_eval(script_names.release_slot_only, { 0 })
local stale_claim_release = backend:release_slot_only(
  "raw-request-claim-owner", nil, logical_claim)
assert_equal(stale_claim_release.released, false,
  "owner-fenced stale release maps to not released")
local claim_release_call = eval_calls[#eval_calls]
assert_equal(claim_release_call.arguments[10], claim_hashes[logical_claim],
  "release forwards the same hashed claim")

queue_eval(script_names.renew_leases_capped, { "1120.5", 1 })
local claim_renewal = backend:renew_leases_capped(
  { "raw-request-claim-owner" }, 120, { logical_claim }, { 1500.5 })
assert_equal(claim_renewal.statuses[1], 1, "claim owner renewal maps normally")
local claim_renew_call = eval_calls[#eval_calls]
assert_array(claim_renew_call.arguments, {
  120, 1, 1, owner_digest, tuning_digest, "route",
  lease_hashes["raw-request-claim-owner"], claim_hashes[logical_claim],
  "1500.500000",
}, "renew forwards aligned lease/claim/cap triple")

local before_misaligned_claims = #eval_calls
local misaligned_claims = backend:renew_leases_capped(
  { "raw-request-claim-a", "raw-request-claim-b" }, 60,
  { logical_claim }, { 2000, 2000 })
assert_equal(misaligned_claims.statuses, nil,
  "misaligned claim renewal returns no statuses")
assert_true(misaligned_claims.error:find("align", 1, true) ~= nil,
  "misaligned claims fail closed before hashing")
assert_equal(#eval_calls, before_misaligned_claims,
  "misaligned claims perform no Redis EVAL")

-- Caps must be an aligned dense array of positive finite Redis epochs.
local bad_caps = {
  { caps = nil, expected = "align" },
  { caps = {}, expected = "align" },
  { caps = { 2000 }, expected = "align" },
  { caps = { 2000, 2000, 2000 }, expected = "align" },
  { caps = { [1] = 2000, [3] = 2000 }, expected = "align" },
  { caps = { 2000, extra = 2000 }, expected = "align" },
  { caps = { 2000, 0 }, expected = "positive Redis epochs" },
  { caps = { 2000, -5 }, expected = "positive Redis epochs" },
  { caps = { 2000, math.huge }, expected = "positive Redis epochs" },
  { caps = { 2000, 0 / 0 }, expected = "positive Redis epochs" },
  { caps = { 2000, "soon" }, expected = "positive Redis epochs" },
}
for index, fixture in ipairs(bad_caps) do
  local bad = backend:renew_leases_capped(
    { "raw-request-cap-a", "raw-request-cap-b" }, 60, nil, fixture.caps)
  assert_equal(bad.statuses, nil, "invalid caps return no statuses " .. index)
  assert_true(bad.error ~= nil and bad.error:find(fixture.expected, 1, true) ~= nil,
    "invalid caps fail closed " .. index)
end
assert_equal(#eval_calls, before_misaligned_claims,
  "invalid caps perform no Redis EVAL")

-- With no admission/poll snapshot pending, a cold shared ETA read is the only
-- direct command and remains worker-cached by digests.
backend._inline_eta_sample = nil
queue_eval(script_names.eta_sample, { "2.5", "4", "1055", "1060", "0" })
local before_eta_sample = #eval_calls
local avg, count, age = backend:get_shared_eta_sample(30, 2)
assert_equal(avg, 2.5, "ETA avg")
assert_equal(count, 4, "ETA count")
assert_equal(age, 5, "ETA age")
assert_equal(#eval_calls, before_eta_sample + 1,
  "ETA fallback is one read-only script (sample plus Redis TIME)")
assert_equal(eval_calls[#eval_calls].script, script_names.eta_sample,
  "ETA sample script")
assert_array(eval_calls[#eval_calls].keys, { registry.eta }, "ETA script keys")
assert_array(eval_calls[#eval_calls].arguments, {}, "ETA script arguments")
assert_equal(#execute_calls, 0, "no direct Redis command for the ETA sample")
local cached_avg, cached_count, cached_age = backend:get_shared_eta_sample(30, 2)
assert_equal(cached_avg, 2.5, "cached ETA avg")
assert_equal(cached_count, 4, "cached ETA count")
assert_equal(cached_age, 5, "cached ETA age")
assert_equal(#eval_calls, before_eta_sample + 1,
  "ETA cache avoids repeated Redis commands")

-- Redis-confirmed token fences are healthy application outcomes, not adapter
-- transport errors. Exact expiry and stale generation remain distinguishable.
queue_eval(script_names.polling_check_and_claim,
  { -2, 2, 4, 0, 0, 0, 0, 0, 0, 0, 3, -1, 0, 0, 0, 0,
    "", 0, -1, "1120", 0 })
local expired = backend:polling_check_and_claim(
  "raw-client-1", "raw-request-expired", 60, 30, false, 1120, "123456789")
assert_equal(expired.error, nil, "expired token is not a transport error")
assert_equal(expired.expired, true, "expired token mapping")
assert_equal(expired.redis_now, 1120, "expired Redis boundary time")

queue_eval(script_names.polling_check_and_claim,
  { -3, 2, 4, 0, 0, 0, 0, 0, 0, 0, 3, -1, 0, 0, 0, 0,
    "", 0, -1, "1001", 0 })
local stale = backend:polling_check_and_claim(
  "raw-client-1", "raw-request-stale", 60, 30, false, 1120, "123456788")
assert_equal(stale.error, nil, "stale token is not a transport error")
assert_equal(stale.stale_generation, true, "stale generation mapping")

local calls_before_invalid_fence = #eval_calls
local invalid_fence = backend:polling_check_and_claim(
  "raw-client-1", "raw-request-invalid-fence", 60, 30, false, nil, nil)
assert_true(invalid_fence.error ~= nil, "missing token fence fails closed")
assert_equal(#eval_calls, calls_before_invalid_fence,
  "invalid token fence performs zero Redis mutation attempts")
local rounded_numeric_fence = backend:polling_check_and_claim(
  "raw-client-1", "raw-request-rounded-fence", 60, 30, false, 1120,
  1700000000123457)
assert_true(rounded_numeric_fence.error ~= nil,
  "numeric epoch-microsecond generation fails closed")
assert_equal(#eval_calls, calls_before_invalid_fence,
  "numeric generation never reaches resty.redis tostring serialization")

queue_eval(script_names.polling_check_and_claim,
  { 0, 2, 4, 3, 0, 0, 0, 1, 1, 0, 3, -1, 0, 0, 0, 0,
    "", 0, -1, "1001.5", 0 })
local adjacent = backend:polling_check_and_claim(
  "raw-client-adjacent", "raw-request-adjacent", 60, 30, false, 1120,
  "1700000000123456")
assert_equal(adjacent.error, nil, "adjacent exact generation is accepted")
local adjacent_call = eval_calls[#eval_calls]
assert_equal(poll_call.arguments[22], "1700000000123457",
  "higher realistic generation remains exact")
assert_equal(adjacent_call.arguments[22], "1700000000123456",
  "adjacent realistic generation remains exact")
assert_true(poll_call.arguments[22] ~= adjacent_call.arguments[22],
  "adjacent signed generations cannot collapse during serialization")

-- The transport reports four outcomes. Only a definite Redis reply is
-- isolated from the shard circuit; rejected, ambiguous and write-quorum
-- outcomes are shard failures.
local outcome_conf = {}
for key, value in pairs(conf) do outcome_conf[key] = value end
outcome_conf.redis_password = "typed-outcome-contract-secret"
local outcome_backend = assert(adapter.new(raw_route_key, outcome_conf))
queue_eval(script_names.ensure_meta, nil,
  "CLUSTERDOWN The cluster is down", "rejected")
local rejected_admit = outcome_backend:try_admit_or_enqueue(
  "raw-client-rejected", "raw-request-rejected", 60, "connection")
assert_equal(rejected_admit.error, "CLUSTERDOWN The cluster is down",
  "rejected admission remains fail-closed")
assert_equal(rejected_admit.error_kind, "shard_unavailable",
  "rejected metadata preflight is a shard circuit failure")

queue_eval(script_names.ensure_meta, nil,
  "tried 3 times: timeout", "rejected")
local rejected_poll = outcome_backend:polling_check_and_claim(
  "raw-client-rejected", "raw-request-rejected", 60, 30, false,
  1120, "123456790")
assert_equal(rejected_poll.error_kind, "shard_unavailable",
  "rejected poll preflight is a shard circuit failure")

-- Release errors carry the same typed kind so the release queue can feed
-- the breaker; the queue retries them.
queue_eval(script_names.ensure_meta, nil,
  "CLUSTERDOWN The cluster is down", "rejected")
local rejected_release = outcome_backend:release_slot_only(
  "raw-request-rejected", nil, nil)
assert_equal(rejected_release.released, false, "rejected release not released")
assert_equal(rejected_release.error_kind, "shard_unavailable",
  "rejected release is a shard circuit failure")
assert_equal(rejected_release.outcome, "rejected",
  "rejected release exposes the transport outcome")
assert_equal(rejected_release.permanent, nil,
  "a transport failure is retryable")

local text_only_conf = {}
for key, value in pairs(conf) do text_only_conf[key] = value end
text_only_conf.redis_password = "text-only-pending-contract-secret"
local text_only_backend = assert(adapter.new(raw_route_key, text_only_conf))
queue_eval(script_names.ensure_meta, nil,
  "ERR user_script:49: WR_V7_IDENTITY_CONFLICT", "definite")
local text_only = text_only_backend:try_admit_or_enqueue(
  "raw-client-text-only", "raw-request-text-only", 60, "connection")
assert_equal(text_only.error_kind, "route_application",
  "definite Redis reply is isolated from the shard circuit")

local removed_outcomes = {
  "topology_repair_pending", "recovery_probe_pending",
  "contextual_anchor_ambiguous", "transport_unavailable",
}
for _, token in ipairs(removed_outcomes) do
  assert_true(not module_source:find(token, 1, true),
    "removed transport outcome " .. token)
end

-- An ambiguous first mutation stays a real circuit error if its one approved
-- reconciliation attempt is rejected.
local ambiguous_pending_conf = {}
for key, value in pairs(conf) do ambiguous_pending_conf[key] = value end
ambiguous_pending_conf.redis_password = "ambiguous-pending-contract-secret"
local ambiguous_pending_backend = assert(adapter.new(
  raw_route_key, ambiguous_pending_conf))
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "first mutation timeout", "ambiguous")
queue_eval(script_names.ensure_meta, nil,
  "Cannot executing command, cluster status is failed!", "rejected")
local ambiguous_pending = ambiguous_pending_backend:try_admit_or_enqueue(
  "raw-client-ambiguous-pending", "raw-request-ambiguous-pending", 60,
  "connection")
assert_equal(ambiguous_pending.error_kind, "shard_unavailable",
  "a rejected reconciliation keeps the earlier ambiguous mutation a shard failure")
assert_equal(ambiguous_pending.error,
  "Cannot executing command, cluster status is failed!",
  "reconciliation error remains observable")

-- Admission and poll-claim replay exactly once only when the transport marks
-- the first EVAL outcome ambiguous. The V7 scripts reconcile the same opaque
-- operation before mutation, so this does not become a generic transport retry.
local before_ambiguous_try = #eval_calls
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "timeout", "ambiguous")
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  { 0, 3, 4, 2, 0, 0, 0, 123456790, 7, "", 0, -1, "1002", 0 })
local reconciled_admit = backend:try_admit_or_enqueue(
  "raw-client-ambiguous", "raw-request-ambiguous", 60, "connection")
assert_equal(reconciled_admit.admitted, false, "ambiguous enqueue is not admitted")
assert_equal(reconciled_admit.enqueued, true,
  "exact ambiguous enqueue replay maps to the enqueue cleanup path")
assert_equal(reconciled_admit.already_queued, nil,
  "exact ambiguous enqueue replay is not an older dedup")
assert_equal(#eval_calls, before_ambiguous_try + 3,
  "ambiguous admission retries once after metadata revalidation")
assert_array(eval_calls[before_ambiguous_try + 1].keys, eval_calls[#eval_calls].keys,
  "ambiguous admission uses identical fixed keys")
assert_array(eval_calls[before_ambiguous_try + 1].arguments, eval_calls[#eval_calls].arguments,
  "ambiguous admission uses identical operation arguments")
assert_true(eval_calls[before_ambiguous_try + 1].arguments
    == eval_calls[#eval_calls].arguments,
  "ambiguous admission reuses the same opaque argument table")
assert_true(eval_calls[before_ambiguous_try + 1].keys
    == eval_calls[#eval_calls].keys,
  "ambiguous admission reuses the same fixed-key table")
assert_true(eval_calls[before_ambiguous_try + 1].options.deadline_ms <= 1000,
  "first ambiguous admission attempt is capped at half redis_timeout")
assert_true(eval_calls[#eval_calls].options.deadline_ms
    > eval_calls[before_ambiguous_try + 1].options.deadline_ms,
  "admission replay receives the reserved total-deadline remainder")

queue_eval(script_names.try_admit_or_enqueue_polling,
  { 2, 3, 4, 2, 0, 0, 0, 123456790, 7, "", 0, -1, "1002", 0 })
local older_dedup = backend:try_admit_or_enqueue(
  "raw-client-older-dedup", "raw-request-new-operation", 60, "consumer")
assert_equal(older_dedup.enqueued, nil,
  "mismatched operation marker is not mapped as a fresh enqueue")
assert_equal(older_dedup.already_queued, true,
  "mismatched operation marker preserves already-queued mapping")

local before_ambiguous_poll = #eval_calls
queue_eval(script_names.polling_check_and_claim,
  nil, "connection reset", "ambiguous")
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.polling_check_and_claim,
  { 1, 3, 3, 0, 1.5, 0, 0, 0, 0, 0, 1, 7,
    0, 0, 0, 0, "", 0, -1, "1003", 0 })
local reconciled_poll = backend:polling_check_and_claim(
  "raw-client-ambiguous", "raw-request-poll-ambiguous", 60, 30, false,
  1120, "123456790")
assert_equal(reconciled_poll.granted, true, "ambiguous poll claim reconciled")
assert_equal(#eval_calls, before_ambiguous_poll + 3,
  "ambiguous poll retries once after metadata revalidation")
assert_array(eval_calls[before_ambiguous_poll + 1].keys, eval_calls[#eval_calls].keys,
  "ambiguous poll uses identical fixed keys")
assert_array(eval_calls[before_ambiguous_poll + 1].arguments, eval_calls[#eval_calls].arguments,
  "ambiguous poll uses identical operation arguments")
assert_true(eval_calls[before_ambiguous_poll + 1].arguments
    == eval_calls[#eval_calls].arguments,
  "ambiguous poll reuses the same opaque argument table")
assert_true(eval_calls[before_ambiguous_poll + 1].options.deadline_ms <= 1000,
  "first ambiguous poll attempt is capped at half redis_timeout")

-- A first attempt that times out after exactly its budget (a real read
-- timeout with a transport that honours deadline_ms) still leaves the
-- reserved half of redis_timeout for the one replay.
local before_budget_replay = #eval_calls
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "timeout", "ambiguous", "deadline")
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  { 0, 3, 4, 2, 0, 0, 0, 123456790, 7, "", 0, -1, "1004", 0 })
local budget_replay = backend:try_admit_or_enqueue(
  "raw-client-budget-replay", "raw-request-budget-replay", 60, "connection")
assert_equal(#eval_calls, before_budget_replay + 3,
  "replay runs after the first attempt used its whole budget")
assert_equal(budget_replay.enqueued, true, "replayed admission result is used")
assert_true(eval_calls[#eval_calls].options.deadline_ms >= 900,
  "replay keeps about half of redis_timeout")

local before_definite = #eval_calls
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "WRONGTYPE", "definite")
local definite_failure = backend:try_admit_or_enqueue(
  "raw-client-definite", "raw-request-definite", 60, "connection")
assert_equal(definite_failure.error, "WRONGTYPE", "definite server error preserved")
assert_equal(#eval_calls, before_definite + 1, "definite error is never replayed")

do
local no_replicas_error = "NOREPLICAS Not enough good replicas to write."
local function no_replicas_backend(secret)
  local isolated_conf = {}
  for key, value in pairs(conf) do isolated_conf[key] = value end
  isolated_conf.redis_password = secret
  return assert(adapter.new(raw_route_key, isolated_conf))
end

local function prime_no_replicas_backend(candidate, suffix)
  queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
  queue_eval(script_names.try_admit_or_enqueue_polling,
    { 0, 1, 1, 1, 0, 0, 0, 123456789, 7, "", 0, -1, "1004", 0 })
  local primed = candidate:try_admit_or_enqueue(
    "raw-client-prime-" .. suffix, "raw-request-prime-" .. suffix,
    60, "connection")
  assert_equal(primed.error, nil, "NOREPLICAS fixture primes metadata")
end

-- A cold metadata rejection stops before every idempotent hot script. Both
-- admission and poll expose only the fixed public error and typed circuit
-- class; raw Redis server detail never reaches the application result.
local cold_admit_backend = no_replicas_backend(
  "no-replicas-cold-admit-contract-secret")
local before_cold_admit = #eval_calls
queue_eval(script_names.ensure_meta, nil, no_replicas_error,
  "write_quorum_unavailable")
local cold_admit = cold_admit_backend:try_admit_or_enqueue(
  "raw-client-no-replicas-cold", "raw-request-no-replicas-cold",
  60, "connection")
assert_equal(cold_admit.error, "redis_write_unavailable",
  "cold admission sanitizes NOREPLICAS")
assert_equal(cold_admit.error_kind, "shard_write_unavailable",
  "cold NOREPLICAS has a bounded circuit class")
assert_equal(#eval_calls, before_cold_admit + 1,
  "cold admission performs one rejected metadata EVAL")
assert_equal(eval_calls[#eval_calls].script, script_names.ensure_meta,
  "cold admission never reaches its mutation")

local cold_poll_backend = no_replicas_backend(
  "no-replicas-cold-poll-contract-secret")
local before_cold_poll = #eval_calls
queue_eval(script_names.ensure_meta, nil, no_replicas_error,
  "write_quorum_unavailable")
local cold_poll = cold_poll_backend:polling_check_and_claim(
  "raw-client-no-replicas-cold-poll",
  "raw-request-no-replicas-cold-poll", 60, 30, false, 1120,
  "123456791")
assert_equal(cold_poll.error, "redis_write_unavailable",
  "cold poll sanitizes NOREPLICAS")
assert_equal(cold_poll.error_kind, "shard_write_unavailable",
  "cold poll NOREPLICAS has a bounded circuit class")
assert_equal(#eval_calls, before_cold_poll + 1,
  "cold poll performs one rejected metadata EVAL")
assert_equal(eval_calls[#eval_calls].script, script_names.ensure_meta,
  "cold poll never reaches its mutation")

-- With metadata already hot, the two idempotent operations and a deliberately
-- non-idempotent renewal each issue exactly one mutation EVAL and never enter
-- the ambiguity reconciliation wrapper. Reusing this exact backend also proves
-- a healthy-topology NOREPLICAS reply does not evict validated metadata.
local hot_backend = no_replicas_backend(
  "no-replicas-hot-contract-secret")
prime_no_replicas_backend(hot_backend, "hot")
local before_hot_admit = #eval_calls
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, no_replicas_error, "write_quorum_unavailable")
local hot_admit = hot_backend:try_admit_or_enqueue(
  "raw-client-no-replicas-hot", "raw-request-no-replicas-hot",
  60, "connection")
assert_equal(hot_admit.error, "redis_write_unavailable",
  "hot admission sanitizes NOREPLICAS")
assert_equal(hot_admit.error_kind, "shard_write_unavailable",
  "hot admission NOREPLICAS has a bounded circuit class")
assert_equal(#eval_calls, before_hot_admit + 1,
  "hot admission never ambiguity-replays")
assert_equal(eval_calls[#eval_calls].script,
  script_names.try_admit_or_enqueue_polling,
  "hot admission rejects on its one mutation EVAL")

local before_hot_poll = #eval_calls
queue_eval(script_names.polling_check_and_claim,
  nil, no_replicas_error, "write_quorum_unavailable")
local hot_poll = hot_backend:polling_check_and_claim(
  "raw-client-no-replicas-hot-poll",
  "raw-request-no-replicas-hot-poll", 60, 30, false, 1120,
  "123456792")
assert_equal(hot_poll.error, "redis_write_unavailable",
  "hot poll sanitizes NOREPLICAS")
assert_equal(hot_poll.error_kind, "shard_write_unavailable",
  "hot poll NOREPLICAS has a bounded circuit class")
assert_equal(#eval_calls, before_hot_poll + 1,
  "hot poll neither revalidates preserved metadata nor ambiguity-replays")
assert_equal(eval_calls[#eval_calls].script,
  script_names.polling_check_and_claim,
  "hot poll rejects on its one mutation EVAL")

local before_non_idempotent = #eval_calls
queue_eval(script_names.renew_leases_capped, nil, no_replicas_error,
  "write_quorum_unavailable")
local non_idempotent = hot_backend:renew_leases_capped(
  { "raw-request-no-replicas-renew" }, 60, nil, { 2000 })
assert_equal(non_idempotent.error, "redis_write_unavailable",
  "non-idempotent renewal sanitizes NOREPLICAS")
assert_equal(#eval_calls, before_non_idempotent + 1,
  "non-idempotent renewal stays single-shot")
assert_equal(eval_calls[#eval_calls].script, script_names.renew_leases_capped,
  "non-idempotent rejection executes its mutation exactly once")
end

-- An ambiguous operation invalidates the metadata cache. If authoritative
-- metadata validation then fails, the wrapper must stop before a second hot
-- EVAL rather than replaying against an unverified owner/configuration.
local before_meta_revalidation_failure = #eval_calls
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "timeout", "ambiguous")
queue_eval(script_names.ensure_meta, nil, "WR_V7_IDENTITY_CONFLICT")
local meta_revalidation_failure = backend:try_admit_or_enqueue(
  "raw-client-meta-failure", "raw-request-meta-failure", 60, "connection")
assert_equal(meta_revalidation_failure.error, "WR_V7_IDENTITY_CONFLICT",
  "metadata revalidation error is preserved")
assert_equal(#eval_calls, before_meta_revalidation_failure + 3,
  "failed metadata revalidation stops before second hot EVAL")
assert_equal(eval_calls[#eval_calls].script, script_names.ensure_meta,
  "metadata guard is the final EVAL after ambiguous operation")

-- The opt-in wrapper has a hard ceiling of two operation attempts. A second
-- ambiguous outcome is surfaced to the caller and never triggers a third
-- mutation attempt.
local before_second_ambiguous = #eval_calls
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "first timeout", "ambiguous")
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "second timeout", "ambiguous")
local second_ambiguous = backend:try_admit_or_enqueue(
  "raw-client-second-ambiguous", "raw-request-second-ambiguous", 60,
  "connection")
assert_equal(second_ambiguous.error, "second timeout",
  "second ambiguous error is surfaced")
assert_equal(#eval_calls, before_second_ambiguous + 4,
  "second ambiguous outcome never causes a third hot EVAL")
assert_equal(eval_calls[before_second_ambiguous + 1].script,
  script_names.ensure_meta, "cold attempt validates metadata")
assert_equal(eval_calls[before_second_ambiguous + 2].script,
  script_names.try_admit_or_enqueue_polling, "first hot EVAL")
assert_equal(eval_calls[before_second_ambiguous + 3].script,
  script_names.ensure_meta, "retry revalidates metadata")
assert_equal(eval_calls[before_second_ambiguous + 4].script,
  script_names.try_admit_or_enqueue_polling, "second and final hot EVAL")

-- Metadata fencing, the first hot EVAL, and its one approved reconciliation
-- all consume one bounded Redis request budget. The first attempt receives at
-- most half, while reconciliation remains inside the original total deadline.
local deadline_conf = {}
for key, value in pairs(conf) do deadline_conf[key] = value end
deadline_conf.redis_password = "deadline-contract-secret"
deadline_conf.redis_timeout = 2000
local deadline_backend = assert(adapter.new(raw_route_key, deadline_conf))

local before_exhausted_deadline = #eval_calls
local exhausted_started_at = clock
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "first timeout", "ambiguous", 2)
local exhausted_deadline = deadline_backend:try_admit_or_enqueue(
  "raw-client-deadline-exhausted", "raw-request-deadline-exhausted", 60,
  "connection")
assert_equal(exhausted_deadline.error, "first timeout",
  "exhausted logical deadline preserves the first ambiguous error")
assert_equal(#eval_calls, before_exhausted_deadline + 2,
  "exhausted logical deadline performs no metadata or hot-EVAL retry")
assert_equal(clock - exhausted_started_at, 2,
  "idempotent operation consumes at most one configured timeout")
assert_true(eval_calls[before_exhausted_deadline + 1].options.deadline_ms <= 1000,
  "cold metadata fence is inside the first-attempt half budget")
assert_true(eval_calls[before_exhausted_deadline + 2].options.deadline_ms <= 1000,
  "first hot EVAL cannot consume the reserved reconciliation half")

-- When the first ambiguous outcome arrives early, reconciliation remains
-- available: first-attempt calls share the half deadline and all later calls
-- share only the original total deadline's remaining milliseconds.
local before_remaining_deadline = #eval_calls
local remaining_started_at = clock
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 }, nil, nil, 0.1)
queue_eval(script_names.try_admit_or_enqueue_polling,
  nil, "early timeout", "ambiguous", 0.4)
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 }, nil, nil, 0.1)
queue_eval(script_names.try_admit_or_enqueue_polling,
  { 0, 3, 4, 2, 0, 0, 0, 123456790, 7, "", 0, -1, "1004", 0 })
local bounded_reconcile = deadline_backend:try_admit_or_enqueue(
  "raw-client-deadline-remaining", "raw-request-deadline-remaining", 60,
  "connection")
assert_equal(bounded_reconcile.enqueued, true,
  "early ambiguity reconciles while logical deadline remains")
assert_equal(#eval_calls, before_remaining_deadline + 4,
  "bounded reconciliation performs one metadata fence per attempt")
local expected_deadline = remaining_started_at + 2
for index = before_remaining_deadline + 1, #eval_calls do
  local call = eval_calls[index]
  assert_equal(type(call.options), "table",
    "deadline-aware EVAL receives transport options")
  assert_equal(type(call.options.deadline_ms), "number",
    "deadline-aware EVAL receives remaining milliseconds")
  local expected_stage_deadline = index <= before_remaining_deadline + 2
    and remaining_started_at + 1 or expected_deadline
  assert_true(math.abs(call.at + call.options.deadline_ms / 1000
    - expected_stage_deadline) <= 0.0011,
    "first attempt uses half deadline and reconciliation uses total deadline")
end
assert_true(eval_calls[before_remaining_deadline + 1].options.deadline_ms <= 1000,
  "cold metadata preflight starts inside the reserved first half")
assert_true(eval_calls[before_remaining_deadline + 2].options.deadline_ms <= 900,
  "cold metadata preflight time is charged to the half-capped hot EVAL")
assert_true(eval_calls[before_remaining_deadline + 3].options.deadline_ms <= 1500,
  "first ambiguous EVAL time is charged to metadata revalidation")
assert_true(eval_calls[before_remaining_deadline + 4].options.deadline_ms <= 1400,
  "metadata revalidation time is charged to the replay")
assert_true(clock - remaining_started_at <= 2,
  "reconciliation never extends the configured total redis_timeout")

-- Renewal is convergent when explicitly called again, but this adapter never
-- guesses after an ambiguous socket outcome. The caller sees a fail-closed
-- error and no generic mutation replay occurs inside the same call.
local before_ambiguous_renew = #eval_calls
queue_eval(script_names.ensure_meta, { 0, 7, 123456789, 0 })
queue_eval(script_names.renew_leases_capped, nil, "renew timeout", "ambiguous")
local ambiguous_renew = backend:renew_leases_capped(
  { "raw-request-renew-timeout" }, 60, nil, { 2000 })
assert_equal(ambiguous_renew.statuses, nil, "ambiguous renewal has no statuses")
assert_equal(ambiguous_renew.error, "renew timeout",
  "ambiguous renewal error is preserved")
assert_equal(#eval_calls, before_ambiguous_renew + 2,
  "ambiguous renewal performs one metadata fence and one hot EVAL")
assert_equal(eval_calls[#eval_calls].script, script_names.renew_leases_capped,
  "ambiguous renewal has exactly one mutation attempt")

-- Item 3.1: a different tunable set cannot reuse the successful preflight
-- cache, but it is soft: the preflight reports a disagreement, the adapter
-- records the metric and a rate-limited warning, and the call proceeds with
-- its own ARGV values.
do
local conflict_conf = {}
for key, value in pairs(conf) do conflict_conf[key] = value end
conflict_conf.limit = 6
local retuned_labels = { route = "route-label", service = "service-label" }
local conflict_backend = assert(adapter.new(raw_route_key, conflict_conf,
  retuned_labels))
assert_true(conflict_backend._meta_cache_key ~= backend._meta_cache_key,
  "another tunable set has its own preflight cache entry")
queue_eval(script_names.ensure_meta, { 0, 10, 123456789, 1 })
queue_eval(script_names.get_detailed_state_polling, { 2, 0, 0, 10 })
local before_disagreement = #eval_calls
local disagreement_state = conflict_backend:get_detailed_state()
assert_equal(disagreement_state.error, nil, "a tunable change does not fail")
assert_equal(disagreement_state.inflight, 2, "the call proceeds")
assert_equal(#eval_calls, before_disagreement + 2, "preflight then hot EVAL")
assert_equal(eval_calls[before_disagreement + 1].arguments[5], conflict_digest,
  "legacy digest of this config passed for creation only")
assert_equal(eval_calls[before_disagreement + 1].arguments[6],
  conflict_tuning_digest, "this config's tuning digest passed exactly")
assert_equal(eval_calls[before_disagreement + 2].arguments[4],
  conflict_tuning_digest, "hot EVAL carries the tuning digest")
assert_equal(#metric_calls, 1, "one disagreement metric")
assert_array(metric_calls[1], { "record_config_disagreement",
  "route-label", "service-label" }, "disagreement metric labels")
assert_equal(#warn_logs, 1, "one disagreement warning")
assert_true(warn_logs[1]:find("config_disagreement", 1, true) ~= nil,
  "warning names the disagreement")
assert_true(not warn_logs[1]:find(conf.redis_password, 1, true)
    and not warn_logs[1]:find(raw_route_key, 1, true),
  "warning carries no secret and no raw route key")

-- Within the warning interval a repeated disagreement (cache invalidated by a
-- hot error) counts again but does not log again; after it, it logs again.
queue_eval(script_names.get_detailed_state_polling, nil, "boom", "definite")
conflict_backend:get_detailed_state()
queue_eval(script_names.ensure_meta, { 0, 10, 123456789, 1 })
queue_eval(script_names.get_detailed_state_polling, { 2, 0, 0, 10 })
conflict_backend:get_detailed_state()
assert_equal(#metric_calls, 2, "every observed disagreement is counted")
assert_equal(#warn_logs, 1, "the warning is rate limited")
queue_eval(script_names.get_detailed_state_polling, nil, "boom", "definite")
conflict_backend:get_detailed_state()
clock = clock + 61
queue_eval(script_names.ensure_meta, { 0, 10, 123456789, 1 })
queue_eval(script_names.get_detailed_state_polling, { 2, 0, 0, 10 })
conflict_backend:get_detailed_state()
assert_equal(#metric_calls, 3, "disagreement counted after the interval")
assert_equal(#warn_logs, 2, "the warning repeats after the interval")

-- Without request labels (background timers) the metric uses the route and
-- service ids from the route key.
local background_backend = assert(adapter.new(raw_route_key, conflict_conf))
adapter._reset_worker_cache()
queue_eval(script_names.ensure_meta, { 0, 10, 123456789, 1 })
queue_eval(script_names.get_detailed_state_polling, { 2, 0, 0, 10 })
background_backend:get_detailed_state()
assert_array(metric_calls[4], { "record_config_disagreement",
  "route-raw", "service-raw" }, "background disagreement labels")

-- A hard identity conflict still fails closed before any hot EVAL.
local identity_backend = assert(adapter.new(raw_route_key, conflict_conf))
adapter._reset_worker_cache()
queue_eval(script_names.ensure_meta, nil,
  "ERR user_script:49: WR_V7_IDENTITY_CONFLICT", "definite")
local before_conflict = #eval_calls
local conflict_state = identity_backend:get_detailed_state()
assert_equal(conflict_state.error, "ERR user_script:49: WR_V7_IDENTITY_CONFLICT",
  "identity conflict fails closed")
assert_equal(#eval_calls, before_conflict + 1, "conflict stops before hot EVAL")
assert_equal(eval_calls[#eval_calls].script, script_names.ensure_meta,
  "conflict is detected by preflight")
assert_equal(#metric_calls, 4, "an identity conflict is not a disagreement")

-- The warning interval is not shortened by preflight-cache eviction: with a
-- one-entry cache, A, B, then A again inside the minute warns once per owner
-- and tunable set (review finding 6).
adapter._reset_worker_cache()
local tiny_a_conf = {}
for key, value in pairs(conf) do tiny_a_conf[key] = value end
tiny_a_conf.redis_v7_meta_cache_max_entries = 1
local tiny_b_conf = {}
for key, value in pairs(conflict_conf) do tiny_b_conf[key] = value end
tiny_b_conf.redis_v7_meta_cache_max_entries = 1
local tiny_a = assert(adapter.new(raw_route_key, tiny_a_conf, retuned_labels))
local tiny_b = assert(adapter.new(raw_route_key, tiny_b_conf, retuned_labels))
assert_true(tiny_a._meta_cache_key ~= tiny_b._meta_cache_key,
  "two tunable sets, two cache entries")
local metrics_before_eviction = #metric_calls
local warnings_before_eviction = #warn_logs
for _, eviction_backend in ipairs({ tiny_a, tiny_b, tiny_a }) do
  queue_eval(script_names.ensure_meta, { 0, 10, 123456789, 1 })
  queue_eval(script_names.get_detailed_state_polling, { 2, 0, 0, 10 })
  eviction_backend:get_detailed_state()
end
assert_equal(#metric_calls, metrics_before_eviction + 3,
  "each evicted preflight counts its disagreement")
assert_equal(#warn_logs, warnings_before_eviction + 2,
  "eviction of the preflight entry does not repeat the warning")

-- Hot paths compare the tuning digest too (review finding 4): a cached caller
-- whose admission or poll finds another node's digest counts the
-- disagreement from the hot result, without another preflight.
local metrics_before_hot = #metric_calls
local evals_before_hot = #eval_calls
queue_eval(script_names.try_admit_or_enqueue_polling,
  { 1, 1, 0, 0, 0, 0, 0, 0, 7, "", 0, -1, "1005", 1 })
local hot_admit_disagreement = tiny_a:try_admit_or_enqueue(
  "raw-client-hot-tuning", "raw-request-hot-tuning", 60, "connection")
assert_equal(hot_admit_disagreement.admitted, true,
  "a hot tuning disagreement does not fail the admission")
assert_equal(#eval_calls, evals_before_hot + 1,
  "the cached caller runs only the hot admission")
assert_equal(#metric_calls, metrics_before_hot + 1,
  "the hot admission counts the disagreement")
queue_eval(script_names.polling_check_and_claim,
  { 0, 2, 4, 3, 0, 0, 0, 1, 1, 0, 3, -1, 0, 0, 0, 0,
    "", 0, -1, "1005.5", 1 })
local hot_poll_disagreement = tiny_a:polling_check_and_claim(
  "raw-client-hot-tuning", "raw-request-hot-tuning-2", 60, 30, false, 1120,
  "1700000000123457")
assert_equal(hot_poll_disagreement.error, nil,
  "a hot tuning disagreement does not fail the poll")
assert_equal(#metric_calls, metrics_before_hot + 2,
  "the hot poll counts the disagreement")
assert_equal(#warn_logs, warnings_before_eviction + 2,
  "hot disagreements share the warning interval")
queue_eval(script_names.try_admit_or_enqueue_polling,
  { 1, 1, 0, 0, 0, 0, 0, 0, 7, "", 0, -1, "1006", 2 })
local bad_flag = tiny_a:try_admit_or_enqueue(
  "raw-client-bad-flag", "raw-request-bad-flag", 60, "connection")
assert_true(bad_flag.error ~= nil, "a malformed disagreement flag fails closed")
queue_eval(script_names.try_admit_or_enqueue_polling,
  { 1, 1, 0, 0, 0, 0, 0, 0, 7, "", 0, -1, "1007" })
local missing_flag = tiny_a:try_admit_or_enqueue(
  "raw-client-missing-flag", "raw-request-missing-flag", 60, "connection")
assert_true(missing_flag.error ~= nil, "a missing disagreement flag fails closed")
adapter._reset_worker_cache()
end

-- A nil hot response is an error and invalidates worker preflight state.
queue_eval(script_names.ensure_meta, { 0, 10, 123456789, 0 })
queue_eval(script_names.get_detailed_state_polling, nil, nil)
local nil_state = backend:get_detailed_state()
assert_equal(nil_state.error, "redis_cluster_eval_failed",
  "nil response is never reinterpreted as state")
queue_eval(script_names.ensure_meta, { 0, 10, 123456789, 0 })
queue_eval(script_names.get_detailed_state_polling, { 1, 0, 0, 10 })
local recovered_state = backend:get_detailed_state()
assert_equal(recovered_state.inflight, 1, "preflight reruns after hot error")
assert_equal(eval_calls[#eval_calls - 1].script, script_names.ensure_meta,
  "cache invalidation forces metadata validation")

-- Thousands of owners remain under deterministic worker-local hard caps. The
-- most-recent owner is a cache hit, the oldest owner is evicted, and metadata
-- TTL expiry can only force another fail-closed ensure_meta call.
adapter._reset_worker_cache()
synthetic_cache_mode = true
synthetic_ensure_calls = 0
synthetic_execute_calls = 0
local bounded_conf = {}
for key, value in pairs(conf) do bounded_conf[key] = value end
bounded_conf.adaptive_eta_cache_ttl = 10
bounded_conf.redis_v7_meta_cache_ttl = 300
bounded_conf.redis_v7_meta_cache_max_entries = 128
bounded_conf.redis_v7_eta_cache_max_entries = 64

-- The direct fallback uses Redis TIME, so a Kong clock 60s ahead cannot make a
-- fresh Redis ETA sample look stale. The earlier cold-path case covers Kong
-- 60s behind Redis with a five-second authoritative sample age.
clock = synthetic_redis_clock + 60
local fast_clock_backend = assert(adapter.new(
  "synthetic-raw-route-999998", bounded_conf))
local fast_avg, fast_count, fast_age =
  fast_clock_backend:get_shared_eta_sample(30, 10)
assert_equal(fast_avg, 2.5, "fast Kong clock keeps Redis ETA sample")
assert_equal(fast_count, 4, "fast Kong clock ETA count")
assert_equal(fast_age, 0, "fast Kong clock uses Redis sample age")
clock = 1000
adapter._reset_worker_cache()
synthetic_ensure_calls = 0
synthetic_execute_calls = 0

local long_meta_conf = {}
for key, value in pairs(bounded_conf) do long_meta_conf[key] = value end
long_meta_conf.redis_v7_meta_cache_ttl = 3600
local short_meta_conf = {}
for key, value in pairs(bounded_conf) do short_meta_conf[key] = value end
short_meta_conf.redis_v7_meta_cache_ttl = 1
short_meta_conf.adaptive_eta_cache_ttl = 1
local shared_ttl_route = "synthetic-raw-route-999999"
assert_equal(assert(adapter.new(shared_ttl_route, long_meta_conf))
  :get_shared_eta_sample(30), 2.5, "long metadata TTL primes cache")
assert_equal(synthetic_ensure_calls, 1, "long TTL metadata fence")
clock = clock + 2
assert_equal(assert(adapter.new(shared_ttl_route, short_meta_conf))
  :get_shared_eta_sample(30), 2.5, "short metadata TTL safely reloads")
assert_equal(synthetic_ensure_calls, 2,
  "reader enforces its own shorter metadata TTL")
assert_equal(synthetic_execute_calls, 2,
  "reader enforces its own shorter ETA cache TTL")

adapter._reset_worker_cache()
synthetic_ensure_calls = 0
synthetic_execute_calls = 0
for index = 1, 3000 do
  local synthetic = assert(adapter.new(
    "synthetic-raw-route-" .. index, bounded_conf))
  local avg, count, age = synthetic:get_shared_eta_sample(30, 10)
  assert_equal(avg, 2.5, "synthetic ETA avg")
  assert_equal(count, 4, "synthetic ETA count")
  assert_equal(age, 0, "synthetic ETA age")
end

local bounded_snapshot = adapter._worker_cache_snapshot()
assert_equal(bounded_snapshot.ensured_meta.limit, 128, "metadata hard cap")
assert_equal(bounded_snapshot.ensured_meta.size, 128, "metadata bounded at scale")
assert_equal(bounded_snapshot.eta_samples.limit, 64, "ETA hard cap")
assert_equal(bounded_snapshot.eta_samples.size, 64, "ETA bounded at scale")
for _, key in ipairs(bounded_snapshot.ensured_meta.keys_mru_to_lru) do
  assert_true(not key:find("synthetic-raw-route", 1, true),
    "metadata LRU key excludes raw route")
  assert_true(not key:find(bounded_conf.redis_password, 1, true),
    "metadata LRU key excludes secret")
end
for _, key in ipairs(bounded_snapshot.eta_samples.keys_mru_to_lru) do
  assert_true(not key:find("synthetic-raw-route", 1, true),
    "ETA LRU key excludes raw route")
  assert_true(not key:find(bounded_conf.redis_password, 1, true),
    "ETA LRU key excludes secret")
end

local larger_cap_conf = {}
for key, value in pairs(bounded_conf) do larger_cap_conf[key] = value end
larger_cap_conf.redis_v7_meta_cache_max_entries = 512
larger_cap_conf.redis_v7_eta_cache_max_entries = 256
assert(adapter.new("synthetic-raw-route-3001", larger_cap_conf))
local smallest_cap_snapshot = adapter._worker_cache_snapshot()
assert_equal(smallest_cap_snapshot.ensured_meta.limit, 128,
  "smallest worker metadata cap remains authoritative")
assert_equal(smallest_cap_snapshot.eta_samples.limit, 64,
  "smallest worker ETA cap remains authoritative")

local before_hot_ensure = synthetic_ensure_calls
local before_hot_execute = synthetic_execute_calls
local newest = assert(adapter.new("synthetic-raw-route-3000", bounded_conf))
assert_equal(newest:get_shared_eta_sample(30, 10), 2.5,
  "MRU owner remains cached")
assert_equal(synthetic_ensure_calls, before_hot_ensure,
  "MRU metadata cache hit")
assert_equal(synthetic_execute_calls, before_hot_execute,
  "MRU ETA cache hit")

local oldest = assert(adapter.new("synthetic-raw-route-1", bounded_conf))
assert_equal(oldest:get_shared_eta_sample(30, 10), 2.5,
  "evicted owner safely reloads")
assert_equal(synthetic_ensure_calls, before_hot_ensure + 1,
  "LRU eviction forces metadata fence")
assert_equal(synthetic_execute_calls, before_hot_execute + 1,
  "LRU eviction reloads ETA")

clock = clock + 301
newest = assert(adapter.new("synthetic-raw-route-3000", bounded_conf))
assert_equal(newest:get_shared_eta_sample(30, 10), 2.5,
  "expired owner safely reloads")
assert_equal(synthetic_ensure_calls, before_hot_ensure + 2,
  "metadata TTL forces metadata fence")
assert_equal(synthetic_execute_calls, before_hot_execute + 2,
  "ETA TTL reloads shared sample")
synthetic_cache_mode = false

-- The adapter is mode-agnostic: a standalone config builds the
-- same key layout through the same transport interface; the fail policy is
-- the access layer's concern.
local standalone_conf = {}
for key, value in pairs(conf) do standalone_conf[key] = value end
standalone_conf.redis_mode = "standalone"
standalone_conf.redis_cluster_seeds = nil
standalone_conf.redis_host = "redis-standalone"
local standalone_backend, standalone_err = adapter.new(raw_route_key, standalone_conf)
assert_true(standalone_backend ~= nil,
  "standalone adapter constructs: " .. tostring(standalone_err))
assert_equal(standalone_backend.meta_key, registry.meta, "standalone uses the V7 layout")
assert_equal(standalone_backend.leases_key, registry.leases, "standalone leases key")
standalone_conf.fail_policy = "fail_open"
assert_true(adapter.new(raw_route_key, standalone_conf) ~= nil,
  "fail_open is decided by the access layer, not the adapter")

-- Constructor rejects a non-polling surface before transport use.
local invalid_conf = {}
for key, value in pairs(conf) do invalid_conf[key] = value end
invalid_conf.wait_mode = "server_wait"
local invalid_backend, invalid_err = adapter.new(raw_route_key, invalid_conf)
assert_equal(invalid_backend, nil, "server_wait rejected")
assert_true(invalid_err:find("polling", 1, true) ~= nil, "server_wait error")
invalid_conf.wait_mode = "polling"
invalid_conf.limit = math.huge
invalid_backend, invalid_err = adapter.new(raw_route_key, invalid_conf)
assert_equal(invalid_backend, nil, "non-finite limit rejected")
assert_true(invalid_err:find("positive", 1, true) ~= nil,
  "non-finite numeric config error")
invalid_conf.limit = conf.limit
invalid_conf.redis_v7_meta_cache_max_entries = 0
invalid_backend, invalid_err = adapter.new(raw_route_key, invalid_conf)
assert_equal(invalid_backend, nil, "zero metadata cache cap rejected")
assert_true(invalid_err:find("meta_cache_max_entries", 1, true) ~= nil,
  "metadata cache cap error")
invalid_conf.redis_v7_meta_cache_max_entries = nil
invalid_conf.redis_v7_eta_cache_max_entries = 65537
invalid_backend, invalid_err = adapter.new(raw_route_key, invalid_conf)
assert_equal(invalid_backend, nil, "oversized ETA cache cap rejected")
assert_true(invalid_err:find("eta_cache_max_entries", 1, true) ~= nil,
  "ETA cache cap error")

-- Static isolation: no V6 keyspace, legacy backend, direct Redis client, or
-- excluded Cluster-MVP behavior can enter this adapter.
local forbidden = {
  "wr:v6",
  'require "kong.plugins.waiting-room.storage_redis"',
  "resty.redis",
  "granted_prefix",
  "pending_grants",
  "heartbeat",
  "BLPOP",
  "publish(",
  "payload_cache",
}
for _, token in ipairs(forbidden) do
  assert_true(not module_source:find(token, 1, true),
    "adapter contains excluded token " .. token)
end
assert_true(module_source:find("meta_key = registry.meta", 1, true),
  "meta maps directly from registry")
assert_true(module_source:find("queue_key = registry.queue", 1, true),
  "queue maps directly from registry")
assert_true(module_source:find("leases_key = registry.leases", 1, true),
  "leases maps directly from registry")
assert_true(module_source:find("poll_times_key = registry.poll_times", 1, true),
  "poll_times maps directly from registry")
assert_true(module_source:find("eta_key = registry.eta", 1, true),
  "ETA maps directly from registry")
assert_true(module_source:find("local SEQUENCE_ENABLED = 1", 1, true),
  "sequence correctness is on by default")
assert_true(not module_source:find("queue_remove_seq_enabled", 1, true),
  "adapter does not invent a schema knob")

for _, call in ipairs(eval_calls) do
  local serialized = table.concat(call.keys, "|") .. "|"
  for _, value in ipairs(call.arguments) do serialized = serialized .. tostring(value) .. "|" end
  assert_true(not serialized:find(conf.redis_password, 1, true),
    "EVAL does not leak Redis secret")
  assert_true(not serialized:find(raw_route_key, 1, true),
    "EVAL does not leak raw route key")
end

-- A saturated warning map: a miss is O(1) amortized. The full sweep runs at
-- most once per interval; other misses skip the warning without scanning.
do
  adapter._reset_worker_cache()
  for i = 1, 1024 do
    assert_true(adapter._claim_disagreement_warning("owner-" .. i, 0),
      "fills the map")
  end
  local size, sweeps = adapter._disagreement_warning_stats()
  assert_equal(size, 1024, "map saturated")
  assert_equal(sweeps, 0, "no sweep while there is room")
  for i = 1, 500 do
    assert_equal(adapter._claim_disagreement_warning("untracked-" .. i,
      10 + i * 0.01), false, "live saturated map skips the warning")
  end
  size, sweeps = adapter._disagreement_warning_stats()
  assert_equal(sweeps, 1, "500 untracked misses cost one sweep")
  assert_equal(size, 1024, "nothing expired yet")
  assert_equal(adapter._claim_disagreement_warning("late", 65), false,
    "no second sweep inside the interval")
  local _, sweeps_inside = adapter._disagreement_warning_stats()
  assert_equal(sweeps_inside, 1, "still one sweep")
  assert_equal(adapter._claim_disagreement_warning("after", 80), true,
    "the next interval's sweep frees expired entries")
  _, sweeps = adapter._disagreement_warning_stats()
  assert_equal(sweeps, 2, "one more sweep after the interval")
  adapter._reset_worker_cache()
end

assert_true(cluster_new_calls >= 2, "transport created for valid adapters")
print("storage_redis_v7 contract: PASS")
