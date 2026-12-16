-- Waiting Room V5 Redis background coordinator (standalone and Cluster).
--
-- Access workers publish only opaque identities and route/service IDs into a
-- bounded pod-local shared registry. Every worker runs the timer; the shared
-- dictionary lock, epoch and lease TTL elect one leader, which resolves each
-- identity back to an in-scope, worker-local Kong config before touching Redis.
-- Registration never gates admission: a failed touch is buffered per worker
-- and retried by that worker's tick.
-- No config table or plaintext credential is written to shared memory.

local kong = kong
local ngx = ngx
local floor = math.floor
local huge = math.huge
local max = math.max
local min = math.min
local tonumber = tonumber
local tostring = tostring
local type = type
local lower = string.lower
local string_byte = string.byte
local string_format = string.format
local table_concat = table.concat
local table_sort = table.sort

local resty_lock = require "resty.lock"
local openssl_digest = require "resty.openssl.digest"
local monotonic_time = require("resty.core.time").monotonic_time
local helpers = require "kong.plugins.waiting-room.helpers"
local storage_redis_v7 = require "kong.plugins.waiting-room.storage_redis_v7"
local redis_identity = require "kong.plugins.waiting-room.redis_identity"

local metrics = helpers.metrics
local shared_store = ngx.shared.waiting_room_store

local DICT_NAME = "waiting_room_store"
local KEY_PREFIX = "wr:bg:v1:"
local COUNT_KEY = KEY_PREFIX .. "count"
local CURSOR_KEY = KEY_PREFIX .. "cursor"
local EPOCH_KEY = KEY_PREFIX .. "epoch"
local LEADER_KEY = KEY_PREFIX .. "leader"
local INFLIGHT_KEY = KEY_PREFIX .. "inflight"
local READY_KEY = KEY_PREFIX .. "ready"
local POISON_KEY = KEY_PREFIX .. "poisoned"
local HEARTBEAT_KEY = KEY_PREFIX .. "heartbeat"
local REGISTRY_LOCK_KEY = KEY_PREFIX .. "registry-lock"
local LEADER_LOCK_KEY = KEY_PREFIX .. "leader-lock"

local MAX_REGISTRY = 12000
local MAX_VISITS_PER_TICK = 512
local MAX_REDIS_ROUTES_PER_TICK = 128
local MAX_TICK_SECONDS = 0.25
local TICK_INTERVAL = 1
local TOUCH_INTERVAL = 10
local HOT_INTERVAL = 30
local EMPTY_INTERVAL = 300
local RETRY_INTERVAL = 1
local BASE_LEADER_TTL = 2
local READY_TTL = 3
local OPERATION_MARGIN = 5
local CONFIG_MISSING_GRACE = 2
local MAX_PENDING_TOUCHES = 1024
local MAX_PENDING_RETRIES_PER_TICK = 64
local PENDING_TOUCH_TTL = 60
local MAX_RETENTION_TTL = 90000
local DIAGNOSTIC_LOCK_TIMEOUT = 0.05
local MAX_DIAGNOSTIC_LOCK_TIMEOUT = 0.25

local configured_templates = {}
local configured_fingerprints = {}
local resolved_configs = {}
local missing_configs = {}
local local_touches = {}
local local_touch_count = 0
local pending_touches = {}
local pending_touch_count = 0
local configuration_ready = false
local configuration_generation
local redis_tls_password_warning_logged = false
local redis_tls_metric_labels = {}
local timer_started = false
local tick_running = false
local leader_token
local startup_not_before = 0

local _M = {}

local function slot_key(index)
  return KEY_PREFIX .. "slot:" .. tostring(index)
end

local function index_key(id)
  return KEY_PREFIX .. "index:" .. id
end

local function fingerprint_key(id)
  return KEY_PREFIX .. "fingerprint:" .. id
end

local function route_key(id)
  return KEY_PREFIX .. "route:" .. id
end

local function activity_key(id)
  return KEY_PREFIX .. "activity:" .. id
end

local function due_key(id)
  return KEY_PREFIX .. "due:" .. id
end

local function worker_id()
  if ngx.worker and type(ngx.worker.id) == "function" then
    return tonumber(ngx.worker.id())
  end
end

local function worker_pid()
  if ngx.worker and type(ngx.worker.pid) == "function" then
    return tonumber(ngx.worker.pid())
  end
end

local function worker_label()
  return tostring(worker_id() or "unknown")
end

local function record(method, ...)
  local callback = metrics and metrics[method]
  if type(callback) == "function" then
    pcall(callback, ...)
  end
end

local function coordinator_event(event, count)
  record("record_background_coordinator_event", worker_label(), event,
    count or 1)
end

local function safe_set(key, value, ttl)
  if not shared_store then
    return nil, "shared_dict_unavailable"
  end
  local setter = shared_store.safe_set or shared_store.set
  local ok, err
  if ttl ~= nil then
    ok, err = setter(shared_store, key, value, ttl)
  else
    ok, err = setter(shared_store, key, value)
  end
  if not ok then
    return nil, err or "shared_dict_write_failed"
  end
  return true
end

-- Store only while the key is absent or expired: the shared dictionary's
-- atomic compare-and-set on emptiness.
local function safe_add(key, value, ttl)
  if not shared_store then
    return nil, "shared_dict_unavailable"
  end
  local adder = shared_store.safe_add or shared_store.add
  local ok, err = adder(shared_store, key, value, ttl)
  if not ok then
    return nil, err or "shared_dict_add_failed"
  end
  return true
end

local function safe_expire(key, ttl)
  if not shared_store or type(shared_store.expire) ~= "function" then
    return nil, "shared_dict_expire_unavailable"
  end
  local ok, err = shared_store:expire(key, ttl)
  if not ok then
    return nil, err or "shared_dict_expire_failed"
  end
  return true
end

-- Marker written by earlier releases, which stopped cleanup for the lifetime
-- of the dictionary.  The ring now repairs itself; the leader deletes it.
local function legacy_poison_marker()
  return shared_store ~= nil and shared_store:get(POISON_KEY) ~= nil
end

local function coordinator_ready()
  if not shared_store or not configuration_generation then
    return false
  end
  local ready = shared_store:get(READY_KEY)
  local leader = shared_store:get(LEADER_KEY)
  return leader ~= nil
    and ready == leader .. ":" .. configuration_generation
end

-- The lease names exactly one owner: only add() creates it and only expire()
-- renews it, and neither can replace another worker's token.  The election
-- lock (exptime 2 s) is not a mutex against a stopped or starved process, so
-- every leader write re-checks the lease right before it is made.
local function owns_lease()
  return leader_token ~= nil and shared_store ~= nil
    and shared_store:get(LEADER_KEY) == leader_token
end

local function with_lock(key, timeout, callback)
  local lock, new_err = resty_lock:new(DICT_NAME, {
    timeout = timeout or 0,
    exptime = 2,
  })
  if not lock then
    return nil, new_err or "lock_create_failed", nil, "create"
  end
  local elapsed, lock_err = lock:lock(key)
  if elapsed == nil then
    return nil, lock_err or "lock_unavailable", nil, "acquire"
  end

  local ok, first, second, third = pcall(callback)
  local unlock_ok, unlock_err = lock:unlock()
  if not ok then
    return nil, "lock_callback_failed", nil, "callback"
  end
  if not unlock_ok then
    return nil, unlock_err or "lock_release_failed", nil, "release"
  end
  return first, second, third
end

local function valid_hex(value, length)
  return type(value) == "string" and #value == length
    and value:match("^[0-9a-f]+$") ~= nil
end

local function parse_fingerprint(fingerprint)
  if type(fingerprint) ~= "string" then
    return nil, "fingerprint_not_string"
  end
  local transport, owner, capacity, runtime = fingerprint:match(
    "^([0-9a-f]+):([0-9a-f]+):([0-9a-f]+):([0-9a-f]+)$")
  if not valid_hex(transport, 32) or not valid_hex(owner, 64)
      or not valid_hex(capacity, 64) or not valid_hex(runtime, 32) then
    return nil, "fingerprint_invalid"
  end
  return {
    transport = transport,
    owner = owner,
    capacity = capacity,
    runtime = runtime,
    template_key = transport .. ":" .. capacity .. ":" .. runtime,
  }
end

local function descriptor_id(fingerprint)
  if not ngx or type(ngx.md5) ~= "function" then
    return nil, "ngx_md5_unavailable"
  end
  local ok, digest = pcall(ngx.md5,
    "waiting-room.background-registry\0" .. fingerprint)
  if not ok or type(digest) ~= "string" or #digest ~= 32
      or not digest:match("^[0-9A-Fa-f]+$") then
    return nil, "descriptor_id_invalid"
  end
  return lower(digest)
end

local function sha256_hex(value)
  local digest, new_err = openssl_digest.new("sha256")
  if not digest then return nil, new_err or "sha256_init_failed" end
  local updated, update_err = digest:update(value)
  if not updated then return nil, update_err or "sha256_update_failed" end
  local binary, final_err = digest:final()
  if type(binary) ~= "string" or #binary ~= 32 then
    return nil, final_err or "sha256_final_failed"
  end
  local encoded = {}
  for index = 1, #binary do
    encoded[index] = string_format("%02x", string_byte(binary, index))
  end
  return table_concat(encoded)
end

local function config_generation(parts)
  table_sort(parts)
  local framed = { "waiting-room.background-config-generation.v1" }
  for index, part in ipairs(parts) do
    framed[index + 1] = tostring(#part) .. ":" .. part
  end
  return sha256_hex(table_concat(framed, "\0"))
end

local function validate_descriptor(descriptor)
  if type(descriptor) ~= "table" or descriptor.version ~= 1 then
    return nil, "descriptor_version_invalid"
  end
  local parsed, parse_err = parse_fingerprint(descriptor.fingerprint)
  if not parsed then
    return nil, parse_err
  end
  if descriptor.transport_digest ~= parsed.transport
      or descriptor.owner_digest ~= parsed.owner
      or descriptor.capacity_config_digest ~= parsed.capacity
      or descriptor.runtime_digest ~= parsed.runtime then
    return nil, "descriptor_components_mismatch"
  end
  if type(descriptor.route_key) ~= "string" or descriptor.route_key == ""
      or #descriptor.route_key > 512
      or not descriptor.route_key:match("^[^:]+:.+$") then
    return nil, "descriptor_route_invalid"
  end
  local retention_ttl = tonumber(descriptor.retention_ttl)
  if not retention_ttl or retention_ttl < 1
      or retention_ttl > MAX_RETENTION_TTL
      or retention_ttl ~= floor(retention_ttl) then
    return nil, "descriptor_retention_invalid"
  end
  local id, id_err = descriptor_id(descriptor.fingerprint)
  if not id then
    return nil, id_err
  end
  parsed.id = id
  parsed.fingerprint = descriptor.fingerprint
  parsed.route_key = descriptor.route_key
  parsed.retention_ttl = retention_ttl
  return parsed
end

local function config_id(value)
  if value == nil or (ngx.null ~= nil and value == ngx.null) then
    return nil
  end
  if type(value) ~= "string" or value == "" then
    return nil
  end
  return value
end

local function configured_route_key(conf)
  return (config_id(conf.route_id) or "default") .. ":"
    .. (config_id(conf.service_id) or "default")
end

local function route_metric_label(conf)
  return config_id(conf.route_id) or config_id(conf.service_id) or "global"
end

local function flush_redis_tls_metrics(next_labels)
  for label in pairs(redis_tls_metric_labels) do
    if not next_labels[label] then
      metrics.set_redis_tls_disabled_with_password(label, 0)
    end
  end
  for label, state in pairs(next_labels) do
    metrics.set_redis_tls_disabled_with_password(label, state)
  end
  redis_tls_metric_labels = next_labels
end

local function observe_redis_tls_password(conf, next_labels)
  local redis = redis_identity.redis(conf)
  local has_password = type(redis.password) == "string" and redis.password ~= ""
  local insecure = has_password and redis.ssl ~= true
  local label = route_metric_label(conf)
  local state = insecure and 1 or 0
  next_labels[label] = max(next_labels[label] or 0, state)
  if insecure and not redis_tls_password_warning_logged then
    kong.log.warn(
      "waiting-room: redis.password is set while redis.ssl is false; enable TLS for Redis or restrict the network path")
    redis_tls_password_warning_logged = true
  end
end

-- Every route runs on V7 (standalone or Cluster), whatever its
-- fail policy; consumer-scoped instances are not coordinated.
local function is_coordinated(conf)
  local mode = redis_identity.redis(conf).mode or "standalone"
  return type(conf) == "table"
    and (mode == "cluster" or mode == "standalone")
    and config_id(conf.consumer_id) == nil
end

local function scope_matches(conf, active_route_key)
  local route, service = active_route_key:match("^([^:]+):(.*)$")
  if not route or service == "" then
    return false
  end
  local configured_route = config_id(conf.route_id)
  local configured_service = config_id(conf.service_id)
  return (not configured_route or configured_route == route)
    and (not configured_service or configured_service == service)
end

local function new_config_bucket()
  return {
    exact = {},
    route = {},
    service = {},
  }
end

local function insert_config(config_map, key, conf, representative)
  local bucket = config_map[key]
  if not bucket then
    bucket = new_config_bucket()
    config_map[key] = bucket
  end
  local record_value = {
    conf = conf,
    representative = representative,
  }
  local route_id = config_id(conf.route_id)
  local service_id = config_id(conf.service_id)
  if route_id and service_id then
    bucket.exact[route_id .. ":" .. service_id] = record_value
  elseif route_id then
    bucket.route[route_id] = record_value
  elseif service_id then
    bucket.service[service_id] = record_value
  else
    bucket.global = record_value
  end
  if not bucket.first then bucket.first = record_value end
end

local function scoped_config(bucket, active_route_key, allow_any)
  if not bucket then return nil end
  local route, service = active_route_key:match("^([^:]+):(.*)$")
  if not route or service == "" then return nil end
  local record_value = bucket.exact[active_route_key]
    or bucket.route[route]
    or bucket.service[service]
    or bucket.global
  if not record_value and allow_any then record_value = bucket.first end
  return record_value
end

local function validate_resolved_config(fingerprint, registered_route_key,
    record_value)
  if not record_value then return nil end
  local conf = record_value.conf
  local effective_route_key = registered_route_key
  if not scope_matches(conf, effective_route_key) then
    effective_route_key = record_value.representative
  end
  local ok, descriptor, descriptor_err = pcall(
    storage_redis_v7.background_descriptor, effective_route_key, conf)
  if ok and descriptor and not descriptor_err
      and descriptor.fingerprint == fingerprint then
    return {
      conf = conf,
      active_route_key = effective_route_key,
      registered_route_key = registered_route_key,
    }
  end
  return nil
end

local function resolve_config(fingerprint, active_route_key)
  local cached = resolved_configs[fingerprint]
  if cached and cached.registered_route_key == active_route_key then
    return cached
  end

  local parsed = parse_fingerprint(fingerprint)
  if not parsed then
    return nil
  end
  -- A full-fingerprint hit is authoritative for a capacity owner.  Falling
  -- back to its representative config keeps the owner alive when the route
  -- that most recently touched it is removed but another alias remains.
  local record_value = scoped_config(
    configured_fingerprints[fingerprint], active_route_key, true)
  local resolved = validate_resolved_config(
    fingerprint, active_route_key, record_value)
  if not resolved then
    record_value = scoped_config(
      configured_templates[parsed.template_key], active_route_key, false)
    resolved = validate_resolved_config(
      fingerprint, active_route_key, record_value)
  end
  if resolved then resolved_configs[fingerprint] = resolved end
  return resolved
end

local function clear_local_configuration()
  configured_templates = {}
  configured_fingerprints = {}
  resolved_configs = {}
  missing_configs = {}
  configuration_ready = false
  configuration_generation = nil
end

local function revoke_readiness()
  if not shared_store then return true end
  local ok = pcall(shared_store.delete, shared_store, READY_KEY)
  if not ok then return nil, "config_readiness_invalidation_failed" end
  return true
end

local function reject_configuration(reason, coordinator_worker,
    readiness_already_attempted)
  clear_local_configuration()
  if coordinator_worker then
    record("set_background_coordinator_configured", 0)
    if not readiness_already_attempted then
      local revoked, revoke_err = revoke_readiness()
      if not revoked then
        kong.log.err("waiting-room background config readiness revoke failed: ",
          revoke_err)
      end
    end
  end
  coordinator_event("config_invalid")
  return nil, reason
end

function _M.configure(configs)
  local config_worker = worker_id()
  if config_worker == nil then
    return reject_configuration("config_worker_invalid", false)
  end
  -- Any worker may lead, so every worker keeps the resolution maps.
  local coordinator_worker = true
  -- Kong passes nil to configure after the final active instance of a plugin
  -- is removed.  Treat only that lifecycle value as the canonical empty
  -- snapshot; every other non-table input remains invalid.
  if configs == nil then configs = {} end
  if type(configs) ~= "table" then
    return reject_configuration("config_snapshot_invalid", coordinator_worker)
  end
  local snapshot_count = 0
  local highest_index = 0
  for index in pairs(configs) do
    if type(index) ~= "number" or index < 1 or index ~= floor(index) then
      return reject_configuration(
        "config_snapshot_invalid", coordinator_worker)
    end
    snapshot_count = snapshot_count + 1
    highest_index = max(highest_index, index)
  end
  if snapshot_count ~= highest_index then
    return reject_configuration("config_snapshot_invalid", coordinator_worker)
  end

  local next_templates = {}
  local next_fingerprints = {}
  local next_tls_labels = {}
  local generation_parts = {}
  local configured_count = 0
  for _, conf in ipairs(configs) do
    observe_redis_tls_password(conf, next_tls_labels)
    if is_coordinated(conf) then
      configured_count = configured_count + 1
      if configured_count > MAX_REGISTRY then
        kong.log.err("waiting-room background coordinator config capacity exceeded")
        return reject_configuration(
          "config_snapshot_capacity_exceeded", coordinator_worker)
      end
      -- A config without a valid descriptor is left out: its own route
      -- cannot register, the other routes keep readiness.
      local representative = configured_route_key(conf)
      local ok, descriptor, descriptor_err = pcall(
        storage_redis_v7.background_descriptor, representative, conf)
      if ok and descriptor and not descriptor_err then
        local parsed, parse_err = validate_descriptor(descriptor)
        if parsed then
          generation_parts[#generation_parts + 1] = tostring(#representative)
            .. ":" .. representative .. tostring(#parsed.fingerprint)
            .. ":" .. parsed.fingerprint
          if coordinator_worker then
            insert_config(next_templates, parsed.template_key,
              conf, representative)
            insert_config(next_fingerprints, parsed.fingerprint,
              conf, representative)
          end
        else
          kong.log.err("waiting-room background coordinator skipped config ",
            representative, ": ", parse_err or "invalid descriptor")
        end
      else
        kong.log.err("waiting-room background coordinator skipped config ",
          representative, ": ", tostring(descriptor_err or descriptor
            or "descriptor error"))
      end
    end
  end

  local next_generation, generation_err = config_generation(generation_parts)
  if not next_generation then
    return reject_configuration(
      generation_err or "config_generation_failed", coordinator_worker)
  end

  -- Only the elected leader publishes readiness, but any worker may revoke
  -- it.  Revoke the preceding generation before swapping the local resolution
  -- maps so that a configure callback cannot leave old workers registering
  -- against a new coordinator snapshot until the next heartbeat.  A worker's
  -- first configure (a respawn) revokes nothing: readiness is bound to the
  -- generation, so it cannot match a different one.
  if configuration_generation ~= nil
      and configuration_generation ~= next_generation then
    local revoked, revoke_err = revoke_readiness()
    if not revoked then
      kong.log.err("waiting-room background config readiness revoke failed: ",
        revoke_err)
      return reject_configuration(revoke_err, true, true)
    end
  end
  configured_templates = coordinator_worker and next_templates or {}
  configured_fingerprints = coordinator_worker and next_fingerprints or {}
  flush_redis_tls_metrics(next_tls_labels)
  resolved_configs = {}
  configuration_generation = next_generation
  configuration_ready = true
  if coordinator_worker then
    record("set_background_coordinator_configured", #generation_parts)
  end
  return true
end

local function registry_count()
  local count = tonumber(shared_store and shared_store:get(COUNT_KEY)) or 0
  if count < 0 or count > MAX_REGISTRY or count ~= floor(count) then
    return nil, "registry_count_invalid"
  end
  return count
end

local function shorten_due(id, timestamp)
  local due = tonumber(shared_store:get(due_key(id)))
  local hot_due = timestamp + HOT_INTERVAL
  if due and due > hot_due then
    return safe_set(due_key(id), hot_due)
  end
  return true
end

local function remember_touch(id, timestamp)
  if local_touches[id] == nil then
    if local_touch_count >= MAX_REGISTRY then
      local_touches = {}
      local_touch_count = 0
    end
    local_touch_count = local_touch_count + 1
  end
  local_touches[id] = timestamp
end

local function forget_touch(id)
  if local_touches[id] ~= nil then
    local_touches[id] = nil
    local_touch_count = max(0, local_touch_count - 1)
  end
end

local function delete_identity(id)
  shared_store:delete(index_key(id))
  shared_store:delete(fingerprint_key(id))
  shared_store:delete(route_key(id))
  shared_store:delete(activity_key(id))
  shared_store:delete(due_key(id))
  forget_touch(id)
  missing_configs[id] = nil
end

local function touch_registry(descriptor)
  local parsed, descriptor_err = validate_descriptor(descriptor)
  if not parsed then
    coordinator_event("registration_error")
    return nil, descriptor_err
  end
  if not shared_store then
    coordinator_event("registration_error")
    return nil, "shared_dict_unavailable"
  end
  if not coordinator_ready() then
    coordinator_event("registration_error")
    return nil, "coordinator_not_ready"
  end

  local timestamp = monotonic_time()
  local existing_index = tonumber(shared_store:get(index_key(parsed.id)))
  local existing_fingerprint = shared_store:get(fingerprint_key(parsed.id))
  local last_touch = local_touches[parsed.id]
  if existing_index and existing_index >= 1
      and existing_index <= MAX_REGISTRY
      and existing_index == floor(existing_index)
      and last_touch and timestamp - last_touch < TOUCH_INTERVAL
      and shared_store:get(slot_key(existing_index)) == parsed.id
      and existing_fingerprint == parsed.fingerprint
      and shared_store:get(route_key(parsed.id)) == parsed.route_key
      and shared_store:get(activity_key(parsed.id)) ~= nil then
    local shortened, shorten_err = shorten_due(parsed.id, timestamp)
    if not shortened then
      coordinator_event("registration_error")
      return nil, shorten_err
    end
    -- Revalidate after the write.  A successful fast-path touch is linearized
    -- at this second complete registry/readiness observation.
    if coordinator_ready()
        and tonumber(shared_store:get(index_key(parsed.id))) == existing_index
        and shared_store:get(slot_key(existing_index)) == parsed.id
        and shared_store:get(fingerprint_key(parsed.id)) == parsed.fingerprint
        and shared_store:get(route_key(parsed.id)) == parsed.route_key
        and shared_store:get(activity_key(parsed.id)) ~= nil then
      return true
    end
  end

  local registered, register_err = with_lock(REGISTRY_LOCK_KEY, 0.005, function()
    if not coordinator_ready() then
      return nil, "coordinator_not_ready"
    end
    local count, count_err = registry_count()
    if not count then return nil, count_err end
    local index = tonumber(shared_store:get(index_key(parsed.id)))
    if index and (index < 1 or index > count or index ~= floor(index)
        or shared_store:get(slot_key(index)) ~= parsed.id) then
      -- Left by an interrupted compaction or append (crash, or a worker
      -- resumed after its lock expired): the identity is not in the ring,
      -- register it again.
      shared_store:delete(index_key(parsed.id))
      coordinator_event("registry_repaired")
      index = nil
    end
    if index then
      local current_fingerprint = shared_store:get(fingerprint_key(parsed.id))
      if current_fingerprint ~= parsed.fingerprint then
        return nil, "descriptor_id_collision"
      end
      local previous_route = shared_store:get(route_key(parsed.id))
      local route_ok, route_err = safe_set(
        route_key(parsed.id), parsed.route_key)
      if not route_ok then return nil, route_err end
      local touched, touch_err = safe_set(
        activity_key(parsed.id), timestamp, parsed.retention_ttl)
      if not touched then
        local restored
        if previous_route == nil then
          shared_store:delete(route_key(parsed.id))
          restored = true
        else
          restored = safe_set(route_key(parsed.id), previous_route)
        end
        -- The route only picks which alias config resolves the owner.
        if not restored then coordinator_event("registry_error") end
        return nil, touch_err
      end
      local shortened, shorten_err = shorten_due(parsed.id, timestamp)
      if not shortened then return nil, shorten_err end
      return true
    end
    if shared_store:get(fingerprint_key(parsed.id)) ~= nil
        or shared_store:get(route_key(parsed.id)) ~= nil
        or shared_store:get(activity_key(parsed.id)) ~= nil
        or shared_store:get(due_key(parsed.id)) ~= nil then
      -- Leftovers of an identity outside the ring: overwritten below.
      delete_identity(parsed.id)
      coordinator_event("registry_repaired")
    end
    if count >= MAX_REGISTRY then
      return nil, "registry_full"
    end

    local next_index = count + 1
    local occupant = shared_store:get(slot_key(next_index))
    if occupant ~= nil then
      -- An interrupted append wrote the slot (and maybe its reverse index)
      -- but not the count; an interrupted removal left a copy of a slot.
      if type(occupant) == "string"
          and tonumber(shared_store:get(index_key(occupant))) == next_index then
        delete_identity(occupant)
      end
      coordinator_event("registry_repaired")
    end
    local written = {}
    local function write(key, value, ttl)
      local ok, err = safe_set(key, value, ttl)
      if ok then written[#written + 1] = key end
      return ok, err
    end

    local ok, err = write(activity_key(parsed.id),
      timestamp, parsed.retention_ttl)
    if ok then ok, err = write(fingerprint_key(parsed.id),
      parsed.fingerprint) end
    if ok then ok, err = write(route_key(parsed.id),
      parsed.route_key) end
    if ok then ok, err = write(slot_key(next_index),
      parsed.id) end
    if ok then ok, err = write(index_key(parsed.id),
      next_index) end
    if ok then ok, err = write(due_key(parsed.id),
      timestamp) end
    if ok then ok, err = safe_set(COUNT_KEY, next_index) end
    if not ok then
      for _, key in ipairs(written) do shared_store:delete(key) end
      return nil, err or "registry_write_failed"
    end
    return true
  end)

  if not registered then
    coordinator_event(register_err == "registry_full"
      and "registry_full" or "registration_error")
    return nil, register_err
  end
  if not coordinator_ready() then
    coordinator_event("registration_error")
    return nil, "coordinator_not_ready"
  end
  remember_touch(parsed.id, timestamp)
  coordinator_event("registered")
  local count = registry_count()
  record("set_background_coordinator_registry_size", count or 0)
  return true
end

-- Pod-level unready time: 0 while a leader holds the lease and its READY,
-- otherwise the age of the last leader heartbeat (or of the first tick that
-- found none).  Every worker's timer writes the same unlabelled series, with
-- or without traffic, so a dead worker leaves no stale value behind.
local function report_unready()
  local now = monotonic_time()
  local leader = shared_store:get(LEADER_KEY)
  local ready = shared_store:get(READY_KEY)
  if type(leader) == "string" and type(ready) == "string"
      and ready:sub(1, #leader + 1) == leader .. ":" then
    record("set_coordinator_unready_seconds", 0)
    return
  end
  local heartbeat = tonumber(shared_store:get(HEARTBEAT_KEY))
  if not heartbeat then
    safe_add(HEARTBEAT_KEY, now)
    heartbeat = tonumber(shared_store:get(HEARTBEAT_KEY)) or now
  end
  record("set_coordinator_unready_seconds", max(0, now - heartbeat))
end

_M.touch = touch_registry

-- Admission proceeds after a failed touch (no ready leader, registry full,
-- ...).  The descriptor is kept, bounded and latest-wins per identity, for
-- this worker's tick to register once the coordinator is ready again.
function _M.buffer_touch(descriptor, touch_err)
  local parsed = validate_descriptor(descriptor)
  if not parsed then return nil, "descriptor_invalid" end
  local pending = pending_touches[parsed.id]
  if not pending then
    if pending_touch_count >= MAX_PENDING_TOUCHES then
      coordinator_event("touch_buffer_overflow")
      return nil, "touch_buffer_full"
    end
    pending_touch_count = pending_touch_count + 1
  end
  pending_touches[parsed.id] = {
    descriptor = descriptor,
    at = monotonic_time(),
    error = touch_err,
  }
  coordinator_event("touch_buffered")
  return true
end

local function retry_pending_touches()
  if pending_touch_count == 0 then return end
  -- Drop every expired entry first (at most MAX_PENDING_TOUCHES), so entries
  -- that keep failing cannot keep expired ones in the bounded buffer.
  local now = monotonic_time()
  for id, pending in pairs(pending_touches) do
    if now - pending.at >= PENDING_TOUCH_TTL then
      pending_touches[id] = nil
      pending_touch_count = pending_touch_count - 1
    end
  end
  if pending_touch_count == 0 or not coordinator_ready() then return end

  -- Registration may yield on the registry lock, and a request may buffer
  -- meanwhile: retry from a snapshot, not inside a pairs() traversal.
  local batch = {}
  for id, pending in pairs(pending_touches) do
    if #batch >= MAX_PENDING_RETRIES_PER_TICK then break end
    batch[#batch + 1] = { id = id, pending = pending }
  end
  for _, entry in ipairs(batch) do
    local ok, err = touch_registry(entry.pending.descriptor)
    if not ok then
      entry.pending.error = err
      if err == "coordinator_not_ready" or err == "registry_full" then
        break
      end
    -- A request may have buffered a newer descriptor (another alias) while
    -- this one was registering.  Keep it.
    elseif pending_touches[entry.id] == entry.pending then
      pending_touches[entry.id] = nil
      pending_touch_count = pending_touch_count - 1
    end
  end
end

local function remove_registry_id(id, reason, expected_fingerprint,
    current_cursor)
  return with_lock(REGISTRY_LOCK_KEY, 0.05, function()
    -- Only the lease owner removes; the reads below are taken under the
    -- registry lock, after this check.
    if not owns_lease() then return nil, "lease_lost" end
    local index = tonumber(shared_store:get(index_key(id)))
    local removed_fingerprint = shared_store:get(fingerprint_key(id))
    local registered_route = shared_store:get(route_key(id))
    local count, count_err = registry_count()
    if not count then return nil, count_err end
    local cursor = tonumber(current_cursor)
      or tonumber(shared_store:get(CURSOR_KEY)) or 0
    if not index then
      missing_configs[id] = nil
      return count, cursor, false
    end
    -- Inconsistencies are left to repair_slot (the caller's next step).
    if index < 1 or index > count or index ~= floor(index) then
      return nil, "registry_index_invalid"
    end
    if shared_store:get(slot_key(index)) ~= id then
      return nil, "registry_slot_invalid"
    end
    if expected_fingerprint and removed_fingerprint ~= expected_fingerprint then
      return count, cursor, false
    end
    if reason == "inactive" and shared_store:get(activity_key(id)) ~= nil then
      return count, cursor, false
    end
    if reason == "config_missing" and removed_fingerprint and registered_route
        and resolve_config(removed_fingerprint, registered_route) then
      return count, cursor, false
    end

    if index ~= count then
      local last_id = shared_store:get(slot_key(count))
      if type(last_id) ~= "string"
          or tonumber(shared_store:get(index_key(last_id))) ~= count then
        return nil, "registry_last_slot_invalid"
      end
      local slot_ok, slot_err = safe_set(
        slot_key(index), last_id)
      if not slot_ok then return nil, slot_err end
      local index_ok, index_err = safe_set(
        index_key(last_id), index)
      if not index_ok then
        -- A failed restore leaves a duplicated slot: repair_slot drops it.
        safe_set(slot_key(index), id)
        return nil, index_err
      end
    end

    local next_count = count - 1
    local count_ok, count_set_err = safe_set(COUNT_KEY, next_count)
    if not count_ok then
      if index ~= count then
        local last_id = shared_store:get(slot_key(index))
        safe_set(slot_key(index), id)
        if last_id then safe_set(index_key(last_id), count) end
      end
      return nil, count_set_err
    end

    shared_store:delete(slot_key(count))
    shared_store:delete(index_key(id))
    shared_store:delete(fingerprint_key(id))
    shared_store:delete(route_key(id))
    shared_store:delete(activity_key(id))
    shared_store:delete(due_key(id))

    if index <= cursor then cursor = index - 1 end
    if cursor > next_count then cursor = next_count end
    if cursor < 0 then cursor = 0 end
    -- The cursor only spreads visits; a failed write is not structural.
    if not safe_set(CURSOR_KEY, cursor) then
      coordinator_event("registry_error")
    end
    forget_touch(id)
    missing_configs[id] = nil
    if removed_fingerprint then resolved_configs[removed_fingerprint] = nil end
    return next_count, cursor, true
  end)
end

-- Same checks as the scan in tick(), minus the reverse index.
local function valid_entry(id)
  local active_route_key = shared_store:get(route_key(id))
  local active = shared_store:get(activity_key(id))
  local due = shared_store:get(due_key(id))
  return parse_fingerprint(shared_store:get(fingerprint_key(id))) ~= nil
    and (active == nil or (type(active) == "number" and active >= 0
      and active == active))
    and type(active_route_key) == "string" and #active_route_key <= 512
    and active_route_key:match("^[^:]+:.+$") ~= nil
    and type(due) == "number" and due >= 0 and due == due
end

-- Move the last slot into the hole at index (the compaction step of a
-- removal, without touching the identity that left the hole).
local function fill_slot(index, count)
  if index ~= count then
    local last_id = shared_store:get(slot_key(count))
    local ok, err = safe_set(slot_key(index), last_id)
    if not ok then return nil, err end
    if type(last_id) == "string"
        and tonumber(shared_store:get(index_key(last_id))) == count then
      ok, err = safe_set(index_key(last_id), index)
      if not ok then return nil, err end
    end
  end
  local ok, err = safe_set(COUNT_KEY, count - 1)
  if not ok then return nil, err end
  shared_store:delete(slot_key(count))
  return count - 1
end

-- Self-repair of the dense ring, one slot at a time, by the lease owner under
-- the registry lock.  A crash between compaction or append writes, or a
-- worker resumed after its registry lock expired, can leave a stale count, a
-- hole, a duplicated slot or a missing reverse index.  An identity dropped
-- from the ring registers again on its next touch.  Returns the count and
-- whether anything was rewritten; index 0 only checks the count.
local function repair_slot(index)
  return with_lock(REGISTRY_LOCK_KEY, 0.05, function()
    if not owns_lease() then return nil, "lease_lost" end
    local stored = tonumber(shared_store:get(COUNT_KEY)) or 0
    local count = stored
    if count < 0 or count > MAX_REGISTRY or count ~= floor(count) then
      count = MAX_REGISTRY
    end
    while count > 0 and shared_store:get(slot_key(count)) == nil do
      count = count - 1
    end
    local repaired = false
    if count ~= stored then
      local ok, err = safe_set(COUNT_KEY, count)
      if not ok then return nil, err end
      repaired = true
    end
    if index < 1 or index > count then return count, repaired end

    local id = shared_store:get(slot_key(index))
    if valid_hex(id, 32) and valid_entry(id) then
      local at = tonumber(shared_store:get(index_key(id)))
      if at == index then return count, repaired end
      if at and at >= 1 and at <= count and at == floor(at)
          and shared_store:get(slot_key(at)) == id then
        local next_count, err = fill_slot(index, count)
        if not next_count then return nil, err end
        return next_count, true
      end
      local ok, err = safe_set(index_key(id), index)
      if not ok then return nil, err end
      return count, true
    end
    if type(id) == "string" then
      local at = tonumber(shared_store:get(index_key(id)))
      if at == nil or at == index then delete_identity(id) end
    end
    local next_count, err = fill_slot(index, count)
    if not next_count then return nil, err end
    return next_count, true
  end)
end

local function ensure_leader()
  if not shared_store then return false end
  local pid = worker_pid()
  if not pid then return false end

  local acquired, token_or_err = with_lock(LEADER_LOCK_KEY, 0, function()
    local owner = shared_store:get(LEADER_KEY)
    if leader_token and owner == leader_token then
      -- expire() keeps the owner: a renewal resumed after the lease passed
      -- to another worker only extends that worker's lease, and the re-read
      -- makes this one step down.
      local ok, err = safe_expire(LEADER_KEY, BASE_LEADER_TTL)
      if not ok and shared_store:get(LEADER_KEY) ~= nil then
        return nil, err
      end
      if not owns_lease() then return false, "standby" end
      return true, leader_token
    end
    if owner ~= nil or shared_store:get(INFLIGHT_KEY) ~= nil then
      return false, "standby"
    end

    local epoch, epoch_err = shared_store:incr(EPOCH_KEY, 1, 0)
    if not epoch then return nil, epoch_err or "epoch_increment_failed" end
    local token = tostring(pid) .. ":" .. tostring(epoch)
    -- add() only succeeds while no lease exists, so a candidate resumed after
    -- its lock expired cannot overwrite a leader elected meanwhile (it only
    -- burns its epoch).
    local ok, add_err = safe_add(LEADER_KEY, token, BASE_LEADER_TTL)
    if not ok then
      if add_err == "exists" then return false, "standby" end
      return nil, add_err
    end
    return true, token
  end)

  -- The resolution caches only serve this worker's leadership term: another
  -- leader evicts owners without clearing them here.
  local function reset_term_caches()
    resolved_configs = {}
    missing_configs = {}
  end
  if acquired then
    if token_or_err ~= leader_token then
      leader_token = token_or_err
      reset_term_caches()
    end
    record("set_background_coordinator_leader", worker_label(), 1)
    if token_or_err and token_or_err == leader_token then
      coordinator_event("leader_active")
    end
    return true
  end
  record("set_background_coordinator_leader", worker_label(), 0)
  -- Only a confirmed standby ends the term; a busy election lock does not.
  if token_or_err == "standby" and leader_token then
    leader_token = nil
    reset_term_caches()
  end
  if token_or_err ~= "standby" then
    coordinator_event("leader_error")
  end
  return false
end

local function operation_ttl(conf)
  local timeout_ms = tonumber(conf and redis_identity.redis(conf).timeout) or 2000
  -- A cold background call can execute ensure_meta and cleanup/state as two
  -- independent transport operations, each with its own Redis deadline.
  return max(BASE_LEADER_TTL, min(125,
    (2 * math.ceil(timeout_ms / 1000)) + OPERATION_MARGIN))
end

-- Remove this leader's operation marker, never another worker's.
local function clear_inflight()
  if leader_token and shared_store:get(INFLIGHT_KEY) == leader_token then
    shared_store:delete(INFLIGHT_KEY)
  end
end

local function begin_operation(conf)
  return with_lock(LEADER_LOCK_KEY, 0, function()
    if not owns_lease() then
      return false, "lease_lost"
    end
    if shared_store:get(INFLIGHT_KEY) ~= nil then
      return false, "operation_inflight"
    end
    if type(configuration_generation) ~= "string" then
      return nil, "configuration_not_ready"
    end
    local operation_ready = leader_token .. ":" .. configuration_generation
    if shared_store:get(READY_KEY) ~= operation_ready then
      return nil, "configuration_not_ready"
    end
    local ttl = operation_ttl(conf)
    -- Neither write can take over another worker's lease or operation:
    -- add() fails while any operation marker exists and expire() keeps the
    -- lease owner.  The re-read after them fences a leader that paused past
    -- its lease before this point.
    local inflight_ok, inflight_err = safe_add(INFLIGHT_KEY, leader_token, ttl)
    if not inflight_ok then
      if inflight_err == "exists" then return false, "operation_inflight" end
      return nil, inflight_err
    end
    local leader_ok, leader_err = safe_expire(LEADER_KEY, ttl)
    if not leader_ok or not owns_lease() then
      clear_inflight()
      if not owns_lease() then return false, "lease_lost" end
      return nil, leader_err
    end
    -- Extending an operation may only renew the exact readiness generation
    -- that was already published by the heartbeat.  expire() is deliberate:
    -- it cannot create or allocate/evict another shared-dict entry.  Re-read
    -- the token so a concurrent generation change also fails closed.
    local ready_ok, ready_err = safe_expire(READY_KEY, ttl)
    if not ready_ok or shared_store:get(READY_KEY) ~= operation_ready then
      clear_inflight()
      local restored = safe_expire(LEADER_KEY, BASE_LEADER_TTL)
      if not restored then coordinator_event("leader_error") end
      return nil, ready_err or "configuration_not_ready"
    end
    return true, nil, operation_ready
  end)
end

local function end_operation(operation_ready)
  return with_lock(LEADER_LOCK_KEY, 0.05, function()
    if not owns_lease()
        or shared_store:get(INFLIGHT_KEY) ~= leader_token then
      return false
    end
    local generation_is_current = type(operation_ready) == "string"
      and type(configuration_generation) == "string"
      and operation_ready
        == leader_token .. ":" .. configuration_generation
      and shared_store:get(READY_KEY) == operation_ready
    clear_inflight()
    local ok, err = safe_expire(LEADER_KEY, BASE_LEADER_TTL)
    if not ok then
      if shared_store:get(READY_KEY) == operation_ready then
        shared_store:delete(READY_KEY)
      end
      return nil, err
    end
    -- Do not write READY here.  A config change or poison may have revoked it
    -- while the Redis call yielded.  The leader's restored two-second TTL
    -- bounds effective readiness until the next normal heartbeat.
    if not generation_is_current
        or shared_store:get(READY_KEY) ~= operation_ready then
      return false
    end
    return true
  end)
end

local function valid_state(state)
  if type(state) ~= "table" then return false end
  for _, field in ipairs({
    "cleaned", "queue_cleaned", "leases_cleaned", "pending",
    "queue_remove_seq", "queue_size", "inflight",
  }) do
    local value = state[field]
    if type(value) ~= "number" or value < 0 or value ~= floor(value) then
      return false
    end
  end
  return state.pending == 0
    and state.cleaned == state.queue_cleaned + state.leases_cleaned
end

local function refresh_background_credential(conf)
  local references = type(conf) == "table" and conf["$refs"] or nil
  local nested_refs = type(references) == "table" and references.redis or nil
  local reference = type(nested_refs) == "table" and nested_refs.password or nil
  if type(reference) ~= "string" or reference == "" then return true end
  local vault = kong and kong.vault
  if type(vault) ~= "table" or type(vault.update) ~= "function" then
    return nil, "vault_update_unavailable"
  end
  local redis = redis_identity.redis(conf)
  local credential = {
    redis = { password = redis.password },
    ["$refs"] = { redis = { password = reference } },
  }
  local ok, updated = pcall(vault.update, credential)
  if not ok or updated ~= credential then
    return nil, "vault_update_failed"
  end
  if type(credential.redis.password) ~= "string"
      or credential.redis.password == "" then
    return nil, "vault_credential_unavailable"
  end
  conf.redis = conf.redis or {}
  conf.redis.password = credential.redis.password
  return true
end

local function process_route(id, active_route_key, resolved, timestamp)
  local started, start_err, operation_ready = begin_operation(resolved.conf)
  if not started then
    return nil, start_err or "operation_start_failed", false
  end

  local state
  local operation_err
  local ok, call_err = pcall(function()
    local refreshed, refresh_err = refresh_background_credential(resolved.conf)
    if not refreshed then
      operation_err = refresh_err
      return
    end
    local backend, backend_err = storage_redis_v7.new(
      active_route_key, resolved.conf)
    if not backend then
      operation_err = backend_err or "backend_init_failed"
      return
    end
    -- The Vault refresh may yield; re-check the fence right before Redis.
    -- A pause after this point can still duplicate the call, which is
    -- harmless: cleanup_polling is one atomic script deciding on Redis TIME
    -- and current state only, and the leaders of other pods already run it
    -- on the same keys concurrently.
    if not owns_lease()
        or shared_store:get(INFLIGHT_KEY) ~= leader_token
        or shared_store:get(READY_KEY) ~= operation_ready
        or operation_ready ~= leader_token .. ":"
          .. tostring(configuration_generation) then
      operation_err = "lease_lost"
      return
    end
    state, operation_err = backend:background_cleanup_state(
      resolved.conf.queue_timeout or 120,
      resolved.conf.polling_idle_timeout or 210)
  end)
  if not ok then operation_err = "backend_call_failed" end

  local still_leader = end_operation(operation_ready)
  if not still_leader then
    coordinator_event("leader_error")
    return nil, "lease_lost", true
  end
  if operation_err or not valid_state(state) then
    local due_ok, due_err = safe_set(
      due_key(id), timestamp + HOT_INTERVAL)
    if not due_ok then coordinator_event("registry_error") end
    record("record_background_coordinator_backend", worker_label(), "error")
    return nil, operation_err or call_err or due_err
      or "background_state_invalid", true
  end

  local next_interval = EMPTY_INTERVAL
  if state.queue_size > 0 or state.inflight > 0 or state.cleaned > 0 then
    next_interval = HOT_INTERVAL
  end
  if state.cleaned >= (tonumber(resolved.conf.cleanup_batch) or 100) then
    next_interval = RETRY_INTERVAL
  end
  local due_ok, due_err = safe_set(due_key(id), timestamp + next_interval)
  if not due_ok then
    coordinator_event("registry_error")
    record("record_background_coordinator_backend", worker_label(), "error")
    return nil, due_err or "due_write_failed", true
  end
  record("record_background_coordinator_backend", worker_label(), "success")
  if state.cleaned > 0 then
    kong.log.notice("waiting-room background sweeper cleaned ", state.cleaned,
      " stale entries for ", active_route_key)
  end
  return state, nil, true
end

local function tick()
  if tick_running then
    coordinator_event("tick_overlap")
    return
  end
  tick_running = true

  local ok = pcall(function()
    retry_pending_touches()
    if not configuration_ready then return end
    local started_at = monotonic_time()
    if started_at < startup_not_before or not ensure_leader() then return end
    local ready_value = leader_token .. ":" .. configuration_generation
    -- READY names its leader, so a stale value never reads as ready; the
    -- re-check keeps a leader paused since ensure_leader from writing it.
    if not owns_lease() then return end
    local ready_ok, ready_err = safe_set(READY_KEY, ready_value, READY_TTL)
    if not ready_ok then
      coordinator_event("readiness_error")
      kong.log.err("waiting-room background coordinator readiness error: ",
        ready_err or "shared write failed")
      return
    end
    safe_set(HEARTBEAT_KEY, started_at)
    retry_pending_touches()
    if legacy_poison_marker() then shared_store:delete(POISON_KEY) end

    local function repair(index)
      local repaired_count, repaired = repair_slot(index)
      if repaired ~= "lease_lost" then coordinator_event("registry_error") end
      if repaired == true then coordinator_event("registry_repaired") end
      return repaired_count
    end

    local count, count_err = registry_count()
    if not count then
      kong.log.err("waiting-room background coordinator registry error: ",
        count_err)
      count = repair(0)
      if not count then return end
    end
    if count == 0 then
      safe_set(CURSOR_KEY, 0)
      record("set_background_coordinator_registry_size", 0)
      return
    end

    local cursor = tonumber(shared_store:get(CURSOR_KEY)) or 0
    if cursor < 0 or cursor > count or cursor ~= floor(cursor) then cursor = 0 end
    local visited = 0
    local redis_routes = 0
    local lease_lost = false

    while visited < MAX_VISITS_PER_TICK and count > 0 do
      if monotonic_time() - started_at >= MAX_TICK_SECONDS then break end
      -- A leader paused mid-scan resumes with a stale view of the ring.
      if not owns_lease() then
        lease_lost = true
        break
      end
      local index = cursor + 1
      if index > count then index = 1 end
      local id = shared_store:get(slot_key(index))
      if type(id) ~= "string" or not valid_hex(id, 32) then
        repair(index)
        break
      end

      local fingerprint = shared_store:get(fingerprint_key(id))
      local active_route_key = shared_store:get(route_key(id))
      local active = shared_store:get(activity_key(id))
      local due = shared_store:get(due_key(id))
      if tonumber(shared_store:get(index_key(id))) ~= index
          or not parse_fingerprint(fingerprint)
          or type(active_route_key) ~= "string"
          or #active_route_key > 512
          or not active_route_key:match("^[^:]+:.+$")
          or (active ~= nil and (type(active) ~= "number"
            or active < 0 or active ~= active))
          or type(due) ~= "number" or due < 0 or due ~= due then
        -- Re-checked under the registry lock, as lease owner, before any
        -- rewrite: a stale view only ends the pass.
        repair(index)
        break
      end
      local resolved = fingerprint and active_route_key
        and resolve_config(fingerprint, active_route_key) or nil
      if not active then
        local next_count, next_cursor, removed = remove_registry_id(
          id, "inactive", fingerprint, cursor)
        if not next_count then
          repair(index)
          break
        end
        count = next_count
        cursor = removed and (next_cursor or 0) or index
        visited = visited + 1
        if removed then coordinator_event("stale_removed") end
      elseif not resolved then
        local timestamp = monotonic_time()
        local missing_since = missing_configs[id]
        if not missing_since then
          missing_configs[id] = timestamp
          cursor = index
          visited = visited + 1
          coordinator_event("config_missing")
        elseif timestamp - missing_since < CONFIG_MISSING_GRACE then
          cursor = index
          visited = visited + 1
          coordinator_event("config_missing")
        else
          local next_count, next_cursor, removed = remove_registry_id(
            id, "config_missing", fingerprint, cursor)
          if not next_count then
            repair(index)
            break
          end
          count = next_count
          cursor = removed and (next_cursor or 0) or index
          visited = visited + 1
          if removed then coordinator_event("config_pruned") end
        end
      else
        missing_configs[id] = nil
        local timestamp = monotonic_time()
        if due <= timestamp then
          if redis_routes >= MAX_REDIS_ROUTES_PER_TICK then
            break
          end
          local _, process_err, attempted = process_route(
            id, resolved.active_route_key, resolved, timestamp)
          if not attempted then
            break
          end
          redis_routes = redis_routes + 1
          if process_err == "lease_lost" then
            lease_lost = true
            break
          end
        end
        cursor = index
        visited = visited + 1
      end
    end

    if lease_lost or not owns_lease() then return end
    if not safe_set(CURSOR_KEY, cursor) then
      coordinator_event("registry_error")
    end
    record("set_background_coordinator_registry_size", count)
    record("record_background_coordinator_tick", worker_label(),
      visited, redis_routes)
  end)

  if configuration_ready and shared_store then pcall(report_unready) end
  tick_running = false
  if not ok then coordinator_event("tick_error") end
end

function _M.init_worker()
  if timer_started then return true end
  if not shared_store then
    coordinator_event("timer_error")
    return nil, "shared_dict_unavailable"
  end
  if not ngx.timer or type(ngx.timer.every) ~= "function" then
    coordinator_event("timer_error")
    return nil, "timer_unavailable"
  end

  local pid = worker_pid() or 0
  startup_not_before = monotonic_time() + ((pid % 1000) / 1000)
  local ok, err = ngx.timer.every(TICK_INTERVAL, function(premature)
    if premature then return end
    tick()
  end)
  if not ok then
    coordinator_event("timer_error")
    record("set_background_coordinator_timer_ready", 0)
    return nil, err or "timer_start_failed"
  end
  timer_started = true
  record("set_background_coordinator_timer_ready", 1)
  return true
end

local function table_size(value)
  local size = 0
  for _ in pairs(value) do size = size + 1 end
  return size
end

-- Read-only contract hooks. They expose bounded scheduler state, never config.
function _M._snapshot()
  return {
    count = registry_count() or 0,
    cursor = tonumber(shared_store and shared_store:get(CURSOR_KEY)) or 0,
    leader = shared_store and shared_store:get(LEADER_KEY) or nil,
    inflight = shared_store and shared_store:get(INFLIGHT_KEY) or nil,
    ready = shared_store and shared_store:get(READY_KEY) or nil,
    poisoned = legacy_poison_marker(),
    configuration_ready = configuration_ready,
    configuration_generation = configuration_generation,
    timer_started = timer_started,
    tick_running = tick_running,
    pending_touches = pending_touch_count,
    resolved_configs = table_size(resolved_configs),
    missing_configs = table_size(missing_configs),
  }
end

local function valid_nonnegative_number(value)
  return type(value) == "number" and value >= 0
    and value < huge and value == value
end

local function valid_optional_token(value, ready_token)
  if value == nil then return true end
  if type(value) ~= "string" or #value > 128 then return false end
  if ready_token then
    local pid, epoch, generation = value:match(
      "^([0-9]+):([0-9]+):([0-9a-f]+)$")
    return pid ~= nil and epoch ~= nil and valid_hex(generation, 64)
  end
  return value:match("^[0-9]+:[0-9]+$") ~= nil
end

-- Return a single, structurally coherent view of the shared registry.  This
-- hook is intentionally read-only and uses the same lock as registration and
-- removal.  It exposes only the opaque identity and scheduler fields required
-- by the integration test harness; the stored config fingerprint and
-- every resolved config/credential remain private to this module.
--
-- Failure returns: nil, stable_error_code, retryable.  Lock lifecycle errors
-- are retryable because another worker may be mutating the dense ring.  A
-- malformed ring is deterministic and must fail the caller closed instead of
-- being hidden by retries.
function _M._diagnostic_snapshot(lock_timeout)
  if not shared_store then
    return nil, "diagnostic_shared_dict_unavailable", false
  end
  if lock_timeout == nil then lock_timeout = DIAGNOSTIC_LOCK_TIMEOUT end
  if type(lock_timeout) ~= "number" or lock_timeout < 0
      or lock_timeout > MAX_DIAGNOSTIC_LOCK_TIMEOUT
      or lock_timeout ~= lock_timeout then
    return nil, "diagnostic_lock_timeout_invalid", false
  end

  local result, _, _, lock_stage = with_lock(
    REGISTRY_LOCK_KEY, lock_timeout, function()
      -- registry_count performs the only COUNT_KEY read in this snapshot.  Its
      -- result is reused for both the state and exact row enumeration.
      local count, count_err = registry_count()
      if not count then
        return { error = "diagnostic_" .. count_err }
      end

      local cursor = tonumber(shared_store:get(CURSOR_KEY)) or 0
      if cursor < 0 or cursor > count or cursor ~= floor(cursor) then
        return { error = "diagnostic_registry_cursor_invalid" }
      end

      local entries = {}
      local seen = {}
      for index = 1, count do
        local id = shared_store:get(slot_key(index))
        if not valid_hex(id, 32) or seen[id] then
          return { error = "diagnostic_registry_slot_invalid" }
        end
        seen[id] = true
        if tonumber(shared_store:get(index_key(id))) ~= index then
          return { error = "diagnostic_registry_index_invalid" }
        end

        -- Validate the private fingerprint so a row cannot be reported as
        -- healthy while its resolver identity is unusable, but never copy it
        -- into the returned diagnostic object.
        local fingerprint = shared_store:get(fingerprint_key(id))
        if not parse_fingerprint(fingerprint) then
          return { error = "diagnostic_registry_fingerprint_invalid" }
        end
        local active_route_key = shared_store:get(route_key(id))
        local activity = shared_store:get(activity_key(id))
        local due = shared_store:get(due_key(id))
        if type(active_route_key) ~= "string"
            or active_route_key == "" or #active_route_key > 512
            or not active_route_key:match("^[^:]+:.+$") then
          return { error = "diagnostic_registry_route_invalid" }
        end
        -- Activity is intentionally TTL-backed.  Its absence is a normal
        -- stale-owner lifecycle state that the next coordinator tick prunes;
        -- it is not structural corruption and must not turn a diagnostic
        -- sampling race into a fatal HTTP 500.
        if activity == nil then
          return {
            error = "diagnostic_registry_activity_stale",
            retryable = true,
          }
        end
        if not valid_nonnegative_number(activity) then
          return { error = "diagnostic_registry_activity_invalid" }
        end
        if not valid_nonnegative_number(due) then
          return { error = "diagnostic_registry_due_invalid" }
        end
        entries[index] = {
          opaque_id = id,
          route_key = active_route_key,
          due = due,
          activity = activity,
        }
      end

      -- Registration always rejects a pre-existing next slot before raising
      -- count.  Checking the boundary catches a torn/ambiguous dense ring
      -- without scanning unbounded shared-dict keys.
      if count < MAX_REGISTRY
          and shared_store:get(slot_key(count + 1)) ~= nil then
        return { error = "diagnostic_registry_boundary_invalid" }
      end

      local leader = shared_store:get(LEADER_KEY)
      local inflight = shared_store:get(INFLIGHT_KEY)
      local ready = shared_store:get(READY_KEY)
      local poisoned = legacy_poison_marker()
      if not valid_optional_token(leader, false)
          or not valid_optional_token(inflight, false)
          or not valid_optional_token(ready, true) then
        return { error = "diagnostic_coordinator_token_invalid" }
      end
      if configuration_generation ~= nil
          and not valid_hex(configuration_generation, 64) then
        return { error = "diagnostic_configuration_generation_invalid" }
      end

      -- The structural lock freezes the dense ring, but the scheduler updates
      -- cursor/due and leader state through their own paths.  Capture the
      -- linearization timestamp between two identical observations.  If any
      -- mutable field changes across that boundary, make the caller retry
      -- instead of returning a state that never existed at one instant.
      local snapshot_now = monotonic_time()
      if not valid_nonnegative_number(snapshot_now) then
        return { error = "diagnostic_monotonic_time_invalid" }
      end
      local cursor_after = tonumber(shared_store:get(CURSOR_KEY)) or 0
      if cursor_after ~= cursor then
        return { error = "diagnostic_snapshot_stale", retryable = true }
      end
      for index = 1, count do
        local entry = entries[index]
        if shared_store:get(activity_key(entry.opaque_id)) ~= entry.activity
            or shared_store:get(due_key(entry.opaque_id)) ~= entry.due then
          return { error = "diagnostic_snapshot_stale", retryable = true }
        end
      end
      if shared_store:get(LEADER_KEY) ~= leader
          or shared_store:get(INFLIGHT_KEY) ~= inflight
          or shared_store:get(READY_KEY) ~= ready
          or legacy_poison_marker() ~= poisoned then
        return { error = "diagnostic_snapshot_stale", retryable = true }
      end

      return { snapshot = {
        count = count,
        cursor = cursor,
        leader = leader,
        inflight = inflight,
        ready = ready,
        poisoned = poisoned,
        configuration_ready = configuration_ready,
        configuration_generation = configuration_generation,
        timer_started = timer_started,
        tick_running = tick_running,
        monotonic_now = snapshot_now,
        entries = entries,
      } }
    end)

  if not result then
    if lock_stage == "create" or lock_stage == "acquire"
        or lock_stage == "release" then
      return nil, "diagnostic_snapshot_busy", true
    end
    return nil, "diagnostic_snapshot_failed", false
  end
  if result.error then return nil, result.error, result.retryable == true end
  return result.snapshot
end

_M._tick = tick
_M.MAX_REGISTRY = MAX_REGISTRY
_M.MAX_VISITS_PER_TICK = MAX_VISITS_PER_TICK
_M.MAX_REDIS_ROUTES_PER_TICK = MAX_REDIS_ROUTES_PER_TICK

return _M
