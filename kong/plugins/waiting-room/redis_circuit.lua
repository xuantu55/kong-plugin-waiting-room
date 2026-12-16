-- Redis circuit breaker: closed / open / half-open (design D1, D5).
--
-- Scope is the queue owner: the capacity group in Redis Cluster mode when one
-- is set, otherwise the route; plus the Redis endpoint and the breaker policy.
-- A failed shard therefore never blocks queues on healthy shards. State lives
-- in the node-wide shared dict `waiting_room_store`, so all workers of one
-- Kong node share it and elect one half-open probe per node.
--
--   closed    every call allowed; `threshold` failures inside `window`
--             seconds (counted from the first one) open the circuit
--   open      calls short-circuit for `open_ttl` seconds
--   half-open the first caller after `open_ttl` becomes the only probe (an
--             ngx.shared add with a lease); success closes, failure reopens
--
-- The breaker never decides fail-open or fail-closed; callers keep that
-- policy. Healthy calls do one shared-dict read and no write.

local ngx = ngx
local shared = ngx.shared
local tostring = tostring
local tonumber = tonumber
local type = type
local ipairs = ipairs
local table_concat = table.concat
local table_sort = table.sort
local math_max = math.max

local metrics = require "kong.plugins.waiting-room.metrics"
local redis_identity = require "kong.plugins.waiting-room.redis_identity"

local _M = {}

local DEFAULT_ERROR_THRESHOLD = 5
local DEFAULT_ERROR_WINDOW = 10
local DEFAULT_OPEN_TTL = 2
local DEFAULT_REDIS_TIMEOUT_MS = 2000
local MIN_PROBE_LEASE_SECONDS = 10
-- One logical operation runs at most four transport calls (metadata fence,
-- script, and the single idempotent replay of both).
local PROBE_CALL_STAGES = 4
local STATE_TTL_SECONDS = 3600

local owner_sequence = 0

local function store()
  return shared.waiting_room_store
end

local function conf_string(conf, field)
  return redis_identity.conf_string(conf, field)
end

local function conf_number(conf, field, default)
  local value = tonumber(redis_identity.redis(conf)[field])
  if value and value > 0 then
    return value
  end
  return default
end

local function is_enabled(conf)
  return redis_identity.redis(conf).circuit_breaker_enabled ~= false
end

local function length_part(value)
  value = tostring(value or "")
  return tostring(#value) .. ":" .. value
end

local function cluster_seed_parts(conf)
  local result = {}
  local seeds = redis_identity.redis(conf).cluster_nodes
  if type(seeds) ~= "table" then
    return result
  end
  for _, seed in ipairs(seeds) do
    if type(seed) == "table" then
      local host = seed.ip
      local port = tonumber(seed.port)
      if host ~= nil and port ~= nil then
        result[#result + 1] = length_part(host) .. ":" .. tostring(port)
      end
    end
  end
  table_sort(result)
  return result
end

local function endpoint_hash(conf)
  local redis = redis_identity.redis(conf)
  local username = conf_string(conf, "username") or ""
  local password = conf_string(conf, "password")
  local server_name = conf_string(conf, "server_name") or ""
  local mode = conf_string(conf, "mode") or "standalone"
  local deployment
  if mode == "cluster" then
    deployment = table_concat(cluster_seed_parts(conf), ",")
  else
    deployment = length_part(conf_string(conf, "host") or "127.0.0.1")
      .. ":" .. tostring(redis.port or 6379)
      .. ":" .. tostring(redis.database or 0)
  end
  local parts = {
    length_part(mode),
    length_part(deployment),
    length_part(username),
    password and ngx.md5("password:" .. password) or "",
    redis.ssl and "ssl" or "tcp",
    redis.ssl_verify and "verify" or "noverify",
    length_part(server_name),
  }

  return ngx.md5(table_concat(parts, "|")):sub(1, 12)
end

local function policy_hash(conf)
  return ngx.md5(table_concat({
    tostring(conf_number(conf, "circuit_breaker_error_threshold",
      DEFAULT_ERROR_THRESHOLD)),
    tostring(conf_number(conf, "circuit_breaker_window",
      DEFAULT_ERROR_WINDOW)),
    tostring(conf_number(conf, "circuit_breaker_open_ttl",
      DEFAULT_OPEN_TTL)),
    tostring(conf_number(conf, "timeout", DEFAULT_REDIS_TIMEOUT_MS)),
  }, ":")):sub(1, 12)
end

-- Queue owner: the capacity group shares one queue in Cluster mode.
local function owner_id(route_key, conf)
  if redis_identity.redis(conf).mode == "cluster"
      and type(conf.capacity_group) == "string" and conf.capacity_group ~= "" then
    return "group:" .. conf.capacity_group
  end
  return "route:" .. tostring(route_key or "")
end

local function key_base(route_key, conf)
  local owner_hash = ngx.md5(owner_id(route_key, conf) .. ":"
    .. policy_hash(conf)):sub(1, 16)
  local endpoint = endpoint_hash(conf)
  return "wr:redis_cb:" .. owner_hash .. ":" .. endpoint, endpoint
end

local function labels_or_default(labels)
  labels = labels or {}
  return labels.route or "default", labels.service or "default"
end

local function now()
  return ngx.now()
end

local function current_worker_id()
  local pid = 0
  if ngx.worker and type(ngx.worker.pid) == "function" then
    pid = ngx.worker.pid() or 0
  end
  return tostring(pid)
end

local function new_owner(base)
  owner_sequence = owner_sequence + 1
  return ngx.md5(table_concat({
    base, current_worker_id(), tostring(now()), tostring(owner_sequence),
  }, ":"))
end

-- A probe that outlives its lease only lets a second probe start; it never
-- affects correctness. The lease covers the four transport calls of one
-- operation at the configured Redis timeout.
function _M.probe_lease_seconds(conf)
  local timeout_ms = conf_number(conf, "timeout", DEFAULT_REDIS_TIMEOUT_MS)
  return math_max(MIN_PROBE_LEASE_SECONDS,
    PROBE_CALL_STAGES * timeout_ms / 1000 + 1)
end

local function open_key(base) return base .. ":open_until" end
local function errors_key(base) return base .. ":errors" end
local function probe_key(base) return base .. ":probe" end

local function metric_state(labels, value, endpoint)
  if not labels then return end
  local route, service = labels_or_default(labels)
  metrics.set_redis_circuit_open(route, service, endpoint, value)
end

local function metric_event(labels, event, endpoint)
  local route, service = labels_or_default(labels)
  metrics.record_redis_circuit_event(route, service, endpoint, event)
end

local function valid_ticket(ticket, route_key, conf)
  if type(ticket) ~= "table"
      or (ticket.kind ~= "closed" and ticket.kind ~= "probe") then
    return false
  end
  return ticket.base == key_base(route_key, conf)
end

local function open_circuit(dict, base, conf)
  local open_ttl = conf_number(conf, "circuit_breaker_open_ttl",
    DEFAULT_OPEN_TTL)
  dict:set(open_key(base), now() + open_ttl, STATE_TTL_SECONDS)
  dict:delete(errors_key(base))
end

function _M.endpoint_hash(conf)
  return endpoint_hash(conf)
end

function _M.is_enabled(conf)
  return is_enabled(conf) and true or false
end

-- Return allowed, ticket, state. Pass the ticket unchanged to record_*.
-- state: disabled, unavailable, closed, open, half_open_probe, half_open_wait.
function _M.acquire(route_key, conf, labels)
  if not is_enabled(conf) then
    return true, nil, "disabled"
  end
  local dict = store()
  if not dict then
    -- Missing breaker storage disables only this optimisation.
    return true, nil, "unavailable"
  end

  local base, endpoint = key_base(route_key, conf)
  local open_until = tonumber(dict:get(open_key(base)))
  if not open_until then
    return true, { kind = "closed", base = base, endpoint = endpoint }, "closed"
  end

  if now() < open_until then
    metric_state(labels, 1, endpoint)
    return false, nil, "open"
  end

  local owner = new_owner(base)
  if not dict:add(probe_key(base), owner, _M.probe_lease_seconds(conf)) then
    metric_state(labels, 1, endpoint)
    return false, nil, "half_open_wait"
  end
  if dict:get(open_key(base)) == nil then
    -- The open key was read expired, then another worker's probe closed the
    -- circuit before this add: this is no probe, or its failure would
    -- reopen a closed circuit.
    if dict:get(probe_key(base)) == owner then
      dict:delete(probe_key(base))
    end
    return true, { kind = "closed", base = base, endpoint = endpoint }, "closed"
  end
  open_until = tonumber(dict:get(open_key(base)))
  if open_until == nil then
    -- The key vanished between the two reads: the circuit is closed, so no
    -- probe lease may outlive this call.
    if dict:get(probe_key(base)) == owner then
      dict:delete(probe_key(base))
    end
    return true, { kind = "closed", base = base, endpoint = endpoint }, "closed"
  end
  if now() < open_until then
    -- Another worker's probe failed and extended the open interval after our
    -- first read saw an expired key.
    if dict:get(probe_key(base)) == owner then
      dict:delete(probe_key(base))
    end
    metric_state(labels, 1, endpoint)
    return false, nil, "open"
  end
  metric_event(labels, "half_open_probe", endpoint)
  metric_state(labels, 1, endpoint)
  return true, {
    kind = "probe", base = base, endpoint = endpoint, owner = owner,
  }, "half_open_probe"
end

-- Compatibility/readiness helper; never elects a probe.
function _M.is_open(route_key, conf, labels)
  if not is_enabled(conf) then return false end
  local dict = store()
  if not dict then return false end
  local base, endpoint = key_base(route_key, conf)
  local open = dict:get(open_key(base)) ~= nil
  if open then metric_state(labels, 1, endpoint) end
  return open
end

function _M.record_short_circuit(route_key, conf, labels)
  if not is_enabled(conf) then return end
  local _, endpoint = key_base(route_key, conf)
  metric_event(labels, "short_circuit", endpoint)
  metric_state(labels, 1, endpoint)
end

local function owns_probe(dict, ticket)
  return ticket.kind == "probe"
    and dict:get(probe_key(ticket.base)) == ticket.owner
end

function _M.record_success(route_key, conf, labels, ticket)
  if not is_enabled(conf) then return false end
  local dict = store()
  if not dict or not valid_ticket(ticket, route_key, conf) then return false end
  local base = ticket.base

  if ticket.kind == "closed" then
    -- A late success of a call that started before the circuit opened does
    -- not close it. The healthy path writes nothing.
    if dict:get(open_key(base)) == nil and dict:get(errors_key(base)) ~= nil then
      dict:delete(errors_key(base))
      return true
    end
    return false
  end

  if not owns_probe(dict, ticket) then return false end
  dict:delete(open_key(base))
  dict:delete(errors_key(base))
  dict:delete(probe_key(base))
  metric_event(labels, "close", ticket.endpoint)
  metric_state(labels, 0, ticket.endpoint)
  return true
end

-- One breaker failure.
function _M.record_error(route_key, conf, labels, ticket)
  if not is_enabled(conf) then return false end
  local dict = store()
  if not dict or not valid_ticket(ticket, route_key, conf) then return false end
  local base = ticket.base

  if ticket.kind == "probe" then
    if not owns_probe(dict, ticket) then return false end
    -- Publish the new open interval before releasing the probe so no caller
    -- sees a gap.
    open_circuit(dict, base, conf)
    dict:delete(probe_key(base))
    metric_event(labels, "reopen", ticket.endpoint)
    metric_state(labels, 1, ticket.endpoint)
    return true
  end

  if dict:get(open_key(base)) ~= nil then
    -- Late failure of a call that started before the circuit opened.
    return false
  end
  local threshold = conf_number(conf,
    "circuit_breaker_error_threshold", DEFAULT_ERROR_THRESHOLD)
  local window = conf_number(conf,
    "circuit_breaker_window", DEFAULT_ERROR_WINDOW)
  local count = dict:incr(errors_key(base), 1, 0, window)
  if count and count >= threshold then
    open_circuit(dict, base, conf)
    metric_event(labels, "open", ticket.endpoint)
    metric_state(labels, 1, ticket.endpoint)
    return true
  end
  return false
end

-- A neutral result (local validation, deadline) proves nothing about Redis.
-- An elected probe gives its turn back for one more open interval.
local function record_neutral(route_key, conf, labels, ticket)
  if not is_enabled(conf) then return false end
  local dict = store()
  if not dict or not valid_ticket(ticket, route_key, conf) then return false end
  if not owns_probe(dict, ticket) then return false end
  open_circuit(dict, ticket.base, conf)
  dict:delete(probe_key(ticket.base))
  metric_event(labels, "defer", ticket.endpoint)
  metric_state(labels, 1, ticket.endpoint)
  return true
end

-- Classify a failed plugin operation. The V7 storage adapter types its
-- errors in both modes: shard_unavailable (rejected or ambiguous transport
-- outcome) and shard_write_unavailable (NOREPLICAS) are breaker failures;
-- route_application (a definite Redis reply) proves Redis is reachable and
-- counts as a success; anything untyped is neutral.
function _M.record_failure(route_key, conf, labels, ticket, error_kind)
  if error_kind == "shard_unavailable"
      or error_kind == "shard_write_unavailable" then
    return _M.record_error(route_key, conf, labels, ticket)
  end
  if error_kind == "route_application" then
    return _M.record_success(route_key, conf, labels, ticket)
  end
  return record_neutral(route_key, conf, labels, ticket)
end

return _M
