---
-- Pure functions of the Redis configuration (Cluster and standalone):
-- validation, endpoint normalisation, cache keys and the background identity.
-- No Redis client, no I/O, no worker state, so the background coordinator can
-- use them during configure and tests can load them alone. Every identity
-- digest length-prefixes its fields (frame); standalone values carry their
-- own prefixes. None of them is stored in Redis (the capacity config digest
-- in redis_v7_keys is, and is not built here).

local ngx = ngx
local ngx_null = ngx and ngx.null
local type = type
local tostring = tostring
local tonumber = tonumber
local ipairs = ipairs
local pairs = pairs
local floor = math.floor
local find = string.find
local match = string.match
local sub = string.sub
local lower = string.lower
local format = string.format
local concat = table.concat
local sort = table.sort

local _M = {}

local DEFAULT_PORT = 6379
local DEFAULT_TIMEOUT_MS = 2000
local DEFAULT_KEEPALIVE_MS = 60000
local DEFAULT_POOL_SIZE = 100
local MAX_POOL_SIZE = 100000
local MAX_POOL_BACKLOG = 100000
local DEFAULT_TOPOLOGY_TTL = 60
local DEFAULT_MAX_REDIRECTS = 5
local MAX_SEEDS = 32

_M.DEFAULT_TIMEOUT_MS = DEFAULT_TIMEOUT_MS
_M.DEFAULT_KEEPALIVE_MS = DEFAULT_KEEPALIVE_MS

local function is_integer(value)
  return type(value) == "number" and value == floor(value)
end

function _M.redis(conf)
  local section = conf and conf.redis
  if type(section) ~= "table" then
    return {}
  end
  return section
end

local function conf_string(conf, field)
  local value = _M.redis(conf)[field]
  if value == nil or value == ngx_null or value == "" then
    return nil
  end
  return tostring(value)
end
_M.conf_string = conf_string

local function fallback_digest(value)
  -- OpenResty always supplies ngx.md5. This non-plaintext fallback exists for
  -- isolated tests only.
  local state = { 2166136261, 1315423911, 2654435761, 374761393 }
  for index = 1, #value do
    local byte = value:byte(index)
    for slot = 1, 4 do
      state[slot] = (state[slot] * (33 + slot * 2) + byte + index * slot)
        % 4294967296
    end
  end
  return format("%08x%08x%08x%08x", state[1], state[2], state[3], state[4])
end

local function digest(value)
  if ngx and type(ngx.md5) == "function" then
    local ok, result = pcall(ngx.md5, value)
    if ok and type(result) == "string"
        and #result >= 16 and match(result, "^[0-9a-fA-F]+$") then
      return lower(result)
    end
  end
  return fallback_digest(value)
end
_M.digest = digest

-- Unambiguous serialization of identity fields: each one length-prefixed,
-- so a value containing the separator (NUL is allowed in a username or a
-- server name) cannot shift into the next field.
local function frame(parts)
  local framed = {}
  for index = 1, #parts do
    local part = parts[index]
    framed[index] = tostring(#part) .. ":" .. part
  end
  return concat(framed, "\0")
end

local function endpoint_id(endpoint)
  if find(endpoint.host, ":", 1, true) then
    return "[" .. endpoint.host .. "]:" .. tostring(endpoint.port)
  end
  return endpoint.host .. ":" .. tostring(endpoint.port)
end

local function normalize_host(host)
  if host == nil or host == ngx_null or type(host) ~= "string" or host == "" then
    return nil, "endpoint host is required"
  end
  if find(host, "[%z\1-\31\127]") or find(host, "%s") then
    return nil, "endpoint host contains whitespace or control characters"
  end

  if sub(host, 1, 1) == "[" then
    if sub(host, -1) ~= "]" or #host < 4 then
      return nil, "invalid bracketed endpoint host"
    end
    host = sub(host, 2, -2)
    if not find(host, ":", 1, true) then
      return nil, "bracketed endpoint host is not IPv6"
    end
  elseif find(host, "[", 1, true) or find(host, "]", 1, true) then
    return nil, "invalid endpoint host brackets"
  end

  if #host > 253 or not match(host, "^[A-Za-z0-9._:%%-]+$") then
    return nil, "invalid endpoint host"
  end
  if sub(host, 1, 1) == "." or sub(host, -1) == "." or find(host, "..", 1, true) then
    return nil, "invalid endpoint host"
  end

  -- Reject dotted numeric addresses that only look like IPv4.
  if match(host, "^%d+%.%d+%.%d+%.%d+$") then
    for part in host:gmatch("%d+") do
      local octet = tonumber(part)
      if not octet or octet > 255 then
        return nil, "invalid IPv4 endpoint host"
      end
    end
  end

  return lower(host)
end

function _M.normalize_endpoint(host, port)
  local normalized_host, host_err = normalize_host(host)
  if not normalized_host then
    return nil, host_err
  end

  local normalized_port = tonumber(port)
  if not normalized_port or normalized_port ~= floor(normalized_port)
      or normalized_port < 1 or normalized_port > 65535 then
    return nil, "endpoint port must be an integer from 1 to 65535"
  end

  local endpoint = { host = normalized_host, port = normalized_port }
  endpoint.id = endpoint_id(endpoint)
  return endpoint
end

local function password_reference(conf)
  local references = type(conf) == "table" and conf["$refs"] or nil
  if type(references) ~= "table" then
    return nil
  end
  local nested = references.redis
  local reference = type(nested) == "table" and nested.password or nil
  if type(reference) ~= "string" or reference == "" then return nil end
  return reference
end

local function secret_fingerprint(conf)
  local password = conf_string(conf, "password") or ""
  return digest("waiting-room.cluster.secret\0" .. password)
end

local function background_secret_fingerprint(conf)
  local reference = password_reference(conf)
  if reference then
    return digest("waiting-room.cluster.background-secret-reference\0"
      .. tostring(#reference) .. ":" .. reference)
  end
  local password = conf_string(conf, "password")
  if not password then return nil end
  return digest("waiting-room.cluster.background-secret-literal\0" .. password)
end

local function tls_parts(conf)
  local redis = _M.redis(conf)
  return redis.ssl and "tls" or "tcp",
    redis.ssl_verify and "verify" or "noverify",
    conf_string(conf, "server_name") or ""
end

-- Connection values shared by both modes.
local function validate_connection(conf, validated)
  local redis = _M.redis(conf)
  local timeout_ms = tonumber(redis.timeout or DEFAULT_TIMEOUT_MS)
  if not is_integer(timeout_ms) or timeout_ms < 1 or timeout_ms > 60000 then
    return nil, "redis.timeout must be an integer from 1 to 60000"
  end
  local pool_size = tonumber(redis.keepalive_pool_size or DEFAULT_POOL_SIZE)
  if not is_integer(pool_size) or pool_size < 1 or pool_size > MAX_POOL_SIZE then
    return nil, "redis.keepalive_pool_size must be an integer from 1 to " .. MAX_POOL_SIZE
  end
  local configured_backlog = tonumber(redis.keepalive_backlog or 0)
  if not is_integer(configured_backlog) or configured_backlog < 0
      or configured_backlog > MAX_POOL_BACKLOG then
    return nil, "redis.keepalive_backlog must be an integer from 0 to "
      .. MAX_POOL_BACKLOG
  end
  local keepalive_ms = tonumber(redis.keepalive_timeout or DEFAULT_KEEPALIVE_MS)
  if not keepalive_ms or keepalive_ms < 0 then
    keepalive_ms = DEFAULT_KEEPALIVE_MS
  end
  validated.timeout_ms = timeout_ms
  validated.pool_size = pool_size
  validated.pool_backlog = configured_backlog > 0 and configured_backlog or pool_size
  validated.keepalive_ms = keepalive_ms
  return validated
end

-- Standalone Redis: one endpoint, any database, optional password.
local function validate_standalone(conf)
  local redis = _M.redis(conf)
  local endpoint, endpoint_err = _M.normalize_endpoint(
    conf_string(conf, "host"), redis.port or DEFAULT_PORT)
  if not endpoint then
    return nil, "invalid redis.host/redis.port: " .. endpoint_err
  end
  local database = tonumber(redis.database or 0)
  if not is_integer(database) or database < 0 or database > 65535 then
    return nil, "redis.database must be a non-negative integer"
  end
  return validate_connection(conf, {
    mode = "standalone",
    endpoint = endpoint,
    database = database,
  })
end

--- Validate a Redis configuration (Cluster or standalone).
-- Returns a table of normalised values or nil, err. With
-- allow_password_reference a Vault reference that is not resolved yet counts
-- as a password (background identity during configure).
-- `redis_cluster_topology_ttl` is still range-checked so existing configs keep
-- their meaning for the schema, but the transport no longer uses it.
function _M.validate(conf, allow_password_reference)
  if type(conf) ~= "table" then
    return nil, "Redis config is required"
  end
  local redis = _M.redis(conf)
  local mode = redis.mode
  if mode == nil or mode == ngx_null or mode == "" then
    mode = "standalone"
  end
  if mode == "standalone" then
    return validate_standalone(conf)
  end
  if mode ~= "cluster" then
    return nil, "redis.mode must be standalone or cluster"
  end
  local database = tonumber(redis.database or 0)
  if database ~= 0 then
    return nil, "Redis Cluster requires database 0"
  end
  if not conf_string(conf, "password")
      and not (allow_password_reference and password_reference(conf)) then
    return nil, "Redis Cluster requires an explicit password"
  end
  local seeds_in = redis.cluster_nodes
  if type(seeds_in) ~= "table" or #seeds_in == 0 then
    return nil, "Redis Cluster requires explicit seeds"
  end
  local seed_count, highest_seed = 0, 0
  for index in pairs(seeds_in) do
    if type(index) ~= "number" or index < 1 or index ~= floor(index) then
      return nil, "Redis Cluster seeds must be a dense array"
    end
    seed_count = seed_count + 1
    if index > highest_seed then highest_seed = index end
  end
  if seed_count ~= highest_seed then
    return nil, "Redis Cluster seeds must be a dense array"
  end
  if seed_count > MAX_SEEDS then
    return nil, "Redis Cluster accepts at most " .. MAX_SEEDS .. " seeds"
  end

  local seeds, seen = {}, {}
  for index, value in ipairs(seeds_in) do
    if type(value) ~= "table" then
      return nil, "invalid Redis Cluster seed " .. index .. ": seed must be a record"
    end
    local endpoint, endpoint_err = _M.normalize_endpoint(
      value.ip, value.port or DEFAULT_PORT)
    if not endpoint then
      return nil, "invalid Redis Cluster seed " .. index .. ": " .. endpoint_err
    end
    if seen[endpoint.id] then
      return nil, "duplicate Redis Cluster seed " .. endpoint.id
    end
    seen[endpoint.id] = true
    seeds[#seeds + 1] = endpoint
  end

  local topology_ttl = tonumber(redis.cluster_topology_ttl or DEFAULT_TOPOLOGY_TTL)
  if not topology_ttl or topology_ttl < 1 or topology_ttl > 300 then
    return nil, "redis.cluster_topology_ttl must be from 1 to 300 seconds"
  end
  local max_redirects = tonumber(redis.cluster_max_redirections or DEFAULT_MAX_REDIRECTS)
  if not is_integer(max_redirects) or max_redirects < 1 or max_redirects > 16 then
    return nil, "redis.cluster_max_redirections must be an integer from 1 to 16"
  end

  return validate_connection(conf, {
    mode = "cluster",
    seeds = seeds,
    topology_ttl = topology_ttl,
    max_redirects = max_redirects,
  })
end

local function sorted_seed_ids(seeds)
  local ids = {}
  for index, endpoint in ipairs(seeds) do ids[index] = endpoint.id end
  sort(ids)
  return concat(ids, ",")
end

--- Topology identity: seeds, credentials and TLS. Worker-local only (client
-- and meta caches, renewal grouping), never stored in Redis. Returns nil,
-- err for an invalid config.
function _M.cache_key(conf, validated)
  if not validated then
    local err
    validated, err = _M.validate(conf)
    if not validated then return nil, err end
  end
  local tls, verify, server_name = tls_parts(conf)
  if validated.mode == "standalone" then
    return digest(frame({
      "standalone-topology-v2",
      validated.endpoint.id,
      tostring(validated.database),
      conf_string(conf, "username") or "",
      secret_fingerprint(conf),
      tls, verify, server_name,
    }))
  end
  return digest(frame({
    "topology-v2",
    sorted_seed_ids(validated.seeds),
    conf_string(conf, "username") or "",
    secret_fingerprint(conf),
    tls, verify, server_name,
  }))
end

--- Identity of one library client: everything that goes into its config.
function _M.client_key(conf, validated)
  local tls, verify, server_name = tls_parts(conf)
  if validated.mode == "standalone" then
    return digest(frame({
      "standalone-client-v2",
      validated.endpoint.id,
      tostring(validated.database),
      conf_string(conf, "username") or "",
      secret_fingerprint(conf),
      tls, verify, server_name,
      tostring(validated.timeout_ms),
      tostring(validated.pool_size),
      tostring(validated.pool_backlog),
      tostring(validated.keepalive_ms),
    }))
  end
  local seed_ids = {}
  for index, endpoint in ipairs(validated.seeds) do seed_ids[index] = endpoint.id end
  return digest(frame({
    "transport-client-v2",
    concat(seed_ids, ","), -- configured order is the refresh walk order
    conf_string(conf, "username") or "",
    secret_fingerprint(conf),
    tls, verify, server_name,
    tostring(validated.timeout_ms),
    tostring(validated.pool_size),
    tostring(validated.pool_backlog),
    tostring(validated.keepalive_ms),
    tostring(validated.max_redirects),
  }))
end

function _M.timeout_ms(conf)
  local timeout_ms = tonumber(_M.redis(conf).timeout or DEFAULT_TIMEOUT_MS)
  if not is_integer(timeout_ms) or timeout_ms < 1 or timeout_ms > 60000 then
    return nil, "redis.timeout must be an integer from 1 to 60000"
  end
  return timeout_ms
end

--- Pure, reference-stable identity for the background coordinator. Usable
-- during configure, when a Vault-backed password has not resolved yet. It
-- lives only in the pod-local coordinator registry (never in Redis); it
-- still includes the deprecated topology TTL.
function _M.background_identity(conf)
  local validated, conf_err = _M.validate(conf, true)
  if not validated then return nil, conf_err end
  local credential = background_secret_fingerprint(conf)
  local tls, verify, server_name = tls_parts(conf)
  if validated.mode == "standalone" then
    -- A no-auth standalone Redis is an identity of its own.
    local transport_digest = digest(frame({
      "standalone-background-transport-v2",
      validated.endpoint.id,
      tostring(validated.database),
      conf_string(conf, "username") or "",
      credential or "no-password",
      tls, verify, server_name,
    }))
    return {
      transport_digest = transport_digest,
      runtime_digest = digest(frame({
        "standalone-background-runtime-v2",
        transport_digest,
        tostring(validated.pool_size),
        tostring(validated.pool_backlog),
        tostring(validated.timeout_ms),
        tostring(validated.keepalive_ms),
      })),
    }
  end
  if not credential then
    return nil, "Redis Cluster background credential identity is required"
  end
  local transport_digest = digest(frame({
    "background-transport-v3",
    sorted_seed_ids(validated.seeds),
    conf_string(conf, "username") or "",
    credential,
    tls, verify, server_name,
  }))
  local runtime_digest = digest(frame({
    "background-runtime-v3",
    transport_digest,
    tostring(validated.pool_size),
    tostring(validated.pool_backlog),
    tostring(validated.timeout_ms),
    tostring(validated.keepalive_ms),
    tostring(validated.topology_ttl),
    tostring(validated.max_redirects),
  }))
  return {
    transport_digest = transport_digest,
    runtime_digest = runtime_digest,
  }
end

return _M
