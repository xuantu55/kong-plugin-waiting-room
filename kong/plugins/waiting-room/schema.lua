local typedefs = require "kong.db.schema.typedefs"
local null = ngx.null

local PREFIX_PAT, QUEUE_PAT = "^[%w_.:-]+$", "^[%w_.-]+$"
local SENTINEL_FIELDS = { "sentinel_master", "sentinel_username", "sentinel_password" }

local function nodes_len(nodes)
  return (not nodes or nodes == null) and 0 or #nodes
end

-- Three Redis modes: same cross-field rules as backend-guard.
local function redis_validate(r)
  if r.mode ~= "sentinel" then
    for _, k in ipairs(SENTINEL_FIELDS) do
      if r[k] and r[k] ~= null then return nil, "redis " .. k .. " is only for sentinel mode" end
    end
    if nodes_len(r.sentinel_nodes) > 0 then return nil, "redis sentinel_nodes is only for sentinel mode" end
  end
  if r.mode == "standalone" then
    if not r.host or r.host == null then return nil, "redis host is required for standalone mode" end
    if nodes_len(r.cluster_nodes) > 0 then return nil, "redis cluster_nodes must not be set for standalone mode" end
  elseif r.mode == "cluster" then
    if nodes_len(r.cluster_nodes) < 1 then return nil, "redis cluster_nodes are required for cluster mode" end
    if r.host and r.host ~= null then return nil, "redis host must not be set for cluster mode" end
    if r.database ~= nil and r.database ~= null and r.database ~= 0 then
      return nil, "redis database must not be set for cluster mode"
    end
  elseif r.mode == "sentinel" then
    if not r.sentinel_master or r.sentinel_master == null then
      return nil, "redis sentinel_master is required for sentinel mode"
    end
    if nodes_len(r.sentinel_nodes) < 1 then return nil, "redis sentinel_nodes are required for sentinel mode" end
    if (r.host and r.host ~= null) or nodes_len(r.cluster_nodes) > 0 then
      return nil, "redis host and cluster_nodes must not be set for sentinel mode"
    end
  end
  return true
end

local redis_record = {
  type = "record", required = false,
  fields = {
    { mode = { type = "string", required = true, one_of = { "standalone", "cluster", "sentinel" } } },
    { host = typedefs.host }, { port = typedefs.port({ required = true, default = 6379 }) },
    { database = { type = "integer", required = true, default = 0 } },
    { cluster_nodes = { type = "array", elements = { type = "record", fields = {
          { host = typedefs.host({ required = true }) }, { port = typedefs.port({ required = true }) },
        } } } },
    { sentinel_master = { type = "string", len_min = 1 } },
    { sentinel_nodes = { type = "array", elements = { type = "record", fields = {
          { host = typedefs.host({ required = true }) }, { port = typedefs.port({ required = true, default = 26379 }) },
        } } } },
    { sentinel_username = { type = "string", encrypted = true, referenceable = true } },
    { sentinel_password = { type = "string", encrypted = true, referenceable = true, len_min = 0 } },
    { username = { type = "string", encrypted = true, referenceable = true } },
    { password = { type = "string", encrypted = true, referenceable = true, len_min = 0 } },
    { ssl = { type = "boolean", required = true, default = false } }, { ssl_verify = { type = "boolean", required = true, default = true } },
    { server_name = typedefs.sni({ required = false }) },
    { timeout = { type = "integer", required = true, default = 500, between = { 50, 1000 } } },
    { key_prefix = { type = "string", required = true, default = "waiting-room", len_min = 1, len_max = 64, match = PREFIX_PAT } },
  },
  custom_validator = redis_validate,
}

local function signing_keys_validate(keys)
  if not keys or keys == null or #keys < 1 then return nil, "at least one signing_keys entry is required" end
  local seen = {}
  for _, item in ipairs(keys) do
    if not item.id or item.id == "" then return nil, "signing_keys id is required" end
    if seen[item.id] then return nil, "signing_keys must not contain duplicate ids" end
    seen[item.id] = true
    local sec = item.secret
    if not sec or sec == null or (not sec:match("^{vault://.+}$") and #sec < 32) then
      return nil, "signing_keys secret must be at least 32 bytes"
    end
  end
  return true
end

local function role_validate(cfg)
  if cfg.role == "queue_endpoint" then
    if cfg.redis == nil or cfg.redis == null then return nil, "redis is required when role is queue_endpoint" end
    if cfg.admit_rate == nil or cfg.admit_rate == null then return nil, "admit_rate is required when role is queue_endpoint" end
    if cfg.pass_ttl < cfg.claim_window + 10 then return nil, "pass_ttl must be at least claim_window + 10 seconds" end
  elseif cfg.role == "pass_check" and cfg.redis ~= nil and cfg.redis ~= null then
    return nil, "redis must not be set when role is pass_check"
  end
  return true
end

-- A field with a default is required, so a null in a config file never reaches the code that counts with it.
return {
  name = "waiting-room",
  fields = {
    { consumer = typedefs.no_consumer },
    { protocols = { type = "set", required = true, default = { "http", "https" },
        elements = { type = "string", one_of = { "http", "https" } } } },
    { config = {
        type = "record",
        fields = {
          { role = { type = "string", required = true, one_of = { "queue_endpoint", "pass_check" } } },
          { queue = { type = "string", required = true, len_min = 1, len_max = 64, match = QUEUE_PAT } },
          { identity = { type = "record", required = true, fields = {
                { source = { type = "string", required = true,
                    one_of = { "consumer", "credential", "jwt_claim", "header" } } },
                { name = { type = "string" } },
              } } },
          { signing_keys = { type = "array", required = true, custom_validator = signing_keys_validate,
              elements = { type = "record", fields = {
                { id = { type = "string", required = true, len_min = 1 } },
                { secret = { type = "string", required = true, encrypted = true, referenceable = true } },
              } } } },
          { enforce = { type = "boolean", required = true, default = true } },
          { admit_rate = { type = "number", between = { 0, 10000 } } },
          { max_queue = { type = "integer", required = true, default = 100000, gt = 0 } },
          { claim_window = { type = "integer", required = true, default = 120, between = { 30, 600 } } },
          { ticket_ttl = { type = "integer", required = true, default = 14400, between = { 600, 86400 } } },
          { pass_ttl = { type = "integer", required = true, default = 600, between = { 30, 86400 } } },
          { redis = redis_record },
        },
        entity_checks = {
          { custom_entity_check = {
              field_sources = { "role", "redis", "admit_rate", "claim_window", "pass_ttl" },
              fn = role_validate,
            } },
          { conditional = { if_field = "identity.source", if_match = { one_of = { "jwt_claim", "header" } },
              then_field = "identity.name", then_match = { required = true, len_min = 1 } } },
        },
      } },
  },
}
