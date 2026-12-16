-- Self-contained V5 Redis topology schema contracts.
--
-- Run from the plugin directory with:
--   docker run --rm --entrypoint sh -v "$PWD:/work" -w /work \
--     kong:3.9.1 -lc 'luajit tests/schema_v5_cluster_contract.lua'

_G.ngx = {
  null = {},
}

package.loaded["kong.tools.redis.schema"] = {
  config_schema = {
    type = "record",
    description = "Redis configuration",
    fields = {
      { host = { type = "string" } },
      { port = { type = "integer", default = 6379 } },
      { timeout = { type = "integer", default = 2000, between = { 1, 60000 } } },
      { username = { type = "string", referenceable = true } },
      { password = { type = "string", encrypted = true, referenceable = true, len_min = 0 } },
      { database = { type = "integer", default = 0 } },
      { ssl = { type = "boolean", default = false } },
      { ssl_verify = { type = "boolean", default = false } },
      { server_name = { type = "string" } },
    },
  },
}

package.loaded["kong.db.schema.typedefs"] = {
  no_consumer = {},
  protocols_http = {},
}

local schema = assert(loadfile("kong/plugins/waiting-room/schema.lua"))()

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function assert_true(value, message)
  if not value then
    error(message or "expected true", 2)
  end
end

local function assert_contains(value, expected, message)
  if type(value) ~= "string" or not value:find(expected, 1, true) then
    error((message or "substring missing") .. ": expected substring=" .. expected
      .. " actual=" .. tostring(value), 2)
  end
end

local function config_definition()
  for _, field in ipairs(schema.fields or {}) do
    if field.config then
      return field.config
    end
  end
  error("config schema not found")
end

local config_schema = config_definition()
local validate_config = assert(config_schema.custom_validator)

local function has_config_field(name)
  for _, field in ipairs(config_schema.fields or {}) do
    if field[name] then
      return true
    end
  end
  return false
end

local function config_field(name)
  for _, field in ipairs(config_schema.fields or {}) do
    if field[name] then
      return field[name]
    end
  end
  error("config field not found: " .. name)
end

local function redis_record()
  return config_field("redis")
end

local function redis_subfield(name)
  for _, field in ipairs(redis_record().fields or {}) do
    if field[name] then
      return field[name]
    end
  end
  error("redis subfield not found: " .. name)
end

local function shorthand_entry(name)
  for _, entry in ipairs(config_schema.shorthand_fields or {}) do
    if entry[name] then
      return entry[name]
    end
  end
  error("shorthand not found: " .. name)
end

local TOKEN = "explicit-queue-token-secret"

local function with_redis(overrides, top)
  top = top or {}
  local redis = { mode = "standalone", host = "redis" }
  if overrides then
    for k, v in pairs(overrides) do redis[k] = v end
  end
  top.redis = redis
  top.strategy = top.strategy or "redis"
  top.wait_mode = top.wait_mode or "polling"
  top.queue_token_secret = top.queue_token_secret or TOKEN
  return top
end

local nest_redis_config = assert(loadfile("tests/support/nest_redis_config.lua"))()

local function assert_valid(config, message)
  nest_redis_config(config)
  local ok, err = validate_config(config)
  if not ok then
    error((message or "config should be valid") .. ": " .. tostring(err), 2)
  end
end

local function assert_invalid(config, expected_error, message)
  nest_redis_config(config)
  local ok, err = validate_config(config)
  assert_equal(ok, nil, message or "config should be invalid")
  assert_contains(err, expected_error, message or "validation error")
end

-- Topology stays standalone by default. Polling requires an explicit signing
-- secret (`queue_token_keys` or `queue_token_secret`) in every Redis mode.
local mode = redis_subfield("mode")
assert_equal(mode.type, "string", "redis.mode type")
assert_equal(mode.default, "standalone", "redis.mode default")
assert_equal(mode.one_of[1], "standalone", "redis.mode standalone option")
assert_equal(mode.one_of[2], "cluster", "redis.mode cluster option")
assert_equal(redis_subfield("host").default, nil, "redis.host default unchanged")
assert_equal(config_field("fail_policy").default, "fail_closed", "V5 fails closed by default")
assert_equal(redis_subfield("password").default, nil, "V5 has no Redis credential default")
assert_equal(config_field("queue_token_secret").default, nil,
  "schema has no built-in signing secret default")
assert_equal(config_field("queue_token_accept_legacy").default, false,
  "legacy wr2 tokens are off by default")
assert_equal(config_field("polling_idle_timeout").default, 210,
  "polling default preserves the bounded Redis recovery window")

-- A leaked slot (worker crash, abandoned release) must
-- come back fast; renewal keeps long requests alive.
assert_equal(config_field("lease_ttl").default, 30, "lease_ttl default")
assert_contains(config_field("lease_ttl").description, "renewed",
  "lease_ttl description explains renewal")

-- The release queue always retries until lease expiry;
-- the old retry knobs are accepted as deprecated no-ops until 2.0.
for _, name in ipairs({ "release_retry_enabled", "release_retry_attempts",
    "release_retry_initial_delay", "release_retry_max_delay" }) do
  assert_contains(config_field(name).description, "Deprecated",
    name .. " is marked deprecated")
  assert_contains(config_field(name).description, "no effect",
    name .. " is a no-op")
end
local capacity_group = config_field("capacity_group")
assert_equal(capacity_group.len_min, 1, "capacity group minimum length")
assert_equal(capacity_group.len_max, 128, "capacity group maximum length")

assert_valid({
  strategy = "redis",
  redis_host = "redis",
  redis_password = "explicit-standalone-password",
  wait_mode = "polling",
  queue_token_secret = "explicit-queue-token-secret",
}, "legacy config without redis_mode")

assert_valid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  redis_password = "explicit-standalone-password",
  redis_database = 2,
  wait_mode = "polling",
  fail_policy = "fail_open",
  queue_token_secret = "explicit-queue-token-secret",
}, "explicit standalone retains SELECT/fail-open compatibility")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
}, "redis.host is required", "standalone requires host")

assert_valid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_secret = "explicit-queue-token-secret",
}, "standalone no-auth Redis remains compatible")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
}, "queue_token_secret is required", "standalone polling requires an explicit signing secret")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_secret = "",
}, "queue_token_secret must be at least 16 characters",
  "an explicit empty token secret never falls back silently")

assert_valid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  redis_password = "explicit-standalone-password",
  wait_mode = "polling",
  queue_token_secret = "explicit-queue-token-secret",
}, "safe standalone polling defaults validate with explicit secrets")

assert_valid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = {
    { id = "prod", secret = "explicit-queue-token-secret" },
    { id = "prev", secret = "previous-token-secret" },
  },
}, "standalone polling validates with queue_token_keys")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = {
    { id = "prod", secret = "explicit-queue-token-secret" },
  },
  queue_token_secret = "also-set-explicitly",
}, "cannot be set together", "queue_token_keys and queue_token_secret together")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = {
    { id = "dup", secret = "explicit-queue-token-secret" },
    { id = "dup", secret = "another-token-secret" },
  },
}, "duplicate id", "queue_token_keys rejects duplicate ids")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = {},
  queue_token_secret = "explicit-queue-token-secret",
}, "cannot be set together", "empty queue_token_keys still conflicts with legacy fields")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_previous_secret = "explicit-queue-token-secret",
}, "queue_token_previous_secret requires", "previous secret without current secret is rejected")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = {
    { id = "bad id", secret = "explicit-queue-token-secret" },
  },
}, ".id must be", "malformed queue_token_keys id rejected")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = {
    { id = "short", secret = "fifteen-chars!" },
  },
}, "at least 16 characters", "1..15 character list secret rejected")

local many_keys = {}
for index = 1, 9 do
  many_keys[index] = {
    id = "k" .. index,
    secret = string.format("explicit-queue-token-secret-%02d", index),
  }
end
assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = many_keys,
}, "at most 8 entries", "more than eight queue_token_keys rejected")

assert_valid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_keys = {
    { id = "vault", secret = "{vault://env/x}" },
  },
}, "vault-backed queue_token_keys secret accepted at schema time")

assert_valid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  queue_token_secret = "{vault://env/queue-token-secret}",
}, "vault-backed legacy queue_token_secret accepted at schema time")

local keys_field = config_field("queue_token_keys")
local secret_field = keys_field.elements.fields[2].secret
assert_equal(secret_field.referenceable, true, "queue token key secret is referenceable")
assert_equal(secret_field.encrypted, true, "queue token key secret is encrypted")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
}, "may only be set", "seeds never implicitly enable Cluster")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  redis_password = "explicit-standalone-password",
  capacity_group = "shared-service",
  wait_mode = "polling",
}, "may only be set", "capacity group cannot be silently ignored by standalone")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  capacity_group = "invalid group",
}, "must be 1..128 characters", "capacity group syntax is deterministic")

-- The old data path and the local strategy are gone; the enums keep a
-- single value so existing configs load, and the removed knobs are not in
-- the schema at all.
local wait_mode_field = config_field("wait_mode")
assert_equal(#wait_mode_field.one_of, 1, "wait_mode has one option")
assert_equal(wait_mode_field.one_of[1], "polling", "wait_mode accepts only polling")
local strategy_field = config_field("strategy")
assert_equal(#strategy_field.one_of, 1, "strategy has one option")
assert_equal(strategy_field.one_of[1], "redis", "strategy accepts only redis")
-- The removed 3.2 fields are kept as deprecated no-ops; see the back-compat
-- block at the end of this file.

assert_valid({
  strategy = "redis",
  redis_mode = "standalone",
  redis_host = "redis",
  wait_mode = "polling",
  fail_policy = "fail_open",
  queue_token_secret = "explicit-queue-token-secret",
}, "standalone fail_open stays valid")

assert_invalid({
  strategy = "redis",
  redis_mode = "standalone",
  wait_mode = "polling",
}, "redis.host is required", "standalone without redis_host is rejected")

-- Verify the nested seed record surface and hard bounds.
local seeds = redis_subfield("cluster_nodes")
assert_equal(seeds.type, "array", "seed list type")
assert_equal(seeds.len_min, 1, "seed list minimum")
assert_equal(seeds.len_max, 32, "seed list maximum")
assert_equal(seeds.elements.type, "record", "seed element type")
assert_equal(seeds.elements.fields[1].ip.required, true, "seed host required")
assert_equal(seeds.elements.fields[2].port.default, 6379, "seed port default")
assert_equal(seeds.elements.fields[2].port.between[1], 1, "seed port minimum")
assert_equal(seeds.elements.fields[2].port.between[2], 65535, "seed port maximum")

local redirects = redis_subfield("cluster_max_redirections")
assert_equal(redirects.default, 5, "redirect default")
assert_equal(redirects.between[1], 1, "redirect minimum")
assert_equal(redirects.between[2], 16, "redirect maximum")

local topology_ttl = redis_subfield("cluster_topology_ttl")
assert_equal(topology_ttl.default, 60, "topology TTL default")
assert_equal(topology_ttl.between[1], 1, "topology TTL minimum")
assert_equal(topology_ttl.between[2], 300, "topology TTL maximum")

local redis_timeout = redis_subfield("timeout")
assert_equal(redis_timeout.between[1], 1, "Redis timeout minimum")
assert_equal(redis_timeout.between[2], 60000, "Redis timeout maximum")
local redis_pool_backlog = redis_subfield("keepalive_backlog")
assert_equal(redis_pool_backlog.default, 0, "Redis backlog auto default")
assert_equal(redis_pool_backlog.between[1], 0, "Redis backlog minimum")
assert_equal(redis_pool_backlog.between[2], 100000, "Redis backlog maximum")
local redis_keepalive_timeout = redis_subfield("keepalive_timeout")
assert_equal(redis_keepalive_timeout.between[1], 1,
  "Redis keepalive minimum")
assert_equal(redis_keepalive_timeout.between[2], 3600000,
  "Redis keepalive maximum")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
}, "must contain at least one node", "Cluster requires seeds")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = {
    { host = "REDIS-1" },
    { host = "redis-1", port = 6379 },
  },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
}, "duplicate endpoint", "seed dedup uses normalized host and default port")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = " redis-1", port = 6379 } },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
}, "must not contain control or surrounding whitespace", "seed host whitespace is rejected")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  redis_host = "redis-1",
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
}, "redis.host must not be set", "Cluster has one endpoint source of truth")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  redis_database = 1,
  wait_mode = "polling",
  fail_policy = "fail_closed",
}, "redis.database must be 0", "Cluster is DB0-only")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_open",
}, "requires fail_policy 'fail_closed'", "Cluster cannot fail open")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
}, "redis.password is required", "Cluster requires an explicit Redis secret")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
  redis_password = "explicit-cluster-password",
}, "queue_token_secret is required", "Cluster polling requires an explicit signing secret")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
  redis_password = "explicit-cluster-password",
  queue_token_secret = "explicit-cluster-token-secret",
  queue_timeout = 86401,
}, "queue_timeout must be at most 86400 seconds",
  "Cluster queue retention has a bounded registry horizon")

assert_invalid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
  redis_password = "explicit-cluster-password",
  queue_token_secret = "explicit-cluster-token-secret",
  lease_ttl = 86401,
}, "lease_ttl must be at most 86400 seconds",
  "Cluster lease retention has a bounded registry horizon")

-- Standalone runs on V7 too: the same bounded retention horizon,
-- so a schema-valid config always yields a V7 background descriptor.
for _, field in ipairs({ "queue_timeout", "lease_ttl" }) do
  assert_invalid({
    strategy = "redis",
    redis_mode = "standalone",
    redis_host = "redis",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    queue_token_secret = "explicit-queue-token-secret",
    [field] = 86401,
  }, field .. " must be at most 86400 seconds",
    "standalone " .. field .. " has the bounded retention horizon")
  assert_valid({
    strategy = "redis",
    redis_mode = "standalone",
    redis_host = "redis",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    queue_token_secret = "explicit-queue-token-secret",
    [field] = 86400,
  }, "standalone " .. field .. " ceiling is inclusive")
end

-- The exact rc2/rc3 runtime has the fixed-key Cluster transport enabled once
-- all topology, retention and explicit-secret contracts are satisfied.
assert_valid({
  strategy = "redis",
  redis_mode = "cluster",
  redis_cluster_seeds = {
    { host = "redis-1", port = 6379 },
    { host = "redis-2", port = 6379 },
    { host = "redis-3", port = 6379 },
  },
  redis_database = 0,
  wait_mode = "polling",
  fail_policy = "fail_closed",
  redis_password = "explicit-cluster-password",
  queue_token_secret = "explicit-cluster-token-secret",
  queue_timeout = 86400,
  lease_ttl = 86400,
}, "Cluster retention ceiling is inclusive")

-- Back-compat for fields removed in 3.2: still accepted (deprecated no-ops
-- until 2.0) with their old types and ranges, so a config exported with
-- defaults loads unchanged; values that turned a removed feature on are
-- rejected with a clear message.
local REMOVED_DEFAULTS = {
  redis_blocking_pool_size = 0,
  queue_state_publish_enabled = true,
  grant_batch_size = 3,
  queue_token_pacing_enabled = false,
  queue_token_pacing_min_delay = 0.1,
  queue_token_pacing_max_delay = 0.25,
  queue_token_pacing_safety_margin = 0,
  payload_cache_enabled = false,
  payload_cache_include_sensitive_headers = false,
  payload_cache_redis_port = 6379,
  payload_cache_redis_database = 0,
  payload_cache_redis_timeout = 0,
  payload_cache_redis_pool_size = 0,
  payload_cache_redis_pool_backlog = 0,
  payload_cache_redis_keepalive_timeout = 0,
  payload_cache_max_size = 10485760,
  payload_cache_chunk_size = 131072,
  payload_cache_max_chunks = 512,
  payload_cache_metadata_max_size = 65536,
  payload_cache_refresh_interval = 30,
}
local REMOVED_NO_DEFAULT = {
  "payload_cache_header_allowlist", "payload_cache_header_denylist",
  "payload_cache_redis_host", "payload_cache_redis_username",
  "payload_cache_redis_password", "payload_cache_redis_ssl",
  "payload_cache_redis_ssl_verify", "payload_cache_redis_server_name",
}

local function base_standalone()
  return {
    strategy = "redis", redis_mode = "standalone", redis_host = "redis",
    wait_mode = "polling", fail_policy = "fail_open",
    queue_token_secret = "explicit-queue-token-secret",
  }
end

local old_full_default = base_standalone()
for name, default in pairs(REMOVED_DEFAULTS) do
  assert_true(has_config_field(name), name .. " must still be in the schema")
  local field = config_field(name)
  assert_equal(field.default, default, name .. " default")
  assert_true(type(field.deprecation) == "table", name .. " must carry a deprecation")
  assert_equal(field.deprecation.removal_in_version, "2.0", name .. " removal version")
  assert_equal(field.deprecation.old_default, default, name .. " old_default")
  assert_contains(field.deprecation.message, name, name .. " deprecation message")
  old_full_default[name] = default
end
for _, name in ipairs(REMOVED_NO_DEFAULT) do
  assert_true(has_config_field(name), name .. " must still be in the schema")
  local field = config_field(name)
  assert_true(type(field.deprecation) == "table", name .. " must carry a deprecation")
  assert_equal(field.deprecation.old_default, nil, name .. " has no old default")
end
assert_valid(old_full_default, "old full-default config loads unchanged")

-- Item 3.1: tunables are soft, so a pacing value no longer matters to the
-- stored meta. Every removed field gets the same "delete it" warning.
for _, name in ipairs({ "queue_token_pacing_enabled", "queue_token_pacing_min_delay",
    "queue_token_pacing_max_delay", "queue_token_pacing_safety_margin",
    "grant_batch_size" }) do
  local field = config_field(name)
  assert_contains(field.deprecation.message, "delete it from",
    name .. " warning says delete")
  assert_true(not field.deprecation.message:find("keep it unchanged", 1, true)
      and not field.deprecation.message:find("META_MISMATCH", 1, true),
    name .. " warning no longer says keep")
  assert_true(not tostring(field.description):find("digest", 1, true),
    name .. " description no longer mentions the digest")
end

-- Old ranges are kept.
assert_equal(config_field("grant_batch_size").between[2], 100, "grant_batch_size range")
assert_equal(config_field("payload_cache_chunk_size").between[1], 1024, "chunk size range")
assert_equal(config_field("queue_token_pacing_max_delay").between[2], 10.0, "pacing range")

-- Non-default values of ignorable fields stay accepted (and ignored).
local ignored = base_standalone()
ignored.grant_batch_size = 10
ignored.queue_state_publish_enabled = false
ignored.redis_blocking_pool_size = 50
ignored.queue_token_pacing_min_delay = 0.5
assert_valid(ignored, "non-default ignorable removed fields stay accepted")

-- Values that turned a removed feature on are rejected with a clear message.
local pacing = base_standalone()
pacing.queue_token_pacing_enabled = true
assert_invalid(pacing, "queue_token_pacing_enabled", "pacing on is rejected")
assert_invalid(pacing, "was removed", "pacing rejection says the feature was removed")
local payload = base_standalone()
payload.payload_cache_enabled = true
assert_invalid(payload, "payload_cache_enabled", "payload cache on is rejected")
assert_invalid(payload, "was removed", "payload rejection says the feature was removed")
assert_invalid({
  strategy = "redis", redis_mode = "cluster", redis_database = 0,
  redis_cluster_seeds = { { host = "redis-1", port = 6379 } },
  wait_mode = "polling", fail_policy = "fail_closed",
  redis_password = "explicit-cluster-password",
  queue_token_secret = "explicit-cluster-token-secret",
  payload_cache_enabled = true,
}, "payload_cache_enabled", "cluster payload cache on is rejected")

-- The capacity digest of the old full-default config is unchanged: the
-- removed pacing fields hash as their former defaults, present or not.
-- Plain luajit has no resty.openssl: stand in a digest that is equal exactly
-- when the hashed input is equal (the digest input is compared directly too).
if not pcall(require, "resty.openssl.digest") then
  local seen, count = {}, 0
  package.loaded["resty.openssl.digest"] = nil -- drop the failed-require marker
  package.preload["resty.openssl.digest"] = function()
    return { new = function()
      local input = ""
      return {
        update = function(_, value) input = input .. value; return true end,
        final = function()
          if not seen[input] then
            count = count + 1
            seen[input] = string.char(count) .. string.rep("\0", 31)
          end
          return seen[input]
        end,
      }
    end }
  end
end
_G.ngx.md5 = function() return string.rep("a", 32) end
local keys = assert(loadfile("kong/plugins/waiting-room/redis_v7_keys.lua"))()
assert_equal(keys.capacity_config_digest(old_full_default),
  keys.capacity_config_digest(base_standalone()), "digest of old full-default config")
assert_equal(keys.capacity_config_digest_input(old_full_default),
  keys.capacity_config_digest_input(base_standalone()), "digest input of old full-default config")

-- Phase 3.7: nested config.redis, deprecated flat shorthands, TLS observe.
local SHORTHAND_MAP = {
  { old = "redis_mode", value = "cluster", nested = "mode", expected = "cluster" },
  { old = "redis_host", value = "redis.internal", nested = "host", expected = "redis.internal" },
  { old = "redis_port", value = 6380, nested = "port", expected = 6380 },
  { old = "redis_username", value = "acl-user", nested = "username", expected = "acl-user" },
  { old = "redis_password", value = "sixteen-char-secret", nested = "password", expected = "sixteen-char-secret" },
  { old = "redis_database", value = 2, nested = "database", expected = 2 },
  { old = "redis_timeout", value = 1500, nested = "timeout", expected = 1500 },
  { old = "redis_pool_size", value = 64, nested = "keepalive_pool_size", expected = 64 },
  { old = "redis_pool_backlog", value = 8, nested = "keepalive_backlog", expected = 8 },
  { old = "redis_keepalive_timeout", value = 45000, nested = "keepalive_timeout", expected = 45000 },
  { old = "redis_ssl", value = true, nested = "ssl", expected = true },
  { old = "redis_ssl_verify", value = true, nested = "ssl_verify", expected = true },
  { old = "redis_server_name", value = "redis.tls", nested = "server_name", expected = "redis.tls" },
  { old = "redis_cluster_max_redirects", value = 8, nested = "cluster_max_redirections", expected = 8 },
  { old = "redis_cluster_topology_ttl", value = 90, nested = "cluster_topology_ttl", expected = 90 },
  { old = "redis_circuit_breaker_enabled", value = false, nested = "circuit_breaker_enabled", expected = false },
  { old = "redis_circuit_breaker_error_threshold", value = 9, nested = "circuit_breaker_error_threshold", expected = 9 },
  { old = "redis_circuit_breaker_window", value = 15, nested = "circuit_breaker_window", expected = 15 },
  { old = "redis_circuit_breaker_open_ttl", value = 3, nested = "circuit_breaker_open_ttl", expected = 3 },
}
for _, case in ipairs(SHORTHAND_MAP) do
  local entry = shorthand_entry(case.old)
  assert_true(type(entry.type) == "string", case.old .. " shorthand type")
  assert_contains(entry.deprecation.message, "config." .. case.old,
    case.old .. " deprecation mentions flat name")
  assert_contains(entry.deprecation.message, "config.redis." .. case.nested,
    case.old .. " deprecation mentions nested name")
  assert_equal(entry.deprecation.removal_in_version, "2.0", case.old .. " removal version")
  local mapped = entry.func(case.value)
  assert_equal(mapped.redis[case.nested], case.expected, case.old .. " shorthand maps value")
end
local seeds_shorthand = shorthand_entry("redis_cluster_seeds")
local seed_mapped = seeds_shorthand.func({
  { host = "node-a", port = 6379 },
  { host = "node-b", port = 6380 },
})
assert_equal(seed_mapped.redis.cluster_nodes[1].ip, "node-a", "seed host maps to ip")
assert_equal(seed_mapped.redis.cluster_nodes[2].port, 6380, "seed port preserved")

assert_equal(redis_subfield("mode").default, "standalone", "empty redis inherits mode default")
assert_equal(redis_subfield("port").default, 6379, "empty redis inherits port default")
assert_equal(redis_subfield("timeout").default, 2000, "empty redis inherits timeout default")
assert_equal(redis_subfield("keepalive_pool_size").default, 100, "pool default on nested record")

assert_valid(with_redis({}, { fail_policy = "fail_open" }), "empty redis block with host default path")

local PRODUCTION_LUA = {
  "background_coordinator.lua", "handler.lua", "helpers.lua", "lease_renewal.lua",
  "metrics.lua", "queue_token.lua", "redis_access.lua", "redis_circuit.lua",
  "redis_identity.lua", "redis_transport.lua", "redis_v7_keys.lua", "release_queue.lua",
  "response.lua", "slot_registry.lua", "storage_redis_v7.lua", "storage_redis_scripts_v7.lua",
}
local DEPRECATED_FLAT_REDIS_KEYS = {
  "redis_mode", "redis_host", "redis_port", "redis_username", "redis_password",
  "redis_database", "redis_timeout", "redis_pool_size", "redis_pool_backlog",
  "redis_keepalive_timeout", "redis_ssl", "redis_ssl_verify", "redis_server_name",
  "redis_cluster_seeds", "redis_cluster_max_redirects", "redis_cluster_topology_ttl",
  "redis_circuit_breaker_enabled", "redis_circuit_breaker_error_threshold",
  "redis_circuit_breaker_window", "redis_circuit_breaker_open_ttl",
}

local function flat_redis_reference(content)
  for line in content:gmatch("[^\n]+") do
    if line:match("conf%.redis_") and not line:match("conf%.redis_v7_") then
      return line
    end
    if line:match("config%.redis_") and not line:match("config%.redis_v7_") then
      return line
    end
  end
  return nil
end

local function quoted_flat_redis_key(content)
  for _, name in ipairs(DEPRECATED_FLAT_REDIS_KEYS) do
    if content:find('"' .. name .. '"', 1, true)
        or content:find("'" .. name .. "'", 1, true) then
      return name
    end
  end
  return nil
end

for _, file in ipairs(PRODUCTION_LUA) do
  local content = assert(io.open("kong/plugins/waiting-room/" .. file, "rb")):read("*a")
  local violation = flat_redis_reference(content)
  assert_true(violation == nil,
    "flat redis config reference in " .. file .. ": " .. tostring(violation))
  local quoted = quoted_flat_redis_key(content)
  assert_true(quoted == nil,
    "deprecated flat redis string key in " .. file .. ": " .. tostring(quoted))
end

assert_true(true, "schema contracts completed")
io.stdout:write("schema_v5_cluster_contract: PASS\n")
