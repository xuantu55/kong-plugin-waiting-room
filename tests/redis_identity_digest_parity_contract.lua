-- Fix round 1: cluster identity digests must match the pre-nested flat algorithm.

local digests = {}
local seq = 0
local function fake_md5(value)
  value = tostring(value)
  local cached = digests[value]
  if cached then return cached end
  seq = seq + 1
  cached = string.format("%032x", seq)
  digests[value] = cached
  return cached
end

_G.ngx = { null = {}, md5 = fake_md5 }

local nest_redis_config = assert(loadfile("tests/support/nest_redis_config.lua"))()
local base_identity = assert(loadfile("tests/support/base_redis_identity_digest.lua"))()
local nested_identity = assert(loadfile("kong/plugins/waiting-room/redis_identity.lua"))()

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function flat_cluster_fixture()
  return {
    redis_mode = "cluster",
    redis_password = "sixteen-char-secret",
    redis_username = "acl-transport-user",
    redis_ssl = true,
    redis_ssl_verify = true,
    redis_server_name = "redis.tls.example",
    redis_timeout = 1500,
    redis_pool_size = 64,
    redis_pool_backlog = 8,
    redis_keepalive_timeout = 45000,
    redis_cluster_max_redirects = 8,
    redis_cluster_topology_ttl = 90,
    redis_cluster_seeds = {
      { host = "node-a.internal", port = 6379 },
      { host = "node-b.internal", port = 6380 },
    },
  }
end

local function flat_standalone_fixture()
  return {
    redis_mode = "standalone",
    redis_host = "redis.internal",
    redis_port = 6381,
    redis_database = 2,
    redis_password = "sixteen-char-secret",
    redis_username = "acl-standalone-user",
    redis_ssl = true,
    redis_ssl_verify = true,
    redis_server_name = "redis.tls.example",
    redis_timeout = 1500,
    redis_pool_size = 64,
    redis_pool_backlog = 8,
    redis_keepalive_timeout = 45000,
  }
end

local function assert_digest_parity(flat, label_prefix)
  local nested = {
    strategy = "redis",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    queue_token_secret = "sixteen-char-token-secret",
  }
  for key, value in pairs(flat) do nested[key] = value end
  nested = nest_redis_config(nested)

  local flat_validated = assert(base_identity.validate(flat, true), label_prefix .. " flat validate")
  local nested_validated = assert(nested_identity.validate(nested, true), label_prefix .. " nested validate")

  assert_equal(nested_identity.cache_key(nested, nested_validated),
    base_identity.cache_key(flat, flat_validated), label_prefix .. " cache_key")
  assert_equal(nested_identity.client_key(nested, nested_validated),
    base_identity.client_key(flat, flat_validated), label_prefix .. " client_key")

  local flat_bg = assert(base_identity.background_identity(flat), label_prefix .. " flat background")
  local nested_bg = assert(nested_identity.background_identity(nested), label_prefix .. " nested background")
  assert_equal(nested_bg.transport_digest, flat_bg.transport_digest,
    label_prefix .. " background transport_digest")
  assert_equal(nested_bg.runtime_digest, flat_bg.runtime_digest,
    label_prefix .. " background runtime_digest")
end

assert_digest_parity(flat_cluster_fixture(), "cluster")
assert_digest_parity(flat_standalone_fixture(), "standalone")

io.stdout:write("redis_identity_digest_parity_contract: PASS\n")