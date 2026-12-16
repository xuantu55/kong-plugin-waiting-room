-- Self-contained V7 Redis Cluster key-contract checks.
--
-- Run from the plugin directory with host Lua (includes the Python keyslot
-- cross-check):
--   WR_REQUIRE_PYTHON_KEYSLOT=1 lua tests/redis_cluster_key_contract.lua
--
-- Run against Kong's LuaJIT runtime:
--   docker run --rm --entrypoint sh -v "$PWD:/work" -w /work \
--     kong:3.9.1 -lc 'luajit tests/redis_cluster_key_contract.lua'

local md5_by_input = {}
local md5_input_count = {}
local next_md5 = 0

local function fake_md5(value)
  value = tostring(value)
  md5_input_count[value] = (md5_input_count[value] or 0) + 1
  if not md5_by_input[value] then
    next_md5 = next_md5 + 1
    local hex = string.format("%x", next_md5)
    md5_by_input[value] = string.rep("0", 32 - #hex) .. hex
  end
  return md5_by_input[value]
end

local has_real_sha256 = pcall(require, "resty.openssl.digest")
if not has_real_sha256 then
  local sha_by_input = {}
  local sha_input_count = 0
  package.preload["resty.openssl.digest"] = function()
    return {
      new = function(algorithm)
        assert(algorithm == "sha256")
        local input = ""
        return {
          update = function(_, value)
            input = input .. value
            return true
          end,
          final = function()
            if not sha_by_input[input] then
              sha_input_count = sha_input_count + 1
              local prefix = string.format("%08x", sha_input_count)
              sha_by_input[input] = prefix .. string.rep("0", 56)
            end
            local hex = sha_by_input[input]
            return (hex:gsub("..", function(byte)
              return string.char(tonumber(byte, 16))
            end))
          end,
        }
      end,
    }
  end
end

_G.ngx = {
  null = {},
  md5 = fake_md5,
}

local keys_v7 = assert(loadfile("kong/plugins/waiting-room/redis_v7_keys.lua"))()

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

local function assert_error(value, err, expected, message)
  assert_equal(value, nil, message or "expected failure")
  assert_contains(err, expected, message or "expected error")
end

local function table_size(value)
  local count = 0
  for _ in pairs(value) do
    count = count + 1
  end
  return count
end

assert_equal(keys_v7.VERSION, "7.0.0", "module version")
assert_equal(keys_v7.LAYOUT_VERSION, 7, "layout version")
assert_equal(keys_v7.CONTRACT, "polling-mvp-1", "contract name")

-- Capacity group syntax is exact, ASCII, case-sensitive, and never normalized.
assert_true(keys_v7.validate_capacity_group("a"), "minimum capacity group")
assert_true(keys_v7.validate_capacity_group(string.rep("A", 128)),
  "maximum capacity group")
assert_true(keys_v7.validate_capacity_group("Group_01.prod-blue"),
  "valid capacity group alphabet")

for _, invalid_group in ipairs({
  "",
  string.rep("a", 129),
  "has space",
  "has/slash",
  "has:colon",
  "has{brace}",
  " leading",
  "trailing ",
  "line\nbreak",
}) do
  local ok, err = keys_v7.validate_capacity_group(invalid_group)
  assert_error(ok, err, "capacity_group must be 1..128", "invalid capacity group")
end
do
  local ok, err = keys_v7.validate_capacity_group(123)
  assert_error(ok, err, "capacity_group must be 1..128", "non-string capacity group")
end

-- Owner MD5 preimages are contract data, not implementation choices.
local route_key = "route-A:service-A"
local route_owner = assert(keys_v7.owner(route_key))
assert_equal(route_owner.kind, "route", "route owner kind")
assert_equal(route_owner.tag, fake_md5("route:" .. route_key), "route owner tag")
assert_equal(#route_owner.digest, 64, "route owner metadata digest length")
assert_true(route_owner.digest ~= route_owner.tag,
  "metadata owner digest is independent of the Cluster slot tag")
if has_real_sha256 then
  assert_equal(route_owner.digest,
    "5c92e0d211bd799655de65a9b46e38514132a8d5b6290aa2fe8b89afa13d7362",
    "route owner SHA-256 contract vector")
end
assert_true((md5_input_count["route:" .. route_key] or 0) >= 1,
  "route MD5 preimage used")

local route_owner_again = assert(keys_v7.owner(route_key, ngx.null))
assert_equal(route_owner_again.tag, route_owner.tag, "ngx.null means no capacity group")

local group_owner = assert(keys_v7.owner(nil, "Group-A"))
assert_equal(group_owner.kind, "capacity_group", "group owner kind")
assert_equal(group_owner.tag, fake_md5("capacity-group:Group-A"), "group owner tag")
assert_true((md5_input_count["capacity-group:Group-A"] or 0) >= 1,
  "capacity-group MD5 preimage used")

local lower_group_owner = assert(keys_v7.owner(nil, "group-a"))
assert_true(lower_group_owner.tag ~= group_owner.tag, "capacity group is case-sensitive")
assert_true(lower_group_owner.digest ~= group_owner.digest,
  "metadata owner digest is case-sensitive")
if has_real_sha256 then
  assert_equal(group_owner.digest,
    "8ac9b89046c3150afb06314382481239f5c35303754775e1a4685e79600ac18f",
    "capacity-group owner SHA-256 contract vector")
end

do
  local owner, err = keys_v7.owner(nil, nil)
  assert_error(owner, err, "route_key must be a non-empty string", "missing route owner")
end

-- The registry contains only fixed keys with immutable Redis types. Poll claim
-- identities remain HASH/ZSET members and never become dynamic Redis keys.
local expected_specs = {
  { "meta", "hash" },
  { "queue", "zset" },
  { "leases", "zset" },
  { "poll_times", "zset" },
  { "eta", "hash" },
  { "claims", "hash" },
  { "claim_expiries", "zset" },
}
local specs = keys_v7.key_specs()
assert_equal(#specs, #expected_specs, "fixed key count")
for i, expected in ipairs(expected_specs) do
  assert_equal(specs[i].suffix, expected[1], "fixed suffix " .. i)
  assert_equal(specs[i].redis_type, expected[2], "fixed type " .. expected[1])
end

-- Returned descriptions are copies; consumers cannot mutate the registry.
specs[1].suffix = "tampered"
assert_equal(keys_v7.key_specs()[1].suffix, "meta", "key specs are defensive copies")

local fixed_types = keys_v7.fixed_key_types()
assert_equal(table_size(fixed_types), 7, "fixed type map size")
for _, expected in ipairs(expected_specs) do
  assert_equal(fixed_types[expected[1]], expected[2], "type map " .. expected[1])
end

local route_keys, built_route_owner = assert(keys_v7.keys(route_key))
assert_equal(built_route_owner.tag, route_owner.tag, "keys return their route owner")
assert_equal(table_size(route_keys), 7, "route key registry size")
local route_base = "wr:v7:{" .. route_owner.tag .. "}"
for _, expected in ipairs(expected_specs) do
  local suffix = expected[1]
  assert_equal(route_keys[suffix], route_base .. ":" .. suffix,
    "canonical route key " .. suffix)
  assert_true(not route_keys[suffix]:find(route_key, 1, true),
    "raw route is absent from Redis key")
end

local group_keys, built_group_owner = assert(keys_v7.keys(route_key, "Group-A"))
assert_equal(built_group_owner.tag, group_owner.tag, "keys return their group owner")
assert_equal(table_size(group_keys), 7, "group key registry size")
local group_base = "wr:v7:{" .. group_owner.tag .. "}"
for _, expected in ipairs(expected_specs) do
  local suffix = expected[1]
  assert_equal(group_keys[suffix], group_base .. ":" .. suffix,
    "canonical group key " .. suffix)
  assert_true(not group_keys[suffix]:find("Group-A", 1, true),
    "raw capacity group is absent from Redis key")
end

for _, forbidden in ipairs({ "pending", "granted", "signals", "heartbeat", "disabled" }) do
  for _, key in pairs(group_keys) do
    assert_true(not key:find(forbidden, 1, true), "legacy/dynamic suffix excluded: " .. forbidden)
  end
end

do
  local built, err = keys_v7.keys_for_owner_tag(string.rep("A", 32))
  assert_error(built, err, "lowercase 32-character", "uppercase tag is non-canonical")
end

-- Queue, lease, and claim members remain dynamic values, but are opaque and
-- route-bound.
local identity = "consumer:alice"
local queue_member = assert(keys_v7.queue_member(route_key, identity))
local queue_member_again = assert(keys_v7.queue_member(route_key, identity))
local other_route_member = assert(keys_v7.queue_member("route-B:service-A", identity))
local lease_member = assert(keys_v7.lease_member(route_key, identity))
local claim_member = assert(keys_v7.claim_member(route_key, identity))
assert_equal(queue_member_again, queue_member, "queue member is deterministic")
assert_true(queue_member ~= other_route_member, "queue member is route-bound")
assert_true(queue_member ~= lease_member, "queue and lease domains are separated")
assert_true(claim_member ~= queue_member and claim_member ~= lease_member,
  "claim member uses a separate domain")
assert_true(queue_member:match("^q:[0-9a-f]+:[0-9a-f]+$") ~= nil,
  "queue member is opaque")
assert_true(lease_member:match("^l:[0-9a-f]+:[0-9a-f]+$") ~= nil,
  "lease member is opaque")
assert_true(claim_member:match("^c:[0-9a-f]+:[0-9a-f]+$") ~= nil,
  "claim member is opaque")
assert_true(not queue_member:find(route_key, 1, true), "member hides raw route")
assert_true(not queue_member:find(identity, 1, true), "member hides raw identity")

do
  local member, err = keys_v7.route_bound_member(route_key, "signal", "id")
  assert_error(member, err, "member_kind must be 'queue', 'lease', or 'claim'",
    "invalid member kind")
  member, err = keys_v7.queue_member(route_key, "")
  assert_error(member, err, "member value must be a non-empty string", "empty member")
end

-- Capacity config serialization is ordered, default-aware, and secret-free.
local default_input = assert(keys_v7.capacity_config_digest_input({}))
local explicit_default_input = assert(keys_v7.capacity_config_digest_input({
  limit = 100,
  lease_ttl = 30,
  queue_max_size = 1000,
  queue_timeout = 120,
  polling_idle_timeout = 210,
  cleanup_batch = 100,
  fifo_mode = "relaxed",
  claim_window = 0,
  unique_by = ngx.null,
  header_name = ngx.null,
  queue_token_ttl = 0,
  queue_token_max_length = 4096,
  enable_adaptive_eta = true,
  adaptive_eta_shared_redis_enabled = true,
  adaptive_eta_ewma_alpha = 0.2,
  adaptive_eta_sample_ttl = 30,
  adaptive_eta_cache_ttl = 2,
  eta_fallback_slot_seconds = ngx.null,
  retry_after = 2,
  poll_hint_idle_safety_margin = 0.5,
  enable_adaptive_retry_after = true,
  adaptive_retry_after_min = 0.5,
  adaptive_retry_after_max = 3,
  adaptive_retry_after_factor = 0.4,
  adaptive_retry_after_jitter = 0,
  queue_token_pacing_enabled = false,
  queue_token_pacing_min_delay = 0.1,
  queue_token_pacing_max_delay = 0.25,
  queue_token_pacing_safety_margin = 0,
}))
assert_equal(explicit_default_input, default_input, "omitted and explicit defaults match")

local reordered_input = assert(keys_v7.capacity_config_digest_input({
  claim_window = 0,
  fifo_mode = "relaxed",
  limit = 100,
}))
assert_equal(reordered_input, default_input, "Lua table order does not affect digest input")

local secret_input = assert(keys_v7.capacity_config_digest_input({
  redis_password = "do-not-hash-this-secret",
  queue_token_secret = "also-not-a-capacity-field",
}))
assert_equal(secret_input, default_input, "unrelated and secret fields are excluded")
assert_true(not secret_input:find("do-not-hash", 1, true), "digest input contains no Redis secret")

local changed_input = assert(keys_v7.capacity_config_digest_input({ limit = 101 }))
assert_true(changed_input ~= default_input, "capacity change alters digest input")
assert_true(assert(keys_v7.capacity_config_digest({ limit = 101 }))
  ~= assert(keys_v7.capacity_config_digest({ limit = 100 })),
  "capacity change alters digest")
assert_equal(#assert(keys_v7.capacity_config_digest({})), 64,
  "capacity config uses SHA-256")
for _, fairness_change in ipairs({
  { cleanup_batch = 101 },
  { adaptive_eta_ewma_alpha = 0.3 },
  { queue_token_ttl = 121 },
  { queue_token_max_length = 2048 },
  { queue_token_pacing_enabled = true },
  { retry_after = 3 },
}) do
  assert_true(assert(keys_v7.capacity_config_digest(fairness_change))
    ~= assert(keys_v7.capacity_config_digest({})),
    "fairness/shared-writer change alters digest")
end

local expected_capacity_fields = {
  "limit",
  "lease_ttl",
  "queue_max_size",
  "queue_timeout",
  "polling_idle_timeout",
  "cleanup_batch",
  "fifo_mode",
  "claim_window",
  "unique_by",
  "header_name",
  "queue_token_ttl",
  "queue_token_max_length",
  "enable_adaptive_eta",
  "adaptive_eta_shared_redis_enabled",
  "adaptive_eta_ewma_alpha",
  "adaptive_eta_sample_ttl",
  "adaptive_eta_cache_ttl",
  "eta_fallback_slot_seconds",
  "retry_after",
  "poll_hint_idle_safety_margin",
  "enable_adaptive_retry_after",
  "adaptive_retry_after_min",
  "adaptive_retry_after_max",
  "adaptive_retry_after_factor",
  "adaptive_retry_after_jitter",
  "queue_token_pacing_enabled",
  "queue_token_pacing_min_delay",
  "queue_token_pacing_max_delay",
  "queue_token_pacing_safety_margin",
}
local capacity_fields = keys_v7.capacity_config_fields()
assert_equal(#capacity_fields, #expected_capacity_fields, "capacity digest field count")
for i, name in ipairs(expected_capacity_fields) do
  assert_equal(capacity_fields[i], name, "capacity digest field order " .. i)
end

do
  local input, err = keys_v7.capacity_config_digest_input("not-a-table")
  assert_error(input, err, "capacity config must be a table", "config type")
  input, err = keys_v7.capacity_config_digest_input({ limit = {} })
  assert_error(input, err, "field 'limit' value must be", "capacity field type")
  input, err = keys_v7.capacity_config_digest_input({ polling_idle_timeout = 0 / 0 })
  assert_error(input, err, "number must be finite", "non-finite capacity field")
end

local identity_meta, identity_owner = assert(keys_v7.meta_identity(
  route_key, "Group-A", { limit = 42 }))
assert_equal(identity_owner.tag, group_owner.tag, "metadata owner")
assert_equal(identity_meta.layout_version, "7", "metadata layout")
assert_equal(identity_meta.contract, "polling-mvp-1", "metadata contract")
assert_equal(identity_meta.owner_kind, "capacity_group", "metadata owner kind")
assert_equal(identity_meta.owner_digest, group_owner.digest, "metadata owner digest")
assert_equal(identity_meta.capacity_config_digest,
  assert(keys_v7.capacity_config_digest({ limit = 42 })), "metadata config digest")
assert_equal(identity_meta.enqueue_seq, nil, "identity metadata does not reset counters")

-- Item 3.1: tunables are soft. The tuning digest covers the same tunables as
-- the legacy capacity digest except the deprecated pacing no-ops, uses its
-- own domain, and is never the hard identity.
assert_equal(identity_meta.tuning_digest,
  assert(keys_v7.tuning_digest({ limit = 42 })), "metadata tuning digest")
assert_equal(#identity_meta.tuning_digest, 64, "tuning digest uses SHA-256")
assert_true(identity_meta.tuning_digest ~= identity_meta.capacity_config_digest,
  "tuning digest is domain-separated from the legacy digest")
assert_true(assert(keys_v7.tuning_digest({ limit = 101 }))
    ~= assert(keys_v7.tuning_digest({})), "limit change alters tuning digest")
assert_equal(assert(keys_v7.tuning_digest({})),
  assert(keys_v7.tuning_digest({ limit = 100, lease_ttl = 30 })),
  "explicit defaults match omitted tunables")
for _, pacing in ipairs({
  { queue_token_pacing_enabled = true },
  { queue_token_pacing_min_delay = 0.5 },
  { queue_token_pacing_max_delay = 1 },
  { queue_token_pacing_safety_margin = 0.2 },
}) do
  assert_equal(assert(keys_v7.tuning_digest(pacing)),
    assert(keys_v7.tuning_digest({})),
    "deprecated pacing no-ops are not tunables")
  assert_true(assert(keys_v7.capacity_config_digest(pacing))
      ~= assert(keys_v7.capacity_config_digest({})),
    "legacy digest still hashes pacing, exactly like the old code")
end
local tuning_fields = keys_v7.tuning_fields()
assert_equal(#tuning_fields, #expected_capacity_fields - 4, "tuning field count")
for i, name in ipairs(tuning_fields) do
  assert_equal(name, expected_capacity_fields[i], "tuning field order " .. i)
end

local initial_meta = assert(keys_v7.initial_meta(route_key, "Group-A", { limit = 42 }))
assert_equal(initial_meta.queue_remove_seq, "0", "initial queue removal sequence")
assert_equal(initial_meta.enqueue_seq, "0", "initial enqueue sequence")

-- Redis' CRC16/XMODEM Cluster slot algorithm, including hash-tag extraction.
local function xor16(left, right)
  local result = 0
  local place = 1
  for _ = 1, 16 do
    local left_bit = left % 2
    local right_bit = right % 2
    if left_bit ~= right_bit then
      result = result + place
    end
    left = (left - left_bit) / 2
    right = (right - right_bit) / 2
    place = place * 2
  end
  return result
end

local function hash_input(key)
  local open_at = key:find("{", 1, true)
  if open_at then
    local close_at = key:find("}", open_at + 1, true)
    if close_at and close_at > open_at + 1 then
      return key:sub(open_at + 1, close_at - 1)
    end
  end
  return key
end

local function crc16_xmodem(value)
  local crc = 0
  for i = 1, #value do
    crc = xor16(crc, value:byte(i) * 256)
    for _ = 1, 8 do
      if crc >= 32768 then
        crc = xor16((crc * 2) % 65536, 0x1021)
      else
        crc = (crc * 2) % 65536
      end
    end
  end
  return crc
end

local function lua_keyslot(key)
  return crc16_xmodem(hash_input(key)) % 16384
end

assert_equal(crc16_xmodem("123456789"), 0x31C3, "CRC16/XMODEM reference vector")

local function assert_one_slot(registry, message)
  local expected_slot
  for _, spec in ipairs(expected_specs) do
    local key = registry[spec[1]]
    local slot = lua_keyslot(key)
    if expected_slot == nil then
      expected_slot = slot
    else
      assert_equal(slot, expected_slot, message .. " keyslot")
    end
  end
  return expected_slot
end

assert_one_slot(route_keys, "route owner")
assert_one_slot(group_keys, "capacity group owner")

-- Cross-check the Lua property against a dependency-free Python
-- implementation of Redis CLUSTER KEYSLOT (scripts/bench/redis_cluster_keyslot.py,
-- not shipped in the public tree: the check is skipped when it is absent).
-- Kong's image has no Python, so the cross-check is optional there and
-- required where the helper exists with the env flag.
local function shell_quote(value)
  return "'" .. tostring(value):gsub("'", "'\\''") .. "'"
end

local python_code = table.concat({
  "import sys",
  "sys.path.insert(0, 'scripts/bench')",
  "import redis_cluster_keyslot as helper",
  "print(helper.key_slot(sys.argv[1]))",
}, ";")

local function python_keyslot(key)
  local command = "python3 -c " .. shell_quote(python_code)
    .. " " .. shell_quote(key) .. " 2>/dev/null"
  local pipe = io.popen(command, "r")
  if not pipe then
    return nil
  end
  local output = pipe:read("*a") or ""
  pipe:close()
  return tonumber(output:match("(%d+)"))
end

local require_python = os.getenv("WR_REQUIRE_PYTHON_KEYSLOT") == "1"
local python_checked = false
for _, registry in ipairs({ route_keys, group_keys }) do
  for _, spec in ipairs(expected_specs) do
    local key = registry[spec[1]]
    local slot = python_keyslot(key)
    if slot == nil then
      if require_python then
        error("Python keyslot helper is required but unavailable", 2)
      end
      break
    end
    python_checked = true
    assert_equal(slot, lua_keyslot(key), "Python/Lua keyslot " .. spec[1])
  end
end

if require_python then
  assert_true(python_checked, "Python keyslot helper executed")
end

io.stdout:write("redis_cluster_key_contract: PASS python_keyslot="
  .. (python_checked and "PASS" or "SKIP") .. "\n")
