-- Self-contained compatibility checks for V4/V5 queue tokens.
--
-- Run from the plugin directory with:
--   docker run --rm --entrypoint sh -v "$PWD:/work" -w /work \
--     kong:3.9.1 -lc 'luajit tests/queue_token_compat.lua'

local encoded_by_value = {}
local decoded_by_id = {}
local encoded_count = 0
local current_time = 1000

package.cpath = "/usr/local/openresty/lualib/?.so;" .. package.cpath

local has_openssl_hmac = pcall(require, "resty.openssl.hmac")
if not has_openssl_hmac then
  package.preload["resty.openssl.hmac"] = function()
    return {
      new = function(secret, digest)
        assert(digest == "sha256", "test shim only implements sha256")
        local key = tostring(secret)
        return {
          update = function(self, data)
            self._data = (self._data or "") .. data
            return true
          end,
          final = function(self)
            local input = key .. ":" .. (self._data or "")
            local checksum = 0
            for i = 1, #input do
              checksum = (checksum + input:byte(i) * i) % 251
            end
            return string.rep(string.char(1 + checksum), 32)
          end,
        }
      end,
    }
  end
end

local function fake_base64_encode(value)
  local existing = encoded_by_value[value]
  if existing then
    return existing
  end
  encoded_count = encoded_count + 1
  local id = string.format("b%04d:", encoded_count) .. string.rep("x", #value)
  encoded_by_value[value] = id
  decoded_by_id[id] = value
  return id
end

_G.ngx = {
  null = {},
  WARN = 4,
  now = function()
    return current_time
  end,
  md5 = function(value)
    return "md5:" .. tostring(value)
  end,
  hmac_sha1 = function(secret, value)
    local input = tostring(secret) .. ":" .. tostring(value)
    local checksum = 0
    for i = 1, #input do
      checksum = (checksum + input:byte(i) * i) % 251
    end
    return string.rep(string.char(1 + checksum), 20)
  end,
  encode_base64 = fake_base64_encode,
  decode_base64 = function(value)
    return decoded_by_id[value]
  end,
  log = function() end,
}

local cjson = require "cjson.safe"
local queue_token = assert(loadfile("kong/plugins/waiting-room/queue_token.lua"))()

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function sign_wr2(conf, payload_table)
  local json_payload = assert(cjson.encode(payload_table))
  local payload_b64 = ngx.encode_base64(json_payload)
  local signed_value = "wr2." .. payload_b64
  local sig_b64 = ngx.encode_base64(ngx.hmac_sha1(conf.queue_token_secret, signed_value))
  return "wr2." .. payload_b64 .. "." .. sig_b64
end

local function to_hex(value)
  return (value:gsub(".", function(char)
    return string.format("%02x", char:byte())
  end))
end
local digest = assert(queue_token.hmac_sha256_raw(
  "Jefe", "what do ya want for nothing?"))
assert_equal(to_hex(digest),
  "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
  "RFC 4231 case 2 HMAC-SHA256 vector")

local NOW = { redis_now = current_time }
local standalone_secret = "standalone-signing-secret"
local compat_conf = {
  wait_mode = "polling",
  redis_mode = "standalone",
  queue_token_secret = standalone_secret,
}
local compat_token = assert(queue_token.issue(
  "route-a", "member-a", 10, compat_conf, NOW))
assert_equal(compat_token:sub(1, 4), "wr3.", "standalone issues wr3 tokens")
local compat_member, compat_payload = queue_token.resolve(
  "route-a", compat_token, compat_conf)
assert_equal(compat_member, "member-a", "wr3 round trip")
assert_equal(compat_payload.cv, 2, "tokens use the Redis clock")

local no_clock_token, no_clock_error = queue_token.issue(
  "route-a", "member-a", 10, compat_conf, {})
assert_equal(no_clock_token, nil, "standalone needs Redis TIME to issue")
assert_equal(no_clock_error, "redis_time_missing", "standalone clock error")

local missing_standalone_token, missing_standalone_err = queue_token.issue(
  "route-a", "member-a", 10, { wait_mode = "polling", redis_mode = "standalone" }, NOW)
assert_equal(missing_standalone_token, nil, "standalone requires a signing secret")
assert_equal(missing_standalone_err, "queue_token_secret_missing",
  "standalone missing secret at issue")

local missing_cluster_token, missing_cluster_secret_error = queue_token.issue(
  "route-a", "member-a", 10, { wait_mode = "polling", redis_mode = "cluster" }, NOW)
assert_equal(missing_cluster_token, nil, "cluster requires a signing secret")
assert_equal(missing_cluster_secret_error, "queue_token_secret_missing",
  "cluster missing secret error")

local keys_conf = {
  wait_mode = "polling",
  queue_timeout = 120,
  lease_ttl = 300,
  queue_token_keys = {
    { id = "primary", secret = "aaaaaaaaaaaaaaaa" },
    { id = "secondary", secret = "bbbbbbbbbbbbbbbb" },
  },
}
local secondary_first = {
  wait_mode = "polling",
  queue_timeout = 120,
  lease_ttl = 300,
  queue_token_keys = {
    { id = "secondary", secret = "bbbbbbbbbbbbbbbb" },
    { id = "primary", secret = "aaaaaaaaaaaaaaaa" },
  },
}
local secondary_token = assert(queue_token.issue(
  "route-a", "member-rotated", 10, secondary_first, NOW))
assert_equal(secondary_token:match("^wr3%.([^%.]+)%."), "secondary",
  "secondary key id is embedded")
assert_equal(queue_token.resolve("route-a", secondary_token, keys_conf), "member-rotated",
  "token signed by the second key verifies after rotation")

local wr3_prefix, wr3_kid, wr3_payload_b64, wr3_sig_b64 = compat_token:match(
  "^(wr3)%.([^%.]+)%.([^%.]+)%.([^%.]+)$")

local tampered_kid = wr3_prefix .. ".tampered." .. wr3_payload_b64 .. "." .. wr3_sig_b64
assert_equal(select(2, queue_token.resolve("route-a", tampered_kid, compat_conf)),
  "bad_signature", "tampered kid rejected")

local tampered_payload = wr3_prefix .. "." .. wr3_kid .. "." .. wr3_payload_b64
  .. "x." .. wr3_sig_b64
assert_equal(select(2, queue_token.resolve("route-a", tampered_payload, compat_conf)),
  "bad_signature", "tampered payload rejected")

local sig_tail = wr3_sig_b64:sub(-1)
local tampered_sig = wr3_prefix .. "." .. wr3_kid .. "." .. wr3_payload_b64 .. "."
  .. wr3_sig_b64:sub(1, -2) .. (sig_tail == "a" and "b" or "a")
assert_equal(select(2, queue_token.resolve("route-a", tampered_sig, compat_conf)),
  "bad_signature", "tampered signature rejected")

local unknown_kid = wr3_prefix .. ".unknown." .. wr3_payload_b64 .. "." .. wr3_sig_b64
assert_equal(select(2, queue_token.resolve("route-a", unknown_kid, keys_conf)),
  "bad_signature", "unknown kid rejected")

local base_conf = {
  wait_mode = "polling",
  queue_timeout = 120,
  lease_ttl = 300,
  queue_token_secret = "v4-current-secret",
}

local failover_retention_conf = {
  wait_mode = "polling",
  queue_timeout = 120,
  lease_ttl = 30,
  polling_idle_timeout = 210,
  queue_token_secret = "v4-current-secret",
}
local failover_retention_token = assert(queue_token.issue(
  "route-a", "member-retained", 10, failover_retention_conf, NOW))
local _, failover_retention_payload = queue_token.resolve(
  "route-a", failover_retention_token, failover_retention_conf)
assert_equal(failover_retention_payload.exp, current_time + 270,
  "automatic token TTL outlives polling failover retention")

local legacy_token = assert(queue_token.issue("route-a", "member-a", 10, base_conf, {
  position = 12,
  queue_size = 20,
  inflight = 5,
  redis_now = current_time,
  queue_eta = 8,
  eta_mode = "shared-redis-ewma",
  poll_after = 0.5,
}))
local legacy_member, legacy_payload = queue_token.resolve("route-a", legacy_token, base_conf)
assert_equal(legacy_member, "member-a", "legacy member")
assert_equal(legacy_payload.pos, 12, "legacy position")

local wr2_payload = compat_payload
wr2_payload = {
  r = queue_token.route_hash("route-a"),
  m = "member-a",
  mh = ngx.md5("member:member-a"),
  iat = current_time,
  exp = current_time + 400,
  cv = 2,
  qs = "10",
  obs = current_time,
}
local wr2_token = sign_wr2(base_conf, wr2_payload)
assert_equal(select(2, queue_token.resolve("route-a", wr2_token, base_conf)),
  "bad_format", "wr2 rejected without legacy flag")
local legacy_conf = {
  wait_mode = "polling",
  queue_token_secret = "v4-current-secret",
  queue_token_accept_legacy = true,
}
assert_equal(queue_token.resolve("route-a", wr2_token, legacy_conf), "member-a",
  "wr2 accepted with legacy flag")

local v1_member, v1_error = queue_token.resolve("route-a",
  "wr." .. legacy_token:match("^wr3%.[^%.]+%.(.+)%.[^%.]+$"), compat_conf)
assert_equal(v1_member, nil, "v1 token refused")
assert_equal(v1_error, "bad_format", "v1 prefix is not accepted")

local enriched_token = assert(queue_token.issue("route-a", "member-a", 10, base_conf, {
  position = 4,
  redis_now = current_time,
  display_eta = 9,
  display_queue_eta = 7,
  display_processing_hint = 2,
  near_head_observed_at = current_time - 1,
}))
local enriched_member, enriched_payload = queue_token.resolve("route-a", enriched_token, base_conf)
assert_equal(enriched_member, "member-a", "enriched member")
assert_equal(enriched_payload.ds, 9, "display ETA")

local legacy_sized = assert(queue_token.issue("route-a", "member-a", 10, base_conf, {
  position = 4,
  redis_now = current_time,
  queue_eta = 9,
  eta_mode = "shared-redis-ewma",
}))
local enriched_sized = assert(queue_token.issue("route-a", "member-a", 10, base_conf, {
  position = 4,
  redis_now = current_time,
  queue_eta = 9,
  eta_mode = "shared-redis-ewma",
  display_eta = 9,
  display_queue_eta = 7,
  display_processing_hint = 2,
  near_head_observed_at = current_time - 1,
}))
assert(#enriched_sized > #legacy_sized, "enriched token must be larger for boundary test")
local bounded_conf = {
  wait_mode = "polling",
  queue_timeout = 120,
  lease_ttl = 300,
  queue_token_secret = "v4-current-secret",
  queue_token_max_length = math.floor((#legacy_sized + #enriched_sized) / 2),
}
local bounded_token = assert(queue_token.issue("route-a", "member-a", 10, bounded_conf, {
  position = 4,
  redis_now = current_time,
  queue_eta = 9,
  eta_mode = "shared-redis-ewma",
  display_eta = 9,
  display_queue_eta = 7,
  display_processing_hint = 2,
  near_head_observed_at = current_time - 1,
}))
assert(#bounded_token <= bounded_conf.queue_token_max_length,
  "issued token respects configured max length")

local rotated_conf = {
  wait_mode = "polling",
  queue_timeout = 120,
  lease_ttl = 300,
  queue_token_secret = "v4-next-secret-001",
  queue_token_previous_secret = "v4-current-secret",
}
local wr2_rotated = sign_wr2({
  queue_token_secret = "v4-current-secret",
}, wr2_payload)
local legacy_rotated = {
  wait_mode = "polling",
  queue_token_secret = "v4-next-secret-001",
  queue_token_previous_secret = "v4-current-secret",
  queue_token_accept_legacy = true,
}
assert_equal(queue_token.resolve("route-a", wr2_rotated, legacy_rotated), "member-a",
  "legacy wr2 rotation via previous secret")

local wrong_route_member, wrong_route_error = queue_token.resolve("route-b", legacy_token, base_conf)
assert_equal(wrong_route_member, nil, "route binding")
assert_equal(wrong_route_error, "route_mismatch", "route mismatch error")

current_time = 1360
assert_equal(queue_token.resolve("route-a", legacy_token, base_conf), "member-a",
  "no local expiry for Redis-clock tokens")

io.stdout:write("queue_token_compat: PASS\n")