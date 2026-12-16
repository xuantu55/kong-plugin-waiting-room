-- Deterministic V5 Cluster queue-token clock/generation contract.

package.cpath = "/usr/local/openresty/lualib/?.so;" .. package.cpath

local encoded_by_value = {}
local decoded_by_id = {}
local encoded_count = 0
local kong_time = 1000

if not pcall(require, "resty.openssl.hmac") then
  package.preload["resty.openssl.hmac"] = function()
    return {
      new = function(secret, digest)
        assert(digest == "sha256")
        local key = tostring(secret)
        return {
          update = function(self, data)
            self._data = (self._data or "") .. data
            return true
          end,
          final = function(self)
            local input = key .. ":" .. (self._data or "")
            local checksum = 0
            for index = 1, #input do
              checksum = (checksum + input:byte(index) * index) % 251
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
  if existing then return existing end
  encoded_count = encoded_count + 1
  local id = string.format("b%04d:", encoded_count) .. string.rep("x", #value)
  encoded_by_value[value] = id
  decoded_by_id[id] = value
  return id
end

_G.ngx = {
  null = {},
  WARN = 4,
  now = function() return kong_time end,
  md5 = function(value) return "md5:" .. tostring(value) end,
  hmac_sha1 = function(secret, value)
    local input = tostring(secret) .. ":" .. tostring(value)
    local checksum = 0
    for index = 1, #input do
      checksum = (checksum + input:byte(index) * index) % 251
    end
    return string.rep(string.char(1 + checksum), 20)
  end,
  encode_base64 = fake_base64_encode,
  decode_base64 = function(value) return decoded_by_id[value] end,
  log = function() end,
}

local cjson = require "cjson.safe"
local queue_token = assert(loadfile("kong/plugins/waiting-room/queue_token.lua"))()

local function fail(message)
  error(message, 2)
end

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    fail((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual))
  end
end

local function sign_wr3_payload(payload, conf, kid)
  kid = kid or "default"
  local json = assert(cjson.encode(payload))
  local encoded = ngx.encode_base64(json)
  local signed_value = "wr3." .. kid .. "." .. encoded
  local signature = assert(queue_token.hmac_sha256_base64(
    conf.queue_token_secret, signed_value))
  return "wr3." .. kid .. "." .. encoded .. "." .. signature
end

local cluster_conf = {
  wait_mode = "polling",
  redis_mode = "cluster",
  queue_timeout = 60,
  lease_ttl = 10,
  queue_token_ttl = 120,
  queue_token_secret = "cluster-signing-secret",
}
local redis_now = 1000.25
local exact_score = 1700000000123456

kong_time = redis_now - 60
local token = assert(queue_token.issue(
  "route-a", "member-a", exact_score, cluster_conf, {
    redis_now = redis_now,
    observed_at = kong_time,
    pacing_not_before = kong_time + 0.1,
    position = 3,
  }))
assert_equal(token:match("^([^.]+)%."), "wr3", "cv2 envelope uses wr3")
local wr3_kid, cv2_payload_b64, cv2_signature = assert(
  token:match("^wr3%.([^%.]+)%.([^%.]+)%.([^%.]+)$"))
assert_equal(wr3_kid, "default", "default signing key id")
local legacy_signature = ngx.encode_base64(
  ngx.hmac_sha1(cluster_conf.queue_token_secret, "wr2." .. cv2_payload_b64))
assert_equal(cv2_signature == legacy_signature, false,
  "wr3 signature cannot verify under the legacy wr2 algorithm")
local member, payload = queue_token.resolve("route-a", token, cluster_conf)
assert_equal(member, "member-a", "cv2 member")
assert_equal(payload.cv, 2, "cv2 marker")
assert_equal(payload.iat, redis_now, "Redis issued-at")
assert_equal(payload.exp, redis_now + 120, "Redis expiry")
assert_equal(payload.obs, redis_now, "Redis observation")
assert_equal(payload.qs, "1700000000123456", "canonical exact generation")
assert_equal(payload.nbf, nil, "cv2 never stores local pacing nbf")

local claim_id = assert(queue_token.poll_claim_id(
  "route-a", token, payload, cluster_conf))
local same_claim_id = assert(queue_token.poll_claim_id(
  "route-a", token, payload, cluster_conf))
assert_equal(same_claim_id, claim_id, "exact token claim is deterministic")
local refreshed_token = assert(queue_token.issue(
  "route-a", "member-a", exact_score, cluster_conf, {
    redis_now = redis_now + 1,
    position = 3,
  }))
local _, refreshed_payload = queue_token.resolve(
  "route-a", refreshed_token, cluster_conf)
local refreshed_claim_id = assert(queue_token.poll_claim_id(
  "route-a", refreshed_token, refreshed_payload, cluster_conf))
assert_equal(refreshed_claim_id == claim_id, false,
  "refreshed signed bytes create a new logical claim")

for _, verifier_time in ipairs({ redis_now + 60, redis_now - 60, redis_now + 10000 }) do
  kong_time = verifier_time
  local resolved, resolved_payload = queue_token.resolve(
    "route-a", token, cluster_conf)
  assert_equal(resolved, "member-a", "opposite-skew cv2 resolve")
  assert_equal(resolved_payload.exp, redis_now + 120, "signed expiry unchanged")
end

local rewritten = token:gsub("^wr3", "wr2", 1)
local rewritten_member, rewritten_err = queue_token.resolve(
  "route-a", rewritten, cluster_conf)
assert_equal(rewritten_member, nil, "wr3 prefix rewrite is rejected")
assert_equal(rewritten_err, "bad_format", "legacy prefix refused without flag")

local missing_time, missing_time_err = queue_token.issue(
  "route-a", "member-a", exact_score, cluster_conf, {})
assert_equal(missing_time, nil, "missing Redis issue time")
assert_equal(missing_time_err, "redis_time_missing", "missing Redis time error")
local bad_score, bad_score_err = queue_token.issue(
  "route-a", "member-a", exact_score + 0.5, cluster_conf, { redis_now = redis_now })
assert_equal(bad_score, nil, "fractional generation is rejected")
assert_equal(bad_score_err, "queue_score_invalid", "fractional generation error")

local standalone_conf = {
  wait_mode = "polling",
  redis_mode = "standalone",
  queue_token_ttl = 120,
  queue_token_secret = "cluster-signing-secret",
}
assert_equal(queue_token.poll_claim_id("route-a", token, payload, standalone_conf),
  claim_id, "standalone has the same polling claim identity")
local standalone_token = assert(queue_token.issue(
  "route-a", "member-a", exact_score, standalone_conf, { redis_now = redis_now }))
local _, standalone_payload = queue_token.resolve(
  "route-a", standalone_token, standalone_conf)
assert_equal(standalone_payload.cv, 2, "standalone issues cv2")
local cv1_payload = {}
for key, item in pairs(payload) do cv1_payload[key] = item end
cv1_payload.cv = nil
local cv1_member, cv1_err = queue_token.resolve("route-a",
  sign_wr3_payload(cv1_payload, standalone_conf), standalone_conf)
assert_equal(cv1_member, nil, "cv1 payload refused")
assert_equal(cv1_err, "unsupported_clock_version", "cv1 error")

local base_payload = {
  cv = 2,
  r = queue_token.route_hash("route-a"),
  m = "member-a",
  mh = ngx.md5("member:member-a"),
  iat = redis_now,
  exp = redis_now + 120,
  obs = redis_now,
  qs = "1700000000123456",
}
local malformed = {
  function(value) value.exp = nil end,
  function(value) value.exp = value.iat end,
  function(value) value.obs = value.iat + 1 end,
  function(value) value.qs = 1700000000123456 end,
  function(value) value.qs = "01700000000123456" end,
  function(value) value.qs = "1700000000123456.0" end,
}
for index, mutate in ipairs(malformed) do
  local value = {}
  for key, item in pairs(base_payload) do value[key] = item end
  mutate(value)
  local invalid_member, invalid_err = queue_token.resolve(
    "route-a", sign_wr3_payload(value, cluster_conf), cluster_conf)
  assert_equal(invalid_member, nil, "malformed cv2 member " .. index)
  assert_equal(invalid_err, "invalid_cluster_clock_payload",
    "malformed cv2 error " .. index)
end

io.stdout:write("queue_token_v5_clock_contract: PASS\n")