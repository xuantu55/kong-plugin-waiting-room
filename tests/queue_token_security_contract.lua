-- Security and hardening contracts for queue tokens (fix round 1).
--
--   docker run --rm --entrypoint sh -v "$PWD:/work" -w /work \
--     kong:3.9.1 -lc 'luajit tests/queue_token_security_contract.lua'

local encoded_by_value = {}
local decoded_by_id = {}
local encoded_count = 0
local current_time = 1000
local log_lines = {}

package.cpath = "/usr/local/openresty/lualib/?.so;" .. package.cpath

local openssl_hmac_module = require "resty.openssl.hmac"
local hmac_failure_mode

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
  ERR = 3,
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
  log = function(level, message)
    log_lines[#log_lines + 1] = { level = level, message = message }
  end,
}

-- Like real Kong: require("kong") is the nginx module (its `log` is the log
-- phase handler, a function); the PDK is the global `kong`.
package.preload["kong"] = function()
  return { log = function() end }
end
_G.kong = {
  log = {
    err = function(message)
      log_lines[#log_lines + 1] = { level = "err", message = message }
    end,
    warn = function(message)
      log_lines[#log_lines + 1] = { level = "warn", message = message }
    end,
  },
}

package.preload["resty.openssl.hmac"] = function()
  return {
    new = function(secret, digest)
      assert(digest == "sha256", "test only supports sha256")
      if hmac_failure_mode == "constructor" then
        return nil, "openssl ctor failure detail"
      end
      local key = tostring(secret)
      return {
        _data = "",
        update = function(self, data)
          if hmac_failure_mode == "update" then
            return nil, "openssl update failure detail"
          end
          self._data = self._data .. data
          return true
        end,
        final = function(self)
          if hmac_failure_mode == "final" then
            return nil, "openssl final failure detail"
          end
          if openssl_hmac_module then
            local real = openssl_hmac_module.new(key, "sha256")
            assert(real:update(self._data))
            return real:final()
          end
          local input = key .. ":" .. self._data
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

local cjson = require "cjson.safe"

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function reload_queue_token()
  package.loaded["resty.openssl.hmac"] = nil
  return assert(loadfile("kong/plugins/waiting-room/queue_token.lua"))()
end

local queue_token = reload_queue_token()
local constant_time_equal = queue_token.constant_time_equal
if type(constant_time_equal) ~= "function" then
  error("queue_token.constant_time_equal export is required", 2)
end

assert_equal(constant_time_equal("abc", "abc"), true, "equal strings")
assert_equal(constant_time_equal("abc", "abd"), false, "unequal strings")
assert_equal(constant_time_equal("abc", "abcd"), false, "different lengths")

local function sign_wr2(secret, payload_table)
  local payload_b64 = ngx.encode_base64(assert(cjson.encode(payload_table)))
  local signed_value = "wr2." .. payload_b64
  local sig_b64 = ngx.encode_base64(ngx.hmac_sha1(secret, signed_value))
  return "wr2." .. payload_b64 .. "." .. sig_b64
end

local function sign_wr(secret, payload_table)
  local payload_b64 = ngx.encode_base64(assert(cjson.encode(payload_table)))
  local signed_value = "wr." .. payload_b64
  local sig_b64 = ngx.encode_base64(ngx.hmac_sha1(secret, signed_value))
  return "wr." .. payload_b64 .. "." .. sig_b64
end

local base_secret = "v4-current-secret-length-ok"
local legacy_payload = {
  r = queue_token.route_hash("route-a"),
  m = "member-a",
  mh = ngx.md5("member:member-a"),
  iat = current_time,
  exp = current_time + 400,
  cv = 2,
  qs = "10",
  obs = current_time,
}
local wr2_token = sign_wr2(base_secret, legacy_payload)
local wr_token = sign_wr(base_secret, legacy_payload)
local no_legacy = {
  wait_mode = "polling",
  queue_token_secret = base_secret,
}
local with_legacy = {
  wait_mode = "polling",
  queue_token_secret = base_secret,
  queue_token_accept_legacy = true,
}

assert_equal(select(2, queue_token.resolve("route-a", wr2_token, no_legacy)),
  "bad_format", "wr2 rejected without legacy flag")
assert_equal(queue_token.resolve("route-a", wr2_token, with_legacy), "member-a",
  "base wr2 signer accepted with legacy flag")

for _, conf in ipairs({ no_legacy, with_legacy }) do
  local member, err = queue_token.resolve("route-a", wr_token, conf)
  assert_equal(member, nil, "wr token always rejected")
  assert_equal(err, "bad_format", "wr token format refused")
end

local compat_conf = {
  wait_mode = "polling",
  redis_mode = "standalone",
  queue_token_secret = "standalone-signing-secret",
}
local function to_hex(value)
  return (value:gsub(".", function(char)
    return string.format("%02x", char:byte())
  end))
end
-- RFC 4231 case 2 through the same HMAC helper used when issuing wr3 tokens.
local rfc_digest = assert(queue_token.hmac_sha256_raw(
  "Jefe", "what do ya want for nothing?"))
assert_equal(to_hex(rfc_digest),
  "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
  "RFC 4231 case 2 via signing HMAC path")

local short_secret_conf = {
  wait_mode = "polling",
  queue_token_keys = {
    { id = "default", secret = "short" },
  },
}
log_lines = {}
queue_token = reload_queue_token()
local short_member, short_err = queue_token.issue(
  "route-a", "member-a", 10, short_secret_conf, { redis_now = current_time })
assert_equal(short_member, nil, "resolved short secret is missing at issue")
assert_equal(short_err, "queue_token_secret_missing",
  "short secret uses missing-secret error")
local short_warns = 0
for _, entry in ipairs(log_lines) do
  if type(entry.message) == "string"
      and entry.message:find("shorter than 16", 1, true) then
    short_warns = short_warns + 1
  end
end
assert_equal(short_warns, 1, "short resolved secret warning emitted once")

-- A short primary must not silently promote a rotation key to signing key.
queue_token = reload_queue_token()
local promote_member, promote_err = queue_token.issue(
  "route-a", "member-a", 10, {
    wait_mode = "polling",
    queue_token_keys = {
      { id = "primary", secret = "short" },
      { id = "rotated", secret = "rotated-secret-0123456789abcdef" },
    },
  }, { redis_now = current_time })
assert_equal(promote_member, nil, "short primary key is not replaced by a rotation key")
assert_equal(promote_err, "queue_token_secret_missing",
  "short primary key fails closed with missing-secret error")
queue_token = reload_queue_token()
local legacy_promote_member, legacy_promote_err = queue_token.issue(
  "route-a", "member-a", 10, {
    wait_mode = "polling",
    queue_token_secret = "short",
    queue_token_previous_secret = "previous-secret-0123456789abcdef",
  }, { redis_now = current_time })
assert_equal(legacy_promote_member, nil, "short queue_token_secret is not replaced by previous")
assert_equal(legacy_promote_err, "queue_token_secret_missing",
  "short queue_token_secret fails closed")

log_lines = {}
queue_token = reload_queue_token()
local deprecate_conf = {
  wait_mode = "polling",
  queue_token_secret = "aaaaaaaaaaaaaaaa",
  queue_token_previous_secret = "bbbbbbbbbbbbbbbb",
}
assert(queue_token.issue("route-a", "m", 10, deprecate_conf, { redis_now = current_time }))
assert(queue_token.issue("route-a", "m2", 11, deprecate_conf, { redis_now = current_time }))
local deprecation_warns = 0
for _, entry in ipairs(log_lines) do
  if type(entry.message) == "string"
      and entry.message:find("deprecated", 1, true) then
    deprecation_warns = deprecation_warns + 1
  end
end
assert_equal(deprecation_warns, 1, "deprecation warning emitted once per worker")

log_lines = {}
queue_token = reload_queue_token()
local weak_conf = {
  wait_mode = "polling",
  queue_token_secret = "sixteen-char-sec",
}
assert(queue_token.issue("route-a", "m", 10, weak_conf, { redis_now = current_time }))
assert(queue_token.issue("route-a", "m2", 11, weak_conf, { redis_now = current_time }))
local weak_warns = 0
for _, entry in ipairs(log_lines) do
  if type(entry.message) == "string"
      and entry.message:find("shorter than 32", 1, true) then
    weak_warns = weak_warns + 1
  end
end
assert_equal(weak_warns, 1, "weak-secret warning emitted once per worker")

local good_token = assert(queue_token.issue("route-a", "m", 10, weak_conf, {
  redis_now = current_time,
}))

for _, mode in ipairs({ "constructor", "update", "final" }) do
  hmac_failure_mode = mode
  log_lines = {}
  queue_token = reload_queue_token()
  local token, sign_err = queue_token.issue("route-a", "m", 10, weak_conf, {
    redis_now = current_time,
  })
  assert_equal(token, nil, "HMAC " .. mode .. " failure does not issue")
  assert_equal(sign_err, "token_sign_failed",
    "issue maps OpenSSL failure to token_sign_failed")
  local err_logs = 0
  for _, entry in ipairs(log_lines) do
    if type(entry.message) == "string" then
      if entry.message:find("openssl", 1, true)
          or entry.message:find("failure detail", 1, true) then
        if entry.level == "err" or entry.level == ngx.ERR then
          err_logs = err_logs + 1
        else
          error("raw openssl text leaked outside err log: " .. entry.message, 2)
        end
      end
    end
  end
  assert_equal(err_logs >= 1, true, "sign failure logged once at err level")

  hmac_failure_mode = mode
  log_lines = {}
  queue_token = reload_queue_token()
  local resolved, verify_err = queue_token.resolve("route-a", good_token, weak_conf)
  assert_equal(resolved, nil, "HMAC verify " .. mode .. " failure")
  assert_equal(verify_err, "token_verify_failed",
    "verify maps OpenSSL failure to token_verify_failed")
end
hmac_failure_mode = nil

local banned = table.concat({
  "temporary", "test", "secret", "please", "rotate",
}, "-")
local handle = io.popen(
  'find . -name "*.lua" -not -path "./rig/out/*" -not -path "./tests/*" -print')
if not handle then
  error("could not scan lua files", 2)
end
for path in handle:lines() do
  local fh = io.open(path, "r")
  if fh then
    local contents = fh:read("*a")
    fh:close()
    if contents:find(banned, 1, true) then
      error("banned literal found in " .. path, 2)
    end
  end
end
handle:close()

io.stdout:write("queue_token_security_contract: PASS\n")