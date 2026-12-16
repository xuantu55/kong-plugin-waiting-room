---
-- Queue token and identity security helpers.
--
-- Queue tokens are signed, route-bound wrappers around an already-hashed
-- internal queue member. They carry Redis-observed queue metadata (Redis
-- TIME, clock version 2, prefix wr3) on standalone and Cluster alike; Redis
-- remains the source of truth. Version 1 tokens (prefix wr, local clock)
-- belonged to the removed V4 standalone path and are refused unless legacy
-- acceptance is enabled. wr2 tokens are similarly legacy-only; wr (V4) is not
-- accepted.
--

local ngx = ngx
local bit = require "bit"
local cjson = require "cjson.safe"
local openssl_hmac = require "resty.openssl.hmac"

local _M = {}

local PREFIX_V3 = "wr3"
local PREFIX_V2 = "wr2"
local SEP = "."
local MIN_SECRET_BYTES = 16
local DEFAULT_MAX_TOKEN_LENGTH = 4096
local DEFAULT_POLLING_IDLE_TIMEOUT = 210
local MAX_SAFE_INTEGER = 9007199254740991
local KEY_ID_PATTERN = "^[A-Za-z0-9_-]+$"
local WEAK_SECRET_LENGTH = 32

local weak_secret_warned = false
local deprecated_secret_fields_warned = false
local short_resolved_secret_warned = false

local function log_err(message)
  -- The PDK is the global `kong`; require("kong") is Kong's nginx module,
  -- whose `log` is the log phase handler (a function).
  local pdk = rawget(_G, "kong")
  if type(pdk) == "table" and type(pdk.log) == "table"
      and type(pdk.log.err) == "function" then
    pdk.log.err(message)
    return
  end
  if ngx and ngx.log then
    ngx.log(ngx.ERR, message)
  end
end

local function log_warn(message)
  -- The PDK is the global `kong`; require("kong") is Kong's nginx module,
  -- whose `log` is the log phase handler (a function).
  local pdk = rawget(_G, "kong")
  if type(pdk) == "table" and type(pdk.log) == "table"
      and type(pdk.log.warn) == "function" then
    pdk.log.warn(message)
    return
  end
  if ngx and ngx.log then
    ngx.log(ngx.WARN, message)
  end
end

local function route_hash(route_key)
  return ngx.md5("route:" .. tostring(route_key or ""))
end

local function short_hash(value)
  if not value then
    return "nil"
  end
  if type(value) == "string" and #value > DEFAULT_MAX_TOKEN_LENGTH then
    return "too_large:" .. tostring(#value)
  end
  return ngx.md5(tostring(value)):sub(1, 12)
end

local function token_ttl(conf)
  if conf and conf.queue_token_ttl and conf.queue_token_ttl > 0 then
    return conf.queue_token_ttl
  end

  local queue_timeout = conf and conf.queue_timeout or 120
  local lease_ttl = conf and conf.lease_ttl or 30
  local polling_idle_timeout = conf and conf.polling_idle_timeout
    or DEFAULT_POLLING_IDLE_TIMEOUT
  local ttl = math.max(
    queue_timeout,
    lease_ttl,
    polling_idle_timeout
  ) + 60
  if ttl < 60 then
    ttl = 60
  end
  return ttl
end

local function finite_number(value)
  local parsed = tonumber(value)
  if not parsed or parsed ~= parsed
      or parsed == math.huge or parsed == -math.huge then
    return nil
  end
  return parsed
end

local function canonical_queue_score(value)
  local parsed = finite_number(value)
  if not parsed or parsed <= 0 or parsed > MAX_SAFE_INTEGER
      or parsed ~= math.floor(parsed) then
    return nil
  end
  return string.format("%.0f", parsed)
end

local function has_secret_value(value)
  return value and value ~= "" and value ~= ngx.null
end

local function signing_secret_usable(secret)
  if not has_secret_value(secret) then
    return false
  end
  if type(secret) ~= "string" or #secret < MIN_SECRET_BYTES then
    if not short_resolved_secret_warned then
      short_resolved_secret_warned = true
      log_err("waiting-room: resolved queue token signing secret is shorter than "
        .. MIN_SECRET_BYTES .. " bytes")
    end
    return false
  end
  return true
end

local function effective_keys(conf)
  local configured = conf and conf.queue_token_keys
  if type(configured) == "table" then
    if #configured > 0 then
      -- The first key signs: if it is unusable, fail closed instead of
      -- promoting a rotation key to signing key.
      if not (configured[1] and signing_secret_usable(configured[1].secret)) then
        return {}
      end
      local usable = {}
      for _, entry in ipairs(configured) do
        if entry and signing_secret_usable(entry.secret) then
          usable[#usable + 1] = entry
        end
      end
      return usable
    end
    return {}
  end

  if conf and (has_secret_value(conf.queue_token_secret)
      or has_secret_value(conf.queue_token_previous_secret)) then
    if not deprecated_secret_fields_warned then
      deprecated_secret_fields_warned = true
      log_warn("waiting-room: queue_token_secret / queue_token_previous_secret "
        .. "are deprecated; use queue_token_keys")
    end
  end

  local keys = {}
  if not signing_secret_usable(conf and conf.queue_token_secret) then
    return keys
  end
  keys[#keys + 1] = { id = "default", secret = conf.queue_token_secret }
  if signing_secret_usable(conf and conf.queue_token_previous_secret) then
    keys[#keys + 1] = {
      id = "previous",
      secret = conf.queue_token_previous_secret,
    }
  end
  return keys
end

local function maybe_warn_weak_secrets(keys)
  if weak_secret_warned then
    return
  end
  for _, entry in ipairs(keys or {}) do
    local secret = entry and entry.secret
    if type(secret) == "string" and #secret < WEAK_SECRET_LENGTH then
      weak_secret_warned = true
      log_warn("waiting-room: queue token signing secret is shorter than "
        .. WEAK_SECRET_LENGTH .. " characters")
      return
    end
  end
end

local function signing_key(conf)
  local keys = effective_keys(conf)
  maybe_warn_weak_secrets(keys)
  return keys[1]
end

local function key_by_id(conf, kid)
  for _, entry in ipairs(effective_keys(conf)) do
    if entry.id == kid then
      return entry
    end
  end
  return nil
end

-- Every route polls (server_wait is not supported).
local function enabled(conf)
  return conf ~= nil
end

local function max_length(conf)
  local configured = tonumber(conf and conf.queue_token_max_length)
  if configured and configured > 0 then
    return configured
  end
  return DEFAULT_MAX_TOKEN_LENGTH
end

local function sha256_hmac_digest(secret_value, signed_value, verify)
  local ctx, err = openssl_hmac.new(secret_value, "sha256")
  if not ctx then
    log_err("waiting-room: queue token HMAC init failed: " .. tostring(err))
    return nil, verify and "token_verify_failed" or "token_sign_failed"
  end
  local ok, update_err = ctx:update(signed_value)
  if not ok then
    log_err("waiting-room: queue token HMAC update failed: " .. tostring(update_err))
    return nil, verify and "token_verify_failed" or "token_sign_failed"
  end
  local digest, final_err = ctx:final()
  if not digest then
    log_err("waiting-room: queue token HMAC final failed: " .. tostring(final_err))
    return nil, verify and "token_verify_failed" or "token_sign_failed"
  end
  return digest
end

local function hmac_sha256_b64(secret_value, signed_value, verify)
  local digest, err = sha256_hmac_digest(secret_value, signed_value, verify)
  if not digest then
    return nil, err
  end
  return ngx.encode_base64(digest)
end

local function sign_sha1(secret_value, payload_b64, token_prefix)
  local signed_value = token_prefix .. SEP .. payload_b64
  return ngx.encode_base64(ngx.hmac_sha1(secret_value, signed_value))
end

local function sign_wr3(secret_value, kid, payload_b64)
  local signed_value = PREFIX_V3 .. SEP .. kid .. SEP .. payload_b64
  return hmac_sha256_b64(secret_value, signed_value, false)
end

local function equal(a, b)
  if type(a) ~= "string" or type(b) ~= "string" then
    return false
  end

  local len_a = #a
  local len_b = #b
  local len = math.max(len_a, len_b)
  local diff = bit.bxor(len_a, len_b)
  for i = 1, len do
    local ba = a:byte(i) or 0
    local bb = b:byte(i) or 0
    diff = bit.bor(diff, bit.bxor(ba, bb))
  end
  return diff == 0
end

local function split_wr3(token)
  local prefix, kid, payload_b64, sig_b64 =
    token:match("^([^%.]+)%.([^%.]+)%.([^%.]+)%.([^%.]+)$")
  if prefix ~= PREFIX_V3 or not kid or not payload_b64 or not sig_b64 then
    return nil
  end
  if not kid:match(KEY_ID_PATTERN) or #kid < 1 or #kid > 32 then
    return nil
  end
  return kid, payload_b64, sig_b64
end

local function split_wr2(token)
  local prefix, payload_b64, sig_b64 =
    token:match("^([^%.]+)%.([^%.]+)%.([^%.]+)$")
  if prefix ~= PREFIX_V2 or not payload_b64 or not sig_b64 then
    return nil
  end
  return payload_b64, sig_b64, prefix
end

local function legacy_accepted(conf)
  return conf and conf.queue_token_accept_legacy == true
end

local function verify_legacy(route_key, token, conf)
  local payload_b64, sig_b64 = split_wr2(token)
  if not payload_b64 then
    return nil, "bad_format"
  end

  local matched = false
  for _, entry in ipairs(effective_keys(conf)) do
    local expected = sign_sha1(entry.secret, payload_b64, PREFIX_V2)
    matched = matched or equal(sig_b64, expected)
  end
  if not matched then
    return nil, "bad_signature"
  end
  return payload_b64, PREFIX_V2
end

function _M.enabled(conf)
  return enabled(conf)
end

function _M.max_length(conf)
  return max_length(conf)
end

function _M.route_hash(route_key)
  return route_hash(route_key)
end

function _M.redact(value)
  return short_hash(value)
end

function _M.hmac_sha256_base64(secret_value, signed_value)
  return hmac_sha256_b64(secret_value, signed_value, false)
end

function _M.hmac_sha256_raw(secret_value, signed_value)
  return sha256_hmac_digest(secret_value, signed_value, false)
end

function _M.constant_time_equal(a, b)
  return equal(a, b)
end

function _M.identity_hash(identity_type, value)
  if not value or value == "" then
    return nil
  end

  local prefix = identity_type == "consumer" and "c"
    or identity_type == "header" and "h"
    or "r"
  return prefix .. ":" .. ngx.md5(prefix .. ":" .. tostring(value))
end

function _M.poll_claim_id(route_key, token, payload, conf)
  if type(token) ~= "string" or token == "" or #token > max_length(conf) then
    return nil, "poll_claim_token_invalid"
  end
  if type(payload) ~= "table" or payload.cv ~= 2
      or payload.r ~= route_hash(route_key)
      or type(payload.m) ~= "string" or payload.m == ""
      or type(payload.qs) ~= "string"
      or canonical_queue_score(payload.qs) ~= payload.qs then
    return nil, "poll_claim_payload_invalid"
  end
  return "poll-token-v1:" .. ngx.md5("wr:poll-claim:v1\0" .. token)
end

function _M.issue(route_key, member_id, queue_score, conf, observation)
  if not enabled(conf) then
    return nil, "queue_token_not_applicable"
  end

  local key = signing_key(conf)
  if not key then
    return nil, "queue_token_secret_missing"
  end

  local secret_value = key.secret
  local kid = key.id
  local issued_at = finite_number(type(observation) == "table"
    and observation.redis_now or nil)
  local score = canonical_queue_score(queue_score)
  if not issued_at or issued_at <= 0 then
    return nil, "redis_time_missing"
  end
  if not score then
    return nil, "queue_score_invalid"
  end
  local payload = {
    r = route_hash(route_key),
    m = member_id,
    mh = ngx.md5("member:" .. tostring(member_id or "")),
    iat = issued_at,
    exp = issued_at + token_ttl(conf),
    cv = 2,
    qs = score,
    obs = issued_at,
  }

  if type(observation) == "table" then
    local position = tonumber(observation.position)
    if position and position >= 0 then
      payload.pos = position
    end

    local queue_size = tonumber(observation.queue_size)
    if queue_size and queue_size >= 0 then
      payload.qsz = queue_size
    end

    local inflight = tonumber(observation.inflight)
    if inflight and inflight >= 0 then
      payload.inf = inflight
    end

    local observed_at = issued_at

    local queue_eta = tonumber(observation.queue_eta)
    if queue_eta and queue_eta > 0 then
      payload.eta = queue_eta
    end

    local eta_mode = observation.eta_mode
    if type(eta_mode) == "string" and eta_mode ~= "" then
      payload.em = eta_mode
    end

    local poll_after = tonumber(observation.poll_after)
    if poll_after and poll_after > 0 then
      payload.ph = poll_after
    end

    local display_eta = tonumber(observation.display_eta)
    if display_eta and display_eta > 0 then
      payload.ds = display_eta
    end

    local display_queue_eta = tonumber(observation.display_queue_eta)
    if display_queue_eta and display_queue_eta > 0 then
      payload.dq = display_queue_eta
    end

    local display_processing_hint = tonumber(observation.display_processing_hint)
    if display_processing_hint and display_processing_hint > 0 then
      payload.dp = display_processing_hint
    end

    local initial_eta = tonumber(observation.initial_eta)
    if initial_eta and initial_eta > 0 then
      payload.iet = initial_eta
    elseif queue_eta and queue_eta > 0
      and observation.initial_eta_missing ~= true then
      payload.iet = queue_eta
    end

    local initial_observed_at = tonumber(observation.initial_observed_at)
    if initial_observed_at and initial_observed_at > 0 then
      payload.iobs = initial_observed_at
    elseif observed_at and observed_at > 0 and payload.iet then
      payload.iobs = observed_at
    end

    local initial_eta_mode = observation.initial_eta_mode
    if type(initial_eta_mode) == "string" and initial_eta_mode ~= "" then
      payload.iem = initial_eta_mode
    elseif type(eta_mode) == "string" and eta_mode ~= "" and payload.iet then
      payload.iem = eta_mode
    end

    local near_head_observed_at = tonumber(observation.near_head_observed_at)
    if near_head_observed_at and near_head_observed_at > 0 then
      payload.nhobs = near_head_observed_at
    end

  end

  local function encode_token()
    local json_payload = cjson.encode(payload)
    if not json_payload then
      return nil, "encode_error"
    end

    local payload_b64 = ngx.encode_base64(json_payload)
    local sig_b64, sign_err = sign_wr3(secret_value, kid, payload_b64)
    if not sig_b64 then
      return nil, sign_err or "token_sign_failed"
    end
    return PREFIX_V3 .. SEP .. kid .. SEP .. payload_b64 .. SEP .. sig_b64
  end

  local token, encode_err = encode_token()
  if not token then
    return nil, encode_err
  end

  local token_max_length = max_length(conf)
  if #token > token_max_length then
    payload.ds = nil
    payload.dq = nil
    payload.dp = nil
    payload.nhobs = nil
    token, encode_err = encode_token()
    if not token then
      return nil, encode_err
    end
  end

  if #token > token_max_length then
    return nil, "too_large"
  end
  return token
end

function _M.resolve(route_key, token, conf)
  if type(token) ~= "string" or token == "" then
    return nil, "bad_format"
  end

  local token_max_length = max_length(conf)
  if #token > token_max_length then
    return nil, "too_large"
  end

  local keys = effective_keys(conf)
  if #keys == 0 then
    return nil, "secret_missing"
  end
  maybe_warn_weak_secrets(keys)

  local payload_b64
  local wr3_kid, wr3_payload, wr3_sig = split_wr3(token)
  if wr3_kid then
    local entry = key_by_id(conf, wr3_kid)
    if not entry then
      return nil, "bad_signature"
    end
    local signed_value = PREFIX_V3 .. SEP .. wr3_kid .. SEP .. wr3_payload
    local expected, sign_err = hmac_sha256_b64(entry.secret, signed_value, true)
    if not expected then
      return nil, sign_err or "token_verify_failed"
    end
    if not equal(wr3_sig, expected) then
      return nil, "bad_signature"
    end
    payload_b64 = wr3_payload
  elseif legacy_accepted(conf) then
    local legacy_payload, legacy_err = verify_legacy(route_key, token, conf)
    if not legacy_payload then
      return nil, legacy_err
    end
    payload_b64 = legacy_payload
  else
    return nil, "bad_format"
  end

  local json_payload = ngx.decode_base64(payload_b64)
  if not json_payload then
    return nil, "decode_error"
  end

  local payload = cjson.decode(json_payload)
  if type(payload) ~= "table" then
    return nil, "decode_error"
  end

  if payload.r ~= route_hash(route_key) then
    return nil, "route_mismatch"
  end
  if not payload.m or payload.m == "" then
    return nil, "missing_member"
  end
  if payload.mh ~= ngx.md5("member:" .. tostring(payload.m)) then
    return nil, "member_hash_mismatch"
  end

  if payload.cv ~= 2 then
    return nil, "unsupported_clock_version"
  end
  local issued_at = finite_number(payload.iat)
  local expires_at = finite_number(payload.exp)
  local observed_at = finite_number(payload.obs)
  local score = type(payload.qs) == "string"
    and canonical_queue_score(payload.qs) or nil
  if type(payload.m) ~= "string" or payload.m == ""
      or not issued_at or issued_at <= 0
      or not expires_at or expires_at <= issued_at
      or not observed_at or observed_at ~= issued_at
      or not score or score ~= payload.qs then
    return nil, "invalid_cluster_clock_payload"
  end
  return payload.m, payload
end

return _M