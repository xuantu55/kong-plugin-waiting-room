---
-- Fixed Redis key builder for the V7 polling-MVP Cluster contract.
--
-- This module is intentionally transport-free. It owns only deterministic
-- names, owner validation, opaque route-bound members, and metadata inputs.
-- Redis commands and Cluster routing belong to the storage transport.
--

local ngx = ngx
local openssl_digest = require "resty.openssl.digest"
local math_huge = math.huge
local string_format = string.format
local string_lower = string.lower
local string_byte = string.byte
local table_concat = table.concat
local tostring = tostring
local type = type

local _M = {
  VERSION = "7.0.0",
  LAYOUT_VERSION = 7,
  CONTRACT = "polling-mvp-1",
}

local KEY_PREFIX = "wr:v7"
local CAPACITY_GROUP_MAX_LENGTH = 128

local FIXED_KEY_SPECS = {
  { suffix = "meta", redis_type = "hash" },
  { suffix = "queue", redis_type = "zset" },
  { suffix = "leases", redis_type = "zset" },
  { suffix = "poll_times", redis_type = "zset" },
  { suffix = "eta", redis_type = "hash" },
  -- Cross-request polling claim recovery is kept in two fixed, owner-scoped
  -- containers. Dynamic claim identities are members/fields, never Redis keys.
  { suffix = "claims", redis_type = "hash" },
  { suffix = "claim_expiries", redis_type = "zset" },
}

-- Only fields which alter capacity, lease lifetime, queue membership, cleanup,
-- or fairness belong in the shared-owner digests. Secrets, endpoints, pool
-- tuning, metrics, and payload-cache settings are intentionally excluded.
-- These are soft tunables: they travel as ARGV per call and
-- their tuning_digest only detects disagreement between nodes. The legacy
-- capacity_config_digest over the same rows (plus pacing) is still computed
-- exactly as before and written when meta is created, because nodes running
-- the previous release keep comparing it during a rolling upgrade.
local CAPACITY_CONFIG_SPECS = {
  { name = "limit", default = 100 },
  { name = "lease_ttl", default = 30 },
  { name = "queue_max_size", default = 1000 },
  { name = "queue_timeout", default = 120 },
  { name = "polling_idle_timeout", default = 210 },
  { name = "cleanup_batch", default = 100 },
  { name = "fifo_mode", default = "relaxed" },
  { name = "claim_window", default = 0 },
  { name = "unique_by" },
  { name = "header_name" },
  -- Token lifetime and accepted size alter whether queued clients can retain
  -- and exercise their claim opportunity across routes sharing one owner.
  -- Signing secrets remain excluded so metadata never contains secret-derived
  -- material, but these public compatibility bounds must agree.
  { name = "queue_token_ttl", default = 0 },
  { name = "queue_token_max_length", default = 4096 },
  -- Shared ETA writers must agree when routes share one capacity owner.
  { name = "enable_adaptive_eta", default = true },
  { name = "adaptive_eta_shared_redis_enabled", default = true },
  { name = "adaptive_eta_ewma_alpha", default = 0.2 },
  { name = "adaptive_eta_sample_ttl", default = 30 },
  { name = "adaptive_eta_cache_ttl", default = 2 },
  { name = "eta_fallback_slot_seconds" },
  -- Poll hints and token pacing alter claim opportunities and therefore the
  -- fairness observed by routes sharing a queue, even though they do not alter
  -- the hard capacity counter.
  { name = "retry_after", default = 2 },
  { name = "poll_hint_idle_safety_margin", default = 0.5 },
  { name = "enable_adaptive_retry_after", default = true },
  { name = "adaptive_retry_after_min", default = 0.5 },
  { name = "adaptive_retry_after_max", default = 3 },
  { name = "adaptive_retry_after_factor", default = 0.4 },
  { name = "adaptive_retry_after_jitter", default = 0 },
  -- Queue-token pacing was removed in 3.2 (deprecated no-ops). The rows stay
  -- in the legacy digest only, so meta created by this release carries the
  -- digest a previous-release node with the same config expects. They are
  -- not tunables and are left out of tuning_digest.
  { name = "queue_token_pacing_enabled", default = false, legacy_only = true },
  { name = "queue_token_pacing_min_delay", default = 0.1, legacy_only = true },
  { name = "queue_token_pacing_max_delay", default = 0.25, legacy_only = true },
  { name = "queue_token_pacing_safety_margin", default = 0, legacy_only = true },
}

local NULL_VALUE = {}

local function is_null(value)
  return value == nil or (ngx and ngx.null ~= nil and value == ngx.null)
end

local function md5_hex(value)
  if not ngx or type(ngx.md5) ~= "function" then
    return nil, "ngx.md5 is required for Redis V7 key derivation"
  end

  local ok, digest = pcall(ngx.md5, value)
  if not ok then
    return nil, "ngx.md5 failed for Redis V7 key derivation"
  end
  if type(digest) ~= "string" or #digest ~= 32
      or not digest:match("^[0-9A-Fa-f]+$") then
    return nil, "ngx.md5 must return a 32-character hexadecimal digest"
  end

  return string_lower(digest)
end

local function sha256_hex(value)
  local digest, new_err = openssl_digest.new("sha256")
  if not digest then
    return nil, "SHA-256 initialization failed: " .. tostring(new_err or "unknown")
  end

  local updated, update_err = digest:update(value)
  if not updated then
    return nil, "SHA-256 update failed: " .. tostring(update_err or "unknown")
  end

  local binary, final_err = digest:final()
  if type(binary) ~= "string" or #binary ~= 32 then
    return nil, "SHA-256 finalization failed: " .. tostring(final_err or "invalid digest")
  end

  local encoded = {}
  for index = 1, #binary do
    encoded[index] = string_format("%02x", string_byte(binary, index))
  end
  return table_concat(encoded)
end

local function validate_route_key(route_key)
  if type(route_key) ~= "string" or route_key == "" then
    return nil, "route_key must be a non-empty string"
  end
  return true
end

function _M.validate_capacity_group(capacity_group)
  if type(capacity_group) ~= "string"
      or #capacity_group < 1
      or #capacity_group > CAPACITY_GROUP_MAX_LENGTH
      or not capacity_group:match("^[A-Za-z0-9._%-]+$") then
    return nil,
      "capacity_group must be 1..128 characters from [A-Za-z0-9._-]"
  end
  return true
end

--- Return the canonical logical owner.
-- A capacity group owns the slot when provided; otherwise the route/service
-- route_key owns it. The MD5 preimages are part of the public V7 contract.
function _M.owner(route_key, capacity_group)
  local owner_kind
  local preimage
  local canonical_owner

  if not is_null(capacity_group) then
    local ok, err = _M.validate_capacity_group(capacity_group)
    if not ok then
      return nil, err
    end
    owner_kind = "capacity_group"
    preimage = "capacity-group:" .. capacity_group
    canonical_owner = capacity_group
  else
    local ok, err = validate_route_key(route_key)
    if not ok then
      return nil, err
    end
    owner_kind = "route"
    preimage = "route:" .. route_key
    canonical_owner = route_key
  end

  local tag, err = md5_hex(preimage)
  if not tag then
    return nil, err
  end

  -- The Cluster hash tag intentionally remains the V4-compatible MD5. A
  -- separate domain-separated SHA-256 binds metadata to the logical owner so
  -- an accidental or adversarial MD5 slot-tag collision cannot silently merge
  -- two route/group contracts.
  local digest, digest_err = sha256_hex("wr:v7:owner\0" .. owner_kind
    .. "\0" .. #canonical_owner .. ":" .. canonical_owner)
  if not digest then
    return nil, digest_err
  end

  return {
    kind = owner_kind,
    tag = tag,
    digest = digest,
  }
end

function _M.owner_tag(route_key, capacity_group)
  local owner, err = _M.owner(route_key, capacity_group)
  if not owner then
    return nil, err
  end
  return owner.tag
end

local function validate_owner_tag(owner_tag)
  if type(owner_tag) ~= "string" or #owner_tag ~= 32
      or not owner_tag:match("^[0-9a-f]+$") then
    return nil, "owner_tag must be a lowercase 32-character hexadecimal digest"
  end
  return true
end

function _M.base_for_owner_tag(owner_tag)
  local ok, err = validate_owner_tag(owner_tag)
  if not ok then
    return nil, err
  end
  return KEY_PREFIX .. ":{" .. owner_tag .. "}"
end

function _M.keys_for_owner_tag(owner_tag)
  local base, err = _M.base_for_owner_tag(owner_tag)
  if not base then
    return nil, err
  end

  local keys = {}
  for _, spec in ipairs(FIXED_KEY_SPECS) do
    keys[spec.suffix] = base .. ":" .. spec.suffix
  end
  return keys
end

--- Build the complete, fixed V7 polling-MVP key registry.
-- Returns keys plus the owner record so callers do not need to hash twice.
function _M.keys(route_key, capacity_group)
  local owner, err = _M.owner(route_key, capacity_group)
  if not owner then
    return nil, err
  end

  local keys, keys_err = _M.keys_for_owner_tag(owner.tag)
  if not keys then
    return nil, keys_err
  end
  return keys, owner
end

function _M.key_specs()
  local copy = {}
  for i, spec in ipairs(FIXED_KEY_SPECS) do
    copy[i] = {
      suffix = spec.suffix,
      redis_type = spec.redis_type,
    }
  end
  return copy
end

function _M.fixed_key_types()
  local result = {}
  for _, spec in ipairs(FIXED_KEY_SPECS) do
    result[spec.suffix] = spec.redis_type
  end
  return result
end

local MEMBER_KINDS = {
  queue = "q",
  lease = "l",
  claim = "c",
}

--- Build an opaque member scoped to its original route.
-- Members may be dynamic values inside fixed ZSETs; they are never Redis keys.
-- Length prefixes make the digest input unambiguous for arbitrary identifiers.
function _M.route_bound_member(route_key, member_kind, value)
  local ok, err = validate_route_key(route_key)
  if not ok then
    return nil, err
  end

  local prefix = MEMBER_KINDS[member_kind]
  if not prefix then
    return nil, "member_kind must be 'queue', 'lease', or 'claim'"
  end
  if type(value) ~= "string" or value == "" then
    return nil, "member value must be a non-empty string"
  end

  local route_tag, route_err = md5_hex("route:" .. route_key)
  if not route_tag then
    return nil, route_err
  end
  local member_preimage = "member:" .. member_kind
    .. ":" .. #route_key .. ":" .. route_key
    .. ":" .. #value .. ":" .. value
  local member_digest, member_err = md5_hex(member_preimage)
  if not member_digest then
    return nil, member_err
  end

  return prefix .. ":" .. route_tag .. ":" .. member_digest
end

function _M.queue_member(route_key, identity)
  return _M.route_bound_member(route_key, "queue", identity)
end

function _M.lease_member(route_key, request_id)
  return _M.route_bound_member(route_key, "lease", request_id)
end

function _M.claim_member(route_key, claim_id)
  return _M.route_bound_member(route_key, "claim", claim_id)
end

local function canonical_scalar(value)
  if value == NULL_VALUE then
    return "z:0:"
  end

  local value_type = type(value)
  local encoded
  local type_code
  if value_type == "string" then
    encoded = value
    type_code = "s"
  elseif value_type == "number" then
    if value ~= value or value == math_huge or value == -math_huge then
      return nil, "number must be finite"
    end
    if value == 0 then
      value = 0 -- canonicalize negative zero
    end
    encoded = string_format("%.17g", value)
    type_code = "n"
  elseif value_type == "boolean" then
    encoded = value and "1" or "0"
    type_code = "b"
  else
    return nil, "value must be a string, number, boolean, or null"
  end

  return type_code .. ":" .. #encoded .. ":" .. encoded
end

local function config_input(conf, include_legacy)
  if conf == nil then
    conf = {}
  end
  if type(conf) ~= "table" or (ngx and ngx.null ~= nil and conf == ngx.null) then
    return nil, "capacity config must be a table"
  end

  local parts = {
    "layout_version=7",
    "contract=polling-mvp-1",
  }

  for _, spec in ipairs(CAPACITY_CONFIG_SPECS) do
    if include_legacy or not spec.legacy_only then
      local value = conf[spec.name]
      if is_null(value) then
        if spec.default ~= nil then
          value = spec.default
        else
          value = NULL_VALUE
        end
      end

      local encoded, err = canonical_scalar(value)
      if not encoded then
        return nil, "capacity config field '" .. spec.name .. "' " .. err
      end
      parts[#parts + 1] = spec.name .. "=" .. encoded
    end
  end

  return table_concat(parts, "\n")
end

--- Return the canonical, secret-free input used for capacity_config_digest.
-- Defaults are materialized so an omitted default and an explicitly configured
-- default produce identical metadata across routes sharing a capacity group.
function _M.capacity_config_digest_input(conf)
  return config_input(conf, true)
end

function _M.capacity_config_digest(conf)
  local input, err = _M.capacity_config_digest_input(conf)
  if not input then
    return nil, err
  end
  return sha256_hex("wr:v7:capacity-config\0" .. input)
end

function _M.capacity_config_fields()
  local fields = {}
  for i, spec in ipairs(CAPACITY_CONFIG_SPECS) do
    fields[i] = spec.name
  end
  return fields
end

--- Soft digest of the tunables. The last writer stores it as
-- meta.tuning_digest; a caller whose digest differs reports a disagreement
-- and proceeds with its own ARGV values.
function _M.tuning_digest(conf)
  local input, err = config_input(conf, false)
  if not input then
    return nil, err
  end
  return sha256_hex("wr:v7:tuning\0" .. input)
end

function _M.tuning_fields()
  local fields = {}
  for _, spec in ipairs(CAPACITY_CONFIG_SPECS) do
    if not spec.legacy_only then
      fields[#fields + 1] = spec.name
    end
  end
  return fields
end

--- Owner metadata. The hard identity (compared on every call; a mismatch
-- fails closed) is layout_version, contract, owner_kind and owner_digest.
-- capacity_config_digest is written only when meta is created, for nodes of
-- the previous release; tuning_digest is soft.
function _M.meta_identity(route_key, capacity_group, conf)
  local owner, owner_err = _M.owner(route_key, capacity_group)
  if not owner then
    return nil, owner_err
  end
  local config_digest, config_err = _M.capacity_config_digest(conf)
  if not config_digest then
    return nil, config_err
  end
  local tuning_digest, tuning_err = _M.tuning_digest(conf)
  if not tuning_digest then
    return nil, tuning_err
  end

  return {
    layout_version = tostring(_M.LAYOUT_VERSION),
    contract = _M.CONTRACT,
    owner_kind = owner.kind,
    owner_digest = owner.digest,
    capacity_config_digest = config_digest,
    tuning_digest = tuning_digest,
  }, owner
end

--- Creation-only metadata, including the two monotonic counters in B:meta.
-- Callers must initialize the complete record with the atomic ensure_meta
-- create/validate script; per-field HSETNX and replaying HSET are both unsafe.
function _M.initial_meta(route_key, capacity_group, conf)
  local fields, owner_or_err = _M.meta_identity(route_key, capacity_group, conf)
  if not fields then
    return nil, owner_or_err
  end
  fields.queue_remove_seq = "0"
  fields.enqueue_seq = "0"
  return fields, owner_or_err
end

return _M
