---
-- Redis polling adapter for the wr:v7 contract, on standalone Redis and
-- Redis Cluster alike (the hash-tagged keys are harmless on standalone). It
-- exposes no server-wait, subscriber or payload behavior. All Redis access
-- goes through redis_transport (one interface, one implementation per mode).

local ngx = ngx
local ngx_null = ngx and ngx.null
local floor = math.floor
local ceil = math.ceil
local huge = math.huge
local max = math.max
local min = math.min
local tonumber = tonumber
local tostring = tostring
local type = type
local table_concat = table.concat

local keys_v7 = require "kong.plugins.waiting-room.redis_v7_keys"
local scripts = require "kong.plugins.waiting-room.storage_redis_scripts_v7"
local redis_transport = require "kong.plugins.waiting-room.redis_transport"
local redis_identity = require "kong.plugins.waiting-room.redis_identity"
local metrics = require "kong.plugins.waiting-room.metrics"

local _M = {
  VERSION = "5.0.0-polling-mvp-1",
}

local Adapter = {}
Adapter.__index = Adapter

local SEQUENCE_ENABLED = 1
local DEFAULT_LIMIT = 100
local DEFAULT_QUEUE_MAX_SIZE = 1000
local DEFAULT_IDLE_THRESHOLD = 210
local DEFAULT_CLEANUP_BATCH = 100
local MAX_CLEANUP_BATCH = 1000
local MAX_LEASE_RENEW_BATCH = 100
local MAX_SAFE_INTEGER = 9007199254740991
local ZOMBIE_SKIP_CAP = 2
local DEFAULT_ETA_ALPHA = 0.2
local DEFAULT_ETA_SAMPLE_TTL = 30
local DEFAULT_ETA_CACHE_TTL = 2
local ETA_STORAGE_MIN_TTL = 120
local ETA_STORAGE_MAX_TTL = 600
local DEFAULT_META_CACHE_TTL = 300
local DEFAULT_META_CACHE_MAX_ENTRIES = 16384
local DISAGREEMENT_WARN_INTERVAL = 60
local DISAGREEMENT_WARN_MAX_ENTRIES = 1024
local DEFAULT_ETA_CACHE_MAX_ENTRIES = 8192
local MIN_WORKER_CACHE_MAX_ENTRIES = 1
local MAX_WORKER_CACHE_MAX_ENTRIES = 65536
local DEFAULT_QUEUE_TIMEOUT = 120
local DEFAULT_LEASE_TTL = 30
local BACKGROUND_RETENTION_MIN_TTL = 3600
local BACKGROUND_RETENTION_MARGIN = 360
local BACKGROUND_RETENTION_MAX_TTL = 90000
local REDIS_DEADLINE_EXCEEDED = "Redis Cluster operation deadline exceeded"
local REDIS_WRITE_UNAVAILABLE = "redis_write_unavailable"
local WRITE_QUORUM_UNAVAILABLE = "write_quorum_unavailable"
local SHARD_UNAVAILABLE = "shard_unavailable"
local SHARD_WRITE_UNAVAILABLE = "shard_write_unavailable"
local ROUTE_APPLICATION = "route_application"

-- Map a transport outcome to the circuit breaker's error kind.
local function circuit_error_kind(outcome)
  if outcome == "ambiguous" or outcome == "rejected" then
    return SHARD_UNAVAILABLE
  end
  if outcome == WRITE_QUORUM_UNAVAILABLE then
    return SHARD_WRITE_UNAVAILABLE
  end
  if outcome == "definite" then
    return ROUTE_APPLICATION
  end
  return nil
end

local function background_retention_ttl(conf)
  local queue_timeout = tonumber(conf.queue_timeout or DEFAULT_QUEUE_TIMEOUT)
  local idle_timeout = tonumber(
    conf.polling_idle_timeout or DEFAULT_IDLE_THRESHOLD)
  local lease_ttl = tonumber(conf.lease_ttl or DEFAULT_LEASE_TTL)
  for _, value in ipairs({ queue_timeout, idle_timeout, lease_ttl }) do
    if not value or value < 0 or value == huge or value ~= value then
      return nil, "Redis V7 background retention is invalid"
    end
  end
  local retention = max(BACKGROUND_RETENTION_MIN_TTL,
    ceil(max(queue_timeout, idle_timeout, lease_ttl))
      + BACKGROUND_RETENTION_MARGIN)
  if retention > BACKGROUND_RETENTION_MAX_TTL then
    return nil, "Redis V7 background retention exceeds the bounded horizon"
  end
  return retention
end

local function make_background_descriptor(route_key, conf, identity,
    background_identity)
  if type(route_key) ~= "string" or route_key == "" or #route_key > 512 then
    return nil, "Redis V7 background route identity is invalid"
  end
  if type(background_identity) ~= "table"
      or type(background_identity.transport_digest) ~= "string"
      or #background_identity.transport_digest ~= 32
      or not background_identity.transport_digest:match("^[0-9a-f]+$")
      or type(background_identity.runtime_digest) ~= "string"
      or #background_identity.runtime_digest ~= 32
      or not background_identity.runtime_digest:match("^[0-9a-f]+$") then
    return nil, "Redis Cluster background transport identity is invalid"
  end
  if type(identity.owner_digest) ~= "string" or #identity.owner_digest ~= 64
      or not identity.owner_digest:match("^[0-9a-f]+$")
      or type(identity.capacity_config_digest) ~= "string"
      or #identity.capacity_config_digest ~= 64
      or not identity.capacity_config_digest:match("^[0-9a-f]+$") then
    return nil, "Redis V7 background owner identity is invalid"
  end
  local retention_ttl, retention_err = background_retention_ttl(conf)
  if not retention_ttl then return nil, retention_err end
  return {
    version = 1,
    fingerprint = table_concat({
      background_identity.transport_digest,
      identity.owner_digest,
      identity.capacity_config_digest,
      background_identity.runtime_digest,
    }, ":"),
    transport_digest = background_identity.transport_digest,
    owner_digest = identity.owner_digest,
    capacity_config_digest = identity.capacity_config_digest,
    runtime_digest = background_identity.runtime_digest,
    route_key = route_key,
    retention_ttl = retention_ttl,
  }
end

function _M.background_descriptor(route_key, conf)
  if type(conf) ~= "table" then
    return nil, "Redis V7 config is required"
  end
  local identity, identity_err = keys_v7.meta_identity(
    route_key, conf.capacity_group, conf)
  if not identity then
    return nil, identity_err
  end
  local background_identity, background_err =
    redis_identity.background_identity(conf)
  if not background_identity then
    return nil, background_err
  end
  return make_background_descriptor(
    route_key, conf, identity, background_identity)
end

-- Worker-local bounded LRU caches. Keys contain only transport/owner/config
-- digests. Expiry/eviction is deliberately fail-safe: losing an ensured_meta
-- entry can only force the exact metadata fence to run again.
local function new_lru()
  return {
    entries = {},
    size = 0,
  }
end

local ensured_meta = new_lru()
local eta_samples = new_lru()
-- Config-disagreement warning deadline per owner and tunable set.
-- Its own small bounded map, so preflight-cache eviction cannot shorten the
-- warning interval.
local function new_warned_map()
  return { entries = {}, size = 0, next_sweep = 0, sweeps = 0 }
end
local disagreement_warned = new_warned_map()

local function lru_detach(cache, entry)
  local previous = entry.previous
  local following = entry.following
  if previous then previous.following = following else cache.head = following end
  if following then following.previous = previous else cache.tail = previous end
  entry.previous = nil
  entry.following = nil
end

local function lru_promote(cache, entry)
  if cache.head == entry then return end
  lru_detach(cache, entry)
  entry.following = cache.head
  if cache.head then cache.head.previous = entry else cache.tail = entry end
  cache.head = entry
end

local function lru_delete(cache, key)
  local entry = cache.entries[key]
  if not entry then return end
  lru_detach(cache, entry)
  cache.entries[key] = nil
  cache.size = cache.size - 1
end

local function lru_clear(cache, limit)
  cache.entries = {}
  cache.size = 0
  cache.head = nil
  cache.tail = nil
  cache.limit = limit
end

local function lru_configure(cache, requested_limit)
  if not cache.limit then
    cache.limit = requested_limit
  elseif requested_limit < cache.limit then
    -- Cache caps are worker-wide. Keep the smallest configured cap seen by the
    -- worker and clear by replacing references, not by scanning old entries.
    lru_clear(cache, requested_limit)
  end
  return cache.limit
end

local function lru_get(cache, key, timestamp)
  local entry = cache.entries[key]
  if not entry then return nil end
  if entry.expires_at and entry.expires_at <= timestamp then
    lru_delete(cache, key)
    return nil
  end
  lru_promote(cache, entry)
  return entry.value
end

local function lru_put(cache, key, value, expires_at, requested_limit)
  local limit = lru_configure(cache, requested_limit)
  local entry = cache.entries[key]
  if entry then
    entry.value = value
    entry.expires_at = expires_at
    lru_promote(cache, entry)
    return
  end
  if cache.size >= limit then
    lru_delete(cache, cache.tail.key)
  end
  entry = {
    key = key,
    value = value,
    expires_at = expires_at,
    following = cache.head,
  }
  if cache.head then cache.head.previous = entry else cache.tail = entry end
  cache.head = entry
  cache.entries[key] = entry
  cache.size = cache.size + 1
end

local function now()
  if ngx and type(ngx.now) == "function" then
    return ngx.now()
  end
  return os.time()
end

local function is_null(value)
  return value == nil or value == ngx_null
end

local function safe_error(err, fallback)
  if type(err) == "string" and err ~= "" then
    return err
  end
  return fallback
end

local function required_number(result, index, operation)
  if type(result) ~= "table" then
    return nil, operation .. "_invalid_result"
  end
  local raw = result[index]
  if is_null(raw) then
    return nil, operation .. "_missing_field_" .. index
  end
  local value = tonumber(raw)
  if not value or value ~= value or value == huge or value == -huge then
    return nil, operation .. "_invalid_field_" .. index
  end
  return value
end

local function required_nonnegative_integer(result, index, operation)
  local value, err = required_number(result, index, operation)
  if value == nil then return nil, err end
  if value < 0 or value ~= floor(value) then
    return nil, operation .. "_invalid_field_" .. index
  end
  return value
end

local function sequence_value(result, index, operation, allow_not_fetched)
  local value, err = required_number(result, index, operation)
  if value == nil then return nil, err end
  if allow_not_fetched and value == -1 then return nil end
  if value < 0 or value ~= floor(value) then
    return nil, operation .. "_invalid_sequence"
  end
  return value
end

local function positive_number(value, default, label)
  if is_null(value) then value = default end
  local parsed = tonumber(value)
  if not parsed or parsed ~= parsed or parsed == huge or parsed == -huge
      or parsed <= 0 then
    return nil, label .. " must be positive"
  end
  return parsed
end

local function nonnegative_number(value, default, label)
  if is_null(value) then value = default end
  local parsed = tonumber(value)
  if not parsed or parsed ~= parsed or parsed == huge or parsed == -huge
      or parsed < 0 then
    return nil, label .. " must be nonnegative"
  end
  return parsed
end

local function bounded_integer(value, default, minimum, maximum, label)
  if is_null(value) then value = default end
  local parsed = tonumber(value)
  if not parsed or parsed ~= floor(parsed)
      or parsed < minimum or parsed > maximum then
    return nil, label .. " must be an integer from " .. minimum .. " to " .. maximum
  end
  return parsed
end

local function canonical_integer_string(value, minimum, maximum, label)
  if type(value) ~= "string" or not value:match("^[1-9]%d*$") then
    return nil, label .. " must be a canonical decimal integer string"
  end
  local parsed = tonumber(value)
  if not parsed or parsed ~= floor(parsed)
      or parsed < minimum or parsed > maximum
      or string.format("%.0f", parsed) ~= value then
    return nil, label .. " must be an exact integer from "
      .. minimum .. " to " .. maximum
  end
  -- Preserve the signed bytes. The transport serializes Lua numbers through
  -- tostring(), which rounds realistic epoch-microsecond scores (~1.7e15).
  return value
end

local function effective_claim_window(conf, limit)
  if conf.fifo_mode == "strict" then return 1 end
  local configured = tonumber(conf.claim_window)
  if configured and configured > 0 then return configured end
  return min(limit, 100)
end

-- Seconds an entry ahead may stay silent before a poller behind it may skip
-- it: 3 x the largest poll hint clients are sent, at least 10 s. A long
-- hint gets a long grace (a live head polling every 20 s is not silent at
-- 15 s); the grace is at most polling_idle_timeout, where eviction takes over.
local HEAD_GRACE_MIN = 10

local function head_grace(conf)
  local hint = tonumber(conf.retry_after) or 2
  if conf.enable_adaptive_retry_after ~= false then
    -- A client without an ETA falls back to retry_after.
    hint = max(hint, (tonumber(conf.adaptive_retry_after_max) or 3)
      * (1 + min(tonumber(conf.adaptive_retry_after_jitter) or 0, 0.5)))
  end
  -- The hint on the wire: capped below polling_idle_timeout by the safety
  -- margin (helpers.cap_poll_hint_for_idle_timeout), then whole seconds
  -- (Retry-After).
  local idle = tonumber(conf.polling_idle_timeout) or 210
  if idle > 0 then
    local margin = tonumber(conf.poll_hint_idle_safety_margin) or 0.5
    if margin <= 0 then margin = 0.001 end
    local idle_cap = idle - margin
    if idle_cap <= 0 then idle_cap = idle * 0.5 end
    if idle_cap > 0 and hint > idle_cap then hint = idle_cap end
  end
  hint = math.ceil(hint)
  -- At most polling_idle_timeout: the entry is evicted there anyway, and a
  -- tighter cap could fall below the hint itself on a short idle timeout.
  return min(max(HEAD_GRACE_MIN, 3 * hint), idle)
end

local function eta_alpha(conf)
  local value = tonumber(conf.adaptive_eta_ewma_alpha) or DEFAULT_ETA_ALPHA
  if value <= 0 or value > 1 then return DEFAULT_ETA_ALPHA end
  return value
end

local function eta_sample_ttl(conf)
  local value = tonumber(conf.adaptive_eta_sample_ttl) or DEFAULT_ETA_SAMPLE_TTL
  if value < 1 then return DEFAULT_ETA_SAMPLE_TTL end
  return value
end

local function eta_storage_ttl(conf)
  local value = eta_sample_ttl(conf) * 10
  value = max(value, ETA_STORAGE_MIN_TTL)
  return min(value, ETA_STORAGE_MAX_TTL)
end

local function eta_cache_ttl(conf, override)
  local value = tonumber(override)
  if value == nil then
    value = tonumber(conf.adaptive_eta_cache_ttl) or DEFAULT_ETA_CACHE_TTL
  end
  if value < 0 then return 0 end
  return value
end

local function eta_snapshot_enabled(self)
  return self.conf.enable_adaptive_eta ~= false
    and self.conf.adaptive_eta_shared_redis_enabled ~= false
end

local function remember_inline_eta(self, result, index, operation, enabled)
  if type(result) ~= "table" then
    return nil, operation .. "_invalid_result"
  end
  local raw_avg = result[index]
  local count, count_err = required_nonnegative_integer(result, index + 1, operation)
  local age, age_err = required_number(result, index + 2, operation)
  if count == nil or age == nil or is_null(raw_avg) then
    return nil, count_err or age_err or operation .. "_missing_eta_snapshot"
  end

  if not enabled then
    if raw_avg ~= "" or count ~= 0 or age ~= -1 then
      return nil, operation .. "_invalid_disabled_eta_snapshot"
    end
    self._inline_eta_sample = nil
    return true
  end

  local timestamp = now()
  if raw_avg == "" then
    if count ~= 0 or age ~= -1 then
      return nil, operation .. "_invalid_missing_eta_snapshot"
    end
    self._inline_eta_sample = {
      missing = true,
      observed_at = timestamp,
    }
    return true
  end

  local avg = tonumber(raw_avg)
  if not avg or avg ~= avg or avg == huge or avg == -huge or avg <= 0
      or age < 0 then
    return nil, operation .. "_invalid_eta_snapshot"
  end
  self._inline_eta_sample = {
    avg = avg,
    count = count,
    age = age,
    observed_at = timestamp,
  }

  local local_ttl = eta_cache_ttl(self.conf)
  if local_ttl > 0 then
    lru_put(eta_samples, self._meta_cache_key, {
      avg = avg,
      count = count,
      updated_at = timestamp - age,
      cached_at = timestamp,
    }, timestamp + local_ttl, self.eta_cache_max_entries)
  end
  return true
end

local function validate_transport_cache_key(value)
  return type(value) == "string" and #value >= 16 and #value <= 128
    and value:match("^[0-9a-f]+$") ~= nil
end

local function invalidate_meta_cache(self)
  lru_delete(ensured_meta, self._meta_cache_key)
end

local function new_redis_deadline(self)
  return now() + self.redis_timeout_ms / 1000
end

-- The remaining budget of one logical operation. The transport uses
-- library timeouts only (design D4); the budget decides whether a further
-- stage (hot script, idempotent replay) may start.
local function redis_deadline_options(deadline)
  local remaining = floor((deadline - now()) * 1000)
  if remaining < 1 then
    return nil, REDIS_DEADLINE_EXCEEDED
  end
  return { deadline_ms = remaining }
end

-- Another node (or route of the same capacity group) last stored different
-- tunables for this owner. The call proceeds with its own ARGV values
-- Count every observation, warn at most once per interval per
-- owner and tunable set in this worker.
-- True when this owner and tunable set may warn now. When the map is full of
-- live entries the warning is skipped (the metric still counts), so memory
-- stays bounded without ever warning twice inside the interval.
local function claim_disagreement_warning(key, timestamp)
  local warned = disagreement_warned
  local warn_until = warned.entries[key]
  if warn_until and warn_until > timestamp then return false end
  if not warn_until and warned.size >= DISAGREEMENT_WARN_MAX_ENTRIES then
    -- A saturated miss is O(1): the full sweep runs at most once per
    -- interval; between sweeps a miss skips its warning (metric still counts).
    if timestamp < warned.next_sweep then return false end
    warned.next_sweep = timestamp + DISAGREEMENT_WARN_INTERVAL
    warned.sweeps = warned.sweeps + 1
    for other, other_until in pairs(warned.entries) do
      if other_until <= timestamp then
        warned.entries[other] = nil
        warned.size = warned.size - 1
      end
    end
    if warned.size >= DISAGREEMENT_WARN_MAX_ENTRIES then return false end
  end
  if not warn_until then warned.size = warned.size + 1 end
  warned.entries[key] = timestamp + DISAGREEMENT_WARN_INTERVAL
  return true
end

local function report_config_disagreement(self, timestamp)
  pcall(metrics.record_config_disagreement, self.labels.route,
    self.labels.service)
  if not claim_disagreement_warning(self._meta_cache_key, timestamp) then
    return
  end
  if ngx and ngx.log then
    ngx.log(ngx.WARN, "waiting-room config_disagreement: route=",
      tostring(self.labels.route), " service=", tostring(self.labels.service),
      " owner_kind=", self.owner_kind, " stored tunables differ from this",
      " node's; proceeding with this node's values (see",
      " waiting_room_config_disagreement_total)")
  end
end

local function ensure_meta(self, deadline)
  deadline = deadline or new_redis_deadline(self)
  local timestamp = now()
  local validated_at = lru_get(ensured_meta, self._meta_cache_key, timestamp)
  if validated_at and validated_at + self.meta_cache_ttl > timestamp then
    return true
  end
  if validated_at then
    -- The cache identity is shared by adapters with the same Redis/owner/meta
    -- contract. Enforce this adapter's (possibly shorter) TTL instead of the
    -- TTL chosen by whichever adapter populated the entry.
    lru_delete(ensured_meta, self._meta_cache_key)
  end

  local options, deadline_err = redis_deadline_options(deadline)
  if not options then return nil, deadline_err end
  local result, eval_err, outcome = self.transport:eval(scripts.ensure_meta,
    {
      self.meta_key,
      self.queue_key,
      self.leases_key,
      self.poll_times_key,
      self.eta_key,
      self.claims_key,
      self.claim_expiries_key,
    },
    {
      self.meta_layout_version,
      self.meta_contract,
      self.owner_kind,
      self.owner_digest,
      self.capacity_config_digest,
      self.tuning_digest,
    }, options)

  if result == nil or eval_err ~= nil then
    local public_error = outcome == WRITE_QUORUM_UNAVAILABLE
        and REDIS_WRITE_UNAVAILABLE
      or safe_error(eval_err, "redis_v7_meta_preflight_failed")
    return nil, public_error,
      outcome
  end

  local created, created_err = required_nonnegative_integer(result, 1, "ensure_meta")
  local remove_seq, remove_err = required_nonnegative_integer(result, 2, "ensure_meta")
  local enqueue_seq, enqueue_err = required_nonnegative_integer(result, 3, "ensure_meta")
  local disagreement, disagreement_err =
    required_nonnegative_integer(result, 4, "ensure_meta")
  if created == nil or remove_seq == nil or enqueue_seq == nil
      or disagreement == nil
      or (created ~= 0 and created ~= 1)
      or (disagreement ~= 0 and disagreement ~= 1) then
    return nil, created_err or remove_err or enqueue_err or disagreement_err
      or "ensure_meta_invalid_flag"
  end
  if disagreement == 1 then
    report_config_disagreement(self, timestamp)
  end

  lru_put(ensured_meta, self._meta_cache_key, timestamp,
    timestamp + self.meta_cache_ttl, self.meta_cache_max_entries)
  return true
end

local function eval_hot(self, script, keys, arguments, deadline, operation)
  -- operation is kept for the audited wrapper shape; the library-backed
  -- transport has no per-operation options since recovery hints are gone.
  local _ = operation
  deadline = deadline or new_redis_deadline(self)
  local ready, ready_err, ready_outcome = ensure_meta(self, deadline)
  if not ready then return nil, ready_err, ready_outcome end

  local options, deadline_err = redis_deadline_options(deadline)
  if not options then return nil, deadline_err end
  local result, eval_err, outcome = self.transport:eval(
    script, keys, arguments, options)
  if result == nil or eval_err ~= nil then
    if outcome ~= WRITE_QUORUM_UNAVAILABLE then
      invalidate_meta_cache(self)
    end
    local public_error = outcome == WRITE_QUORUM_UNAVAILABLE
        and REDIS_WRITE_UNAVAILABLE
      or safe_error(eval_err, "redis_cluster_eval_failed")
    return nil, public_error, outcome
  end
  return result
end

local function eval_hot_idempotent(self, script, keys, arguments,
    operation_options)
  local total_deadline = new_redis_deadline(self)
  -- Reserve half of the same request's Redis budget for authoritative
  -- metadata revalidation plus the one approved identical replay. The first
  -- attempt cannot consume the full redis_timeout and then manufacture a new
  -- timeout after an ambiguous socket result.
  local first_attempt_ms = max(1, floor(self.redis_timeout_ms / 2))
  local deadline = total_deadline
    - (self.redis_timeout_ms - first_attempt_ms) / 1000
  local operation = operation_options
  local result, eval_err, outcome = eval_hot(
    self, script, keys, arguments, deadline, operation)
  if result == nil and outcome == "ambiguous" then
    -- Only admission and poll-claim use this wrapper. Their scripts first
    -- reconcile the same opaque lease/queue operation, so two executions in
    -- either arrival order converge to one lease or one queue member.
    local _, deadline_err = redis_deadline_options(total_deadline)
    if deadline_err then
      return result, eval_err, outcome
    end
    deadline = total_deadline
    local replay_result, replay_err, replay_outcome = eval_hot(
      self, script, keys, arguments, deadline, operation)
    if replay_result == nil then
      -- The first command may already have executed: the operation stays a
      -- shard failure. There is never a third attempt.
      return replay_result, replay_err, outcome
    end
    return replay_result, replay_err, replay_outcome
  end
  return result, eval_err, outcome
end

local function queue_member(self, original_id)
  local member = keys_v7.queue_member(self.route_key, original_id)
  if not member then return nil, "invalid_queue_member" end
  return member
end

local function lease_member(self, original_id)
  local member = keys_v7.lease_member(self.route_key, original_id)
  if not member then return nil, "invalid_lease_member" end
  return member
end

local function claim_member(self, original_id)
  local member = keys_v7.claim_member(self.route_key, original_id)
  if not member then return nil, "invalid_claim_member" end
  return member
end

local function bounded_lease_members(self, request_ids, claim_ids)
  if type(request_ids) ~= "table" then
    return nil, nil, nil, "lease_ids must be an array"
  end
  local count = #request_ids
  if count < 1 or count > MAX_LEASE_RENEW_BATCH then
    return nil, nil, nil, "lease_ids must contain from 1 to "
      .. MAX_LEASE_RENEW_BATCH .. " entries"
  end

  local entries = 0
  for index in pairs(request_ids) do
    entries = entries + 1
    if entries > MAX_LEASE_RENEW_BATCH
        or type(index) ~= "number" or index ~= floor(index)
        or index < 1 or index > count then
      return nil, nil, nil, "lease_ids must be a dense bounded array"
    end
  end
  if entries ~= count then
    return nil, nil, nil, "lease_ids must be a dense bounded array"
  end

  if claim_ids ~= nil and type(claim_ids) ~= "table" then
    return nil, nil, nil, "claim_ids must be an array when provided"
  end
  if claim_ids ~= nil then
    local claim_entries = 0
    for index in pairs(claim_ids) do
      claim_entries = claim_entries + 1
      if claim_entries > MAX_LEASE_RENEW_BATCH
          or type(index) ~= "number" or index ~= floor(index)
          or index < 1 or index > count then
        return nil, nil, nil, "claim_ids must align with lease_ids"
      end
    end
    if claim_entries ~= count then
      return nil, nil, nil, "claim_ids must align with lease_ids"
    end
  end

  local members = {}
  local claim_members = {}
  local unique_members = {}
  local unique_count = 0
  for index = 1, count do
    local member, member_err = lease_member(self, request_ids[index])
    if not member then return nil, nil, nil, member_err end
    members[index] = member
    local claim_id = claim_ids and claim_ids[index] or ""
    if claim_id == nil then claim_id = "" end
    if claim_id ~= "" then
      local claim, claim_err = claim_member(self, claim_id)
      if not claim then return nil, nil, nil, claim_err end
      claim_members[index] = claim
    else
      claim_members[index] = ""
    end
    if not unique_members[member] then
      unique_members[member] = true
      unique_count = unique_count + 1
    end
  end
  return members, claim_members, count, unique_count
end

-- labels: optional { route, service } metric labels of the request. Without
-- them (background timers) the route and service ids from route_key are used.
local function adapter_labels(route_key, labels)
  if type(labels) == "table" and labels.route ~= nil then
    return { route = labels.route, service = labels.service }
  end
  local route_id, service_id = route_key:match("^([^:]*):(.*)$")
  return { route = route_id or route_key, service = service_id or "default" }
end

function _M.new(route_key, conf, labels)
  if type(conf) ~= "table" then return nil, "Redis V7 config is required" end
  -- Mode-agnostic: the transport validates redis_mode (standalone or
  -- cluster); the fail policy is applied by the access layer.
  if conf.wait_mode ~= nil and conf.wait_mode ~= "polling" then
    return nil, "Redis V7 supports polling only"
  end
  if conf.strategy ~= nil and conf.strategy ~= "redis" then
    return nil, "Redis V7 requires Redis strategy"
  end

  local identity, owner_or_err = keys_v7.meta_identity(
    route_key, conf.capacity_group, conf)
  if not identity then return nil, owner_or_err end
  local owner = owner_or_err

  local registry, registry_err = keys_v7.keys_for_owner_tag(owner.tag)
  if not registry then return nil, registry_err end

  local transport, transport_err = redis_transport.new(conf)
  if not transport then return nil, transport_err end
  if not validate_transport_cache_key(transport.cache_key) then
    return nil, "Redis Cluster transport cache identity is invalid"
  end
  local redis_timeout_ms = tonumber(transport.timeout_ms)
  if not redis_timeout_ms or redis_timeout_ms < 1
      or redis_timeout_ms > 60000
      or redis_timeout_ms ~= floor(redis_timeout_ms) then
    return nil, "Redis Cluster transport timeout is invalid"
  end
  local background_identity, background_identity_err =
    redis_identity.background_identity(conf)
  if not background_identity then return nil, background_identity_err end
  local background, background_err = make_background_descriptor(
    route_key, conf, identity, background_identity)
  if not background then return nil, background_err end

  local limit, limit_err = positive_number(conf.limit, DEFAULT_LIMIT, "limit")
  if not limit then return nil, limit_err end
  local queue_max_size, queue_err = positive_number(
    conf.queue_max_size, DEFAULT_QUEUE_MAX_SIZE, "queue_max_size")
  if not queue_max_size then return nil, queue_err end
  local idle_threshold, idle_err = nonnegative_number(
    conf.polling_idle_timeout, DEFAULT_IDLE_THRESHOLD, "polling_idle_timeout")
  if idle_threshold == nil then return nil, idle_err end
  local cleanup_batch, cleanup_err = positive_number(
    conf.cleanup_batch, DEFAULT_CLEANUP_BATCH, "cleanup_batch")
  if not cleanup_batch then return nil, cleanup_err end
  cleanup_batch = min(floor(cleanup_batch), MAX_CLEANUP_BATCH)
  local meta_cache_ttl, meta_ttl_err = bounded_integer(
    conf.redis_v7_meta_cache_ttl, DEFAULT_META_CACHE_TTL, 1, 3600,
    "redis_v7_meta_cache_ttl")
  if not meta_cache_ttl then return nil, meta_ttl_err end
  local meta_cache_max_entries, meta_cap_err = bounded_integer(
    conf.redis_v7_meta_cache_max_entries, DEFAULT_META_CACHE_MAX_ENTRIES,
    MIN_WORKER_CACHE_MAX_ENTRIES, MAX_WORKER_CACHE_MAX_ENTRIES,
    "redis_v7_meta_cache_max_entries")
  if not meta_cache_max_entries then return nil, meta_cap_err end
  local eta_cache_max_entries, eta_cap_err = bounded_integer(
    conf.redis_v7_eta_cache_max_entries, DEFAULT_ETA_CACHE_MAX_ENTRIES,
    MIN_WORKER_CACHE_MAX_ENTRIES, MAX_WORKER_CACHE_MAX_ENTRIES,
    "redis_v7_eta_cache_max_entries")
  if not eta_cache_max_entries then return nil, eta_cap_err end
  lru_configure(ensured_meta, meta_cache_max_entries)
  lru_configure(eta_samples, eta_cache_max_entries)

  local self = {
    route_key = route_key,
    conf = conf,
    transport = transport,
    redis_timeout_ms = redis_timeout_ms,

    -- Exact fixed V7 registry fields; no prefixes or optional sentinel keys.
    meta_key = registry.meta,
    queue_key = registry.queue,
    leases_key = registry.leases,
    poll_times_key = registry.poll_times,
    eta_key = registry.eta,
    claims_key = registry.claims,
    claim_expiries_key = registry.claim_expiries,

    meta_layout_version = identity.layout_version,
    meta_contract = identity.contract,
    owner_kind = identity.owner_kind,
    owner_digest = identity.owner_digest,
    -- Legacy digest: sent to ensure_meta for creation only.
    capacity_config_digest = identity.capacity_config_digest,
    tuning_digest = identity.tuning_digest,
    labels = adapter_labels(route_key, labels),
    background = background,

    limit = limit,
    queue_max_size = queue_max_size,
    idle_threshold = idle_threshold,
    cleanup_batch = cleanup_batch,
    meta_cache_ttl = meta_cache_ttl,
    meta_cache_max_entries = meta_cache_max_entries,
    eta_cache_max_entries = eta_cache_max_entries,
  }
  self.claim_window = effective_claim_window(conf, limit)
  -- A config edit changes tuning_digest and so reruns ensure_meta, which
  -- stores the new digest and reports the disagreement once per entry.
  self._meta_cache_key = transport.cache_key .. ":"
    .. self.owner_digest .. ":" .. self.tuning_digest

  return setmetatable(self, Adapter)
end

function Adapter:background_descriptor()
  return {
    version = self.background.version,
    fingerprint = self.background.fingerprint,
    transport_digest = self.background.transport_digest,
    owner_digest = self.background.owner_digest,
    capacity_config_digest = self.background.capacity_config_digest,
    runtime_digest = self.background.runtime_digest,
    route_key = self.background.route_key,
    retention_ttl = self.background.retention_ttl,
  }
end

function Adapter:try_admit_or_enqueue(client_id, lease_id, lease_ttl,
    identity_type)
  local ttl, ttl_err = positive_number(lease_ttl, nil, "lease_ttl")
  if not ttl then return { admitted = false, error = ttl_err } end
  if identity_type == nil then identity_type = "connection" end
  if type(identity_type) ~= "string" or identity_type == "" then
    return { admitted = false, error = "invalid_identity_type" }
  end

  local queue_id, queue_err = queue_member(self, client_id)
  if not queue_id then return { admitted = false, error = queue_err } end
  local lease_id_v7, lease_err = lease_member(self, lease_id)
  if not lease_id_v7 then return { admitted = false, error = lease_err } end
  local include_eta_snapshot = eta_snapshot_enabled(self)

  local result, eval_err, outcome = eval_hot_idempotent(
    self, scripts.try_admit_or_enqueue_polling,
    {
      self.queue_key, self.leases_key, self.poll_times_key, self.meta_key,
      self.eta_key,
    },
    {
      0, self.limit, queue_id, ttl, self.queue_max_size, identity_type,
      lease_id_v7, self.idle_threshold, ZOMBIE_SKIP_CAP, 1,
      SEQUENCE_ENABLED, self.owner_digest, self.tuning_digest,
      include_eta_snapshot and 1 or 0, self.owner_kind,
    }, nil)
  if not result then
    return {
      admitted = false,
      error = eval_err,
      error_kind = circuit_error_kind(outcome),
    }
  end

  local status, status_err = required_number(result, 1, "try_admit")
  local inflight, inflight_err = required_nonnegative_integer(result, 2, "try_admit")
  local queue_size, queue_size_err = required_nonnegative_integer(result, 3, "try_admit")
  local position, position_err = required_nonnegative_integer(result, 4, "try_admit")
  local zombie_skipped, zombie_err = required_nonnegative_integer(result, 5, "try_admit")
  local hit_cap, hit_err = required_nonnegative_integer(result, 6, "try_admit")
  local pending, pending_err = required_nonnegative_integer(result, 7, "try_admit")
  local queue_score, score_err = required_number(result, 8, "try_admit")
  local remove_seq, seq_err = sequence_value(result, 9, "try_admit", false)
  local redis_now, redis_now_err = required_number(result, 13, "try_admit")
  local disagreement, disagreement_err =
    required_nonnegative_integer(result, 14, "try_admit")
  local parse_err = status_err or inflight_err or queue_size_err or position_err
    or zombie_err or hit_err or pending_err or score_err or seq_err
    or redis_now_err or disagreement_err
  local eta_ok, eta_err = remember_inline_eta(
    self, result, 10, "try_admit", include_eta_snapshot)
  if not eta_ok then parse_err = parse_err or eta_err end
  if parse_err or (status ~= -1 and status ~= 0 and status ~= 1 and status ~= 2)
      or (hit_cap ~= 0 and hit_cap ~= 1) or pending ~= 0 or queue_score < 0
      or redis_now <= 0 or (disagreement ~= 0 and disagreement ~= 1) then
    return {
      admitted = false,
      error = parse_err or "try_admit_invalid_status",
      error_kind = ROUTE_APPLICATION,
    }
  end
  if disagreement == 1 then report_config_disagreement(self, now()) end

  local mapped = {
    admitted = status == 1,
    inflight = inflight,
    queue_size = queue_size,
    pending = pending,
    queue_remove_seq = remove_seq,
    zombie_skipped = zombie_skipped,
    zombie_skip_hit_cap = hit_cap == 1,
    redis_now = redis_now,
  }
  -- Status 0 covers both the first enqueue and an exact operation-marker
  -- replay after an ambiguous transport outcome. Both must run the caller's
  -- enqueue/token cleanup path; older dedup entries remain status 2.
  if status == 0 then mapped.enqueued = true end
  if status == 2 then mapped.already_queued = true end
  if status == -1 then mapped.rejected = true end
  if status == 0 or status == 2 then
    mapped.position = position
    mapped.queue_score = queue_score
  end
  return mapped
end

function Adapter:polling_check_and_claim(client_id, lease_id, lease_ttl,
    idle_threshold, include_queue_remove_seq, token_exp, token_queue_score,
    operation_options)
  local ttl, ttl_err = positive_number(lease_ttl, nil, "lease_ttl")
  if not ttl then return { granted = false, error = ttl_err } end
  local idle, idle_err = nonnegative_number(
    idle_threshold, self.idle_threshold, "idle_threshold")
  if idle == nil then return { granted = false, error = idle_err } end
  local expiry, expiry_err = positive_number(token_exp, nil, "token_exp")
  if not expiry then return { granted = false, error = expiry_err } end
  local generation, generation_err = canonical_integer_string(
    token_queue_score, 1, MAX_SAFE_INTEGER, "token_queue_score")
  if not generation then
    return { granted = false, error = generation_err }
  end

  local queue_id, queue_err = queue_member(self, client_id)
  if not queue_id then return { granted = false, error = queue_err } end
  local lease_id_v7, lease_err = lease_member(self, lease_id)
  if not lease_id_v7 then return { granted = false, error = lease_err } end
  local raw_claim_id = type(operation_options) == "table"
    and operation_options.claim_id or nil
  local claim_id_v7 = ""
  if raw_claim_id ~= nil then
    local claim_err
    claim_id_v7, claim_err = claim_member(self, raw_claim_id)
    if not claim_id_v7 then
      return { granted = false, error = claim_err or "invalid_claim_member" }
    end
  end
  local include_eta_snapshot = eta_snapshot_enabled(self)

  -- A small cleanup_batch must not hide a few dead heads from the skip scan
  -- (the unscanned rest counts as live): scan at least 3 x claim_window.
  local head_scan_cap = max(min(self.cleanup_batch, max(self.claim_window * 5, 15)),
    self.claim_window * 3)
  local result, eval_err, outcome = eval_hot_idempotent(
    self, scripts.polling_check_and_claim,
    {
      self.queue_key, self.leases_key, self.poll_times_key, self.meta_key,
      self.eta_key, self.claims_key, self.claim_expiries_key,
    },
    {
      queue_id, 0, self.limit, ttl, lease_id_v7, idle, self.claim_window,
      head_scan_cap, include_queue_remove_seq and 1 or 0,
      0, 0, 1, 1, 0, self.conf.include_metrics and 1 or 0, 0,
      SEQUENCE_ENABLED, self.owner_digest, self.tuning_digest,
      include_eta_snapshot and 1 or 0, expiry, generation, claim_id_v7,
      self.owner_kind, head_grace(self.conf),
    }, nil)
  if not result then
    return {
      granted = false,
      error = eval_err,
      error_kind = circuit_error_kind(outcome),
    }
  end
  local function application_failure(err)
    return {
      granted = false,
      error = err,
      error_kind = ROUTE_APPLICATION,
    }
  end

  local values = {}
  local status, status_err = required_number(result, 1, "poll_claim")
  if status == nil then return application_failure(status_err) end
  values[1] = status
  for _, index in ipairs({ 2, 3, 4, 6, 7, 8, 9, 10, 11 }) do
    local value, field_err = required_nonnegative_integer(result, index, "poll_claim")
    if value == nil then return application_failure(field_err) end
    values[index] = value
  end
  local queue_wait, wait_err = required_number(result, 5, "poll_claim")
  if queue_wait == nil or queue_wait < 0 then
    return application_failure(
      wait_err or "poll_claim_invalid_queue_wait")
  end
  values[5] = queue_wait
  local raw_sequence, raw_sequence_err = required_number(result, 12, "poll_claim")
  if raw_sequence == nil then
    return application_failure(raw_sequence_err)
  end
  values[12] = raw_sequence
  for index = 13, 16 do
    local reserved, field_err = required_number(result, index, "poll_claim")
    if reserved == nil or reserved ~= 0 then
      return application_failure(
        field_err or "poll_claim_invalid_reserved")
    end
  end

  if status ~= -4 and status ~= -3 and status ~= -2 and status ~= -1
      and status ~= 0 and status ~= 1 then
    return application_failure("poll_claim_invalid_status")
  end
  if values[6] ~= 0 or (values[8] ~= 0 and values[8] ~= 1)
      or (values[10] ~= 0 and values[10] ~= 1) then
    return application_failure("poll_claim_invalid_compatibility_field")
  end
  local remove_seq, seq_err = sequence_value(result, 12, "poll_claim", true)
  if seq_err then return application_failure(seq_err) end
  local eta_ok, eta_err = remember_inline_eta(
    self, result, 17, "poll_claim", include_eta_snapshot)
  if not eta_ok then return application_failure(eta_err) end
  local redis_now, redis_now_err = required_number(result, 20, "poll_claim")
  if not redis_now or redis_now <= 0 then
    return application_failure(
      redis_now_err or "poll_claim_invalid_redis_now")
  end
  local disagreement, disagreement_err =
    required_nonnegative_integer(result, 21, "poll_claim")
  if disagreement ~= 0 and disagreement ~= 1 then
    return application_failure(
      disagreement_err or "poll_claim_invalid_disagreement")
  end
  if disagreement == 1 then report_config_disagreement(self, now()) end

  local head_evicted = values[7]
  local mapped = {
    granted = status == 1,
    position = status == 0 and values[4] or 0,
    inflight = values[2],
    queue_size = values[3],
    pending = values[6],
    head_evicted = head_evicted,
    scan_attempted = values[8],
    scan_examined = values[9],
    scan_cap_hit = values[10],
    observed_rank = values[11],
    queue_remove_seq = remove_seq,
    redis_now = redis_now,
    queue_size_exact = self.conf.include_metrics == true
      or head_evicted > 0 or status == 1,
  }
  if status == 1 then mapped.queue_wait = values[5] end
  if status == -1 then mapped.not_found = true end
  if status == -2 then mapped.expired = true end
  if status == -3 then mapped.stale_generation = true end
  if status == -4 then
    mapped.claim_pending = true
    -- Absent from a script that predates the field.
    mapped.claim_retry_after = tonumber(result[22]) or 0
  end
  return mapped
end

function Adapter:release_slot_only(lease_id, slot_lifetime, claim_id)
  local lease_id_v7, lease_err = lease_member(self, lease_id)
  if not lease_id_v7 then
    -- Invalid input never succeeds on a retry.
    return { released = false, error = lease_err, num_granted = 0,
      permanent = true }
  end

  local lifetime = ""
  local parsed_lifetime = tonumber(slot_lifetime)
  if parsed_lifetime and parsed_lifetime > 0 then lifetime = parsed_lifetime end
  local eta_enabled = parsed_lifetime and parsed_lifetime > 0
    and self.conf.enable_adaptive_eta ~= false
    and self.conf.adaptive_eta_shared_redis_enabled ~= false
  local claim_id_v7 = ""
  if claim_id ~= nil then
    local claim_err
    claim_id_v7, claim_err = claim_member(self, claim_id)
    if not claim_id_v7 then
      return { released = false, error = claim_err, num_granted = 0,
        permanent = true }
    end
  end

  local result, eval_err, outcome = eval_hot(self, scripts.release_slot_only,
    {
      self.leases_key, self.queue_key, self.meta_key, self.eta_key,
      self.claims_key, self.claim_expiries_key,
    },
    {
      lease_id_v7, 0, lifetime, eta_alpha(self.conf),
      eta_storage_ttl(self.conf), eta_enabled and 1 or 0,
      SEQUENCE_ENABLED, self.owner_digest, self.tuning_digest,
      claim_id_v7, self.owner_kind,
    })
  if not result then
    return {
      released = false,
      error = eval_err,
      error_kind = circuit_error_kind(outcome),
      outcome = outcome,
      num_granted = 0,
    }
  end

  local removed, removed_err = required_nonnegative_integer(result, 1, "release")
  if removed == nil or (removed ~= 0 and removed ~= 1) then
    return {
      released = false,
      error = removed_err or "release_invalid_removed",
      num_granted = 0,
    }
  end
  if removed == 0 then return { released = false, num_granted = 0 } end

  local inflight, inflight_err = required_nonnegative_integer(result, 2, "release")
  local queue_size, queue_err = required_nonnegative_integer(result, 3, "release")
  local remove_seq, seq_err = sequence_value(result, 4, "release", false)
  if inflight == nil or queue_size == nil or remove_seq == nil then
    return {
      released = false,
      error = inflight_err or queue_err or seq_err,
      num_granted = 0,
    }
  end
  if eta_enabled then lru_delete(eta_samples, self._meta_cache_key) end
  return {
    released = true,
    inflight = inflight,
    queue_size = queue_size,
    queue_remove_seq = remove_seq,
    num_granted = 0,
  }
end

function Adapter:release_slot(lease_id, claim_id)
  local result = self:release_slot_only(lease_id, nil, claim_id)
  return result.released == true, result.error
end

-- Renew up to 100 leases, each capped at its own Redis epoch `caps[i]`
-- (lease_renewal sends X + 2*ttl, X the newest Redis time it saw in a reply
-- for that lease). Returns { statuses = { s1..sn }, redis_now, requested }:
-- s = 1 live after the call, 0 missing, expired or not the claim owner; or
-- { error } when the outcome is unknown.
function Adapter:renew_leases_capped(lease_ids, lease_ttl, claim_ids, caps)
  local ttl, ttl_err = positive_number(lease_ttl, nil, "lease_ttl")
  if not ttl then return { error = ttl_err } end
  local members, claim_members, request_count, unique_or_err =
    bounded_lease_members(self, lease_ids, claim_ids)
  if not members then
    return { error = unique_or_err }
  end
  if type(caps) ~= "table" then
    return { error = "caps must align with lease_ids" }
  end
  local cap_values = {}
  local cap_entries = 0
  for index, cap in pairs(caps) do
    cap_entries = cap_entries + 1
    local value = tonumber(cap)
    if type(index) ~= "number" or index ~= floor(index) or index < 1
        or index > request_count or cap_entries > request_count then
      return { error = "caps must align with lease_ids" }
    end
    if not value or value ~= value or value == huge or value <= 0 then
      return { error = "caps must be positive Redis epochs" }
    end
    -- Microseconds, fixed point: tostring() would keep 14 digits only.
    cap_values[index] = string.format("%.6f", value)
  end
  if cap_entries ~= request_count then
    return { error = "caps must align with lease_ids" }
  end

  local arguments = {
    ttl,
    request_count,
    SEQUENCE_ENABLED,
    self.owner_digest,
    self.tuning_digest,
    self.owner_kind,
  }
  for index = 1, request_count do
    arguments[#arguments + 1] = members[index]
    arguments[#arguments + 1] = claim_members[index]
    arguments[#arguments + 1] = cap_values[index]
  end

  local result, eval_err = eval_hot(self, scripts.renew_leases_capped,
    {
      self.leases_key, self.meta_key, self.claims_key,
      self.claim_expiries_key,
    }, arguments)
  if not result then return { error = eval_err } end
  if type(result) ~= "table" or #result ~= request_count + 1 then
    return { error = "renew_invalid_result_shape" }
  end

  local redis_now, now_err = required_number(result, 1, "renew")
  if redis_now == nil or redis_now <= 0 then
    return { error = now_err or "renew_invalid_redis_now" }
  end
  local statuses = {}
  for index = 1, request_count do
    local status, status_err = required_nonnegative_integer(
      result, index + 1, "renew")
    if status ~= 0 and status ~= 1 then
      return { error = status_err or "renew_invalid_status" }
    end
    statuses[index] = status
  end

  return {
    statuses = statuses,
    redis_now = redis_now,
    requested = request_count,
  }
end

function Adapter:remove_from_queue(request_id)
  local queue_id, queue_err = queue_member(self, request_id)
  if not queue_id then
    return { removed = 0, source = "redis", error = queue_err }
  end

  local result, eval_err = eval_hot(self, scripts.remove_from_queue_polling,
    { self.queue_key, self.leases_key, self.poll_times_key, self.meta_key },
    {
      queue_id, 0, SEQUENCE_ENABLED,
      self.owner_digest, self.tuning_digest, self.owner_kind,
    })
  if not result then
    return { removed = 0, source = "redis", error = eval_err }
  end

  local removed, removed_err = required_nonnegative_integer(result, 1, "remove")
  local queue_size, queue_err2 = required_nonnegative_integer(result, 2, "remove")
  local inflight, inflight_err = required_nonnegative_integer(result, 3, "remove")
  local pending, pending_err = required_nonnegative_integer(result, 4, "remove")
  local remove_seq, seq_err = sequence_value(result, 5, "remove", false)
  local parse_err = removed_err or queue_err2 or inflight_err or pending_err or seq_err
  if parse_err or pending ~= 0 then
    return {
      removed = 0,
      source = "redis",
      error = parse_err or "remove_invalid_compatibility_field",
    }
  end
  return {
    removed = removed,
    queue_size = queue_size,
    inflight = inflight,
    pending = pending,
    queue_remove_seq = remove_seq,
    source = "redis",
  }
end

function Adapter:background_cleanup_state(queue_timeout, idle_threshold)
  local timeout, timeout_err = nonnegative_number(
    queue_timeout, nil, "queue_timeout")
  if timeout == nil then return nil, timeout_err end
  local idle, idle_err = nonnegative_number(
    idle_threshold, self.idle_threshold, "idle_threshold")
  if idle == nil then return nil, idle_err end

  local result, eval_err = eval_hot(self, scripts.cleanup_polling,
    {
      self.queue_key, self.leases_key, self.poll_times_key, self.meta_key,
      self.claims_key, self.claim_expiries_key,
    },
    {
      0, timeout, self.cleanup_batch, idle, SEQUENCE_ENABLED,
      self.owner_digest, self.tuning_digest, self.owner_kind,
    })
  if not result then return nil, eval_err end

  local values = {}
  for index = 1, 7 do
    local value, field_err = required_nonnegative_integer(result, index, "cleanup")
    if value == nil then return nil, field_err end
    values[index] = value
  end
  if values[3] ~= 0 or values[7] ~= 0 then
    return nil, "cleanup_invalid_compatibility_field"
  end
  -- The compatible field 2 now aggregates bounded physical-lease and polling
  -- claim-record cleanup so the coordinator keeps draining either backlog.
  local lease_associated_cleaned = values[2]
  return {
    cleaned = values[1] + lease_associated_cleaned + values[3],
    queue_cleaned = values[1],
    leases_cleaned = lease_associated_cleaned,
    pending = values[7],
    queue_remove_seq = values[4],
    queue_size = values[5],
    inflight = values[6],
    source = "redis",
  }
end

function Adapter:cleanup_stale(queue_timeout, idle_threshold)
  local state, state_err = self:background_cleanup_state(
    queue_timeout, idle_threshold)
  if not state then return nil, state_err end
  return state.cleaned
end

function Adapter:get_detailed_state()
  local result, eval_err = eval_hot(self, scripts.get_detailed_state_polling,
    { self.queue_key, self.leases_key, self.meta_key },
    {
      0, SEQUENCE_ENABLED, self.owner_digest, self.tuning_digest,
      self.owner_kind,
    })
  if not result then
    return { inflight = 0, queue_size = 0, pending = 0, error = eval_err }
  end

  local inflight, inflight_err = required_nonnegative_integer(result, 1, "state")
  local queue_size, queue_err = required_nonnegative_integer(result, 2, "state")
  local pending, pending_err = required_nonnegative_integer(result, 3, "state")
  local remove_seq, seq_err = sequence_value(result, 4, "state", false)
  local parse_err = inflight_err or queue_err or pending_err or seq_err
  if parse_err or pending ~= 0 then
    return {
      inflight = 0,
      queue_size = 0,
      pending = 0,
      error = parse_err or "state_invalid_compatibility_field",
    }
  end
  return {
    inflight = inflight,
    queue_size = queue_size,
    pending = pending,
    queue_remove_seq = remove_seq,
  }
end

function Adapter:get_shared_eta_sample(max_age_seconds, cache_ttl, _)
  if self.conf.adaptive_eta_shared_redis_enabled == false then
    return nil, 0, nil
  end
  local max_age = tonumber(max_age_seconds) or eta_sample_ttl(self.conf)
  if max_age < 1 then max_age = eta_sample_ttl(self.conf) end
  local local_ttl = eta_cache_ttl(self.conf, cache_ttl)
  local timestamp = now()

  -- Admission/poll EVAL already returned this Redis-time snapshot. Consume it
  -- before any direct HMGET so the common queued path remains one logical Redis
  -- round trip even when adaptive_eta_cache_ttl=0 or no ETA sample exists yet.
  local inline = self._inline_eta_sample
  if inline then
    if inline.missing then return nil, 0, nil end
    local elapsed = timestamp - inline.observed_at
    if elapsed < 0 then elapsed = 0 end
    local age = inline.age + elapsed
    if age <= max_age then
      return inline.avg, inline.count, age
    end
    return nil, 0, nil
  end

  local ready = ensure_meta(self)
  if not ready then return nil, 0, nil end
  local cached = lru_get(eta_samples, self._meta_cache_key, timestamp)
  if cached and local_ttl > 0
      and cached.cached_at + local_ttl > timestamp then
    local age = timestamp - cached.updated_at
    if age >= 0 and age <= max_age then
      return cached.avg, cached.count, age
    end
  end

  local result, command_err = self.transport:eval(scripts.eta_sample,
    { self.eta_key }, {})
  if result == nil or command_err ~= nil or type(result) ~= "table" then
    return nil, 0, nil
  end
  if is_null(result[1]) or is_null(result[2]) or is_null(result[3]) then
    return nil, 0, nil
  end
  local avg = tonumber(result[1])
  local count = tonumber(result[2])
  local updated_at = tonumber(result[3])
  if not avg or avg <= 0 or not count or count < 0 or count ~= floor(count)
      or not updated_at then
    return nil, 0, nil
  end
  local redis_seconds = tonumber(result[4])
  local redis_microseconds = tonumber(result[5])
  if not redis_seconds or redis_seconds < 0
      or redis_seconds ~= floor(redis_seconds)
      or not redis_microseconds or redis_microseconds < 0
      or redis_microseconds >= 1000000
      or redis_microseconds ~= floor(redis_microseconds) then
    return nil, 0, nil
  end
  local age = redis_seconds + (redis_microseconds / 1000000) - updated_at
  if age < 0 or age > max_age then return nil, 0, nil end

  if local_ttl > 0 then
    lru_put(eta_samples, self._meta_cache_key, {
      avg = avg,
      count = count,
      -- Translate the Redis-authoritative age into the local cache clock once.
      -- Subsequent cache aging then stays in one worker-local domain.
      updated_at = timestamp - age,
      cached_at = timestamp,
    }, timestamp + local_ttl, self.eta_cache_max_entries)
  end
  return avg, count, age
end

local function cache_snapshot(cache)
  local keys = {}
  local entry = cache.head
  while entry do
    keys[#keys + 1] = entry.key
    entry = entry.following
  end
  return {
    size = cache.size,
    limit = cache.limit,
    keys_mru_to_lru = keys,
  }
end

-- Contract-test observability for worker-local memory bounds. The returned
-- keys are already opaque digests; callers cannot mutate cache entries.
function _M._worker_cache_snapshot()
  return {
    ensured_meta = cache_snapshot(ensured_meta),
    eta_samples = cache_snapshot(eta_samples),
  }
end

-- Test hooks for the bounded warning map.
function _M._claim_disagreement_warning(key, timestamp)
  return claim_disagreement_warning(key, timestamp)
end

function _M._disagreement_warning_stats()
  return disagreement_warned.size, disagreement_warned.sweeps
end

function _M._reset_worker_cache()
  ensured_meta = new_lru()
  eta_samples = new_lru()
  disagreement_warned = new_warned_map()
end

return _M
