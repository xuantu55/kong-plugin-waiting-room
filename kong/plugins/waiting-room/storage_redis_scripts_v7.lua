---
-- Redis Cluster polling-MVP scripts for the wr:v7 fixed-key contract.
--
-- Every script is standalone and only accesses keys supplied through KEYS.
-- Wall-clock ARGV slots are retained where useful for caller compatibility but
-- are intentionally ignored: Redis TIME is authoritative for all time-based
-- capacity, expiry, cleanup, and queue-order decisions.
--
-- ensure_meta makes meta.owner_kind authoritative at owner preflight. Hot-path
-- scripts compare the mandatory owner_digest, which is SHA-256
-- domain-separated by owner kind and canonical owner value, and the stored
-- owner_kind in the same HMGET: a changed stored kind is caught on the next
-- request, not after the worker's preflight cache expires.

local _M = {
  VERSION = "7.0.0-polling-mvp-1",
}

-- Atomic owner metadata create-or-validate preflight.
-- KEYS[1] = meta_key (HASH)
-- KEYS[2] = queue_key (ZSET)
-- KEYS[3] = leases_key (ZSET)
-- KEYS[4] = poll_times_key (ZSET)
-- KEYS[5] = eta_key (HASH)
-- KEYS[6] = claims_key (HASH)
-- KEYS[7] = claim_expiries_key (ZSET)
-- ARGV[1] layout_version (must be 7)
-- ARGV[2] contract (must be polling-mvp-1)
-- ARGV[3] owner_kind (route or capacity_group)
-- ARGV[4] owner_digest
-- ARGV[5] capacity_config_digest (legacy; written only when meta is created)
-- ARGV[6] tuning_digest (soft)
-- Returns: {created, queue_remove_seq, enqueue_seq, disagreement}
--
-- Item 3.1: the hard identity is layout_version, contract, owner_kind and
-- owner_digest; any difference fails closed with WR_V7_IDENTITY_CONFLICT.
-- Tunables travel as ARGV per call. A different stored tuning_digest is
-- replaced (last writer wins) and reported as disagreement = 1; an absent one
-- (meta created by the previous release) is adopted without a flag. The
-- legacy capacity_config_digest is never read or rewritten here: nodes of the
-- previous release still compare it during a rolling upgrade.
_M.ensure_meta = [[
  local meta_key = KEYS[1]
  local queue_key = KEYS[2]
  local leases_key = KEYS[3]
  local poll_times_key = KEYS[4]
  local eta_key = KEYS[5]
  local claims_key = KEYS[6]
  local claim_expiries_key = KEYS[7]

  local layout_version = ARGV[1]
  local contract = ARGV[2]
  local owner_kind = ARGV[3]
  local owner_digest = ARGV[4]
  local capacity_config_digest = ARGV[5]
  local tuning_digest = ARGV[6]

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  if layout_version ~= "7" or contract ~= "polling-mvp-1"
      or (owner_kind ~= "route" and owner_kind ~= "capacity_group")
      or not valid_digest(owner_digest)
      or not valid_digest(capacity_config_digest)
      or not valid_digest(tuning_digest) then
    error("WR_V7_META_ARGUMENT_INVALID")
  end

  if redis.call("EXISTS", meta_key) == 0 then
    if redis.call("EXISTS", queue_key, leases_key, poll_times_key, eta_key,
        claims_key, claim_expiries_key) > 0 then
      error("WR_V7_ORPHAN_STATE")
    end
    redis.call("HSET", meta_key,
      "layout_version", layout_version,
      "contract", contract,
      "owner_kind", owner_kind,
      "owner_digest", owner_digest,
      "capacity_config_digest", capacity_config_digest,
      "tuning_digest", tuning_digest,
      "queue_remove_seq", 0,
      "enqueue_seq", 0)
    return {1, 0, 0, 0}
  end

  local identity = redis.call("HMGET", meta_key,
    "layout_version", "contract", "owner_kind", "owner_digest",
    "tuning_digest", "queue_remove_seq", "enqueue_seq")
  if identity[1] ~= layout_version or identity[2] ~= contract
      or identity[3] ~= owner_kind or identity[4] ~= owner_digest then
    error("WR_V7_IDENTITY_CONFLICT")
  end

  local function required_counter(raw_value)
    if type(raw_value) ~= "string"
        or string.match(raw_value, "^%d+$") == nil then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    local value = tonumber(raw_value)
    if not value or value < 0 or value > 9007199254740991
        or value ~= math.floor(value) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    return value
  end

  local queue_remove_seq = required_counter(identity[6])
  local enqueue_seq = required_counter(identity[7])
  local disagreement = 0
  if identity[5] ~= tuning_digest then
    if identity[5] then disagreement = 1 end
    redis.call("HSET", meta_key, "tuning_digest", tuning_digest)
  end
  return {0, queue_remove_seq, enqueue_seq, disagreement}
]]

-- KEYS[1] = queue_key (ZSET)
-- KEYS[2] = leases_key (ZSET)
-- KEYS[3] = poll_times_key (ZSET)
-- KEYS[4] = meta_key (HASH)
-- KEYS[5] = eta_key (HASH)
-- ARGV[1] retired caller clock; ARGV[2..9] retain the V4 argument layout;
-- ARGV[10] retired mode; ARGV[11] sequence_enabled (exact 0 or 1).
-- ARGV[12] expected_owner_digest; ARGV[13] tuning_digest (soft, see below).
-- ARGV[14] eta_snapshot_enabled (exact 0 or 1).
-- ARGV[15] expected_owner_kind (route or capacity_group).
-- Returns the legacy 9 fields plus ETA avg/count/Redis-authoritative age, the
-- Redis-authoritative observation timestamp and field 14, the tuning
-- disagreement flag: 1 when another caller had stored a different tuning
-- digest (this call stores its own, last writer wins), else 0.
_M.try_admit_or_enqueue_polling = [[
  local queue_key = KEYS[1]
  local leases_key = KEYS[2]
  local poll_times_key = KEYS[3]
  local meta_key = KEYS[4]
  local eta_key = KEYS[5]
  local tuning_digest = ARGV[13]
  local tuning_changed = false
  local tuning_disagreement = 0

  local limit = tonumber(ARGV[2])
  local client_id = ARGV[3]
  local lease_ttl = tonumber(ARGV[4])
  local queue_max_size = tonumber(ARGV[5])
  local identity_type = ARGV[6]
  local lease_id = ARGV[7]
  local idle_threshold = tonumber(ARGV[8]) or 0
  local zombie_skip_cap = tonumber(ARGV[9]) or 0
  if zombie_skip_cap <= 0 then zombie_skip_cap = 5 end
  if zombie_skip_cap ~= math.floor(zombie_skip_cap)
      or zombie_skip_cap > 1000 then
    error("WR_V7_HEAD_CAP_INVALID")
  end

  local function require_flag(value)
    if value ~= "0" and value ~= "1" then
      error("WR_V7_EXPLICIT_FLAG_REQUIRED")
    end
    return tonumber(value)
  end

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  -- Hard identity (item 3.1), stored owner kind included, plus the soft
  -- tuning digest in the same read: a different stored digest is replaced
  -- when the call succeeds (result()) and flagged; an absent one (meta of the
  -- previous release) is adopted without a flag. Tunables are the ARGV of
  -- this call.
  local function validate_meta(expected_owner_digest, tuning_digest,
      expected_owner_kind)
    if not valid_digest(expected_owner_digest)
        or not valid_digest(tuning_digest) then
      error("WR_V7_EXPECTED_DIGEST_INVALID")
    end
    if expected_owner_kind ~= "route"
        and expected_owner_kind ~= "capacity_group" then
      error("WR_V7_EXPECTED_OWNER_KIND_INVALID")
    end
    local identity = redis.call("HMGET", meta_key, "layout_version", "contract",
      "owner_digest", "owner_kind", "tuning_digest")
    if identity[1] ~= "7" or identity[2] ~= "polling-mvp-1"
        or identity[3] ~= expected_owner_digest
        or identity[4] ~= expected_owner_kind then
      error("WR_V7_IDENTITY_CONFLICT")
    end
    if identity[5] ~= tuning_digest then
      tuning_changed = true
      if identity[5] then tuning_disagreement = 1 end
    end
  end

  local function redis_time()
    local parts = redis.call("TIME")
    local seconds = tonumber(parts[1])
    local microseconds = tonumber(parts[2])
    return seconds + (microseconds / 1000000),
      (seconds * 1000000) + microseconds
  end

  -- One marker exists only while its opaque queue member exists. The value is
  -- the opaque lease member for the operation that created that queue entry.
  -- This lets a bounded ambiguous replay distinguish itself from an older
  -- deduplicated queue entry without adding a per-member Redis key.
  local function enqueue_operation_field(queue_member)
    return "enqueue_op:" .. queue_member
  end

  local function read_sequence(field)
    local raw_value = redis.call("HGET", meta_key, field)
    if type(raw_value) ~= "string"
        or not string.match(raw_value, "^[0-9]+$") then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    local value = tonumber(raw_value)
    if not value or value < 0 or value > 9007199254740991
        or value ~= math.floor(value) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    return value
  end

  local sequence_enabled = require_flag(ARGV[11])
  local eta_snapshot_enabled = require_flag(ARGV[14])
  validate_meta(ARGV[12], ARGV[13], ARGV[15])
  local last_enqueue_score = 0
  local observed_queue_remove_seq = 0
  if sequence_enabled == 1 then
    last_enqueue_score = read_sequence("enqueue_seq")
    observed_queue_remove_seq = read_sequence("queue_remove_seq")
    if last_enqueue_score >= 9007199254740991
        or observed_queue_remove_seq
          > 9007199254740991 - zombie_skip_cap then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
  end

  local now, now_us = redis_time()
  local queue_removed = 0
  local eta_avg = ""
  local eta_count = 0
  local eta_age = -1
  if eta_snapshot_enabled == 1 then
    local eta_values = redis.call("HMGET", eta_key, "avg", "count", "updated_at")
    local present = eta_values[1] or eta_values[2] or eta_values[3]
    if present then
      local parsed_avg = tonumber(eta_values[1])
      local parsed_count = tonumber(eta_values[2])
      local parsed_updated_at = tonumber(eta_values[3])
      if not parsed_avg or parsed_avg <= 0
          or not parsed_count or parsed_count < 0
          or parsed_count ~= math.floor(parsed_count)
          or not parsed_updated_at then
        error("WR_V7_ETA_MISMATCH")
      end
      eta_avg = tostring(parsed_avg)
      eta_count = parsed_count
      eta_age = math.max(0, now - parsed_updated_at)
    end
  end

  local function remove_poll_members(members)
    local removed = 0
    local step = 500
    for i = 1, #members, step do
      removed = removed + redis.call("ZREM", poll_times_key,
        unpack(members, i, math.min(i + step - 1, #members)))
    end
    return removed
  end

  local function remove_operation_markers(members)
    for i = 1, #members do
      redis.call("HDEL", meta_key, enqueue_operation_field(members[i]))
    end
  end

  local function removal_sequence()
    if sequence_enabled ~= 1 then return 0 end
    if queue_removed > 0 then
      return tonumber(redis.call("HINCRBY", meta_key,
        "queue_remove_seq", queue_removed)) or 0
    end
    return 0
  end

  local function result(status, inflight, queue_size, position,
      zombie_skipped, hit_cap, queue_score)
    if tuning_changed then
      redis.call("HSET", meta_key, "tuning_digest", tuning_digest)
    end
    return {
      status, inflight, queue_size, position, zombie_skipped, hit_cap,
      0, queue_score, removal_sequence(), eta_avg, eta_count, eta_age,
      tostring(now), tuning_disagreement
    }
  end

  local inflight = redis.call("ZCOUNT", leases_key, now, "+inf")
  local existing = redis.call("ZSCORE", queue_key, client_id)
  local queue_size = redis.call("ZCARD", queue_key)
  local existing_lease = redis.call("ZSCORE", leases_key, lease_id)

  -- The adapter may replay this exact operation only after an ambiguous socket
  -- outcome. Make the replay idempotent for both connection and deduplicated
  -- identities. An active lease and queue member for the same operation cannot
  -- be produced by this script atomically, so treat that shape as corruption.
  if existing_lease and tonumber(existing_lease) > now then
    if existing then error("WR_V7_IDEMPOTENCY_CONFLICT") end
    return result(1, inflight, queue_size, 0, 0, 0, 0)
  end

  if existing then
    local rank = redis.call("ZRANK", queue_key, client_id)
    local position = rank and (rank + 1) or queue_size
    local operation_lease = redis.call("HGET", meta_key,
      enqueue_operation_field(client_id))
    if operation_lease == lease_id then
      return result(0, inflight, queue_size, position, 0, 0, existing)
    end
    -- Queue member without any marker: an earlier enqueue of this script
    -- committed only partly (ZADDs without the marker HSET). Reporting it as
    -- already queued would hide the failure; raise before any write.
    if not operation_lease then error("WR_V7_ENQUEUE_MARKER_MISSING") end
    return result(2, inflight, queue_size, position, 0, 0, existing)
  end
  local zombie_skipped = 0
  local hit_cap = 0

  if inflight < limit and queue_size > 0 and idle_threshold > 0 then
    local idle_cutoff_us = now_us - (idle_threshold * 1000000)
    local poll_members = {}
    for _ = 1, zombie_skip_cap do
      local heads = redis.call("ZRANGE", queue_key, 0, 0, "WITHSCORES")
      if not heads or #heads == 0 then break end

      local head_id = heads[1]
      local head_score = tonumber(heads[2])
      if head_score > idle_cutoff_us then break end

      local last_poll = redis.call("ZSCORE", poll_times_key, head_id)
      local stale = not last_poll
      if last_poll then
        stale = (now - tonumber(last_poll)) > idle_threshold
      end
      if not stale then break end

      local removed = redis.call("ZREM", queue_key, head_id)
      if removed > 0 then
        queue_removed = queue_removed + removed
        zombie_skipped = zombie_skipped + 1
        poll_members[#poll_members + 1] = head_id
      end
    end

    if #poll_members > 0 then
      remove_poll_members(poll_members)
      remove_operation_markers(poll_members)
      queue_size = redis.call("ZCARD", queue_key)
    end
    if zombie_skipped >= zombie_skip_cap then hit_cap = 1 end
  end

  if queue_size == 0 and inflight < limit then
    redis.call("ZADD", leases_key, now + lease_ttl, lease_id)
    return result(1, inflight + 1, 0, 0, zombie_skipped, hit_cap, 0)
  end

  if queue_size >= queue_max_size then
    return result(-1, inflight, queue_size, 0, zombie_skipped, hit_cap, 0)
  end

  local queue_score = now_us
  if sequence_enabled == 1 then
    queue_score = math.max(now_us, last_enqueue_score + 1)
  end
  -- Validate/create poll_times before changing queue. queue_key has already
  -- passed ZSCORE/ZCARD reads, so a later queue write cannot expose a hidden
  -- WRONGTYPE after the poll timestamp is written.
  redis.call("ZADD", poll_times_key, now, client_id)
  redis.call("ZADD", queue_key, queue_score, client_id)
  redis.call("HSET", meta_key, enqueue_operation_field(client_id), lease_id)
  if sequence_enabled == 1 then
    redis.call("HSET", meta_key, "enqueue_seq", queue_score)
  end
  local rank = redis.call("ZRANK", queue_key, client_id)
  local position = rank and (rank + 1) or (queue_size + 1)
  return result(0, inflight, queue_size + 1, position,
    zombie_skipped, hit_cap, queue_score)
]]

-- KEYS[1] = queue_key (ZSET)
-- KEYS[2] = leases_key (ZSET)
-- KEYS[3] = poll_times_key (ZSET)
-- KEYS[4] = meta_key (HASH)
-- KEYS[5] = eta_key (HASH)
-- KEYS[6] = claims_key (HASH)
-- KEYS[7] = claim_expiries_key (ZSET)
-- ARGV[2] is the retired caller clock. ARGV[1], ARGV[3..16] retain the V4
-- layout; ARGV[17] is sequence_enabled (exact 0 or 1).
-- ARGV[18] expected_owner_digest; ARGV[19] tuning_digest (soft, see below).
-- ARGV[23] exact signed-token claim member.
-- ARGV[20] eta_snapshot_enabled (exact 0 or 1).
-- ARGV[21] signed token expiry; ARGV[22] signed queue-generation score.
-- ARGV[24] expected_owner_kind (route or capacity_group).
-- Returns the legacy 16 fields plus ETA avg/count/Redis-authoritative age,
-- the Redis-authoritative observation timestamp and field 21, the tuning
-- disagreement flag (as in try_admit_or_enqueue_polling).
_M.polling_check_and_claim = [[
  local queue_key = KEYS[1]
  local leases_key = KEYS[2]
  local poll_times_key = KEYS[3]
  local meta_key = KEYS[4]
  local eta_key = KEYS[5]
  local claims_key = KEYS[6]
  local claim_expiries_key = KEYS[7]
  local tuning_digest = ARGV[19]
  local tuning_changed = false
  local tuning_disagreement = 0

  local client_id = ARGV[1]
  local limit = tonumber(ARGV[3])
  local lease_ttl = tonumber(ARGV[4])
  local lease_id = ARGV[5]
  local idle_threshold = tonumber(ARGV[6]) or 0
  local claim_window = tonumber(ARGV[7]) or 3
  if claim_window < 1 then claim_window = 1 end
  local head_scan_cap = tonumber(ARGV[8]) or (claim_window * 5)
  if head_scan_cap < claim_window then head_scan_cap = claim_window end
  if head_scan_cap ~= math.floor(head_scan_cap) or head_scan_cap > 1000 then
    error("WR_V7_HEAD_CAP_INVALID")
  end
  local include_queue_remove_seq = tonumber(ARGV[9]) or 0
  local head_scan_enabled = tonumber(ARGV[12])
  if head_scan_enabled == nil then head_scan_enabled = 1 end
  local refresh_poll_times = tonumber(ARGV[13])
  if refresh_poll_times == nil then refresh_poll_times = 1 end
  local include_queue_size = tonumber(ARGV[15])
  if include_queue_size == nil then include_queue_size = 1 end

  local function finite_number(value)
    return value and value == value and value ~= math.huge and value ~= -math.huge
  end

  local expected_token_exp = tonumber(ARGV[21])
  local expected_queue_score = tonumber(ARGV[22])
  local claim_id = ARGV[23]
  if not finite_number(expected_token_exp) or expected_token_exp <= 0
      or not finite_number(expected_queue_score) or expected_queue_score <= 0
      or expected_queue_score > 9007199254740991
      or expected_queue_score ~= math.floor(expected_queue_score)
      or not string.match(ARGV[22], "^[1-9][0-9]*$")
      or string.format("%.0f", expected_queue_score) ~= ARGV[22]
      or type(claim_id) ~= "string"
      or (claim_id ~= ""
        and not string.match(claim_id, "^c:[0-9a-f]+:[0-9a-f]+$")) then
    error("WR_V7_TOKEN_FENCE_INVALID")
  end

  local function require_flag(value)
    if value ~= "0" and value ~= "1" then
      error("WR_V7_EXPLICIT_FLAG_REQUIRED")
    end
    return tonumber(value)
  end

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  -- Hard identity (item 3.1), stored owner kind included, plus the soft
  -- tuning digest in the same read, as in try_admit_or_enqueue_polling.
  local function validate_meta(expected_owner_digest, tuning_digest,
      expected_owner_kind)
    if not valid_digest(expected_owner_digest)
        or not valid_digest(tuning_digest) then
      error("WR_V7_EXPECTED_DIGEST_INVALID")
    end
    if expected_owner_kind ~= "route"
        and expected_owner_kind ~= "capacity_group" then
      error("WR_V7_EXPECTED_OWNER_KIND_INVALID")
    end
    local identity = redis.call("HMGET", meta_key, "layout_version", "contract",
      "owner_digest", "owner_kind", "tuning_digest")
    if identity[1] ~= "7" or identity[2] ~= "polling-mvp-1"
        or identity[3] ~= expected_owner_digest
        or identity[4] ~= expected_owner_kind then
      error("WR_V7_IDENTITY_CONFLICT")
    end
    if identity[5] ~= tuning_digest then
      tuning_changed = true
      if identity[5] then tuning_disagreement = 1 end
    end
  end

  local function redis_time()
    local parts = redis.call("TIME")
    local seconds = tonumber(parts[1])
    local microseconds = tonumber(parts[2])
    return seconds + (microseconds / 1000000),
      (seconds * 1000000) + microseconds
  end

  local function enqueue_operation_field(queue_member)
    return "enqueue_op:" .. queue_member
  end

  local function claim_value(state, owner_lease, pending_until)
    return state .. "|" .. owner_lease .. "|" .. tostring(pending_until)
  end

  local function parse_claim(raw)
    if not raw then return nil end
    local state, owner_lease, raw_pending_until = string.match(
      raw, "^([pc])|([^|]+)|([^|]+)$")
    local pending_until = tonumber(raw_pending_until)
    if not state or type(owner_lease) ~= "string" or owner_lease == ""
        or not finite_number(pending_until) or pending_until <= 0 then
      error("WR_V7_POLL_CLAIM_MARKER_INVALID")
    end
    return state, owner_lease, pending_until
  end

  local function read_sequence(field)
    local raw_value = redis.call("HGET", meta_key, field)
    if type(raw_value) ~= "string"
        or not string.match(raw_value, "^[0-9]+$") then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    local value = tonumber(raw_value)
    if not value or value < 0 or value > 9007199254740991
        or value ~= math.floor(value) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    return value
  end

  local sequence_enabled = require_flag(ARGV[17])
  local eta_snapshot_enabled = require_flag(ARGV[20])
  validate_meta(ARGV[18], ARGV[19], ARGV[24])
  local observed_queue_remove_seq = 0
  if sequence_enabled == 1 then
    observed_queue_remove_seq = read_sequence("queue_remove_seq")
    read_sequence("enqueue_seq")
    if observed_queue_remove_seq
        > 9007199254740991 - (head_scan_cap + 1) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
  end

  local now, now_us = redis_time()
  local head_evicted = 0
  local scan_attempted = 0
  local scan_examined = 0
  local scan_cap_hit = 0
  local queue_removed = 0
  -- Seconds until the lease behind a -4 poll ends (0 = unknown). Trailing
  -- 22nd result field; adapters that predate it ignore it.
  local claim_retry_after = 0
  local queue_size_cache
  local eta_avg = ""
  local eta_count = 0
  local eta_age = -1
  if eta_snapshot_enabled == 1 then
    local eta_values = redis.call("HMGET", eta_key, "avg", "count", "updated_at")
    local present = eta_values[1] or eta_values[2] or eta_values[3]
    if present then
      local parsed_avg = tonumber(eta_values[1])
      local parsed_count = tonumber(eta_values[2])
      local parsed_updated_at = tonumber(eta_values[3])
      if not parsed_avg or parsed_avg <= 0
          or not parsed_count or parsed_count < 0
          or parsed_count ~= math.floor(parsed_count)
          or not parsed_updated_at then
        error("WR_V7_ETA_MISMATCH")
      end
      eta_avg = tostring(parsed_avg)
      eta_count = parsed_count
      eta_age = math.max(0, now - parsed_updated_at)
    end
  end

  local function current_removal_sequence()
    if sequence_enabled ~= 1 then return 0 end
    if queue_removed > 0 then
      return tonumber(redis.call("HINCRBY", meta_key,
        "queue_remove_seq", queue_removed)) or 0
    end
    return observed_queue_remove_seq
  end

  local function exact_queue_size()
    if queue_size_cache == nil then
      queue_size_cache = redis.call("ZCARD", queue_key)
    end
    return queue_size_cache
  end

  local function result_queue_size(status)
    if include_queue_size == 1 or queue_removed > 0 or status == 1 then
      return exact_queue_size()
    end
    return 0
  end

  local function result(status, inflight, position, queue_wait, observed_rank)
    local queue_remove_seq = -1
    if include_queue_remove_seq == 1 or queue_removed > 0 then
      queue_remove_seq = current_removal_sequence()
    end
    -- A token-rejected poll (expired -2, stale generation -3) is not a
    -- trusted writer: it neither rewrites the digest nor counts.
    local disagreement = tuning_disagreement
    if status == -2 or status == -3 then
      disagreement = 0
    elseif tuning_changed then
      redis.call("HSET", meta_key, "tuning_digest", tuning_digest)
    end
    return {
      status, inflight, result_queue_size(status), position, queue_wait, 0,
      head_evicted, scan_attempted, scan_examined, scan_cap_hit,
      observed_rank or 0, queue_remove_seq, 0, 0, 0, 0,
      eta_avg, eta_count, eta_age, tostring(now), disagreement,
      tostring(claim_retry_after)
    }
  end

  local rank = redis.call("ZRANK", queue_key, client_id)
  local inflight = redis.call("ZCOUNT", leases_key, now, "+inf")
  local existing_lease = redis.call("ZSCORE", leases_key, lease_id)
  local claim_raw
  local raw_claim_expiry
  if claim_id ~= "" then
    claim_raw = redis.call("HGET", claims_key, claim_id)
    -- Validate the expiry index before any queue/lease/marker mutation. Redis
    -- does not roll back earlier Lua writes after a later WRONGTYPE error.
    raw_claim_expiry = redis.call("ZSCORE", claim_expiries_key, claim_id)
    if claim_raw and not raw_claim_expiry then
      error("WR_V7_POLL_CLAIM_EXPIRY_MISSING")
    end
    if not claim_raw and raw_claim_expiry then
      error("WR_V7_POLL_CLAIM_MARKER_MISSING")
    end
    if raw_claim_expiry then
      local parsed_claim_expiry = tonumber(raw_claim_expiry)
      if not finite_number(parsed_claim_expiry) or parsed_claim_expiry <= 0 then
        error("WR_V7_POLL_CLAIM_EXPIRY_INVALID")
      end
    end
  end
  local claim_state, claim_owner, claim_pending_until = parse_claim(claim_raw)

  if claim_id == "" and existing_lease
      and tonumber(existing_lease) > now then
    if rank then error("WR_V7_IDEMPOTENCY_CONFLICT") end
    return result(1, inflight, 0, 0, 0)
  end

  -- The adapter's one identical in-request ambiguity replay keeps the same
  -- physical lease owner. It may reconcile immediately; a different HTTP
  -- request is never allowed to borrow that active capacity slot.
  if claim_owner == lease_id and existing_lease
      and tonumber(existing_lease) > now then
    if rank then error("WR_V7_IDEMPOTENCY_CONFLICT") end
    return result(1, inflight, 0, 0, 0)
  end

  if not rank then
    if not claim_state then
      return result(-1, inflight, 0, 0, 0)
    end

    local owner_expiry = redis.call("ZSCORE", leases_key, claim_owner)
    local owner_active = owner_expiry and tonumber(owner_expiry) > now
    if claim_state == "c" then
      if owner_active then
        claim_retry_after = math.max(0, tonumber(owner_expiry) - now)
        return result(-4, inflight, 0, 0, 0)
      end
      -- A confirmed request either completed normally (release removed this
      -- marker) or lost its lease after it was allowed upstream. Never transfer
      -- that capability to another HTTP request.
      redis.call("HDEL", claims_key, claim_id)
      redis.call("ZREM", claim_expiries_key, claim_id)
      redis.call("ZREM", leases_key, claim_owner)
      return result(-1, inflight, 0, 0, 0)
    end

    -- Preserve the Redis-time pending fence even if background lease cleanup
    -- already removed the expired physical member.
    if owner_active or now < claim_pending_until then
      claim_retry_after = math.max(0, math.max(
        owner_active and tonumber(owner_expiry) or 0,
        claim_pending_until) - now)
      return result(-4, inflight, 0, 0, 0)
    end
    if now >= expected_token_exp then
      redis.call("HDEL", claims_key, claim_id)
      redis.call("ZREM", claim_expiries_key, claim_id)
      redis.call("ZREM", leases_key, claim_owner)
      return result(-2, inflight, 0, 0, 0)
    end
    if inflight >= limit then
      return result(-4, inflight, 0, 0, 0)
    end

    -- The old pending owner has crossed its authoritative lease fence and no
    -- active capacity is transferred twice. A stale renew/release still names
    -- the removed physical member and cannot affect this successor.
    redis.call("ZREM", leases_key, claim_owner)
    local pending_until = now + lease_ttl
    redis.call("ZADD", leases_key, pending_until, lease_id)
    if claim_id ~= "" then
      redis.call("HSET", claims_key, claim_id,
        claim_value("p", lease_id, pending_until))
      redis.call("ZADD", claim_expiries_key,
        math.max(expected_token_exp, pending_until), claim_id)
    end
    return result(1, inflight + 1, 0, 0, 0)
  end
  rank = tonumber(rank)

  if claim_state then
    local current_queue_score = redis.call("ZSCORE", queue_key, client_id)
    if not current_queue_score
        or tonumber(current_queue_score) ~= expected_queue_score then
      return result(-3, inflight, 0, 0, rank + 1)
    end
    error("WR_V7_IDEMPOTENCY_CONFLICT")
  end

  -- The active-lease replay above must remain first so an ambiguous successful
  -- claim can reconcile after its token crosses expiry. Every new claim/poll is
  -- fenced by Redis time and the signed enqueue generation before any write.
  local current_queue_score = redis.call("ZSCORE", queue_key, client_id)
  if now >= expected_token_exp then
    return result(-2, inflight, 0, 0, rank + 1)
  end
  if not current_queue_score
      or tonumber(current_queue_score) ~= expected_queue_score then
    return result(-3, inflight, 0, 0, rank + 1)
  end

  -- Stale-head skip (item 2a): head_grace > 0 enables it (absent/0 = off).
  local head_grace = tonumber(ARGV[25])
  if not finite_number(head_grace) or head_grace < 0 then head_grace = 0 end

  -- Gap rule: a head is stale only if it was silent for head_grace since the
  -- later of its own last sign of life and the end of the last polling gap
  -- (more than head_grace with no poll of this queue, e.g. a Redis or Kong
  -- outage; the first poll, or data without the fields, counts as one).
  -- last_queue_poll is written at most once a second, so it may be 1 s old:
  -- a gap is more than head_grace + 1 s. A poll that reads a time before it
  -- (the clock stepped back) is a gap too: the safe side, no skip. Disabled
  -- (grace 0): the fields are neither read nor written. Old nodes ignore them.
  local gap_end
  if head_grace > 0 then
    local prev = tonumber(redis.call("HGET", meta_key, "last_queue_poll"))
    if not finite_number(prev) then prev = nil end
    gap_end = tonumber(redis.call("HGET", meta_key, "last_gap_end"))
    if not finite_number(gap_end) then gap_end = nil end
    if not prev or not gap_end or now < prev or now - prev > head_grace + 1 then
      gap_end = now
      redis.call("HSET", meta_key, "last_gap_end", string.format("%.6f", now))
    end
    if not prev or now - prev >= 1 or now < prev then
      redis.call("HSET", meta_key, "last_queue_poll", string.format("%.6f", now))
    end
  end

  if refresh_poll_times == 1 then
    redis.call("ZADD", poll_times_key, now, client_id)
  end

  local function claim_current(current_rank)
    local claim_rank = current_rank + 1
    local queue_wait = 0
    queue_wait = math.max(0,
      (now_us - tonumber(current_queue_score)) / 1000000)
    redis.call("ZREM", poll_times_key, client_id)
    local removed = redis.call("ZREM", queue_key, client_id)
    redis.call("HDEL", meta_key, enqueue_operation_field(client_id))
    if removed > 0 then queue_removed = queue_removed + removed end
    local pending_until = now + lease_ttl
    redis.call("ZADD", leases_key, pending_until, lease_id)
    if claim_id ~= "" then
      redis.call("HSET", claims_key, claim_id,
        claim_value("p", lease_id, pending_until))
      redis.call("ZADD", claim_expiries_key,
        math.max(expected_token_exp, pending_until), claim_id)
    end
    inflight = inflight + 1
    queue_size_cache = nil
    return result(1, inflight, 0, tostring(queue_wait), claim_rank)
  end

  if inflight < limit and rank >= claim_window and idle_threshold > 0 then
    local scan_limit = math.min(rank, head_scan_cap)
    if head_scan_enabled == 1 and scan_limit > 0 then
      scan_attempted = 1
      local original_rank = rank
      while scan_examined < scan_limit do
        local heads = redis.call("ZRANGE", queue_key, 0, 0, "WITHSCORES")
        if not heads or #heads == 0 then break end
        local head_id = heads[1]
        local head_score = tonumber(heads[2])
        if head_id == client_id then break end

        scan_examined = scan_examined + 1
        local head_poll = redis.call("ZSCORE", poll_times_key, head_id)
        local stale
        if head_poll then
          stale = (now - tonumber(head_poll)) > idle_threshold
        else
          stale = (now_us - head_score) > (idle_threshold * 1000000)
        end
        if not stale then break end

        local removed = redis.call("ZREM", queue_key, head_id)
        if removed > 0 then
          redis.call("HDEL", meta_key, enqueue_operation_field(head_id))
          queue_removed = queue_removed + removed
          head_evicted = head_evicted + 1
        end
        redis.call("ZREM", poll_times_key, head_id)
        queue_size_cache = nil
      end

      if original_rank > head_scan_cap
          and scan_examined >= head_scan_cap
          and head_evicted >= head_scan_cap then
        scan_cap_hit = 1
      end
      rank = redis.call("ZRANK", queue_key, client_id)
      if not rank then return result(-1, inflight, 0, 0, 0) end
      rank = tonumber(rank)
    end
  end

  if inflight < limit and rank < claim_window then
    return claim_current(rank)
  end

  -- An entry ahead is stale when the later of its last poll (or its enqueue
  -- time if it never polled) and the last polling gap end is older than
  -- head_grace + 1 s (the same slack as the gap test). A time ahead of the clock (a step back) is never older, so it
  -- is live. A false skip costs a live head
  -- one slot only: it keeps its place and claims the next free slot. Stale
  -- entries are never evicted (that stays at idle_threshold). The client
  -- claims when fewer than claim_window live entries are ahead. Entries
  -- beyond the scan bound count as live; the scan is skipped when they alone
  -- fill the window.
  if head_grace > 0 and inflight < limit and rank >= claim_window then
    local bound = math.min(rank, claim_window + head_scan_cap)
    local live = rank - bound
    if live < claim_window then
      local ahead = redis.call("ZRANGE", queue_key, 0, bound - 1, "WITHSCORES")
      local cutoff = now - head_grace - 1
      for index = 1, #ahead, 2 do
        local last_poll = tonumber(redis.call("ZSCORE", poll_times_key, ahead[index]))
          or (tonumber(ahead[index + 1]) / 1000000)
        if gap_end > last_poll then last_poll = gap_end end
        if last_poll >= cutoff then
          live = live + 1
          if live >= claim_window then break end
        end
      end
      if live < claim_window then
        return claim_current(rank)
      end
    end
  end

  local position = rank + 1
  return result(0, inflight, position, 0, position)
]]

-- KEYS[1] = leases_key (ZSET)
-- KEYS[2] = queue_key (ZSET)
-- KEYS[3] = meta_key (HASH)
-- KEYS[4] = eta_key (HASH)
-- KEYS[5] = claims_key (HASH)
-- KEYS[6] = claim_expiries_key (ZSET)
-- ARGV[2] is the retired caller clock. ARGV[6] eta_enabled and ARGV[7]
-- sequence_enabled are mandatory exact flags. ARGV[8] expected_owner_digest;
-- ARGV[9] tuning_digest (format check only). ARGV[10] is an owner-fenced
-- polling claim member (empty for direct admission). ARGV[11]
-- expected_owner_kind. Returns {removed} when unchanged,
-- otherwise the legacy 4-field release result.
_M.release_slot_only = [[
  local leases_key = KEYS[1]
  local queue_key = KEYS[2]
  local meta_key = KEYS[3]
  local eta_key = KEYS[4]
  local claims_key = KEYS[5]
  local claim_expiries_key = KEYS[6]
  local request_id = ARGV[1]
  local slot_lifetime = tonumber(ARGV[3])
  local eta_alpha = tonumber(ARGV[4]) or 0.2
  local eta_ttl = tonumber(ARGV[5]) or 30
  local claim_id = ARGV[10] or ""

  local function require_flag(value)
    if value ~= "0" and value ~= "1" then
      error("WR_V7_EXPLICIT_FLAG_REQUIRED")
    end
    return tonumber(value)
  end

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  -- Hard identity only (item 3.1), stored owner kind included. The tuning
  -- digest is format-checked and otherwise unused here; tunables are the
  -- ARGV of this call.
  local function validate_meta(expected_owner_digest, tuning_digest,
      expected_owner_kind)
    if not valid_digest(expected_owner_digest)
        or not valid_digest(tuning_digest) then
      error("WR_V7_EXPECTED_DIGEST_INVALID")
    end
    if expected_owner_kind ~= "route"
        and expected_owner_kind ~= "capacity_group" then
      error("WR_V7_EXPECTED_OWNER_KIND_INVALID")
    end
    local identity = redis.call("HMGET", meta_key, "layout_version", "contract",
      "owner_digest", "owner_kind")
    if identity[1] ~= "7" or identity[2] ~= "polling-mvp-1"
        or identity[3] ~= expected_owner_digest
        or identity[4] ~= expected_owner_kind then
      error("WR_V7_IDENTITY_CONFLICT")
    end
  end

  local function redis_time()
    local parts = redis.call("TIME")
    return tonumber(parts[1]) + (tonumber(parts[2]) / 1000000)
  end

  local function read_sequence(field)
    local raw_value = redis.call("HGET", meta_key, field)
    if type(raw_value) ~= "string"
        or not string.match(raw_value, "^[0-9]+$") then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    local value = tonumber(raw_value)
    if not value or value < 0 or value > 9007199254740991
        or value ~= math.floor(value) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    return value
  end

  local eta_enabled = require_flag(ARGV[6])
  local sequence_enabled = require_flag(ARGV[7])
  validate_meta(ARGV[8], ARGV[9], ARGV[11])

  local queue_remove_seq = 0
  if sequence_enabled == 1 then
    queue_remove_seq = read_sequence("queue_remove_seq")
    read_sequence("enqueue_seq")
  end

  local previous_eta
  local eta_count = 0
  if eta_enabled == 1 and slot_lifetime and slot_lifetime > 0 then
    local eta_values = redis.call("HMGET", eta_key, "avg", "count")
    if eta_values[1] then
      previous_eta = tonumber(eta_values[1])
      if not previous_eta or previous_eta <= 0 then
        error("WR_V7_ETA_MISMATCH")
      end
    end
    if eta_values[2] then
      eta_count = tonumber(eta_values[2])
      if not eta_count or eta_count < 0
          or eta_count ~= math.floor(eta_count) then
        error("WR_V7_ETA_MISMATCH")
      end
    end
  end

  local now = redis_time()
  local queue_size = redis.call("ZCARD", queue_key)
  if claim_id ~= "" then
    if type(claim_id) ~= "string"
        or not string.match(claim_id, "^c:[0-9a-f]+:[0-9a-f]+$") then
      error("WR_V7_POLL_CLAIM_MARKER_INVALID")
    end
    local claim_raw = redis.call("HGET", claims_key, claim_id)
    if not claim_raw then
      return {0}
    end
    local claim_state, claim_owner, raw_pending_until = string.match(
      claim_raw, "^([pc])|([^|]+)|([^|]+)$")
    local pending_until = tonumber(raw_pending_until)
    if not claim_state or not pending_until or pending_until <= 0
        or pending_until ~= pending_until or pending_until == math.huge
        or pending_until == -math.huge then
      error("WR_V7_POLL_CLAIM_MARKER_INVALID")
    end
    if claim_owner ~= request_id then
      return {0}
    end
    local raw_claim_expiry = redis.call("ZSCORE", claim_expiries_key, claim_id)
    local claim_expiry = tonumber(raw_claim_expiry)
    if not claim_expiry or claim_expiry <= 0
        or claim_expiry ~= claim_expiry or claim_expiry == math.huge
        or claim_expiry == -math.huge then
      error("WR_V7_POLL_CLAIM_EXPIRY_MISSING")
    end
  end
  redis.call("ZSCORE", leases_key, request_id)
  local removed = redis.call("ZREM", leases_key, request_id)
  if claim_id ~= "" then
    -- Delete only after the owner comparison above. A late response from an old
    -- physical owner can never erase its atomically transferred successor.
    redis.call("HDEL", claims_key, claim_id)
    redis.call("ZREM", claim_expiries_key, claim_id)
  end
  if removed == 0 then return {removed} end

  if eta_enabled == 1 and slot_lifetime and slot_lifetime > 0 then
    if eta_alpha <= 0 or eta_alpha > 1 then eta_alpha = 0.2 end
    if eta_ttl < 1 then eta_ttl = 30 end
    local updated = slot_lifetime
    if previous_eta then
      updated = previous_eta + ((slot_lifetime - previous_eta) * eta_alpha)
    end
    redis.call("HSET", eta_key, "avg", updated, "count", eta_count + 1,
      "updated_at", now)
    redis.call("EXPIRE", eta_key, eta_ttl)
  end

  local inflight = redis.call("ZCOUNT", leases_key, now, "+inf")
  return {removed, inflight, queue_size, queue_remove_seq}
]]

-- Bounded lease keepalive for the fixed-slot V7 lease ZSET.
-- KEYS[1] = leases_key (ZSET)
-- KEYS[2] = meta_key (HASH)
-- KEYS[3] = claims_key (HASH)
-- KEYS[4] = claim_expiries_key (ZSET)
-- ARGV[1] lease_ttl (positive seconds)
-- ARGV[2] request_count (exactly 1..100)
-- ARGV[3] sequence_enabled (exact 0 or 1)
-- ARGV[4] expected_owner_digest
-- ARGV[5] tuning_digest (format check only)
-- ARGV[6] expected_owner_kind (route or capacity_group)
-- ARGV[7..] exactly request_count triples: opaque lease member, optional
-- claim member (empty for direct admissions), cap (Redis epoch seconds,
-- decimal string).
-- Per member: target = min(now + lease_ttl, cap). A lease is extended only
-- while it is live (score > now) and its claim owner matches, and only when
-- target > score; it is never written past its cap. Missing, released and
-- expired members are untouched.
-- Returns {tostring(now), s1, ..., sn}: s = 1 when the member is live after
-- this call, 0 when it is missing, expired or not the claim owner.
-- (Replaces renew_leases, whose expiry chained k*ttl past the last
-- confirmed one when k timed-out renewals executed late: review-harden
-- defect 5. The client caps at X + 2*ttl, X the newest Redis time it saw in
-- a reply for the lease, so the expiry is bounded however many unknown
-- renewals run, whenever they run.)
_M.renew_leases_capped = [[
  local leases_key = KEYS[1]
  local meta_key = KEYS[2]
  local claims_key = KEYS[3]
  local claim_expiries_key = KEYS[4]
  local lease_ttl = tonumber(ARGV[1])
  local request_count = tonumber(ARGV[2])

  local function require_flag(value)
    if value ~= "0" and value ~= "1" then
      error("WR_V7_EXPLICIT_FLAG_REQUIRED")
    end
    return tonumber(value)
  end

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  -- Hard identity only (item 3.1), stored owner kind included. The tuning
  -- digest is format-checked and otherwise unused here; tunables are the
  -- ARGV of this call.
  local function validate_meta(expected_owner_digest, tuning_digest,
      expected_owner_kind)
    if not valid_digest(expected_owner_digest)
        or not valid_digest(tuning_digest) then
      error("WR_V7_EXPECTED_DIGEST_INVALID")
    end
    if expected_owner_kind ~= "route"
        and expected_owner_kind ~= "capacity_group" then
      error("WR_V7_EXPECTED_OWNER_KIND_INVALID")
    end
    local identity = redis.call("HMGET", meta_key, "layout_version", "contract",
      "owner_digest", "owner_kind")
    if identity[1] ~= "7" or identity[2] ~= "polling-mvp-1"
        or identity[3] ~= expected_owner_digest
        or identity[4] ~= expected_owner_kind then
      error("WR_V7_IDENTITY_CONFLICT")
    end
  end

  local function redis_time()
    local parts = redis.call("TIME")
    return tonumber(parts[1]) + (tonumber(parts[2]) / 1000000)
  end

  local function finite_number(value)
    return value and value == value and value ~= math.huge
      and value ~= -math.huge
  end

  local function read_sequence(field)
    local raw_value = redis.call("HGET", meta_key, field)
    if type(raw_value) ~= "string"
        or not string.match(raw_value, "^[0-9]+$") then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    local value = tonumber(raw_value)
    if not value or value < 0 or value > 9007199254740991
        or value ~= math.floor(value) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    return value
  end

  if not lease_ttl or lease_ttl <= 0 or lease_ttl ~= lease_ttl
      or lease_ttl == math.huge or lease_ttl == -math.huge then
    error("WR_V7_RENEW_TTL_INVALID")
  end
  if not request_count or request_count < 1 or request_count > 100
      or request_count ~= math.floor(request_count)
      or #ARGV ~= (request_count * 3) + 6 then
    error("WR_V7_RENEW_BATCH_INVALID")
  end

  local sequence_enabled = require_flag(ARGV[3])
  validate_meta(ARGV[4], ARGV[5], ARGV[6])
  if sequence_enabled == 1 then
    read_sequence("queue_remove_seq")
    read_sequence("enqueue_seq")
  end

  local seen = {}
  local unique_members = {}
  local unique_claims = {}
  local unique_caps = {}
  local unique_cap_text = {}
  local claim_owners = {}
  local unique_count = 0
  local input_unique = {}

  for index = 1, request_count do
    local lease_id = ARGV[4 + (index * 3)]
    local claim_id = ARGV[5 + (index * 3)]
    local cap_text = ARGV[6 + (index * 3)]
    if type(lease_id) ~= "string" or lease_id == "" then
      error("WR_V7_RENEW_MEMBER_INVALID")
    end
    if type(claim_id) ~= "string" or (claim_id ~= ""
        and not string.match(claim_id, "^c:[0-9a-f]+:[0-9a-f]+$")) then
      error("WR_V7_RENEW_CLAIM_INVALID")
    end
    local cap = tonumber(cap_text)
    if type(cap_text) ~= "string"
        or not string.match(cap_text, "^[0-9]+%.?[0-9]*$")
        or not finite_number(cap) or cap <= 0 then
      error("WR_V7_RENEW_CAP_INVALID")
    end
    if claim_id ~= "" then
      if claim_owners[claim_id] and claim_owners[claim_id] ~= lease_id then
        error("WR_V7_RENEW_CLAIM_CONFLICT")
      end
      claim_owners[claim_id] = lease_id
    end
    if not seen[lease_id] then
      unique_count = unique_count + 1
      seen[lease_id] = unique_count
      unique_members[unique_count] = lease_id
      unique_claims[unique_count] = claim_id
      unique_caps[unique_count] = cap
      unique_cap_text[unique_count] = cap_text
    else
      local seen_index = seen[lease_id]
      if unique_claims[seen_index] ~= claim_id
          or unique_cap_text[seen_index] ~= cap_text then
        error("WR_V7_RENEW_MEMBER_CONFLICT")
      end
    end
    input_unique[index] = seen[lease_id]
  end

  local now = redis_time()
  local live = {}
  local active_members = {}
  local active_expiries = {}
  local active_targets = {}
  local active_claims = {}
  local active_pending_until = {}
  local active_claim_expiries = {}
  local renewed_count = 0

  -- Finish every validation/read before the first write. Redis does not roll
  -- back earlier Lua writes after a later runtime error, so this ordering keeps
  -- malformed direct EVAL input and corrupt state mutation-free.
  for index = 1, unique_count do
    local lease_id = unique_members[index]
    local claim_id = unique_claims[index]
    local target_expiry = math.min(now + lease_ttl, unique_caps[index])
    local owner_matches = true
    local pending_until
    local claim_expiry
    if claim_id ~= "" then
      owner_matches = false
      local claim_raw = redis.call("HGET", claims_key, claim_id)
      if claim_raw then
        local state, owner_lease, raw_pending_until = string.match(
          claim_raw, "^([pc])|([^|]+)|([^|]+)$")
        pending_until = tonumber(raw_pending_until)
        if not state or not finite_number(pending_until)
            or pending_until <= 0 then
          error("WR_V7_POLL_CLAIM_MARKER_INVALID")
        end
        owner_matches = owner_lease == lease_id
      end
      local raw_claim_expiry = redis.call(
        "ZSCORE", claim_expiries_key, claim_id)
      if raw_claim_expiry then
        claim_expiry = tonumber(raw_claim_expiry)
        if not finite_number(claim_expiry) or claim_expiry <= 0 then
          error("WR_V7_POLL_CLAIM_EXPIRY_INVALID")
        end
      elseif owner_matches then
        error("WR_V7_POLL_CLAIM_EXPIRY_MISSING")
      end
    end
    local raw_expiry = redis.call("ZSCORE", leases_key, lease_id)
    if raw_expiry then
      local current_expiry = tonumber(raw_expiry)
      if not current_expiry then error("WR_V7_RENEW_SCORE_INVALID") end
      if current_expiry > now and owner_matches then
        live[index] = 1
        renewed_count = renewed_count + 1
        active_members[renewed_count] = lease_id
        active_expiries[renewed_count] = current_expiry
        active_targets[renewed_count] = target_expiry
        active_claims[renewed_count] = claim_id
        active_pending_until[renewed_count] = pending_until
        active_claim_expiries[renewed_count] = claim_expiry
      end
    end
  end

  local zadd_arguments = {}
  for index = 1, renewed_count do
    if active_targets[index] > active_expiries[index] then
      zadd_arguments[#zadd_arguments + 1] = active_targets[index]
      zadd_arguments[#zadd_arguments + 1] = active_members[index]
    end
  end
  if #zadd_arguments > 0 then
    -- One variadic XX command is both cheaper and a narrower partial-write
    -- surface than one command per member. Redis scripts serialize against
    -- release: release-before-renew cannot resurrect, while renew-before-
    -- release is removed by the following release EVAL.
    redis.call("ZADD", leases_key, "XX", unpack(zadd_arguments))
  end

  for index = 1, renewed_count do
    local claim_id = active_claims[index]
    if claim_id ~= "" then
      redis.call("HSET", claims_key, claim_id,
        "c|" .. active_members[index] .. "|"
          .. tostring(active_pending_until[index]))
      if active_targets[index] > active_claim_expiries[index] then
        redis.call("ZADD", claim_expiries_key, active_targets[index], claim_id)
      end
    end
  end

  local result = {tostring(now)}
  for index = 1, request_count do
    local unique_index = input_unique[index]
    result[index + 1] = live[unique_index] or 0
  end
  return result
]]

-- KEYS[1] = queue_key (ZSET)
-- KEYS[2] = leases_key (ZSET)
-- KEYS[3] = poll_times_key (ZSET)
-- KEYS[4] = meta_key (HASH)
-- ARGV[2] is the retired caller clock; ARGV[3] is sequence_enabled.
-- ARGV[4] expected_owner_digest; ARGV[5] tuning_digest (format check only).
-- ARGV[6] expected_owner_kind.
-- Returns the legacy 5-field removal result with field 4 fixed at zero.
_M.remove_from_queue_polling = [[
  local queue_key = KEYS[1]
  local leases_key = KEYS[2]
  local poll_times_key = KEYS[3]
  local meta_key = KEYS[4]
  local request_id = ARGV[1]

  local function require_flag(value)
    if value ~= "0" and value ~= "1" then
      error("WR_V7_EXPLICIT_FLAG_REQUIRED")
    end
    return tonumber(value)
  end

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  -- Hard identity only (item 3.1), stored owner kind included. The tuning
  -- digest is format-checked and otherwise unused here; tunables are the
  -- ARGV of this call.
  local function validate_meta(expected_owner_digest, tuning_digest,
      expected_owner_kind)
    if not valid_digest(expected_owner_digest)
        or not valid_digest(tuning_digest) then
      error("WR_V7_EXPECTED_DIGEST_INVALID")
    end
    if expected_owner_kind ~= "route"
        and expected_owner_kind ~= "capacity_group" then
      error("WR_V7_EXPECTED_OWNER_KIND_INVALID")
    end
    local identity = redis.call("HMGET", meta_key, "layout_version", "contract",
      "owner_digest", "owner_kind")
    if identity[1] ~= "7" or identity[2] ~= "polling-mvp-1"
        or identity[3] ~= expected_owner_digest
        or identity[4] ~= expected_owner_kind then
      error("WR_V7_IDENTITY_CONFLICT")
    end
  end

  local function redis_time()
    local parts = redis.call("TIME")
    return tonumber(parts[1]) + (tonumber(parts[2]) / 1000000)
  end

  local function enqueue_operation_field(queue_member)
    return "enqueue_op:" .. queue_member
  end

  local sequence_enabled = require_flag(ARGV[3])
  validate_meta(ARGV[4], ARGV[5], ARGV[6])
  local queue_remove_seq = 0
  if sequence_enabled == 1 then
    local raw_queue_remove_seq = redis.call("HGET", meta_key,
      "queue_remove_seq")
    local raw_enqueue_seq = redis.call("HGET", meta_key, "enqueue_seq")
    queue_remove_seq = tonumber(raw_queue_remove_seq)
    local enqueue_seq = tonumber(raw_enqueue_seq)
    if type(raw_queue_remove_seq) ~= "string"
        or not string.match(raw_queue_remove_seq, "^[0-9]+$")
        or type(raw_enqueue_seq) ~= "string"
        or not string.match(raw_enqueue_seq, "^[0-9]+$")
        or not queue_remove_seq or queue_remove_seq < 0
        or queue_remove_seq > 9007199254740991
        or queue_remove_seq ~= math.floor(queue_remove_seq)
        or not enqueue_seq or enqueue_seq < 0
        or enqueue_seq > 9007199254740991
        or enqueue_seq ~= math.floor(enqueue_seq) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    if queue_remove_seq >= 9007199254740991 then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
  end

  local now = redis_time()
  local queue_size_before = redis.call("ZCARD", queue_key)
  local inflight = redis.call("ZCOUNT", leases_key, now, "+inf")
  redis.call("ZSCORE", poll_times_key, request_id)
  local removed = redis.call("ZREM", queue_key, request_id)
  redis.call("ZREM", poll_times_key, request_id)
  redis.call("HDEL", meta_key, enqueue_operation_field(request_id))

  if sequence_enabled == 1 then
    if removed > 0 then
      queue_remove_seq = tonumber(redis.call("HINCRBY", meta_key,
        "queue_remove_seq", removed)) or 0
    end
  end

  local queue_size = queue_size_before - removed
  return {removed, queue_size, inflight, 0, queue_remove_seq}
]]

-- KEYS[1] = queue_key (ZSET)
-- KEYS[2] = leases_key (ZSET)
-- KEYS[3] = poll_times_key (ZSET)
-- KEYS[4] = meta_key (HASH)
-- KEYS[5] = claims_key (HASH)
-- KEYS[6] = claim_expiries_key (ZSET)
-- ARGV[1] is the retired caller clock; ARGV[2] is queue_timeout duration;
-- ARGV[3] max_batch; ARGV[4] idle_threshold; ARGV[5] sequence_enabled.
-- ARGV[6] expected_owner_digest; ARGV[7] tuning_digest (format check only).
-- ARGV[8] expected_owner_kind.
-- Returns the legacy 7-field cleanup result with fields 3 and 7 fixed at zero.
-- Field 2 counts bounded physical-lease plus claim-record cleanup.
_M.cleanup_polling = [[
  local queue_key = KEYS[1]
  local leases_key = KEYS[2]
  local poll_times_key = KEYS[3]
  local meta_key = KEYS[4]
  local claims_key = KEYS[5]
  local claim_expiries_key = KEYS[6]
  local queue_timeout = tonumber(ARGV[2]) or 0
  local max_batch = math.floor(tonumber(ARGV[3]) or 100)
  local idle_threshold = tonumber(ARGV[4]) or 0
  if queue_timeout < 0 then queue_timeout = 0 end
  if max_batch < 1 then max_batch = 1 end
  if max_batch > 1000 then error("WR_V7_CLEANUP_BATCH_INVALID") end
  if idle_threshold < 0 then idle_threshold = 0 end

  local function require_flag(value)
    if value ~= "0" and value ~= "1" then
      error("WR_V7_EXPLICIT_FLAG_REQUIRED")
    end
    return tonumber(value)
  end

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  -- Hard identity only (item 3.1), stored owner kind included. The tuning
  -- digest is format-checked and otherwise unused here; tunables are the
  -- ARGV of this call.
  local function validate_meta(expected_owner_digest, tuning_digest,
      expected_owner_kind)
    if not valid_digest(expected_owner_digest)
        or not valid_digest(tuning_digest) then
      error("WR_V7_EXPECTED_DIGEST_INVALID")
    end
    if expected_owner_kind ~= "route"
        and expected_owner_kind ~= "capacity_group" then
      error("WR_V7_EXPECTED_OWNER_KIND_INVALID")
    end
    local identity = redis.call("HMGET", meta_key, "layout_version", "contract",
      "owner_digest", "owner_kind")
    if identity[1] ~= "7" or identity[2] ~= "polling-mvp-1"
        or identity[3] ~= expected_owner_digest
        or identity[4] ~= expected_owner_kind then
      error("WR_V7_IDENTITY_CONFLICT")
    end
  end

  local function redis_time()
    local parts = redis.call("TIME")
    local seconds = tonumber(parts[1])
    local microseconds = tonumber(parts[2])
    return seconds + (microseconds / 1000000),
      (seconds * 1000000) + microseconds
  end

  local function enqueue_operation_field(queue_member)
    return "enqueue_op:" .. queue_member
  end

  local function remove_queue_members(members)
    local removed = 0
    local step = 500
    for i = 1, #members, step do
      removed = removed + redis.call("ZREM", queue_key,
        unpack(members, i, math.min(i + step - 1, #members)))
    end
    return removed
  end

  local function remove_poll_members(members)
    local removed = 0
    local step = 500
    for i = 1, #members, step do
      removed = removed + redis.call("ZREM", poll_times_key,
        unpack(members, i, math.min(i + step - 1, #members)))
    end
    return removed
  end

  local function remove_operation_markers(members)
    local marker_fields = {}
    for i = 1, #members do
      marker_fields[i] = enqueue_operation_field(members[i])
    end
    local removed = 0
    local step = 500
    for i = 1, #marker_fields, step do
      removed = removed + redis.call("HDEL", meta_key,
        unpack(marker_fields, i, math.min(i + step - 1, #marker_fields)))
    end
    return removed
  end

  local function remove_lease_members(members)
    local removed = 0
    local step = 500
    for i = 1, #members, step do
      removed = removed + redis.call("ZREM", leases_key,
        unpack(members, i, math.min(i + step - 1, #members)))
    end
    return removed
  end

  local sequence_enabled = require_flag(ARGV[5])
  validate_meta(ARGV[6], ARGV[7], ARGV[8])
  local queue_remove_seq = 0
  if sequence_enabled == 1 then
    local raw_queue_remove_seq = redis.call("HGET", meta_key,
      "queue_remove_seq")
    local raw_enqueue_seq = redis.call("HGET", meta_key, "enqueue_seq")
    queue_remove_seq = tonumber(raw_queue_remove_seq)
    local enqueue_seq = tonumber(raw_enqueue_seq)
    if type(raw_queue_remove_seq) ~= "string"
        or not string.match(raw_queue_remove_seq, "^[0-9]+$")
        or type(raw_enqueue_seq) ~= "string"
        or not string.match(raw_enqueue_seq, "^[0-9]+$")
        or not queue_remove_seq or queue_remove_seq < 0
        or queue_remove_seq > 9007199254740991
        or queue_remove_seq ~= math.floor(queue_remove_seq)
        or not enqueue_seq or enqueue_seq < 0
        or enqueue_seq > 9007199254740991
        or enqueue_seq ~= math.floor(enqueue_seq) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
    if queue_remove_seq > 9007199254740991 - max_batch then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
  end

  local now, now_us = redis_time()
  -- Pre-read both claim containers before any cleanup write. This preserves the
  -- script's fail-before-mutation discipline if either fixed key is corrupt.
  local expired_claims = redis.call("ZRANGEBYSCORE", claim_expiries_key,
    "-inf", now, "LIMIT", 0, max_batch)
  redis.call("HGET", claims_key, "__wr_v7_claim_type_probe__")
  local queue_cutoff_us = now_us - (queue_timeout * 1000000)
  local selected = {}
  local selected_set = {}

  local function select_member(member)
    if #selected >= max_batch or selected_set[member] then return end
    selected_set[member] = true
    selected[#selected + 1] = member
  end

  local stale = redis.call("ZRANGEBYSCORE", queue_key,
    "-inf", queue_cutoff_us, "LIMIT", 0, max_batch)
  for i = 1, #stale do
    local last_poll = redis.call("ZSCORE", poll_times_key, stale[i])
    if not last_poll then
      select_member(stale[i])
    elseif idle_threshold > 0
        and (now - tonumber(last_poll)) > idle_threshold then
      select_member(stale[i])
    end
  end

  local current_inflight = redis.call("ZCOUNT", leases_key, now, "+inf")
  if idle_threshold > 0 and current_inflight == 0 and #selected < max_batch then
    local idle_cutoff_us = now_us - (idle_threshold * 1000000)
    local candidates = redis.call("ZRANGEBYSCORE", queue_key,
      "-inf", idle_cutoff_us, "LIMIT", 0, max_batch)
    for i = 1, #candidates do
      if #selected >= max_batch then break end
      local candidate = candidates[i]
      if not selected_set[candidate] then
        local last_poll = redis.call("ZSCORE", poll_times_key, candidate)
        if not last_poll
            or (now - tonumber(last_poll)) > idle_threshold then
          select_member(candidate)
        end
      end
    end
  end

  local queue_cleaned = 0
  if #selected > 0 then
    queue_cleaned = remove_queue_members(selected)
    remove_poll_members(selected)
    remove_operation_markers(selected)
  end

  if idle_threshold > 0 and queue_cleaned < max_batch then
    local remaining = max_batch - queue_cleaned
    local stale_polls = redis.call("ZRANGEBYSCORE", poll_times_key,
      "-inf", now - idle_threshold, "LIMIT", 0, remaining)
    for i = 1, #stale_polls do
      redis.call("ZREM", poll_times_key, stale_polls[i])
      queue_cleaned = queue_cleaned
        + redis.call("ZREM", queue_key, stale_polls[i])
    end
    if #stale_polls > 0 then
      remove_operation_markers(stale_polls)
    end
  end

  local expired_leases = redis.call("ZRANGEBYSCORE", leases_key,
    "-inf", now, "LIMIT", 0, max_batch)
  local leases_cleaned = 0
  if #expired_leases > 0 then
    leases_cleaned = remove_lease_members(expired_leases)
  end

  -- Claim markers outlive an abandoned physical lease so another HTTP request
  -- can observe the Redis-time pending fence and recover it safely. Their own
  -- signed-token/confirmed-lease horizon is indexed separately and cleaned in
  -- one bounded batch without cursor iteration or dynamic keys.
  local claims_cleaned = 0
  if #expired_claims > 0 then
    redis.call("HDEL", claims_key, unpack(expired_claims))
    claims_cleaned = redis.call(
      "ZREM", claim_expiries_key, unpack(expired_claims))
  end

  if sequence_enabled == 1 then
    if queue_cleaned > 0 then
      queue_remove_seq = tonumber(redis.call("HINCRBY", meta_key,
        "queue_remove_seq", queue_cleaned)) or 0
    end
  end

  local queue_size = redis.call("ZCARD", queue_key)
  local inflight = redis.call("ZCOUNT", leases_key, now, "+inf")
  -- Field 2 remains the compatible lease-associated cleanup count. It now
  -- aggregates physical leases and claim records; each structure is bounded by
  -- max_batch, so this field is at most 2 * max_batch per EVAL.
  return {
    queue_cleaned, leases_cleaned + claims_cleaned, 0, queue_remove_seq,
    queue_size, inflight, 0
  }
]]

-- KEYS[1] = queue_key (ZSET)
-- KEYS[2] = leases_key (ZSET)
-- KEYS[3] = meta_key (HASH)
-- ARGV[1] is the retired caller clock; ARGV[2] is sequence_enabled.
-- ARGV[3] expected_owner_digest; ARGV[4] tuning_digest (format check only).
-- ARGV[5] expected_owner_kind.
-- Returns the legacy 4-field detailed-state result with field 3 fixed at zero.
_M.get_detailed_state_polling = [[
  local queue_key = KEYS[1]
  local leases_key = KEYS[2]
  local meta_key = KEYS[3]

  local function require_flag(value)
    if value ~= "0" and value ~= "1" then
      error("WR_V7_EXPLICIT_FLAG_REQUIRED")
    end
    return tonumber(value)
  end

  local function valid_digest(value)
    return type(value) == "string" and #value == 64
      and string.match(value, "^[0-9a-f]+$") ~= nil
  end

  -- Hard identity only (item 3.1), stored owner kind included. The tuning
  -- digest is format-checked and otherwise unused here; tunables are the
  -- ARGV of this call.
  local function validate_meta(expected_owner_digest, tuning_digest,
      expected_owner_kind)
    if not valid_digest(expected_owner_digest)
        or not valid_digest(tuning_digest) then
      error("WR_V7_EXPECTED_DIGEST_INVALID")
    end
    if expected_owner_kind ~= "route"
        and expected_owner_kind ~= "capacity_group" then
      error("WR_V7_EXPECTED_OWNER_KIND_INVALID")
    end
    local identity = redis.call("HMGET", meta_key, "layout_version", "contract",
      "owner_digest", "owner_kind")
    if identity[1] ~= "7" or identity[2] ~= "polling-mvp-1"
        or identity[3] ~= expected_owner_digest
        or identity[4] ~= expected_owner_kind then
      error("WR_V7_IDENTITY_CONFLICT")
    end
  end

  local function redis_time()
    local parts = redis.call("TIME")
    return tonumber(parts[1]) + (tonumber(parts[2]) / 1000000)
  end

  local sequence_enabled = require_flag(ARGV[2])
  validate_meta(ARGV[3], ARGV[4], ARGV[5])
  local queue_remove_seq = 0
  if sequence_enabled == 1 then
    local raw_queue_remove_seq = redis.call("HGET", meta_key,
      "queue_remove_seq")
    local raw_enqueue_seq = redis.call("HGET", meta_key, "enqueue_seq")
    queue_remove_seq = tonumber(raw_queue_remove_seq)
    local enqueue_seq = tonumber(raw_enqueue_seq)
    if type(raw_queue_remove_seq) ~= "string"
        or not string.match(raw_queue_remove_seq, "^[0-9]+$")
        or type(raw_enqueue_seq) ~= "string"
        or not string.match(raw_enqueue_seq, "^[0-9]+$")
        or not queue_remove_seq or queue_remove_seq < 0
        or queue_remove_seq > 9007199254740991
        or queue_remove_seq ~= math.floor(queue_remove_seq)
        or not enqueue_seq or enqueue_seq < 0
        or enqueue_seq > 9007199254740991
        or enqueue_seq ~= math.floor(enqueue_seq) then
      error("WR_V7_SEQUENCE_MISMATCH")
    end
  end

  local now = redis_time()
  local inflight = redis.call("ZCOUNT", leases_key, now, "+inf")
  local queue_size = redis.call("ZCARD", queue_key)
  return {inflight, queue_size, 0, queue_remove_seq}
]]

-- Read-only shared ETA sample plus Redis TIME in one round trip. It only
-- feeds the ETA estimate, never a capacity decision, so it carries no
-- owner/config fence.
-- Returns {avg, count, updated_at, time_seconds, time_microseconds}.
-- KEYS[1] = eta_key (HASH)
_M.eta_sample = [[
  local eta_key = KEYS[1]
  local sample = redis.call("HMGET", eta_key, "avg", "count", "updated_at")
  local now = redis.call("TIME")
  return { sample[1], sample[2], sample[3], now[1], now[2] }
]]

return _M
