-- Self-contained structural contract for storage_redis_scripts_v7.lua.
-- Run with: luajit tests/storage_redis_scripts_v7_contract.lua

local scripts = assert(loadfile("kong/plugins/waiting-room/storage_redis_scripts_v7.lua"))()
local compile = loadstring or load
local module_file = assert(io.open("kong/plugins/waiting-room/storage_redis_scripts_v7.lua", "rb"))
local module_source = assert(module_file:read("*a"))
module_file:close()

local function fail(message)
  error(message, 2)
end

local function assert_true(value, message)
  if not value then fail(message or "expected true") end
end

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    fail((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual))
  end
end

local function assert_contains(value, expected, message)
  if not tostring(value):find(expected, 1, true) then
    fail((message or "missing substring") .. ": expected=" .. expected
      .. " actual=" .. tostring(value))
  end
end

local expected = {
  ensure_meta = { keys = 7, preflight = true },
  -- identity = expected owner digest, tuning digest, expected owner kind.
  -- tuning = the script compares and stores the soft tuning digest and
  -- returns the disagreement flag (admission and poll).
  try_admit_or_enqueue_polling = {
    keys = 5, flag = "ARGV[11]", identity = "ARGV[12], ARGV[13], ARGV[15]",
    tuning = true,
  },
  polling_check_and_claim = {
    keys = 7, flag = "ARGV[17]", identity = "ARGV[18], ARGV[19], ARGV[24]",
    tuning = true,
  },
  release_slot_only = {
    keys = 6, flag = "ARGV[7]", identity = "ARGV[8], ARGV[9], ARGV[11]",
  },
  renew_leases_capped = {
    keys = 4, flag = "ARGV[3]", identity = "ARGV[4], ARGV[5], ARGV[6]",
  },
  remove_from_queue_polling = {
    keys = 4, flag = "ARGV[3]", identity = "ARGV[4], ARGV[5], ARGV[6]",
  },
  cleanup_polling = {
    keys = 6, flag = "ARGV[5]", identity = "ARGV[6], ARGV[7], ARGV[8]",
  },
  get_detailed_state_polling = {
    keys = 3, flag = "ARGV[2]", identity = "ARGV[3], ARGV[4], ARGV[5]",
  },
}

assert_equal(scripts.VERSION, "7.0.0-polling-mvp-1", "module version")

local export_count = 0
for name in pairs(scripts) do
  export_count = export_count + 1
  assert_true(name == "VERSION" or name == "eta_sample" or expected[name],
    "unexpected export: " .. name)
end
assert_equal(export_count, 10, "exact module exports")

-- The read-only ETA sample: one key, Redis TIME, no writes, no identity
-- fence (it only feeds the ETA estimate, never a capacity decision).
do
  local source = scripts.eta_sample
  assert_equal(type(source), "string", "eta_sample is a script string")
  local chunk, compile_error = compile(source, "@eta_sample")
  assert_true(chunk, "eta_sample compiles: " .. tostring(compile_error))
  assert_true(source:find("local eta_key = KEYS[1]", 1, true),
    "eta_sample binds its only key")
  assert_true(source:find('redis.call("HMGET", eta_key, "avg", "count", "updated_at")', 1, true),
    "eta_sample reads the sample fields")
  assert_true(source:find('redis.call("TIME")', 1, true), "eta_sample reads Redis TIME")
  local maximum = 0
  for index in source:gmatch("KEYS%[(%d+)%]") do
    if tonumber(index) > maximum then maximum = tonumber(index) end
  end
  assert_equal(maximum, 1, "eta_sample uses one key")
  -- Allow-list over every redis.call / redis.pcall, any spacing, either
  -- quote style. A call whose command is not a quoted literal is refused.
  local allowed_reads = { HMGET = true, TIME = true }
  local function disallowed_call(text)
    local position = 1
    while true do
      local _, stop = text:find("redis%s*%.%s*p?call", position)
      if not stop then return nil end
      local command = text:match("^%s*%(%s*[\"']([%w_]+)[\"']", stop + 1)
      if not command then
        return "non-literal call near: " .. text:sub(stop - 9, stop + 20)
      end
      if not allowed_reads[command:upper()] or command ~= command:upper() then
        return command
      end
      position = stop + 1
    end
  end
  local offender = disallowed_call(source)
  assert_true(offender == nil, "eta_sample only uses read commands, not "
    .. tostring(offender))
  assert_equal(disallowed_call("redis.call('HDEL', eta_key, 'avg')"), "HDEL",
    "matcher catches single-quoted HDEL")
  assert_equal(disallowed_call('redis.call( "HSET", eta_key, "avg", "0")'), "HSET",
    "matcher catches spaced HSET")
  assert_equal(disallowed_call('redis.pcall("HDEL", eta_key, "avg")'), "HDEL",
    "matcher catches pcall HDEL")
  assert_true(disallowed_call("redis . call ( 'DEL', k)") == "DEL",
    "matcher catches odd spacing")
  assert_true(disallowed_call("local c = redis.call") ~= nil,
    "matcher refuses an aliased call")
  assert_true(disallowed_call("redis.call( 'HMGET', k)") == nil
    and disallowed_call("redis.pcall('TIME')") == nil,
    "matcher accepts spaced and single-quoted allowed reads")
  assert_true(not source:find("ARGV", 1, true), "eta_sample takes no ARGV")
  assert_true(not scripts.eta_sample:find('redis.call("HDEL"', 1, true),
    "allow-list rejects writes such as HDEL that blocklists miss")
  assert_true(module_source:find("-- KEYS[1] = eta_key (HASH)\n\n_M.eta_sample = [[", 1, true)
      or module_source:find("-- KEYS[1] = eta_key (HASH)\n_M.eta_sample = [[", 1, true),
    "eta_sample documents its key for the static key-contract audit")
end
assert_true(module_source:find("meta.owner_kind authoritative", 1, true),
  "owner_kind authority decision is documented")
assert_true(module_source:find("domain-separated by owner kind", 1, true),
  "owner digest documents its owner-kind binding")

local forbidden = {
  "granted_prefix",
  "pending_grants",
  "heartbeat",
  "signal_key",
  "BLPOP",
  "LPUSH",
  "__disabled__",
  "SCAN",
  "redis.call(\"KEYS\"",
}

for name, contract in pairs(expected) do
  local source = scripts[name]
  assert_equal(type(source), "string", name .. " is a script string")
  local chunk, compile_error = compile(source, "@" .. name)
  assert_true(chunk, name .. " compiles: " .. tostring(compile_error))

  if contract.preflight then
    assert_true(not source:find('redis.call%("TIME"%)'),
      name .. " does not read time during owner preflight")
    assert_true(source:find("owner_kind = ARGV[3]", 1, true),
      name .. " accepts mandatory owner kind")
  else
    assert_true(source:find('redis.call%("TIME"%)'), name .. " uses Redis TIME")
    assert_true(source:find("require_flag", 1, true), name .. " validates flags")
    assert_true(source:find(contract.flag, 1, true),
      name .. " has explicit sequence flag")
    assert_true(source:find("validate_meta(" .. contract.identity .. ")", 1, true),
      name .. " validates mandatory owner/config identity")
  end
  assert_true(source:find('redis.call("HMGET", meta_key', 1, true),
    name .. " reads meta identity atomically")
  local meta_identity_reads = 0
  for _ in source:gmatch('redis%.call%("HMGET",%s*meta_key') do
    meta_identity_reads = meta_identity_reads + 1
  end
  assert_equal(meta_identity_reads, 1, name .. " performs one meta identity read")
  assert_true(source:find('"owner_digest"', 1, true),
    name .. " checks the owner digest")
  assert_true(source:find("WR_V7_IDENTITY_CONFLICT", 1, true)
      and not source:find("WR_V7_META_MISMATCH", 1, true),
    name .. " fails closed on a hard identity conflict only")
  assert_true(source:find('"owner_kind"', 1, true),
    name .. " checks the stored owner kind")
  if not contract.preflight then
    -- Item 3.1: tunables are soft. A hot script never reads the legacy
    -- capacity digest, so a config edit cannot make the route fail.
    assert_true(not source:find("capacity_config_digest", 1, true),
      name .. " does not compare the legacy capacity digest")
    assert_true(source:find("identity[4] ~= expected_owner_kind", 1, true),
      name .. " fails closed when the stored owner kind changed")
    if contract.tuning then
      -- Admission and poll compare the tuning digest in the same HMGET and
      -- store it (last writer) on success only, so a cached caller cannot
      -- go unnoticed for the preflight cache TTL.
      assert_true(source:find('"tuning_digest"', 1, true)
          and source:find(
            'redis.call("HSET", meta_key, "tuning_digest", tuning_digest)',
            1, true),
        name .. " compares and stores the soft tuning digest")
      assert_true(source:find("tuning_disagreement", 1, true),
        name .. " returns the tuning disagreement flag")
    else
      assert_true(not source:find('"tuning_digest"', 1, true),
        name .. " does not compare the soft tuning digest")
    end
  end
  assert_true(not source:find('redis.call%("TYPE"'),
    name .. " has no hot-path TYPE probes")
  assert_true(source:find('"queue_remove_seq"', 1, true),
    name .. " validates the removal counter")
  assert_true(source:find('"enqueue_seq"', 1, true),
    name .. " validates the enqueue counter")
  assert_true(source:find("WR_V7_SEQUENCE_MISMATCH", 1, true),
    name .. " fails closed on missing or invalid sequence metadata")
  assert_true(not source:find("KEYS%[%d+%]%s+or%s+\"\""),
    name .. " has no empty optional key")
  assert_true(not source:find("[_%w]+_key%s*=%s*ARGV%["),
    name .. " does not source a key from ARGV")
  assert_true(not source:find("[_%w]+_key%s*%.%."),
    name .. " does not concatenate a key")

  local seen = {}
  local maximum = 0
  for index in source:gmatch("KEYS%[(%d+)%]") do
    index = tonumber(index)
    seen[index] = true
    if index > maximum then maximum = index end
  end
  assert_equal(maximum, contract.keys, name .. " maximum KEYS index")
  for index = 1, contract.keys do
    assert_true(seen[index], name .. " declares KEYS[" .. index .. "]")
  end

  for _, token in ipairs(forbidden) do
    assert_true(not source:find(token, 1, true),
      name .. " contains prohibited token " .. token)
  end

  assert_true(not source:find('redis.call%("GET",%s*meta_key'),
    name .. " does not treat meta as STRING")
  assert_true(not source:find('redis.call%("INCRBY",%s*meta_key'),
    name .. " does not treat meta as STRING counter")
end

assert_true(scripts.ensure_meta:find("layout_version = ARGV[1]", 1, true)
    and scripts.ensure_meta:find("contract = ARGV[2]", 1, true)
    and scripts.ensure_meta:find("owner_kind = ARGV[3]", 1, true)
    and scripts.ensure_meta:find("owner_digest = ARGV[4]", 1, true)
    and scripts.ensure_meta:find("capacity_config_digest = ARGV[5]", 1, true)
    and scripts.ensure_meta:find("tuning_digest = ARGV[6]", 1, true),
  "ensure_meta has the exact six-argument identity/tuning contract")
do
  -- The legacy digest is written once, inside the creating HSET, and never
  -- read or rewritten afterwards (previous-release nodes keep comparing it).
  local occurrences = 0
  for _ in scripts.ensure_meta:gmatch('"capacity_config_digest"') do
    occurrences = occurrences + 1
  end
  assert_equal(occurrences, 1, "ensure_meta names the legacy field only on create")
  local create_start = assert(scripts.ensure_meta:find(
    'redis.call("HSET", meta_key,', 1, true))
  local create_end = assert(scripts.ensure_meta:find("return {1, 0, 0, 0}",
    create_start, true))
  local legacy_at = assert(scripts.ensure_meta:find(
    '"capacity_config_digest", capacity_config_digest', 1, true))
  assert_true(create_start < legacy_at and legacy_at < create_end,
    "the legacy digest is part of the creating HSET only")
  assert_true(scripts.ensure_meta:find(
    'redis.call("HSET", meta_key, "tuning_digest", tuning_digest)', 1, true),
    "a different tuning digest is stored by the last writer")
end
local ensure_meta_absent = assert(scripts.ensure_meta:find(
  'redis.call("EXISTS", meta_key) == 0', 1, true))
local ensure_orphan_check = assert(scripts.ensure_meta:find(
  'redis.call("EXISTS", queue_key, leases_key, poll_times_key, eta_key,',
  ensure_meta_absent, true))
local ensure_create = assert(scripts.ensure_meta:find(
  'redis.call("HSET", meta_key', ensure_orphan_check, true))
assert_true(ensure_meta_absent < ensure_orphan_check
    and ensure_orphan_check < ensure_create,
  "ensure_meta checks all orphan state before atomic metadata creation")
assert_true(scripts.ensure_meta:find("WR_V7_ORPHAN_STATE", 1, true),
  "ensure_meta fails closed on orphan owner state")
assert_true(scripts.ensure_meta:find('"owner_kind", owner_kind', 1, true),
  "ensure_meta creates authoritative owner_kind")
assert_true(scripts.ensure_meta:find("return {1, 0, 0, 0}", 1, true)
    and scripts.ensure_meta:find(
      "return {0, queue_remove_seq, enqueue_seq, disagreement}", 1, true),
  "ensure_meta returns created, counters and the disagreement flag")

assert_true(scripts.release_slot_only:find("eta_enabled = require_flag(ARGV[6])", 1, true),
  "release has explicit ETA flag")
assert_true(scripts.release_slot_only:find("if eta_enabled == 1", 1, true),
  "ETA commands are feature-gated")
assert_true(scripts.try_admit_or_enqueue_polling:find(
  "eta_snapshot_enabled = require_flag(ARGV[14])", 1, true),
  "admit has explicit inline ETA flag")
assert_true(scripts.polling_check_and_claim:find(
  "eta_snapshot_enabled = require_flag(ARGV[20])", 1, true),
  "poll has explicit inline ETA flag")
assert_true(scripts.polling_check_and_claim:find(
  "local expected_token_exp = tonumber(ARGV[21])", 1, true)
    and scripts.polling_check_and_claim:find(
      "local expected_queue_score = tonumber(ARGV[22])", 1, true)
    and scripts.polling_check_and_claim:find(
      "local claim_id = ARGV[23]", 1, true),
  "poll accepts only scalar signed token fences after the retained layout")
assert_true(scripts.polling_check_and_claim:find(
  'string.match(ARGV[22], "^[1-9][0-9]*$")', 1, true)
    and scripts.polling_check_and_claim:find(
      'string.format("%.0f", expected_queue_score) ~= ARGV[22]', 1, true),
  "poll requires an exact canonical decimal queue generation")
assert_true(scripts.try_admit_or_enqueue_polling:find("tostring(now)", 1, true),
  "admit returns Redis time as a bulk decimal string")
assert_true(scripts.polling_check_and_claim:find("eta_age, tostring(now)", 1, true),
  "poll returns Redis time as a bulk decimal string")
assert_true(scripts.try_admit_or_enqueue_polling:find('"enqueue_seq"', 1, true),
  "enqueue sequence lives in meta HASH")
assert_true(scripts.try_admit_or_enqueue_polling:find(
  "queue_score = math.max(now_us, last_enqueue_score + 1)", 1, true),
  "sequence-enabled queue score is monotonic")
assert_true(scripts.try_admit_or_enqueue_polling:find(
  'redis.call("HSET", meta_key, "enqueue_seq", queue_score)', 1, true),
  "logical enqueue score is persisted")
assert_true(scripts.try_admit_or_enqueue_polling:find(
  'redis.call("ZADD", queue_key, queue_score, client_id)', 1, true),
  "queue order uses the integer microsecond score")
assert_true(not scripts.try_admit_or_enqueue_polling:find(
  'redis.call%("HINCRBY",%s*meta_key,%s*"enqueue_seq"'),
  "enqueue_seq is a logical score, not an unrelated counter")
assert_true(scripts.polling_check_and_claim:find(
  "(now_us - tonumber(current_queue_score)) / 1000000", 1, true),
  "queue wait converts the microsecond score to seconds")
assert_true(scripts.cleanup_polling:find(
  "queue_cutoff_us = now_us - (queue_timeout * 1000000)", 1, true),
  "cleanup compares queue scores in microseconds")

local try_poll_write = assert(scripts.try_admit_or_enqueue_polling:find(
  'redis.call("ZADD", poll_times_key, now, client_id)', 1, true))
local try_queue_write = assert(scripts.try_admit_or_enqueue_polling:find(
  'redis.call("ZADD", queue_key, queue_score, client_id)', 1, true))
local try_meta_write = assert(scripts.try_admit_or_enqueue_polling:find(
  'redis.call("HSET", meta_key, "enqueue_seq", queue_score)', 1, true))
assert_true(try_poll_write < try_queue_write and try_queue_write < try_meta_write,
  "try-enqueue validates poll_times before mutating queue or sequence")

local poll_rank_read = assert(scripts.polling_check_and_claim:find(
  'local rank = redis.call("ZRANK", queue_key, client_id)', 1, true))
local poll_lease_read = assert(scripts.polling_check_and_claim:find(
  'redis.call("ZCOUNT", leases_key, now, "+inf")', poll_rank_read, true))
local poll_idempotency_read = assert(scripts.polling_check_and_claim:find(
  'redis.call("ZSCORE", leases_key, lease_id)', poll_lease_read, true))
local poll_refresh = assert(scripts.polling_check_and_claim:find(
  'redis.call("ZADD", poll_times_key, now, client_id)', poll_idempotency_read, true))
local poll_active_replay = assert(scripts.polling_check_and_claim:find(
  "if claim_owner == lease_id and existing_lease",
  poll_idempotency_read, true))
local poll_expiry_fence = assert(scripts.polling_check_and_claim:find(
  "if now >= expected_token_exp then", poll_active_replay, true))
local poll_generation_fence = assert(scripts.polling_check_and_claim:find(
  "tonumber(current_queue_score) ~= expected_queue_score", poll_expiry_fence, true))
assert_true(poll_lease_read < poll_active_replay
    and poll_active_replay < poll_expiry_fence
    and poll_expiry_fence < poll_generation_fence
    and poll_generation_fence < poll_refresh,
  "poll reconciles an active claim, then fences expiry/generation before writes")
assert_true(scripts.polling_check_and_claim:find(
  "return result(-2, inflight", poll_expiry_fence, true)
    and scripts.polling_check_and_claim:find(
      "return result(-3, inflight", poll_generation_fence, true),
  "expired and stale generations have explicit non-transport statuses")
assert_true(scripts.polling_check_and_claim:find(
  "if owner_active or now < claim_pending_until then", 1, true)
    and scripts.polling_check_and_claim:find(
      "if inflight >= limit then", 1, true)
    and scripts.polling_check_and_claim:find(
      'claim_value("p", lease_id, pending_until)', 1, true),
  "pending claim transfer is fenced by Redis lease time and capacity")
assert_true(scripts.polling_check_and_claim:find(
  'if claim_state == "c" then', 1, true)
    and scripts.polling_check_and_claim:find(
      "return result(-4, inflight", 1, true),
  "confirmed or active claims never transfer")
assert_true(not scripts.polling_check_and_claim:find("skew_allowance", 1, true)
    and not scripts.polling_check_and_claim:find("leeway", 1, true),
  "Redis token expiry has no clock leeway")
assert_true(scripts.try_admit_or_enqueue_polling:find(
  "WR_V7_IDEMPOTENCY_CONFLICT", 1, true), "admit has idempotency conflict guard")
assert_true(scripts.polling_check_and_claim:find(
  "WR_V7_IDEMPOTENCY_CONFLICT", 1, true), "poll claim has idempotency conflict guard")

assert_true(scripts.try_admit_or_enqueue_polling:find(
  "WR_V7_ENQUEUE_MARKER_MISSING", 1, true),
  "admit rejects a queued member whose enqueue marker is missing (partial commit)")

-- Ambiguous enqueue reconciliation uses one bounded HASH field per queued
-- member. The field is derived only from the opaque queue member and stores
-- only the opaque lease member; no dynamic Redis key is introduced.
local marker_prefix = 'return "enqueue_op:" .. queue_member'
for _, name in ipairs({
  "try_admit_or_enqueue_polling",
  "polling_check_and_claim",
  "remove_from_queue_polling",
  "cleanup_polling",
}) do
  assert_true(scripts[name]:find(marker_prefix, 1, true),
    name .. " derives the bounded enqueue marker field")
end
assert_true(not scripts.release_slot_only:find("enqueue_op:", 1, true)
    and not scripts.renew_leases_capped:find("enqueue_op:", 1, true)
    and not scripts.get_detailed_state_polling:find("enqueue_op:", 1, true),
  "non-queue-removal scripts never touch enqueue markers")

local marker_read = assert(scripts.try_admit_or_enqueue_polling:find(
  'local operation_lease = redis.call("HGET", meta_key', 1, true))
local marker_match = assert(scripts.try_admit_or_enqueue_polling:find(
  "if operation_lease == lease_id then", marker_read, true))
local exact_replay = assert(scripts.try_admit_or_enqueue_polling:find(
  "return result(0, inflight, queue_size, position", marker_match, true))
local old_dedup = assert(scripts.try_admit_or_enqueue_polling:find(
  "return result(2, inflight, queue_size, position", exact_replay, true))
assert_true(marker_read < marker_match and marker_match < exact_replay
    and exact_replay < old_dedup,
  "exact operation replay is enqueued while absent/mismatched markers stay dedup")
assert_true(scripts.try_admit_or_enqueue_polling:find(
  'redis.call("HSET", meta_key, enqueue_operation_field(client_id), lease_id)',
  1, true), "new enqueue stores its opaque operation marker")
assert_true(scripts.try_admit_or_enqueue_polling:find(
  "remove_operation_markers(poll_members)", 1, true),
  "try-admit zombie removal deletes markers in the same script")

assert_true(scripts.polling_check_and_claim:find(
  'redis.call("HDEL", meta_key, enqueue_operation_field(client_id))', 1, true),
  "poll claim deletes its queue marker")
assert_true(scripts.polling_check_and_claim:find(
  'redis.call("HDEL", meta_key, enqueue_operation_field(head_id))', 1, true),
  "poll stale-head eviction deletes each queue marker")
assert_true(scripts.remove_from_queue_polling:find(
  'redis.call("HDEL", meta_key, enqueue_operation_field(request_id))', 1, true),
  "explicit queue removal deletes its marker")
assert_true(scripts.cleanup_polling:find(
  "remove_operation_markers(selected)", 1, true)
    and scripts.cleanup_polling:find(
      "remove_operation_markers(stale_polls)", 1, true),
  "both cleanup queue-removal paths delete bounded markers")

local release_queue_read = assert(scripts.release_slot_only:find(
  'redis.call("ZCARD", queue_key)', 1, true))
local release_lease_read = assert(scripts.release_slot_only:find(
  'redis.call("ZSCORE", leases_key, request_id)', 1, true))
local release_lease_write = assert(scripts.release_slot_only:find(
  'redis.call("ZREM", leases_key, request_id)', 1, true))
assert_true(release_queue_read < release_lease_write
    and release_lease_read < release_lease_write,
  "release validates queue and leases before releasing")

local renew_script = scripts.renew_leases_capped
assert_true(renew_script:find(
  "request_count < 1 or request_count > 100", 1, true),
  "lease renewal has a server-side hard batch bound")
assert_true(renew_script:find(
  "or #ARGV ~= (request_count * 3) + 6", 1, true),
  "lease renewal requires exact bounded lease/claim/cap triples")
assert_true(renew_script:find("ARGV[6 + (index * 3)]", 1, true),
  "lease renewal reads the cap of each triple")
assert_true(renew_script:find('error("WR_V7_RENEW_CAP_INVALID")', 1, true)
    and renew_script:find('"^[0-9]+%.?[0-9]*$"', 1, true),
  "lease renewal validates each cap as a finite positive decimal")
assert_true(renew_script:find("math.min(now + lease_ttl,", 1, true),
  "lease renewal target is bounded by the per-member cap")
assert_true(renew_script:find('error("WR_V7_RENEW_MEMBER_CONFLICT")', 1, true),
  "duplicate member with a different claim or cap is rejected")
assert_true(renew_script:find("local result = {tostring(now)}", 1, true),
  "lease renewal returns the Redis clock first")
assert_true(renew_script:find("local seen = {}", 1, true)
    and renew_script:find("if not seen[lease_id] then", 1, true),
  "lease renewal deduplicates opaque members before counting")
local renew_read = assert(renew_script:find(
  'redis.call("ZSCORE", leases_key, lease_id)', 1, true))
local renew_unexpired = assert(renew_script:find(
  "if current_expiry > now and owner_matches then", renew_read, true))
local renew_no_shorten = assert(renew_script:find(
  "if active_targets[index] > active_expiries[index] then", renew_unexpired, true))
local renew_xx = assert(renew_script:find(
  'redis.call("ZADD", leases_key, "XX", unpack(zadd_arguments))',
  renew_no_shorten, true))
assert_true(renew_read < renew_unexpired and renew_unexpired < renew_no_shorten
    and renew_no_shorten < renew_xx,
  "lease renewal validates all existing unexpired leases before one XX write")
assert_true(renew_script:find(
  '"c|" .. active_members[index]', renew_xx, true),
  "owner-fenced renewal confirms a pending polling claim")
assert_true(renew_script:find('redis.call("TIME")', 1, true),
  "lease renewal uses the Redis clock")
assert_true(not renew_script:find('redis.call("ZADD", leases_key, target_expiry',
  1, true), "lease renewal cannot add without the XX existence fence")
assert_true(scripts.release_slot_only:find(
  "if claim_owner ~= request_id then", 1, true)
    and scripts.release_slot_only:find("return {0}", 1, true),
  "stale polling release is owner-fenced before lease mutation")
assert_true(scripts.cleanup_polling:find(
  'redis.call("ZRANGEBYSCORE", claim_expiries_key', 1, true)
    and scripts.cleanup_polling:find(
      'redis.call("HDEL", claims_key, unpack(expired_claims))', 1, true),
  "cleanup removes expired fixed-container claims in a bounded batch")

local remove_queue_read = assert(scripts.remove_from_queue_polling:find(
  'redis.call("ZCARD", queue_key)', 1, true))
local remove_lease_read = assert(scripts.remove_from_queue_polling:find(
  'redis.call("ZCOUNT", leases_key, now, "+inf")', 1, true))
local remove_poll_read = assert(scripts.remove_from_queue_polling:find(
  'redis.call("ZSCORE", poll_times_key, request_id)', 1, true))
local remove_queue_write = assert(scripts.remove_from_queue_polling:find(
  'redis.call("ZREM", queue_key, request_id)', 1, true))
assert_true(remove_queue_read < remove_queue_write
    and remove_lease_read < remove_queue_write
    and remove_poll_read < remove_queue_write,
  "remove validates every fixed data key before mutation")
assert_true(scripts.remove_from_queue_polling:find(
  "local queue_size = queue_size_before - removed", 1, true),
  "remove derives the post-mutation queue size from its cached snapshot")

-- A token-rejected poll (expired -2, stale generation -3) must not become the
-- last writer of the tuning digest nor report a disagreement.
do
  local source = scripts.polling_check_and_claim
  local result_start = assert(source:find("local function result(status", 1, true))
  local hset = assert(source:find(
    'redis.call("HSET", meta_key, "tuning_digest", tuning_digest)',
    result_start, true))
  local guard = source:find("status == -2 or status == -3", result_start, true)
  assert_true(guard and guard < hset,
    "rejected polls (-2, -3) are excluded before the digest write")
  local branch = source:sub(guard, hset)
  assert_true(branch:find("disagreement = 0", 1, true)
      and branch:find("elseif tuning_changed", 1, true),
    "rejected polls neither rewrite the digest nor count a disagreement")
  assert_true(source:find("tostring(now), disagreement", result_start, true),
    "poll returns the guarded disagreement flag")
end

local retired_clock_slots = {
  try_admit_or_enqueue_polling = 1,
  polling_check_and_claim = 2,
  release_slot_only = 2,
  remove_from_queue_polling = 2,
  cleanup_polling = 1,
  get_detailed_state_polling = 1,
}
for name, index in pairs(retired_clock_slots) do
  local source = scripts[name]
  assert_true(not source:find("tonumber%(ARGV%[" .. index .. "%]%)"),
    name .. " does not trust the retired caller clock")
end

-- Optional live WRONGTYPE regression. The caller owns the Redis process and
-- opts in with WR_V7_LIVE_REDIS_PORT; the structural suite stays dependency-free.
local live_port = os.getenv("WR_V7_LIVE_REDIS_PORT")
if live_port and live_port ~= "" then
  local function shell_quote(value)
    return "'" .. tostring(value):gsub("'", "'\\''") .. "'"
  end

  local function redis_cli(arguments)
    local command = {
      "redis-cli", "--raw", "-p", shell_quote(live_port),
    }
    for _, argument in ipairs(arguments) do
      command[#command + 1] = shell_quote(argument)
    end
    local process = assert(io.popen(table.concat(command, " ") .. " 2>&1"))
    local output = assert(process:read("*a"))
    process:close()
    return (output:gsub("%s+$", ""))
  end

  local function eval_script(source, keys, arguments)
    local path = os.tmpname()
    local file = assert(io.open(path, "wb"))
    assert(file:write(source))
    file:close()

    local command = { "--eval", path }
    for _, key in ipairs(keys) do command[#command + 1] = key end
    command[#command + 1] = ","
    for _, argument in ipairs(arguments) do
      command[#command + 1] = tostring(argument)
    end
    local output = redis_cli(command)
    os.remove(path)
    return output
  end

  local owner_digest = string.rep("a", 64)
  local config_digest = string.rep("b", 64)

  local function seed_meta(meta_key)
    redis_cli({
      "HSET", meta_key,
      "layout_version", "7",
      "contract", "polling-mvp-1",
      "owner_kind", "route",
      "owner_digest", owner_digest,
      "capacity_config_digest", config_digest,
      -- The cases below pass config_digest as their tuning digest.
      "tuning_digest", config_digest,
    })
  end

  -- ensure_meta atomically creates, validates, and fences orphan state.
  do
    local base = "wr:v7:{00000000000000000000000000000000}"
    local meta = base .. ":meta"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    local keys = {
      meta, queue, leases, polls, eta, claims, claim_expiries,
    }
    local tuning_digest = string.rep("e", 64)
    local arguments = {
      "7", "polling-mvp-1", "route", owner_digest, config_digest, tuning_digest,
    }
    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
    assert_equal(eval_script(scripts.ensure_meta, keys, arguments), "1\n0\n0\n0",
      "ensure_meta atomically creates identity and counters")
    assert_equal(redis_cli({ "HGET", meta, "owner_kind" }), "route",
      "ensure_meta persists authoritative owner_kind")
    assert_equal(redis_cli({ "HGET", meta, "tuning_digest" }), tuning_digest,
      "ensure_meta persists the creator's tuning digest")
    local created_meta = redis_cli({ "HGETALL", meta })
    assert_equal(eval_script(scripts.ensure_meta, keys, arguments), "0\n0\n0\n0",
      "ensure_meta validates an existing owner without disagreement")
    assert_equal(redis_cli({ "HGETALL", meta }), created_meta,
      "an agreeing caller writes nothing")

    -- A different tunable set (and therefore a different legacy digest) is
    -- soft: it succeeds, reports the disagreement, stores the new tuning
    -- digest and leaves the legacy digest as created.
    local retuned = {
      "7", "polling-mvp-1", "route", owner_digest, string.rep("c", 64),
      string.rep("f", 64),
    }
    assert_equal(eval_script(scripts.ensure_meta, keys, retuned), "0\n0\n0\n1",
      "ensure_meta accepts a changed configuration and flags it")
    assert_equal(redis_cli({ "HGET", meta, "tuning_digest" }), string.rep("f", 64),
      "the last writer's tuning digest is stored")
    assert_equal(redis_cli({ "HGET", meta, "capacity_config_digest" }),
      config_digest, "ensure_meta never rewrites the legacy digest")
    assert_equal(eval_script(scripts.ensure_meta, keys, retuned), "0\n0\n0\n0",
      "the stored digest now agrees with the last writer")

    for index, changed in ipairs({
      { "7", "polling-mvp-1", "route", string.rep("d", 64), config_digest,
        tuning_digest },
      { "7", "polling-mvp-1", "capacity_group", owner_digest, config_digest,
        tuning_digest },
    }) do
      local before = redis_cli({ "HGETALL", meta })
      assert_contains(eval_script(scripts.ensure_meta, keys, changed),
        "WR_V7_IDENTITY_CONFLICT", "ensure_meta rejects a hard identity change " .. index)
      assert_equal(redis_cli({ "HGETALL", meta }), before,
        "an identity conflict writes nothing " .. index)
    end
    redis_cli({ "HSET", meta, "contract", "polling-mvp-2" })
    assert_contains(eval_script(scripts.ensure_meta, keys, arguments),
      "WR_V7_IDENTITY_CONFLICT", "ensure_meta rejects another contract")
    redis_cli({ "HSET", meta, "contract", "polling-mvp-1" })

    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
    redis_cli({ "ZADD", queue, "1", "orphan" })
    assert_contains(eval_script(scripts.ensure_meta, keys, arguments),
      "WR_V7_ORPHAN_STATE", "ensure_meta rejects orphan V7 state")
    assert_equal(redis_cli({ "EXISTS", meta }), "0",
      "ensure_meta does not recreate meta over orphan state")
    assert_equal(redis_cli({ "ZCARD", queue }), "1",
      "ensure_meta leaves orphan state untouched")

    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
    redis_cli({ "HSET", meta, "layout_version", "7" })
    assert_contains(eval_script(scripts.ensure_meta, keys, arguments),
      "WR_V7_IDENTITY_CONFLICT", "ensure_meta rejects partial metadata")
    assert_equal(redis_cli({ "HLEN", meta }), "1",
      "ensure_meta never fills partial metadata field-by-field")
    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
  end

  -- Rolling upgrade. tests/fixtures/storage_redis_scripts_v7_previous.lua
  -- is the script module of the previous release, byte for
  -- byte: the "old node". Old and new nodes share one owner's keys while the
  -- rollout runs; both must keep working on meta created by either.
  do
    local old = assert(loadfile("tests/fixtures/storage_redis_scripts_v7_previous.lua"))()
    local base = "wr:v7:{31313131313131313131313131313131}"
    local meta = base .. ":meta"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    local all = { meta, queue, leases, polls, eta, claims, claim_expiries }

    -- Real digests. tests/fixtures/redis_v7_keys_previous.lua is the previous
    -- release's key module byte for byte; its defaults are that release's schema
    -- defaults, as HEAD's are HEAD's. A DB-less node fills an omitted field with its own
    -- release's default, so an empty conf stands for "lease_ttl omitted".
    local old_keys = assert(loadfile("tests/fixtures/redis_v7_keys_previous.lua"))()
    local new_keys = assert(loadfile("kong/plugins/waiting-room/redis_v7_keys.lua"))()
    local omitted = {}
    local legacy_old_omitted = assert(old_keys.capacity_config_digest(omitted))
    local legacy_new_omitted = assert(new_keys.capacity_config_digest(omitted))
    assert_true(legacy_old_omitted ~= legacy_new_omitted,
      "omitted lease_ttl: previous release (300) and this release (30) hash differently")
    -- The upgrade rule: set lease_ttl explicitly on all nodes first (the old
    -- 300 or the new 30); then both releases compute one legacy digest.
    for _, explicit_ttl in ipairs({ 300, 30 }) do
      local ruled_conf = { lease_ttl = explicit_ttl }
      assert_equal(new_keys.capacity_config_digest(ruled_conf),
        old_keys.capacity_config_digest(ruled_conf),
        "explicit lease_ttl " .. explicit_ttl .. ": one legacy digest")
    end
    local ruled = { lease_ttl = 300 }
    local edited = { lease_ttl = 300, limit = 7 }
    local legacy = assert(old_keys.capacity_config_digest(ruled))
    local new_legacy = assert(new_keys.capacity_config_digest(ruled))
    local other_legacy = assert(new_keys.capacity_config_digest(edited))
    local tuning_a = assert(new_keys.tuning_digest(ruled))
    local tuning_b = assert(new_keys.tuning_digest(edited))

    local function first_line(output) return (output:match("^[^\n]*")) end
    local function last_line(output) return (output:match("([^\n]*)$")) end
    local function admit(script_set, limit, member, digest)
      local arguments = { 0, limit, "client-" .. member, 30, 100, "ip",
        "lease-" .. member, 30, 5, 1, 1, owner_digest, digest, 0 }
      if script_set == scripts then arguments[15] = "route" end
      return eval_script(script_set.try_admit_or_enqueue_polling,
        { queue, leases, polls, meta, eta }, arguments)
    end
    local function state(script_set, digest)
      local arguments = { 0, 1, owner_digest, digest }
      if script_set == scripts then arguments[5] = "route" end
      return eval_script(script_set.get_detailed_state_polling,
        { queue, leases, meta }, arguments)
    end
    local function release(script_set, member, digest)
      local arguments = { "lease-" .. member, 0, 1, 0.2, 30, 0, 0,
        owner_digest, digest, "" }
      if script_set == scripts then arguments[11] = "route" end
      return eval_script(script_set.release_slot_only,
        { leases, queue, meta, eta, claims, claim_expiries }, arguments)
    end
    local function poll(member, digest, token_exp)
      return eval_script(scripts.polling_check_and_claim,
        { queue, leases, polls, meta, eta, claims, claim_expiries },
        { "client-" .. member, 0, 1, 30, "lease-" .. member, 30, 1, 15, 1,
          0, 0, 1, 1, 0, 1, 0, 1, owner_digest, digest, 0,
          token_exp or 9999999999, 1000, "", "route" })
    end

    -- Without the rule: a new node creates the meta first in DB-less mode
    -- with lease_ttl omitted, and every old node then fails on that owner.
    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
    assert_equal(eval_script(scripts.ensure_meta, all,
      { "7", "polling-mvp-1", "route", owner_digest, legacy_new_omitted,
        assert(new_keys.tuning_digest(omitted)) }),
      "1\n0\n0\n0", "no rule: new node creates meta")
    assert_contains(eval_script(old.ensure_meta, all,
      { "7", "polling-mvp-1", "route", owner_digest, legacy_old_omitted }),
      "WR_V7_META_MISMATCH", "no rule: old node preflight fails")
    assert_contains(admit(old, 2, "x1", legacy_old_omitted),
      "WR_V7_META_MISMATCH", "no rule: old node admission fails")
    -- With the rule (explicit lease_ttl 30, the new default) the same
    -- creation order works.
    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
    local ruled_30 = { lease_ttl = 30 }
    assert_equal(eval_script(scripts.ensure_meta, all,
      { "7", "polling-mvp-1", "route", owner_digest,
        assert(new_keys.capacity_config_digest(ruled_30)),
        assert(new_keys.tuning_digest(ruled_30)) }),
      "1\n0\n0\n0", "rule (30): new node creates meta")
    assert_equal(eval_script(old.ensure_meta, all,
      { "7", "polling-mvp-1", "route", owner_digest,
        assert(old_keys.capacity_config_digest(ruled_30)) }),
      "0\n0\n0", "rule (30): old node preflight passes")

    for _, creator in ipairs({ "old", "new" }) do
      redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
      if creator == "old" then
        assert_equal(eval_script(old.ensure_meta, all,
          { "7", "polling-mvp-1", "route", owner_digest, legacy }), "1\n0\n0",
          "old node creates meta")
        assert_equal(redis_cli({ "HEXISTS", meta, "tuning_digest" }), "0",
          "old-style meta has no tuning digest")
      else
        assert_equal(eval_script(scripts.ensure_meta, all,
          { "7", "polling-mvp-1", "route", owner_digest, new_legacy,
            tuning_a }),
          "1\n0\n0\n0", "new node creates meta")
      end
      local tag = creator .. "-created meta (rule, lease_ttl 300): "

      -- New node, any tunables: preflight passes and never touches the
      -- legacy field. An absent tuning digest is adopted without a flag.
      local adopted = eval_script(scripts.ensure_meta, all,
        { "7", "polling-mvp-1", "route", owner_digest, other_legacy, tuning_a })
      assert_equal(adopted, "0\n0\n0\n0", tag .. "new node preflight")
      assert_equal(eval_script(scripts.ensure_meta, all,
        { "7", "polling-mvp-1", "route", owner_digest, other_legacy, tuning_b }),
        "0\n0\n0\n1", tag .. "new node with other tunables is flagged")
      assert_equal(redis_cli({ "HGET", meta, "capacity_config_digest" }), legacy,
        tag .. "legacy digest untouched by new preflights")

      -- Admissions follow each caller's ARGV limit: a new node at limit 1
      -- admits one, the old node (limit 2, its digest still verified) one
      -- more, a new node at limit 3 a third, and queues the fourth.
      assert_equal(first_line(admit(scripts, 1, "n1", tuning_b)), "1",
        tag .. "new node admits under limit 1")
      assert_equal(first_line(eval_script(old.ensure_meta, all,
        { "7", "polling-mvp-1", "route", owner_digest, legacy })), "0",
        tag .. "old node preflight still passes")
      assert_equal(first_line(admit(old, 2, "o1", legacy)), "1",
        tag .. "old node admits with its verified digest")
      assert_contains(admit(old, 2, "o2", other_legacy), "WR_V7_META_MISMATCH",
        tag .. "old node keeps rejecting a digest that is not the stored one")
      assert_equal(first_line(admit(scripts, 2, "n2", tuning_b)), "0",
        tag .. "new node at limit 2 is full and queues")
      local n3 = admit(scripts, 3, "n3", tuning_a)
      assert_equal(first_line(n3), "0",
        tag .. "new node at limit 3 queues behind the queued request (FIFO)")
      -- The hot path compares the tuning digest too: n3's node had not
      -- preflighted since n2's node stored tuning_b.
      assert_equal(last_line(n3), "1", tag .. "hot admission flags tuning_b")
      assert_equal(redis_cli({ "HGET", meta, "tuning_digest" }), tuning_a,
        tag .. "hot admission stores its tuning digest (last writer)")
      assert_equal(last_line(poll("n3", tuning_a)), "0",
        tag .. "an agreeing hot poll is not flagged")
      assert_equal(last_line(poll("n3", tuning_b)), "1",
        tag .. "a disagreeing hot poll is flagged")
      assert_equal(redis_cli({ "HGET", meta, "tuning_digest" }), tuning_b,
        tag .. "hot poll stores its tuning digest (last writer)")
      -- An expired (rejected) token is not a trusted writer.
      local expired = poll("n3", tuning_a, 1)
      assert_equal(first_line(expired), "-2", tag .. "expired token rejected")
      assert_equal(last_line(expired), "0",
        tag .. "a rejected poll does not flag a disagreement")
      assert_equal(redis_cli({ "HGET", meta, "tuning_digest" }), tuning_b,
        tag .. "a rejected poll does not rewrite the tuning digest")
      assert_equal(state(old, legacy):match("^(%d+)\n(%d+)"), "2",
        tag .. "old node reads state")
      assert_equal(select(2, state(scripts, tuning_a):match("^(%d+)\n(%d+)")), "2",
        tag .. "new node reads state (two queued)")
      assert_equal(first_line(release(old, "n1", legacy)), "1",
        tag .. "old node releases a lease admitted by a new node")
      assert_equal(first_line(release(scripts, "o1", tuning_b)), "1",
        tag .. "new node releases a lease admitted by an old node")
      assert_equal(redis_cli({ "HGET", meta, "capacity_config_digest" }), legacy,
        tag .. "legacy digest untouched after the whole exchange")

      -- A hard identity change still fails closed on the new scripts.
      local before = redis_cli({ "HGETALL", meta })
      assert_contains(eval_script(scripts.get_detailed_state_polling,
        { queue, leases, meta }, { 0, 1, string.rep("d", 64), tuning_a,
          "route" }),
        "WR_V7_IDENTITY_CONFLICT", tag .. "hot path rejects another owner")
      assert_equal(redis_cli({ "HGETALL", meta }), before,
        tag .. "identity conflict writes nothing")

      -- A changed stored owner_kind alone (owner digest intact) is caught
      -- by every hot script, not only after the preflight cache expires.
      redis_cli({ "HSET", meta, "owner_kind", "capacity_group" })
      local changed_kind = redis_cli({ "HGETALL", meta })
      assert_contains(admit(scripts, 9, "k1", tuning_a),
        "WR_V7_IDENTITY_CONFLICT", tag .. "admission rejects a changed kind")
      assert_contains(poll("k1", tuning_a),
        "WR_V7_IDENTITY_CONFLICT", tag .. "poll rejects a changed kind")
      assert_contains(state(scripts, tuning_a),
        "WR_V7_IDENTITY_CONFLICT", tag .. "state rejects a changed kind")
      assert_contains(release(scripts, "n2", tuning_a),
        "WR_V7_IDENTITY_CONFLICT", tag .. "release rejects a changed kind")
      assert_equal(redis_cli({ "HGETALL", meta }), changed_kind,
        tag .. "a changed kind writes nothing")
      redis_cli({ "HSET", meta, "owner_kind", "route" })
    end

    -- A cached new node on meta created by an old node (no tuning digest)
    -- adopts it on the hot path without a flag.
    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
    eval_script(old.ensure_meta, all,
      { "7", "polling-mvp-1", "route", owner_digest, legacy })
    assert_equal(last_line(admit(scripts, 5, "a1", tuning_a)), "0",
      "absent tuning digest is adopted on the hot path without a flag")
    assert_equal(redis_cli({ "HGET", meta, "tuning_digest" }), tuning_a,
      "absent tuning digest is stored on the hot path")
    redis_cli({ "DEL", meta, queue, leases, polls, eta, claims, claim_expiries })
  end

  -- try-enqueue: poll_times is corrupt. It must fail before queue ZADD.
  do
    local base = "wr:v7:{11111111111111111111111111111111}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local meta = base .. ":meta"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
    seed_meta(meta)
    redis_cli({ "HSET", meta, "queue_remove_seq", "0", "enqueue_seq", "0" })
    redis_cli({ "ZADD", leases, "9999999999", "active" })
    redis_cli({ "SET", polls, "wrong-type" })
    local output = eval_script(scripts.try_admit_or_enqueue_polling,
      { queue, leases, polls, meta, eta },
      { 0, 1, "client", 30, 100, "ip", "lease", 30, 5, 1, 1,
        owner_digest, config_digest, 0, "route" })
    assert_contains(output, "WRONGTYPE", "try-enqueue rejects corrupt poll_times")
    assert_equal(redis_cli({ "ZCARD", queue }), "0",
      "try-enqueue leaves queue unchanged on poll_times WRONGTYPE")
    assert_equal(redis_cli({ "ZCARD", leases }), "1",
      "try-enqueue leaves leases unchanged on poll_times WRONGTYPE")
    assert_equal(redis_cli({ "HGET", meta, "enqueue_seq" }), "0",
      "try-enqueue leaves enqueue_seq unchanged on poll_times WRONGTYPE")
    redis_cli({ "DEL", queue, leases, polls, meta, eta })
  end

  -- poll-claim: leases is corrupt. It must fail before poll timestamp refresh.
  do
    local base = "wr:v7:{22222222222222222222222222222222}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local meta = base .. ":meta"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
    seed_meta(meta)
    redis_cli({ "HSET", meta, "queue_remove_seq", "0", "enqueue_seq", "0" })
    redis_cli({ "ZADD", queue, "1", "client" })
    redis_cli({ "ZADD", polls, "1", "client" })
    redis_cli({ "SET", leases, "wrong-type" })
    local output = eval_script(scripts.polling_check_and_claim,
      { queue, leases, polls, meta, eta, claims, claim_expiries },
      { "client", 0, 1, 30, "lease", 30, 3, 15, 0, 0, 0, 1, 1,
        0, 1, 0, 0, owner_digest, config_digest, 0, 9999999999, 1, "",
        "route" })
    assert_contains(output, "WRONGTYPE", "poll-claim rejects corrupt leases")
    assert_equal(redis_cli({ "ZSCORE", polls, "client" }), "1",
      "poll-claim does not refresh poll_times before lease validation")
    assert_equal(redis_cli({ "ZCARD", queue }), "1",
      "poll-claim leaves queue unchanged on leases WRONGTYPE")
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
  end

  -- cv2 token fences: expired/stale results are explicit and perform zero
  -- mutation. Re-enqueueing the same opaque member changes its generation, and
  -- an active-lease ambiguous replay remains first even after token expiry.
  do
    local base = "wr:v7:{abababababababababababababababab}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local meta = base .. ":meta"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
    seed_meta(meta)
    redis_cli({ "HSET", meta, "queue_remove_seq", "0", "enqueue_seq", "1000",
      "enqueue_op:client", "enqueue-lease" })
    redis_cli({ "ZADD", queue, "1000", "client" })
    redis_cli({ "ZADD", polls, "1", "client" })
    redis_cli({ "ZADD", leases, "9999999999", "capacity-fence" })

    local function snapshot()
      return table.concat({
        redis_cli({ "ZRANGE", queue, "0", "-1", "WITHSCORES" }),
        redis_cli({ "ZRANGE", polls, "0", "-1", "WITHSCORES" }),
        redis_cli({ "ZRANGE", leases, "0", "-1", "WITHSCORES" }),
        redis_cli({ "HGETALL", meta }),
        redis_cli({ "HGETALL", claims }),
        redis_cli({ "ZRANGE", claim_expiries, "0", "-1", "WITHSCORES" }),
      }, "|")
    end

    local function poll(expiry, generation, lease)
      return eval_script(scripts.polling_check_and_claim,
        { queue, leases, polls, meta, eta, claims, claim_expiries },
        { "client", 0, 1, 30, lease or "poll-lease", 30, 1, 15, 1,
          0, 0, 1, 1, 0, 1, 0, 1, owner_digest, config_digest, 0,
          expiry, generation, "", "route" })
    end

    local before_expired = snapshot()
    local invalid_generation = poll("9999999999", "1e3")
    assert_contains(invalid_generation, "WR_V7_TOKEN_FENCE_INVALID",
      "non-canonical generation fails before Redis state access")
    assert_equal(snapshot(), before_expired,
      "non-canonical generation leaves all fixed state unchanged")

    local expired = poll("1", "1000")
    assert_true(expired:match("^-2[\r\n]") ~= nil,
      "Redis-expired token returns explicit status")
    assert_equal(snapshot(), before_expired,
      "expired token leaves queue/poll/lease/meta state unchanged")

    local before_stale = snapshot()
    local stale = poll("9999999999", "999")
    assert_true(stale:match("^-3[\r\n]") ~= nil,
      "stale generation returns explicit status")
    assert_equal(snapshot(), before_stale,
      "stale token leaves queue/poll/lease/meta state unchanged")

    redis_cli({ "ZREM", queue, "client" })
    redis_cli({ "ZREM", polls, "client" })
    redis_cli({ "HDEL", meta, "enqueue_op:client" })
    redis_cli({ "ZADD", queue, "2000", "client" })
    redis_cli({ "ZADD", polls, "2", "client" })
    redis_cli({ "HSET", meta, "enqueue_seq", "2000",
      "enqueue_op:client", "new-enqueue-lease" })
    local before_reenqueue = snapshot()
    local old_generation = poll("9999999999", "1000")
    assert_true(old_generation:match("^-3[\r\n]") ~= nil,
      "old token cannot claim a re-enqueued member generation")
    assert_equal(snapshot(), before_reenqueue,
      "old generation rejection has zero mutation")

    redis_cli({ "DEL", queue, polls })
    redis_cli({ "HDEL", meta, "enqueue_op:client" })
    redis_cli({ "ZADD", leases, "9999999999", "replayed-lease" })
    local replayed = poll("1", "2000", "replayed-lease")
    assert_true(replayed:match("^1[\r\n]") ~= nil,
      "active lease replay reconciles before token expiry fence")
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
  end

  -- Exact-token cross-request claim recovery is a Redis-atomic state machine.
  -- Exercise transfer, confirmation, stale owner fencing, and bounded cleanup
  -- against a real Redis engine rather than only matching source strings.
  do
    local base = "wr:v7:{cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local meta = base .. ":meta"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    local poll_keys = {
      queue, leases, polls, meta, eta, claims, claim_expiries,
    }
    local claim = "c:aaaaaaaaaaaaaaaa:bbbbbbbbbbbbbbbb"
    local owner_a = "l:aaaaaaaaaaaaaaaa:1111111111111111"
    local owner_b = "l:aaaaaaaaaaaaaaaa:2222222222222222"
    local owner_c = "l:aaaaaaaaaaaaaaaa:3333333333333333"
    local client = "q:aaaaaaaaaaaaaaaa:4444444444444444"

    local function reset()
      redis_cli({ "DEL", queue, leases, polls, meta, eta, claims,
        claim_expiries })
      seed_meta(meta)
      redis_cli({ "HSET", meta, "queue_remove_seq", "0", "enqueue_seq", "1000",
        "enqueue_op:" .. client, "enqueue-owner" })
    end

    local function poll(owner, limit)
      return eval_script(scripts.polling_check_and_claim, poll_keys, {
        client, 0, limit or 1, 30, owner, 30, 1, 15, 1,
        0, 0, 1, 1, 0, 1, 0, 1, owner_digest, config_digest, 0,
        9999999999, 1000, claim, "route",
      })
    end

    reset()
    redis_cli({ "ZADD", queue, "1000", client })
    redis_cli({ "ZADD", polls, "1", client })
    local first = poll(owner_a)
    assert_true(first:match("^1[\r\n]") ~= nil,
      "first exact-token claim receives one grant")
    local pending_a = redis_cli({ "HGET", claims, claim })
    assert_true(pending_a:match("^p|" .. owner_a:gsub("%-", "%%-") .. "|") ~= nil,
      "first grant records pending physical owner")
    assert_equal(redis_cli({ "ZSCORE", leases, owner_a }) == "", false,
      "first grant creates physical lease")

    local same_owner = poll(owner_a)
    assert_true(same_owner:match("^1[\r\n]") ~= nil,
      "same physical ambiguity replay reconciles as granted")
    local concurrent = poll(owner_b)
    assert_true(concurrent:match("^-4[\r\n]") ~= nil,
      "different HTTP request cannot borrow active pending claim")
    assert_equal(redis_cli({ "ZSCORE", leases, owner_b }), "",
      "concurrent request creates no second lease")

    -- Physical cleanup alone cannot bypass the Redis-time pending fence.
    redis_cli({ "ZREM", leases, owner_a })
    local early_after_cleanup = poll(owner_b)
    assert_true(early_after_cleanup:match("^-4[\r\n]") ~= nil,
      "pending_until survives physical lease cleanup")

    redis_cli({ "HSET", claims, claim, "p|" .. owner_a .. "|1" })
    redis_cli({ "ZADD", leases, "9999999999", "capacity-fence" })
    local full_transfer = poll(owner_b, 1)
    assert_true(full_transfer:match("^-4[\r\n]") ~= nil,
      "elapsed pending claim still requires free capacity")
    assert_equal(redis_cli({ "HGET", claims, claim }),
      "p|" .. owner_a .. "|1", "full capacity preserves old owner")

    redis_cli({ "ZREM", leases, "capacity-fence" })
    local transferred = poll(owner_b, 1)
    assert_true(transferred:match("^1[\r\n]") ~= nil,
      "elapsed pending claim transfers once when capacity is free")
    local pending_b = redis_cli({ "HGET", claims, claim })
    assert_true(pending_b:match("^p|" .. owner_b:gsub("%-", "%%-") .. "|") ~= nil,
      "transfer installs successor physical owner")

    local stale_renew = eval_script(scripts.renew_leases_capped,
      { leases, meta, claims, claim_expiries }, {
        30, 1, 1, owner_digest, config_digest, "route", owner_a, claim,
        "99999999999.000000",
      })
    assert_true(stale_renew:match("^[0-9.]+[\r\n]0[\r\n]") ~= nil,
      "stale predecessor renewal is rejected")
    assert_equal(redis_cli({ "HGET", claims, claim }), pending_b,
      "stale renewal cannot alter successor marker")

    local stale_release = eval_script(scripts.release_slot_only,
      { leases, queue, meta, eta, claims, claim_expiries }, {
        owner_a, 0, 0, 0.2, 30, 0, 1, owner_digest, config_digest, claim, "route",
      })
    assert_equal(stale_release, "0", "stale predecessor release is rejected")
    assert_equal(redis_cli({ "ZSCORE", leases, owner_b }) == "", false,
      "stale release cannot remove successor lease")
    assert_equal(redis_cli({ "HGET", claims, claim }), pending_b,
      "stale release cannot remove successor marker")

    local confirmed = eval_script(scripts.renew_leases_capped,
      { leases, meta, claims, claim_expiries }, {
        30, 1, 1, owner_digest, config_digest, "route", owner_b, claim,
        "99999999999.000000",
      })
    assert_true(confirmed:match("^[0-9.]+[\r\n]1[\r\n]") ~= nil,
      "successor renewal confirms the claim")
    assert_true(redis_cli({ "HGET", claims, claim }):match(
      "^c|" .. owner_b:gsub("%-", "%%-") .. "|") ~= nil,
      "owner-fenced renewal transitions pending to confirmed")
    local confirmed_active = poll(owner_c)
    assert_true(confirmed_active:match("^-4[\r\n]") ~= nil,
      "active confirmed claim never transfers")

    redis_cli({ "ZREM", leases, owner_b })
    local confirmed_inactive = poll(owner_c)
    assert_true(confirmed_inactive:match("^-1[\r\n]") ~= nil,
      "inactive confirmed claim is consumed rather than transferred")
    assert_equal(redis_cli({ "HGET", claims, claim }), "",
      "inactive confirmed marker is removed")
    assert_equal(redis_cli({ "ZSCORE", leases, owner_c }), "",
      "inactive confirmed claim creates no successor lease")

    local expired_claim = "c:aaaaaaaaaaaaaaaa:cccccccccccccccc"
    local expired_owner = "l:aaaaaaaaaaaaaaaa:5555555555555555"
    redis_cli({ "HSET", claims, expired_claim,
      "p|" .. expired_owner .. "|1" })
    redis_cli({ "ZADD", claim_expiries, "1", expired_claim })
    redis_cli({ "ZADD", leases, "1", expired_owner })
    local cleanup = eval_script(scripts.cleanup_polling,
      { queue, leases, polls, meta, claims, claim_expiries }, {
        0, 0, 5, 0, 1, owner_digest, config_digest, "route",
      })
    assert_true(cleanup:match("^0[\r\n]2[\r\n]") ~= nil,
      "cleanup reports physical lease and claim record in field two")
    assert_equal(redis_cli({ "HGET", claims, expired_claim }), "",
      "cleanup removes expired claim marker")
    assert_equal(redis_cli({ "ZSCORE", claim_expiries, expired_claim }), "",
      "cleanup removes expired claim index")
    reset()
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
  end

  -- New fixed claim keys are validated before destructive writes. Corruption
  -- can fail closed but can never partially drop queue or lease ownership.
  do
    local base = "wr:v7:{dededededededededededededededede}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local meta = base .. ":meta"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    local claim = "c:dddddddddddddddd:eeeeeeeeeeeeeeee"
    local owner = "l:dddddddddddddddd:1111111111111111"
    local client = "q:dddddddddddddddd:2222222222222222"
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
    seed_meta(meta)
    redis_cli({ "HSET", meta, "queue_remove_seq", "0", "enqueue_seq", "1000",
      "enqueue_op:" .. client, "enqueue-owner" })
    redis_cli({ "ZADD", queue, "1000", client })
    redis_cli({ "ZADD", polls, "1", client })
    redis_cli({ "SET", claim_expiries, "wrong-type" })
    local corrupt_poll = eval_script(scripts.polling_check_and_claim,
      { queue, leases, polls, meta, eta, claims, claim_expiries }, {
        client, 0, 1, 30, owner, 30, 1, 15, 1,
        0, 0, 1, 1, 0, 1, 0, 1, owner_digest, config_digest, 0,
        9999999999, 1000, claim, "route",
      })
    assert_contains(corrupt_poll, "WRONGTYPE",
      "poll rejects corrupt claim expiry index")
    assert_equal(redis_cli({ "ZSCORE", queue, client }), "1000",
      "corrupt claim expiry cannot remove queued client")
    assert_equal(redis_cli({ "ZSCORE", leases, owner }), "",
      "corrupt claim expiry cannot create lease")

    redis_cli({ "DEL", claim_expiries })
    redis_cli({ "HSET", claims, claim, "p|" .. owner .. "|9999999999" })
    redis_cli({ "ZADD", leases, "9999999999", owner })
    redis_cli({ "SET", claim_expiries, "wrong-type" })
    local corrupt_release = eval_script(scripts.release_slot_only,
      { leases, queue, meta, eta, claims, claim_expiries }, {
        owner, 0, 0, 0.2, 30, 0, 1, owner_digest, config_digest, claim, "route",
      })
    assert_contains(corrupt_release, "WRONGTYPE",
      "release rejects corrupt claim expiry index")
    assert_equal(redis_cli({ "ZSCORE", leases, owner }) == "", false,
      "corrupt claim expiry cannot remove physical lease")
    assert_equal(redis_cli({ "HGET", claims, claim }),
      "p|" .. owner .. "|9999999999",
      "corrupt claim expiry cannot remove marker")

    redis_cli({ "ZADD", queue, "1", "stale-client" })
    redis_cli({ "ZADD", leases, "1", "stale-lease" })
    local corrupt_cleanup = eval_script(scripts.cleanup_polling,
      { queue, leases, polls, meta, claims, claim_expiries }, {
        0, 0, 5, 0, 1, owner_digest, config_digest, "route",
      })
    assert_contains(corrupt_cleanup, "WRONGTYPE",
      "cleanup rejects corrupt claim expiry index")
    assert_equal(redis_cli({ "ZSCORE", queue, "stale-client" }), "1",
      "corrupt claim expiry cannot partially clean queue")
    assert_equal(redis_cli({ "ZSCORE", leases, "stale-lease" }), "1",
      "corrupt claim expiry cannot partially clean leases")
    redis_cli({ "DEL", queue, leases, polls, meta, eta, claims, claim_expiries })
  end

  -- A cached metadata identity does not make externally corrupted sequence
  -- counters safe. Values above Lua's exact-integer range fail before the hot
  -- admission script can reuse a rounded enqueue generation or mutate state.
  do
    local base = "wr:v7:{acacacacacacacacacacacacacacacac}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local meta = base .. ":meta"
    local eta = base .. ":eta"
    redis_cli({ "DEL", queue, leases, polls, meta, eta })
    seed_meta(meta)
    redis_cli({ "HSET", meta, "queue_remove_seq", "0", "enqueue_seq", "0" })
    redis_cli({ "ZADD", leases, "9999999999", "capacity-fence" })
    for _, unsafe_sequence in ipairs({
      "9007199254740992", "1e3", "1.0",
    }) do
      redis_cli({ "HSET", meta, "enqueue_seq", unsafe_sequence })
      local before = table.concat({
        redis_cli({ "ZRANGE", queue, "0", "-1", "WITHSCORES" }),
        redis_cli({ "ZRANGE", polls, "0", "-1", "WITHSCORES" }),
        redis_cli({ "ZRANGE", leases, "0", "-1", "WITHSCORES" }),
        redis_cli({ "HGETALL", meta }),
      }, "|")
      local corrupt = eval_script(scripts.try_admit_or_enqueue_polling,
        { queue, leases, polls, meta, eta },
        { 0, 1, "new-client", 30, 100, "ip", "new-lease", 30, 2, 1,
          1, owner_digest, config_digest, 0, "route" })
      assert_contains(corrupt, "WR_V7_SEQUENCE_MISMATCH",
        "unsafe enqueue sequence fails closed in the hot script")
      local after = table.concat({
        redis_cli({ "ZRANGE", queue, "0", "-1", "WITHSCORES" }),
        redis_cli({ "ZRANGE", polls, "0", "-1", "WITHSCORES" }),
        redis_cli({ "ZRANGE", leases, "0", "-1", "WITHSCORES" }),
        redis_cli({ "HGETALL", meta }),
      }, "|")
      assert_equal(after, before,
        "unsafe enqueue sequence rejection has zero mutation")
    end
    redis_cli({ "DEL", queue, leases, polls, meta, eta })
  end

  -- release: queue is corrupt. It must fail before lease removal.
  do
    local base = "wr:v7:{33333333333333333333333333333333}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local meta = base .. ":meta"
    local eta = base .. ":eta"
    local claims = base .. ":claims"
    local claim_expiries = base .. ":claim_expiries"
    redis_cli({ "DEL", queue, leases, meta, eta, claims, claim_expiries })
    seed_meta(meta)
    redis_cli({ "ZADD", leases, "9999999999", "lease" })
    redis_cli({ "SET", queue, "wrong-type" })
    local output = eval_script(scripts.release_slot_only,
      { leases, queue, meta, eta, claims, claim_expiries },
      { "lease", 0, 1, 0.2, 30, 0, 0, owner_digest, config_digest, "",
        "route" })
    assert_contains(output, "WRONGTYPE", "release rejects corrupt queue")
    assert_equal(redis_cli({ "ZCARD", leases }), "1",
      "release leaves lease unchanged on queue WRONGTYPE")
    redis_cli({ "DEL", queue, leases, meta, eta, claims, claim_expiries })
  end

  -- remove: poll_times is corrupt. All fixed-key reads precede both ZREMs.
  do
    local base = "wr:v7:{44444444444444444444444444444444}"
    local queue = base .. ":queue"
    local leases = base .. ":leases"
    local polls = base .. ":poll_times"
    local meta = base .. ":meta"
    redis_cli({ "DEL", queue, leases, polls, meta })
    seed_meta(meta)
    redis_cli({ "HSET", meta, "queue_remove_seq", "0", "enqueue_seq", "0" })
    redis_cli({ "ZADD", queue, "1", "client" })
    redis_cli({ "SET", polls, "wrong-type" })
    local output = eval_script(scripts.remove_from_queue_polling,
      { queue, leases, polls, meta },
      { "client", 0, 1, owner_digest, config_digest, "route" })
    assert_contains(output, "WRONGTYPE", "remove rejects corrupt poll_times")
    assert_equal(redis_cli({ "ZCARD", queue }), "1",
      "remove leaves queue unchanged on poll_times WRONGTYPE")
    assert_equal(redis_cli({ "HGET", meta, "queue_remove_seq" }), "0",
      "remove leaves queue_remove_seq unchanged on poll_times WRONGTYPE")
    redis_cli({ "DEL", queue, leases, polls, meta })
  end

  print("storage_redis_scripts_v7 live WRONGTYPE contract: PASS")
end

print("storage_redis_scripts_v7 contract: PASS")
