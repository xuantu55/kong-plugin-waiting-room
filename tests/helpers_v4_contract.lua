-- Focused V4.0.10 contracts for ETA caching, compatibility knobs, display
-- components, and legacy queue-token refresh behavior.
--
-- Run from the plugin directory with:
--   docker run --rm --entrypoint sh -v "$PWD:/work" -w /work \
--     kong:3.9.1 -lc 'luajit tests/helpers_v4_contract.lua'

package.cpath = "/usr/local/openresty/lualib/?.so;" .. package.cpath

local current_time = 1000
local dict_values = {}
local waiting_room_store = {}

function waiting_room_store:get(key)
  return dict_values[key]
end

function waiting_room_store:set(key, value)
  dict_values[key] = value
  return true
end

function waiting_room_store:add(key, value)
  if dict_values[key] ~= nil then
    return nil, "exists"
  end
  dict_values[key] = value
  return true
end

function waiting_room_store:incr(key, amount, initial)
  local value = dict_values[key]
  if value == nil then
    value = initial or 0
  end
  value = value + amount
  dict_values[key] = value
  return value
end

function waiting_room_store:delete(key)
  dict_values[key] = nil
end

_G.ngx = {
  null = {},
  now = function()
    return current_time
  end,
  shared = {
    waiting_room_store = waiting_room_store,
  },
  ctx = {},
  var = {
    request_id = "request-id",
  },
}

local function noop()
end

local log = setmetatable({}, {
  __index = function()
    return noop
  end,
})

_G.kong = {
  log = log,
  request = {
    get_header = function()
      return "signed-token"
    end,
  },
  router = {
    get_route = function()
      return { id = "route-id", name = "route" }
    end,
    get_service = function()
      return { id = "service-id", name = "service" }
    end,
  },
  client = {
    get_consumer = function()
      return nil
    end,
  },
}

local recent_slot_reader = function()
  return nil, 0, 10, nil
end
local metrics = setmetatable({
  get_recent_slot_lifetime_avg = function(...)
    return recent_slot_reader(...)
  end,
}, {
  __index = function()
    return noop
  end,
})

local resolved_payload = {}
local issued_observation
local queue_token = {
  enabled = function()
    return true
  end,
  resolve = function()
    return "member-id", resolved_payload
  end,
  issue = function(_, _, _, _, observation)
    issued_observation = observation
    return "refreshed-token"
  end,
  redact = function(value)
    return tostring(value)
  end,
  identity_hash = function(_, value)
    return value
  end,
  poll_claim_id = function()
    return "poll-token-v1:exact-signed-token"
  end,
}

local v7_backend = { kind = "v7" }
local v7_new_labels
package.loaded["kong.plugins.waiting-room.storage_redis_v7"] = {
  new = function(_, _, labels)
    v7_new_labels = labels
    return v7_backend
  end,
}
package.loaded["kong.plugins.waiting-room.metrics"] = metrics
package.loaded["kong.plugins.waiting-room.queue_token"] = queue_token
local circuit_ticket = { generation = 11, opaque = true }
local circuit_state = "closed"
local circuit_acquires = 0
local circuit_success_tickets = {}
local circuit_error_tickets = {}
local circuit_failure_kinds = {}
package.loaded["kong.plugins.waiting-room.redis_circuit"] = {
  acquire = function()
    circuit_acquires = circuit_acquires + 1
    return true, circuit_ticket, circuit_state
  end,
  is_open = function()
    return false
  end,
  record_success = function(_, _, _, ticket)
    circuit_success_tickets[#circuit_success_tickets + 1] = ticket
  end,
  record_error = function(_, _, _, ticket)
    circuit_error_tickets[#circuit_error_tickets + 1] = ticket
  end,
  record_failure = function(_, _, _, ticket, error_kind)
    circuit_error_tickets[#circuit_error_tickets + 1] = ticket
    circuit_failure_kinds[#circuit_error_tickets] = error_kind or "untyped"
  end,
  record_short_circuit = noop,
}

local helpers = assert(loadfile("kong/plugins/waiting-room/helpers.lua"))()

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

assert_equal(helpers.get_fail_policy(nil), "fail_closed", "missing policy fails closed")
assert_equal(helpers.get_fail_policy({}), "fail_closed", "unset policy fails closed")
assert_equal(helpers.get_fail_policy({ fail_policy = "invalid" }), "fail_closed",
  "unknown policy fails closed")
assert_equal(helpers.get_fail_policy({ fail_policy = "fail_closed" }), "fail_closed",
  "explicit closed policy")
assert_equal(helpers.get_fail_policy({ fail_policy = "fail_open" }), "fail_open",
  "only explicit open policy bypasses")
assert_equal(helpers.get_storage_backend({ strategy = "redis" }, "route"),
  v7_backend, "standalone Redis uses the V7 adapter")
assert_equal(helpers.get_storage_backend({
  strategy = "redis",
  redis_mode = "standalone",
}, "route"), v7_backend, "explicit standalone Redis uses the V7 adapter")
assert_equal(helpers.get_storage_backend({
  strategy = "redis",
  redis_mode = "cluster",
}, "route"), v7_backend, "Cluster Redis uses the same V7 adapter")
do
  local labels = { route = "r", service = "s" }
  helpers.get_storage_backend({ strategy = "redis" }, "route", labels)
  assert_equal(v7_new_labels, labels,
    "metric labels reach the adapter (config_disagreement_total)")
end

-- V4 patch releases must continue honoring the explicitly configured fallback.
local fallback_eta, fallback_mode, fallback_basis = helpers.calculate_eta(10, {
  limit = 5,
  enable_adaptive_eta = true,
  eta_fallback_slot_seconds = 2,
}, nil, nil)
assert_equal(fallback_eta, 4, "configured ETA fallback")
assert_equal(fallback_mode, "heuristic-batch-configured", "configured fallback mode")
assert_equal(fallback_basis, 4, "configured fallback throughput basis")

-- Per-route display knobs remain effective in V4 even though new deployments
-- should use the defaults.
-- These polls carry an eta (estimate history), so the first-display shortcut
-- does not apply and the queue hint is what gets capped.
local capped_display, capped_queue = helpers.calculate_display_eta_for_response(10, 10, 1, {
  wait_mode = "polling",
  eta_display_max_multiple = 1.2,
  eta_display_processing_hint_max = 5,
}, nil, { token_eta = 10 }, 100)
assert_equal(capped_display, 12, "route display multiplier")
assert_equal(capped_queue, 12, "route display queue cap")

local fractional_cap_display, fractional_cap_queue, fractional_cap_processing =
  helpers.calculate_display_eta_for_response(10, 10, 1, {
    wait_mode = "polling",
    eta_display_max_multiple = 1.25,
    eta_display_processing_hint_max = 5,
  }, nil, { token_eta = 10 }, 100)
assert_equal(fractional_cap_display, 12, "fractional display hard cap")
assert_equal(fractional_cap_queue, 12, "fractional queue component cap")
assert_equal(fractional_cap_processing, nil, "fractional cap processing component")
assert_equal(fractional_cap_queue + (fractional_cap_processing or 0),
  fractional_cap_display, "fractional hard-cap component invariant")

recent_slot_reader = function()
  return 10, 4, 10, 1
end
local processing_display, processing_queue, processing_hint =
  helpers.calculate_display_eta_for_response(10, 10, 1, {
    wait_mode = "polling",
    adaptive_eta_sample_ttl = 30,
    eta_display_max_multiple = 20,
    eta_display_processing_hint_max = 2,
  }, { route = "route", service = "service" }, nil, 10)
assert_equal(processing_display, 12, "route processing-hint cap")
assert_equal(processing_queue, 10, "processing-hint queue component")
assert_equal(processing_hint, 2, "route processing-hint component")

-- A request (any Redis mode) has no user-visible estimate history until its
-- signed token carries ds or eta. It must not inherit stale pod-local display
-- guards from an older queue generation, even if earlier ETA-unknown polls
-- already signed position/observation fields. Estimate-bearing polls retain
-- the established guard behavior.
local display_labels = { route = "route", service = "service" }
dict_values["wr:eta_queue_drain_rate:route:service:rate"] = 0.5
dict_values["wr:eta_queue_drain_rate:route:service:updated_at"] = current_time
dict_values["wr:eta_display:grant_rate:route:service:value"] = 0.5
dict_values["wr:eta_display:grant_rate:route:service:updated_at"] = current_time
dict_values["wr:eta_display:eta_under:route:service:value"] = 30
dict_values["wr:eta_display:eta_under:route:service:updated_at"] = current_time
dict_values["wr:eta_display:near_head_wait:route:service:value"] = 60
dict_values["wr:eta_display:near_head_wait:route:service:updated_at"] = current_time
dict_values["wr:eta_display:near_head_wait_high:route:service:value"] = 60
dict_values["wr:eta_display:near_head_wait_high:route:service:updated_at"] = current_time
recent_slot_reader = function()
  return 3, 4, 10, 1
end

local initial_cluster_display, initial_cluster_queue, initial_cluster_processing =
  helpers.calculate_display_eta_for_response(100, 31, 1, {
    wait_mode = "polling",
    redis_mode = "cluster",
    limit = 10,
    claim_window = 10,
    adaptive_eta_sample_ttl = 30,
    eta_display_max_multiple = 2.5,
    eta_display_processing_hint_max = 5,
  }, display_labels, { redis_now = current_time }, 80)
assert_equal(initial_cluster_display, 35, "Cluster first display ignores local guards")
assert_equal(initial_cluster_queue, 31, "Cluster first display uses public ETA")
assert_equal(initial_cluster_processing, 4, "Cluster first display keeps processing hint")

local delayed_initial_cluster_display, delayed_initial_cluster_queue,
  delayed_initial_cluster_processing =
    helpers.calculate_display_eta_for_response(100, 31, 1, {
      wait_mode = "polling",
      redis_mode = "cluster",
      limit = 10,
      claim_window = 10,
      adaptive_eta_sample_ttl = 30,
      eta_display_max_multiple = 2.5,
      eta_display_processing_hint_max = 5,
    }, display_labels, {
      redis_now = current_time,
      token_position = 110,
      token_observed_at = current_time - 1,
    }, 80)
assert_equal(delayed_initial_cluster_display, 35,
  "Cluster delayed first display ignores local guards")
assert_equal(delayed_initial_cluster_queue, 31,
  "Cluster delayed first display uses public ETA")
assert_equal(delayed_initial_cluster_processing, 4,
  "Cluster delayed first display keeps processing hint")

-- The first numeric Cluster display derives its one-batch cushion from the
-- Redis-backed public ETA, so a Kong worker without a local completion sample
-- returns the same value as a worker that has one.
recent_slot_reader = function()
  return nil, 0, 10, nil
end
local no_local_initial_display, no_local_initial_queue, no_local_initial_processing =
  helpers.calculate_display_eta_for_response(100, 31, 1, {
    wait_mode = "polling",
    redis_mode = "cluster",
    limit = 10,
    claim_window = 10,
    adaptive_eta_sample_ttl = 30,
    eta_display_max_multiple = 2.5,
    eta_display_processing_hint_max = 5,
  }, display_labels, { redis_now = current_time }, 80)
assert_equal(no_local_initial_display, 35,
  "Cluster first display is independent of worker-local slot samples")
assert_equal(no_local_initial_queue, 31,
  "Cluster no-local first display keeps the public queue ETA")
assert_equal(no_local_initial_processing, 4,
  "Cluster no-local first display derives one public ETA batch")

local unlabeled_capped_display, unlabeled_capped_queue, unlabeled_capped_processing =
  helpers.calculate_display_eta_for_response(100, 31, 1, {
    wait_mode = "polling",
    redis_mode = "cluster",
    limit = 10,
    claim_window = 10,
    adaptive_eta_sample_ttl = 30,
    eta_display_max_multiple = 2.5,
    eta_display_processing_hint_max = 2,
  }, nil, { redis_now = current_time }, 80)
assert_equal(unlabeled_capped_display, 33,
  "Cluster first display derives its cushion without metric labels")
assert_equal(unlabeled_capped_queue, 31,
  "Cluster unlabeled first display keeps the public queue ETA")
assert_equal(unlabeled_capped_processing, 2,
  "Cluster derived first-display cushion honors its configured cap")

recent_slot_reader = function()
  return 3, 4, 10, 1
end
local observed_cluster_display = helpers.calculate_display_eta_for_response(100, 31, 1, {
  wait_mode = "polling",
  redis_mode = "cluster",
  limit = 10,
  claim_window = 10,
  adaptive_eta_sample_ttl = 30,
  eta_display_max_multiple = 2.5,
  eta_display_processing_hint_max = 5,
}, display_labels, {
  redis_now = current_time,
  token_position = 110,
  token_observed_at = current_time - 1,
  token_display_seconds = 77,
}, 80)
assert_equal(observed_cluster_display, 77,
  "Cluster ds-bearing token poll retains learned guards")

local bounded_cluster_display = helpers.calculate_display_eta_for_response(100, 31, 1, {
  wait_mode = "polling",
  redis_mode = "cluster",
  limit = 10,
  claim_window = 10,
  adaptive_eta_sample_ttl = 30,
  eta_display_max_multiple = 2.5,
  eta_display_processing_hint_max = 5,
}, display_labels, {
  redis_now = current_time,
  token_position = 110,
  token_observed_at = current_time - 1,
  token_eta = 31,
}, 80)
assert_equal(bounded_cluster_display, 77,
  "Cluster eta-only bounded token poll retains learned guards")

for _, key in ipairs({
  "wr:eta_queue_drain_rate:route:service:rate",
  "wr:eta_queue_drain_rate:route:service:updated_at",
  "wr:eta_display:grant_rate:route:service:value",
  "wr:eta_display:grant_rate:route:service:updated_at",
  "wr:eta_display:eta_under:route:service:value",
  "wr:eta_display:eta_under:route:service:updated_at",
  "wr:eta_display:near_head_wait:route:service:value",
  "wr:eta_display:near_head_wait:route:service:updated_at",
  "wr:eta_display:near_head_wait_high:route:service:value",
  "wr:eta_display:near_head_wait_high:route:service:updated_at",
}) do
  dict_values[key] = nil
end

-- A stale shared sample is fetched once, held while local fresh data gets
-- priority, then used without a second uncached Redis read.
recent_slot_reader = function()
  return nil, 0, 10, nil
end
local shared_calls = 0
local shared_backend = {
  get_shared_eta_sample = function(_, max_age, cache_ttl)
    shared_calls = shared_calls + 1
    assert_equal(max_age, 300, "shared ETA longest usable age")
    assert_equal(cache_ttl, 2, "shared ETA worker cache TTL")
    return 2, 4, 100
  end,
}
local stale_eta, stale_mode = helpers.calculate_eta(10, {
  limit = 5,
  strategy = "redis",
  enable_adaptive_eta = true,
  adaptive_eta_sample_ttl = 30,
  adaptive_eta_cache_ttl = 2,
  adaptive_eta_shared_redis_enabled = true,
}, { route = "route", service = "service" }, shared_backend)
assert_equal(shared_calls, 1, "single shared ETA read")
assert_equal(stale_eta, 5, "stale shared ETA")
assert_equal(stale_mode, "shared-redis-ewma-stale", "stale shared ETA mode")

local empty_shared_calls = 0
local empty_shared_backend = {
  get_shared_eta_sample = function()
    empty_shared_calls = empty_shared_calls + 1
    return nil, 0, nil
  end,
}
local empty_eta, empty_mode = helpers.calculate_eta(10, {
  limit = 5,
  strategy = "redis",
  enable_adaptive_eta = true,
  adaptive_eta_sample_ttl = 30,
  adaptive_eta_cache_ttl = 2,
  adaptive_eta_shared_redis_enabled = true,
}, { route = "route", service = "service" }, empty_shared_backend)
assert_equal(empty_shared_calls, 1, "single empty shared ETA read")
assert_equal(empty_eta, nil, "empty ETA")
assert_equal(empty_mode, "unknown", "empty ETA mode")

-- A fresh local window must still win over a stale shared sample.
shared_calls = 0
recent_slot_reader = function()
  return 3, 4, 10, 5
end
local local_eta, local_mode = helpers.calculate_eta(10, {
  limit = 5,
  strategy = "redis",
  enable_adaptive_eta = true,
  adaptive_eta_sample_ttl = 30,
  adaptive_eta_cache_ttl = 2,
  adaptive_eta_shared_redis_enabled = true,
}, { route = "route", service = "service" }, shared_backend)
assert_equal(shared_calls, 1, "single shared read before local priority")
assert_equal(local_eta, 6, "fresh local ETA")
assert_equal(local_mode, "recent-window", "fresh local priority")

-- If a display value would rise, its explanatory components must be held or
-- normalized with it. Near-head display may rise only as far as needed to keep
-- the public display at least as large as the current raw ETA.
recent_slot_reader = function()
  return nil, 0, 10, nil
end
local held_display, held_queue, held_processing =
  helpers.calculate_display_eta_for_response(9, 10, 1, {
    wait_mode = "polling",
    eta_display_max_multiple = 20,
  }, nil, {
    token_display_seconds = 8,
    token_position = 10,
    token_queue_seconds = 6,
    token_processing_hint_seconds = 2,
  }, 20)
assert_equal(held_display, 10, "near-head raw ETA floor")
assert_equal(held_queue, 8, "held processing component keeps queue aligned")
assert_equal(held_processing, 2, "held processing component")
assert_equal(held_queue + held_processing, held_display, "held component sum")

local legacy_display, legacy_queue, legacy_processing =
  helpers.calculate_display_eta_for_response(9, 10, 1, {
    wait_mode = "polling",
    eta_display_max_multiple = 20,
  }, nil, {
    token_display_seconds = 8,
    token_position = 10,
  }, 20)
assert_equal(legacy_display, 10, "legacy near-head raw ETA floor")
assert_true(legacy_queue <= legacy_display, "legacy queue component is bounded")
assert_equal(legacy_queue + (legacy_processing or 0), legacy_display,
  "legacy components are normalized")

-- The public eta.seconds value is Redis-backed in every mode. Its display must
-- never drop below that value outside the claim window, otherwise crossing the
-- window can make the visible countdown rise while position improves.
local cluster_far_tail_display, cluster_far_tail_queue =
  helpers.calculate_display_eta_for_response(6, 4, 1, {
    wait_mode = "polling",
    redis_mode = "cluster",
    limit = 10,
    claim_window = 5,
    eta_display_max_multiple = 20,
  }, nil, {
    token_display_seconds = 6,
    token_position = 12,
  }, 2)
assert_equal(cluster_far_tail_display, 4, "Cluster far-tail public ETA floor")
assert_equal(cluster_far_tail_queue, 4, "Cluster far-tail queue component floor")

local cluster_claim_crossing_display = helpers.calculate_display_eta_for_response(3, 4, 1, {
  wait_mode = "polling",
  redis_mode = "cluster",
  limit = 10,
  claim_window = 5,
  eta_display_max_multiple = 20,
}, nil, {
  token_display_seconds = cluster_far_tail_display,
  token_position = 6,
  token_queue_seconds = cluster_far_tail_queue,
}, 3)
assert_equal(cluster_claim_crossing_display, 4,
  "Cluster claim-window crossing keeps display monotonic")

-- If the shared ETA itself rises while position improves, correct display at
-- that same poll. Delaying the correction until the claim-window crossing
-- creates an unexplained boundary jump; hiding it would make display smaller
-- than the public Redis-backed ETA.
local cluster_rising_eta_display, cluster_rising_eta_queue,
  cluster_rising_eta_processing = helpers.calculate_display_eta_for_response(6, 8, 1, {
    wait_mode = "polling",
    redis_mode = "cluster",
    limit = 10,
    claim_window = 5,
    eta_display_max_multiple = 20,
  }, nil, {
    token_display_seconds = 6,
    token_position = 12,
    token_queue_seconds = 6,
  }, 2)
assert_equal(cluster_rising_eta_display, 8,
  "Cluster rising public ETA corrects display outside claim window")
assert_equal(cluster_rising_eta_queue, 6,
  "Cluster rising ETA preserves the signed queue component")
assert_equal(cluster_rising_eta_queue + (cluster_rising_eta_processing or 0),
  cluster_rising_eta_display, "Cluster rising ETA component sum")

local cluster_rising_eta_crossing_display = helpers.calculate_display_eta_for_response(3, 8, 1, {
  wait_mode = "polling",
  redis_mode = "cluster",
  limit = 10,
  claim_window = 5,
  eta_display_max_multiple = 20,
}, nil, {
  token_display_seconds = cluster_rising_eta_display,
  token_position = 6,
  token_queue_seconds = cluster_rising_eta_queue,
  token_processing_hint_seconds = cluster_rising_eta_processing,
}, 3)
assert_equal(cluster_rising_eta_crossing_display, 8,
  "Cluster rising ETA has no delayed claim-window jump")

-- Standalone polling uses the same V7 call shape and Redis clock as Cluster
-- (the V4 argument shape and legacy cv=1 tokens are gone).
resolved_payload = {
  cv = 2,
  pos = 10,
  qsz = 12,
  inf = 5,
  iat = current_time - 10,
  exp = current_time + 110,
  obs = current_time - 1,
  qs = "1700000000123456",
}
issued_observation = nil
local standalone_poll_arguments
local polling_backend = {
  route_key = "route-key",
  polling_check_and_claim = function(_, ...)
    standalone_poll_arguments = { ... }
    return {
      position = 9,
      inflight = 5,
      queue_size = 12,
      queue_size_exact = true,
      pending = 0,
      observed_rank = 9,
      redis_now = current_time + 0.5,
    }
  end,
}
circuit_state = "half_open_probe"
local granted, member, poll_metrics = helpers.handle_polling_token(polling_backend, {
  wait_mode = "polling",
  strategy = "redis",
  limit = 5,
  lease_ttl = 30,
  polling_idle_timeout = 30,
  enable_adaptive_eta = false,
  enable_adaptive_retry_after = false,
  retry_after = 1,
}, { route = "route", service = "service" }, "lease-id")
assert_equal(granted, false, "standalone token remains queued")
assert_equal(member, "member-id", "standalone token member")
assert_true(poll_metrics ~= nil, "standalone poll metrics")
assert_true(issued_observation ~= nil, "standalone token was refreshed")
assert_equal(issued_observation.redis_now, current_time + 0.5,
  "standalone refresh uses the Redis clock")
assert_equal(circuit_acquires, 1, "polling circuit acquire count")
assert_equal(circuit_success_tickets[1], circuit_ticket,
  "polling success returns the exact acquire ticket")
assert_equal(standalone_poll_arguments[6], current_time + 110,
  "standalone polling passes the signed expiry")
assert_equal(standalone_poll_arguments[7], "1700000000123456",
  "standalone polling passes the signed generation")
assert_equal(standalone_poll_arguments[8].recovery_probe, nil,
  "standalone polling ignores a half-open recovery state")
assert_equal(standalone_poll_arguments[8].claim_id,
  "poll-token-v1:exact-signed-token",
  "standalone polling passes the exact-token logical claim")
circuit_state = "closed"

local polling_error_backend = {
  route_key = "route-key",
  polling_check_and_claim = function()
    return { error = "connection refused" }
  end,
}
local error_granted, error_member, error_metrics, error_reason =
  helpers.handle_polling_token(polling_error_backend, {
    wait_mode = "polling",
    strategy = "redis",
    fail_policy = "fail_closed",
    limit = 5,
    lease_ttl = 30,
    polling_idle_timeout = 30,
  }, { route = "route", service = "service" }, "lease-error")
assert_equal(error_granted, nil, "polling Redis error is not admitted")
assert_equal(error_member, "member-id", "polling Redis error preserves member")
assert_equal(error_metrics, nil, "polling Redis error has no stale metrics")
assert_equal(error_reason, "redis_unavailable",
  "polling Redis error remains fail-closed")
assert_equal(circuit_error_tickets[1], circuit_ticket,
  "polling error returns the exact acquire ticket")
-- An identity conflict fails closed under either fail_policy.
local function polling_identity_conflict_case(fail_policy)
  local conflict_granted, _, conflict_metrics, conflict_reason =
    helpers.handle_polling_token({
      route_key = "route-key",
      polling_check_and_claim = function()
        return { error = "ERR user_script:49: WR_V7_IDENTITY_CONFLICT",
          error_kind = "route_application" }
      end,
    }, {
      wait_mode = "polling",
      strategy = "redis",
      fail_policy = fail_policy,
      limit = 5,
      lease_ttl = 30,
      polling_idle_timeout = 30,
    }, { route = "route", service = "service" }, "lease-conflict")
  assert_equal(conflict_granted, nil,
    "polling identity conflict is not admitted under " .. fail_policy)
  assert_equal(conflict_metrics, nil,
    "polling identity conflict has no fail-open source under " .. fail_policy)
  assert_equal(conflict_reason, "identity_conflict",
    "polling identity conflict keeps its own reason under " .. fail_policy)
end

local polling_repair_pending_backend = {
  route_key = "route-key",
  polling_check_and_claim = function()
    return {
      error = "CLUSTERDOWN The cluster is down",
      error_kind = "shard_unavailable",
    }
  end,
}
local pending_granted, pending_member, pending_metrics, pending_reason =
  helpers.handle_polling_token(polling_repair_pending_backend, {
    wait_mode = "polling",
    strategy = "redis",
    redis_mode = "cluster",
    fail_policy = "fail_closed",
    limit = 5,
    lease_ttl = 30,
    polling_idle_timeout = 30,
  }, { route = "route", service = "service" }, "lease-repair-pending")
assert_equal(pending_granted, nil,
  "polling Cluster failure is not admitted")
assert_equal(pending_member, "member-id",
  "polling Cluster failure preserves member")
assert_equal(pending_metrics, nil,
  "polling Cluster failure has no stale metrics")
assert_equal(pending_reason, "redis_unavailable",
  "polling Cluster failure remains fail-closed")
assert_equal(circuit_error_tickets[2], circuit_ticket,
  "polling Cluster failure returns the exact acquire ticket")
assert_equal(circuit_failure_kinds[2], "shard_unavailable",
  "polling Cluster failure forwards the typed error kind to the breaker")

-- Every poll reaches Redis (there is no local pacing), even when Kong is
-- +/-60s from Redis. Signed exp/generation reach the V7 adapter and refreshed
-- observations use the timestamp returned by that same Redis EVAL.
local cv2_poll_arguments
local cv2_redis_now = 1001.25
local cv2_backend = {
  route_key = "route-key",
  polling_check_and_claim = function(_, ...)
    cv2_poll_arguments = { ... }
    return {
      position = 49,
      inflight = 5,
      queue_size = 60,
      queue_size_exact = true,
      pending = 0,
      observed_rank = 49,
      redis_now = cv2_redis_now,
    }
  end,
}
local cv2_conf = {
  wait_mode = "polling",
  strategy = "redis",
  redis_mode = "cluster",
  limit = 5,
  lease_ttl = 30,
  queue_timeout = 30,
  polling_idle_timeout = 30,
  enable_adaptive_eta = false,
  enable_adaptive_retry_after = false,
  retry_after = 1,
}
resolved_payload = {
  cv = 2,
  pos = 50,
  qsz = 60,
  inf = 5,
  iat = 1000,
  exp = 1120,
  obs = 1000,
  qs = "1700000000123456",
}
for _, skewed_now in ipairs({ 940, 1060 }) do
  current_time = skewed_now
  issued_observation = nil
  cv2_poll_arguments = nil
  local cv2_granted, cv2_member, cv2_metrics = helpers.handle_polling_token(
    cv2_backend, cv2_conf, { route = "route", service = "service" },
    "lease-cv2")
  assert_equal(cv2_granted, false, "cv2 skew poll remains queued")
  assert_equal(cv2_member, "member-id", "cv2 skew member")
  assert_true(cv2_poll_arguments ~= nil, "cv2 poll always reaches Redis")
  assert_equal(cv2_poll_arguments[6], 1120, "signed expiry reaches V7 adapter")
  assert_equal(cv2_poll_arguments[7], "1700000000123456",
    "signed generation reaches V7 adapter")
  assert_equal(cv2_poll_arguments[8].recovery_probe, nil,
    "Cluster polling passes no recovery hint")
  assert_equal(cv2_poll_arguments[8].claim_id,
    "poll-token-v1:exact-signed-token",
    "Cluster polling passes the exact-token logical claim")
  assert_equal(cv2_metrics.redis_now, cv2_redis_now, "poll metrics Redis time")
  assert_equal(issued_observation.redis_now, cv2_redis_now,
    "refreshed token Redis issue time")
  assert_equal(issued_observation.observed_at, cv2_redis_now,
    "refreshed token Redis observation")
end

do
  circuit_state = "half_open_probe"
  cv2_poll_arguments = nil
  local probe_granted = helpers.handle_polling_token(
    cv2_backend, cv2_conf, { route = "route", service = "service" },
    "lease-cv2-half-open")
  assert_equal(probe_granted, false,
    "half-open Cluster poll remains a normal queue observation")
  assert_equal(cv2_poll_arguments[8].recovery_probe, nil,
    "a half-open probe is an ordinary call: no recovery hint")
end
circuit_state = "closed"

-- A different HTTP request observing an active exact-token claim is a safe,
-- token-free storage retry. It must not refresh or otherwise mutate the token.
local claim_pending_backend = {
  route_key = "route-key",
  polling_check_and_claim = function()
    return {
      claim_pending = true,
      inflight = 1,
      queue_size = 0,
      queue_size_exact = true,
      redis_now = 1001.5,
    }
  end,
}
issued_observation = nil
local claim_granted, claim_member, claim_metrics, claim_error =
  helpers.handle_polling_token(claim_pending_backend, cv2_conf,
    { route = "route", service = "service" }, "lease-claim-pending")
assert_equal(claim_granted, nil, "active claim is not granted")
assert_equal(claim_member, "member-id", "active claim preserves internal member")
assert_equal(claim_error, "claim_pending", "active claim selects safe 503 path")
assert_equal(claim_metrics.redis_now, 1001.5,
  "active claim keeps Redis observation metrics")
assert_equal(issued_observation, nil,
  "active claim does not refresh the signed token")

-- The polling metric says claim_pending only while a lease remains; a -4
-- with no lease time left is the capacity-held case, not a pending claim.
do
  local seen = {}
  local original = metrics.record_polling_request
  metrics.record_polling_request = function(_, _, result)
    seen[#seen + 1] = result
  end
  local function poll_with(remaining)
    claim_pending_backend.polling_check_and_claim = function()
      return { claim_pending = true, claim_retry_after = remaining,
        inflight = 1, queue_size = 0, queue_size_exact = true,
        redis_now = 1001.5 }
    end
    helpers.handle_polling_token(claim_pending_backend, cv2_conf,
      { route = "route", service = "service" }, "lease-claim-pending")
    return seen[#seen]
  end
  assert_equal(poll_with(12), "claim_pending", "lease remains")
  assert_equal(poll_with(0), "claim_unavailable", "no lease time left")
  metrics.record_polling_request = original
end

for _, fence_kind in ipairs({ "expired", "stale_generation" }) do
  local fenced_backend = {
    route_key = "route-key",
    polling_check_and_claim = function()
      return {
        [fence_kind] = true,
        inflight = 2,
        queue_size = 1,
        queue_size_exact = true,
        redis_now = 1120,
      }
    end,
  }
  local fenced_granted, fenced_member, fenced_metrics, fenced_error =
    helpers.handle_polling_token(fenced_backend, cv2_conf,
      { route = "route", service = "service" }, "lease-" .. fence_kind)
  assert_equal(fenced_granted, nil, fence_kind .. " cv2 is rejected")
  assert_equal(fenced_member, nil, fence_kind .. " member is not admitted")
  assert_equal(fenced_error, "not_found", fence_kind .. " uses stable 410 path")
  assert_equal(fenced_metrics.redis_now, 1120, fence_kind .. " keeps Redis time")
  assert_equal(fenced_metrics.expired, nil, fence_kind .. " is absent externally")
  assert_equal(fenced_metrics.stale_generation, nil,
    fence_kind .. " generation detail is absent externally")
end

-- Last: it adds a breaker call that the cases above count.
polling_identity_conflict_case("fail_closed")
polling_identity_conflict_case("fail_open")

io.stdout:write("helpers_v4_contract: PASS\n")
