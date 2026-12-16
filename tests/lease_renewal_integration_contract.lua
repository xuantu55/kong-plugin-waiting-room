-- Admission/response integration contract for V5 Cluster lease renewal.
-- Run with Kong's pinned LuaJIT image from the plugin directory.

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function assert_true(value, message)
  if not value then error(message or "expected true", 2) end
end

local function load_redis_access_scenario(options)
  options = options or {}
  local exits = {}
  local renewal_starts = {}
  local renewal_stops = {}
  local release_calls = 0
  local release_arguments = {}
  local admit_calls = 0
  local admit_arguments = {}
  local request_records = {}
  local circuit_ticket = { generation = 7, opaque = true }
  local circuit_acquires = 0
  local circuit_success_tickets = {}
  local circuit_error_tickets = {}
  local circuit_deferred_tickets = {}

  _G.ngx = {
    now = function() return 1000 end,
    sleep = function() end,
    ctx = {},
  }
  _G.kong = {
    log = setmetatable({}, {
      __index = function() return function() end end,
    }),
    response = {
      exit = function(status, body, headers)
        local value = { status = status, body = body, headers = headers }
        exits[#exits + 1] = value
        return value
      end,
    },
    service = {
      request = setmetatable({}, {
        __index = function() return function() end end,
      }),
    },
  }

  local metrics = setmetatable({
    record_request = function(...)
      request_records[#request_records + 1] = { ... }
    end,
  }, {
    __index = function() return function() end end,
  })
  local poll_result = options.poll_result
  local helpers = {
    metrics = metrics,
    queue_token = {
      redact = function(value) return tostring(value) end,
      enabled = function() return false end,
    },
    redis_circuit = {
      acquire = function()
        circuit_acquires = circuit_acquires + 1
        return true, circuit_ticket, options.circuit_state or "closed"
      end,
      is_open = function() return false end,
      record_success = function(_, _, _, ticket)
        circuit_success_tickets[#circuit_success_tickets + 1] = ticket
      end,
      record_error = function(_, _, _, ticket)
        circuit_error_tickets[#circuit_error_tickets + 1] = ticket
      end,
      record_failure = function(_, _, _, ticket, error_kind)
        if error_kind == "route_application" then
          circuit_deferred_tickets[#circuit_deferred_tickets + 1] = ticket
        else
          circuit_error_tickets[#circuit_error_tickets + 1] = ticket
        end
      end,
    },
    cjson = { encode = function(value) return value end },
    get_lease_ttl = function(conf) return conf.lease_ttl or 30 end,
    get_queue_timeout = function() return 30 end,
    get_queue_max_size = function() return 1000 end,
    get_fail_policy = function(conf)
      return conf.fail_policy == "fail_open" and "fail_open" or "fail_closed"
    end,
    calculate_eta = function() return 1, "test", 1 end,
    calculate_retry_after = function() return 1, "test" end,
    calculate_display_eta_for_response = function() return 1, 1, 0 end,
    build_response_body = function(status, reason, message, extra)
      return { status = status, reason = reason, message = message, extra = extra }
    end,
    build_waiting_response = function()
      return { status = 429, body = {}, headers = {} }
    end,
    handle_polling_token = function()
      if poll_result then
        return poll_result.granted, "token-member", poll_result.metrics,
          poll_result.error, poll_result.claim_id
      end
      return nil
    end,
  }
  package.loaded["kong.plugins.waiting-room.helpers"] = helpers
  package.loaded["kong.plugins.waiting-room.lease_renewal"] = {
    start = function(backend, request_id, ttl, labels_arg, claim_id, on_end,
        grant)
      renewal_starts[#renewal_starts + 1] = {
        backend = backend, request_id = request_id, ttl = ttl,
        labels = labels_arg, claim_id = claim_id, on_end = on_end,
        grant = grant,
      }
      if options.renewal_error then
        return nil, options.renewal_error
      end
      return { id = "renewal-handle-" .. request_id }
    end,
    stop = function(handle)
      renewal_stops[#renewal_stops + 1] = handle
      return true
    end,
    touch = function() return true end,
    expires_at = function() return 5030 end,
  }

  local queued = {}
  package.loaded["kong.plugins.waiting-room.release_queue"] = {
    now = function() return 5000 end,
    enqueue = function(entry)
      queued[#queued + 1] = entry
      return true
    end,
  }
  local registry = assert(loadfile("kong/plugins/waiting-room/slot_registry.lua"))()
  package.loaded["kong.plugins.waiting-room.slot_registry"] = registry
  package.loaded["kong.plugins.waiting-room.response"] =
    assert(loadfile("kong/plugins/waiting-room/response.lua"))()

  local legacy_release_calls = 0
  local backend = {
    route_key = "route:service",
    release_slot = function()
      legacy_release_calls = legacy_release_calls + 1
      return true
    end,
    try_admit_or_enqueue = function(_, ...)
      admit_calls = admit_calls + 1
      admit_arguments[#admit_arguments + 1] = { ... }
      if options.admit_error then
        return {
          error = options.admit_error,
          error_kind = options.admit_error_kind,
        }
      end
      return {
        admitted = true,
        inflight = 1,
        queue_size = 0,
        pending = 0,
        queue_remove_seq = 1,
        redis_now = 1700000000.25,
      }
    end,
    release_slot_only = function(_, ...)
      release_calls = release_calls + 1
      release_arguments[#release_arguments + 1] = { ... }
      if options.release_error then
        return { released = false, error = options.release_error,
          error_kind = "shard_unavailable", outcome = "rejected" }
      end
      return {
        released = true,
        inflight = 0,
        queue_size = 0,
        queue_remove_seq = 2,
      }
    end,
  }

  local handler = assert(loadfile("kong/plugins/waiting-room/redis_access.lua"))()
  return {
    handler = handler,
    backend = backend,
    queued = queued,
    registry = registry,
    legacy_release_calls = function() return legacy_release_calls end,
    exits = exits,
    renewal_starts = renewal_starts,
    renewal_stops = renewal_stops,
    request_records = request_records,
    release_calls = function() return release_calls end,
    release_arguments = release_arguments,
    admit_calls = function() return admit_calls end,
    admit_arguments = admit_arguments,
    circuit_ticket = circuit_ticket,
    circuit_acquires = function() return circuit_acquires end,
    circuit_success_tickets = circuit_success_tickets,
    circuit_error_tickets = circuit_error_tickets,
    circuit_deferred_tickets = circuit_deferred_tickets,
  }
end

local labels = { route = "route-label", service = "service-label" }
local cluster_conf = {
  strategy = "redis",
  redis_mode = "cluster",
  wait_mode = "polling",
  fail_policy = "fail_closed",
  limit = 10,
  lease_ttl = 30,
  retry_after = 1,
}

-- Direct Cluster admission starts renewal before marking the request admitted.
do
  local s = load_redis_access_scenario()
  local result = s.handler(s.backend, cluster_conf, "direct-request", labels,
    "client-id", "connection")
  assert_equal(result, true, "direct admission result")
  assert_equal(#s.renewal_starts, 1, "direct renewal start count")
  assert_true(s.renewal_starts[1].request_id:match("^direct%-request#%d+$"),
    "direct renewal uses a grant id: " .. s.renewal_starts[1].request_id)
  assert_equal(s.admit_arguments[1][2], s.renewal_starts[1].request_id,
    "admission and renewal use the same grant id")
  assert_equal(s.renewal_starts[1].grant.redis_now, 1700000000.25,
    "renewal caps start from the admission's Redis time")
  assert_equal(s.renewal_starts[1].grant.max_age, 900,
    "lease_max_age default")
  assert_equal(s.renewal_starts[1].ttl, 30, "direct renewal TTL")
  assert_true(ngx.ctx.has_slot, "direct request holds slot")
  assert_true(ngx.ctx.wr_lease_renewal ~= nil, "direct handle stored in ctx")
  assert_equal(s.circuit_acquires(), 1, "direct circuit acquire count")
  assert_equal(s.circuit_success_tickets[1], s.circuit_ticket,
    "direct Redis success returns the exact acquire ticket")
  assert_equal(#s.admit_arguments[1], 4,
    "Cluster admission passes no recovery hint")
end

-- A terminal Redis error returns the same opaque circuit ticket. This is the
-- generation fence that prevents an older completion from reopening recovery.
do
  local s = load_redis_access_scenario({ admit_error = "connection refused" })
  local result = s.handler(s.backend, cluster_conf, "error-request", labels,
    "client-id", "connection")
  assert_equal(result.status, 503, "Redis error remains fail-closed")
  assert_equal(result.headers["X-Waiting-Room-Reason"],
    "waiting_room_unavailable", "a transport error is plain unavailability")
  assert_equal(s.circuit_acquires(), 1, "error circuit acquire count")
  assert_equal(s.circuit_error_tickets[1], s.circuit_ticket,
    "Redis error returns the exact acquire ticket")
end

-- A definite Redis reply (application error) remains a fail-closed 503 and
-- hands the exact circuit ticket and its typed kind to the breaker, which
-- treats it as proof that the shard is reachable.
do
  local s = load_redis_access_scenario({
    admit_error = "ERR user_script:49: WR_V7_IDENTITY_CONFLICT",
    admit_error_kind = "route_application",
    circuit_state = "half_open_probe",
  })
  local result = s.handler(s.backend, cluster_conf,
    "definite-request", labels, "client-id", "connection")
  assert_equal(result.status, 503, "definite reply remains fail-closed")
  assert_equal(result.headers["X-Waiting-Room-Reason"],
    "waiting_room_identity_conflict", "identity conflict has its own reason")
  assert_equal(s.circuit_deferred_tickets[1], s.circuit_ticket,
    "admission passes the exact acquire ticket with the typed kind")
  assert_equal(#s.circuit_error_tickets, 0,
    "a definite reply is not counted as a shard failure")
end

-- A poll that hit an identity conflict fails closed with the same reason.
do
  local s = load_redis_access_scenario({
    poll_result = { error = "identity_conflict" },
  })
  local result = s.handler(s.backend, cluster_conf,
    "poll-conflict-request", labels, "client-id", "connection")
  assert_equal(result.status, 503, "poll identity conflict fails closed")
  assert_equal(result.headers["X-Waiting-Room-Reason"],
    "waiting_room_identity_conflict", "poll identity conflict reason")
  assert_equal(s.admit_calls(), 0, "no admission after a failed poll")
end

-- An identity conflict fails closed even under fail_policy=fail_open: it is
-- a configuration or data conflict, not an outage.
local fail_open_conf = {}
for key, value in pairs(cluster_conf) do fail_open_conf[key] = value end
fail_open_conf.fail_policy = "fail_open"
do
  local s = load_redis_access_scenario({
    admit_error = "ERR user_script:49: WR_V7_IDENTITY_CONFLICT",
    admit_error_kind = "route_application",
  })
  local result = s.handler(s.backend, fail_open_conf,
    "fail-open-conflict-request", labels, "client-id", "connection")
  assert_equal(type(result), "table", "fail_open conflict is not admitted")
  assert_equal(result.status, 503, "fail_open conflict fails closed")
  assert_equal(result.headers["X-Waiting-Room-Reason"],
    "waiting_room_identity_conflict", "fail_open conflict reason")
  assert_equal(#s.renewal_starts, 0, "no lease renewal after a conflict")
end

-- A transport error under fail_open still admits (unchanged).
do
  local s = load_redis_access_scenario({ admit_error = "connection refused" })
  local result = s.handler(s.backend, fail_open_conf,
    "fail-open-error-request", labels, "client-id", "connection")
  assert_equal(result, true, "fail_open transport error admits")
end

-- A half-open probe is an ordinary admission: no recovery hint, the opaque
-- ticket is returned unchanged.
do
  local s = load_redis_access_scenario({
    circuit_state = "half_open_probe",
  })
  local result = s.handler(s.backend, cluster_conf,
    "probe-request", labels, "client-id", "connection")
  assert_equal(result, true, "half-open Cluster admission result")
  assert_equal(#s.admit_arguments[1], 4,
    "half-open Cluster admission passes no recovery hint")
  assert_equal(s.circuit_success_tickets[1], s.circuit_ticket,
    "probe success preserves the exact circuit ticket")
end

-- A Redis-confirmed polling claim follows the same lifecycle path.
do
  local s = load_redis_access_scenario({
    poll_result = {
      granted = true,
      claim_id = "poll-token-v1:exact-token",
      metrics = {
        source = "redis",
        inflight = 1,
        queue_size = 0,
        queue_size_exact = true,
        queue_remove_seq = 3,
      },
    },
  })
  local result = s.handler(s.backend, cluster_conf, "poll-request", labels,
    "client-id", "connection")
  assert_equal(result, true, "poll grant result")
  assert_equal(#s.renewal_starts, 1, "poll grant renewal start count")
  assert_true(s.renewal_starts[1].request_id:match("^poll%-request#%d+$"),
    "poll grant renewal uses a grant id")
  assert_equal(ngx.ctx.wr_lease_id, s.renewal_starts[1].request_id,
    "the request releases the grant it renews")
  assert_equal(s.renewal_starts[1].claim_id,
    "poll-token-v1:exact-token", "poll grant renewal claim fence")
  assert_true(ngx.ctx.has_slot, "poll grant holds slot")
  assert_equal(ngx.ctx.wr_claim_id, "poll-token-v1:exact-token",
    "poll grant stores claim for response release")
end

-- A second HTTP request for an active exact-token claim gets a token-free safe
-- retry and can neither enter direct admission nor start another keepalive.
do
  local s = load_redis_access_scenario({
    poll_result = {
      error = "claim_pending",
      claim_id = "poll-token-v1:exact-token",
      metrics = {
        source = "redis",
        inflight = 1,
        queue_size = 0,
        queue_size_exact = true,
        claim_retry_after = 5,
      },
    },
  })
  local result = s.handler(s.backend, cluster_conf, "poll-duplicate", labels,
    "client-id", "connection")
  assert_equal(result.status, 503, "active claim returns safe retry")
  assert_equal(result.headers["X-Waiting-Room-Status"], "unavailable",
    "active claim uses the stable unavailable response")
  assert_equal(result.headers["X-Waiting-Room-Token"], nil,
    "active claim response never reflects the bearer token")
  assert_equal(s.admit_calls(), 0, "active claim cannot enter direct admission")
  assert_equal(#s.renewal_starts, 0,
    "active claim cannot start a second keepalive")
end

-- Helpers collapse both Redis-time expiry and stale-generation fences to this
-- one not_found outcome.  The outer HTTP contract must not reveal which fence
-- rejected the signed token.
do
  local s = load_redis_access_scenario({
    poll_result = {
      error = "not_found",
      metrics = {
        source = "redis",
        inflight = 2,
        queue_size = 1,
        queue_size_exact = true,
        redis_now = 1120,
      },
    },
  })
  local result = s.handler(s.backend, cluster_conf, "fenced-request", labels,
    "client-id", "connection")
  assert_equal(result.status, 410, "fenced token outer status")
  assert_equal(#s.exits, 1, "fenced token response count")
  assert_equal(result.body.status, "expired", "fenced token generic body status")
  assert_equal(result.body.reason, "queue_token_expired",
    "fenced token generic body reason")
  assert_equal(result.body.extra.action, "resubmit", "fenced token recovery action")
  assert_equal(result.body.expired, nil, "expiry detail is not exposed")
  assert_equal(result.body.stale_generation, nil,
    "generation detail is not exposed")
  assert_equal(result.headers["X-Waiting-Room-Reason"], "queue_token_expired",
    "fenced token generic reason header")
  assert_equal(s.admit_calls(), 0, "fenced token cannot re-enter admission")
  assert_equal(#s.renewal_starts, 0, "fenced token cannot start lease renewal")
  assert_equal(s.request_records[#s.request_records][5], "token_expired",
    "fenced token public metric reason")
end

-- Timer/registry failure is fail-closed after best-effort rollback of the lease.
do
  local s = load_redis_access_scenario({
    renewal_error = "simulated_timer_failure",
    poll_result = {
      granted = true,
      claim_id = "poll-token-v1:rollback-claim",
      metrics = {
        source = "redis",
        inflight = 1,
        queue_size = 0,
        queue_size_exact = true,
      },
    },
  })
  local result = s.handler(s.backend, cluster_conf, "failed-request", labels,
    "client-id", "connection")
  assert_equal(result.status, 503, "renewal failure status")
  assert_equal(#s.exits, 1, "renewal failure exit count")
  assert_equal(s.release_calls(), 1, "renewal failure rolls back Redis lease")
  assert_equal(s.release_arguments[1][3],
    "poll-token-v1:rollback-claim",
    "renewal failure rollback remains claim-owner-fenced")
  assert_true(not ngx.ctx.has_slot, "failed renewal never marks slot active")
  assert_equal(s.request_records[#s.request_records][5],
    "lease_renewal_unavailable", "renewal failure metric reason")
  assert_equal(#s.queued, 0, "a confirmed rollback needs no queue entry")
end

-- Review finding 4: access runs again for the same request after an
-- internal redirect. It resumes the held slot: no second admission of the
-- same lease member and no second renewal.
do
  local s = load_redis_access_scenario()
  local first = s.handler(s.backend, cluster_conf, "redirected", labels,
    "client-id", "connection")
  assert_equal(first, true, "first admission")
  local first_ctx = ngx.ctx
  assert_equal(s.registry.get("redirected"), first_ctx,
    "access tracks the admission")

  ngx.ctx = {} -- internal redirect
  local again = s.handler(s.backend, cluster_conf, "redirected", labels,
    "client-id", "connection")
  assert_equal(again, true, "re-entered access resumes the slot")
  assert_equal(s.admit_calls(), 1, "no second admission of the same member")
  assert_equal(#s.renewal_starts, 1, "no second renewal")
  assert_true(ngx.ctx.has_slot, "slot restored into the new ctx")
  assert_equal(ngx.ctx.wr_lease_renewal, first_ctx.wr_lease_renewal,
    "renewal handle restored")
  assert_equal(s.registry.get("redirected"), ngx.ctx,
    "registry follows the new ctx")
end

-- Review (release-fix1) new 4: the redirect re-enters access on a different
-- route. The held lease is not reused there: it is released with its own
-- backend and config (renewal stopped): one direct attempt, queued when
-- Redis does not confirm it. The new route admits a new grant.
for _, release_error in ipairs({ false, "CLUSTERDOWN The cluster is down" }) do
  local s = load_redis_access_scenario({ release_error = release_error or nil })
  local first = s.handler(s.backend, cluster_conf, "moved", labels,
    "client-id", "connection")
  assert_equal(first, true, "first admission")
  local first_handle = ngx.ctx.wr_lease_renewal
  local first_lease = ngx.ctx.wr_lease_id

  local other_backend = setmetatable({ route_key = "other-route:service" },
    { __index = s.backend })
  local other_conf = {}
  for key, value in pairs(cluster_conf) do other_conf[key] = value end
  other_conf.redis_mode = "standalone"
  ngx.ctx = {} -- internal redirect into another route
  local again = s.handler(other_backend, other_conf, "moved", labels,
    "client-id", "connection")
  assert_equal(again, true, "admitted on the new route")
  assert_equal(s.admit_calls(), 2, "the new route runs its own admission")
  assert_equal(ngx.ctx.backend, other_backend, "slot held on the new route")
  assert_true(ngx.ctx.wr_lease_id ~= first_lease, "a new grant")
  assert_equal(s.release_calls(), 1, "the old lease is released at once")
  assert_equal(s.release_arguments[1][1], first_lease, "the old grant")
  assert_equal(s.renewal_stops[1], first_handle, "its renewal stopped")
  if release_error then
    assert_equal(#s.queued, 1, "unconfirmed release is queued")
    assert_equal(s.queued[1].backend, s.backend, "with its own backend")
    assert_equal(s.queued[1].conf, cluster_conf, "with its own config")
    assert_equal(s.queued[1].lease_id, first_lease, "for the old grant")
  else
    assert_equal(#s.queued, 0, "confirmed release is not queued")
  end
end

-- Same route, rebuilt config table (any config change replaces it): the
-- held slot is resumed with its own backend and config, nothing is
-- released or admitted again (a poll claim is single use: review-harden
-- defect 2; tests/release_identity_contract.lua T5).
do
  local s = load_redis_access_scenario()
  assert_equal(s.handler(s.backend, cluster_conf, "rebuilt", labels,
    "client-id", "connection"), true, "first admission")
  local admitted = ngx.ctx
  local rebuilt = {}
  for key, value in pairs(cluster_conf) do rebuilt[key] = value end
  ngx.ctx = {}
  local again = s.handler(s.backend, rebuilt, "rebuilt", labels,
    "client-id", "connection")
  assert_equal(again, true, "resumed")
  assert_equal(s.release_calls(), 0, "nothing released")
  assert_equal(s.admit_calls(), 1, "not admitted again")
  assert_equal(ngx.ctx.wr_lease_id, admitted.wr_lease_id, "same grant")
  assert_equal(ngx.ctx.wr_conf, cluster_conf, "keeps its own config")
end

-- Review (release-fix1) new 3: access in a subrequest must not resume (and
-- so later release) the parent's slot.
do
  local s = load_redis_access_scenario()
  assert_equal(s.handler(s.backend, cluster_conf, "parent", labels,
    "client-id", "connection"), true, "parent admitted")
  local parent = ngx.ctx
  ngx.is_subrequest = true
  ngx.ctx = {}
  s.handler(s.backend, cluster_conf, "parent", labels, "client-id",
    "connection")
  ngx.is_subrequest = nil
  assert_true(ngx.ctx.wr_lease_renewal ~= parent.wr_lease_renewal,
    "subrequest did not take over the parent's renewal handle")
  assert_equal(s.registry.get("parent"), parent,
    "registry still points at the parent")
end

-- The renewal's end callback (status 0 or local bound) ends the request's
-- registry entry and settles its gauge, also after a resume moved the entry
-- to the redirected ctx; it never touches a later grant of the request.
do
  local s = load_redis_access_scenario()
  assert_equal(s.handler(s.backend, cluster_conf, "ended", labels,
    "client-id", "connection"), true, "admitted")
  local on_end = s.renewal_starts[1].on_end
  assert_equal(type(on_end), "function", "renewal gets an end callback")
  ngx.ctx = {}
  assert_equal(s.handler(s.backend, cluster_conf, "ended", labels,
    "client-id", "connection"), true, "resumed")
  local resumed = ngx.ctx
  on_end("lease_missing")
  assert_equal(s.registry.get("ended"), nil, "entry ended with the renewal")
  assert_true(resumed.wr_inflight_settled, "gauge settled on the current ctx")

  ngx.ctx = {}
  assert_equal(s.handler(s.backend, cluster_conf, "ended", labels,
    "client-id", "connection"), true, "a later grant")
  local later = ngx.ctx
  on_end("lease_missing")
  assert_equal(s.registry.get("ended"), later, "later grant's entry kept")
  assert_true(not later.wr_inflight_settled, "later grant's gauge untouched")
end

-- Review finding 8: the renewal-failure rollback is rejected by Redis
-- (CLUSTERDOWN). The release must go to the queue so it is retried after
-- recovery, with the claim fence and the lease's own expiry.
do
  local s = load_redis_access_scenario({
    renewal_error = "simulated_timer_failure",
    release_error = "CLUSTERDOWN The cluster is down",
    poll_result = {
      granted = true,
      claim_id = "poll-token-v1:rollback-claim",
      metrics = { source = "redis", inflight = 1, queue_size = 0,
        queue_size_exact = true },
    },
  })
  local result = s.handler(s.backend, cluster_conf, "rejected-rollback",
    labels, "client-id", "connection")
  assert_equal(result.status, 503, "still fails closed")
  assert_equal(#s.queued, 1, "rejected rollback is queued for retry")
  local entry = s.queued[1]
  assert_true(entry.lease_id:match("^rejected%-rollback#%d+$"),
    "the grant's own lease")
  assert_equal(s.release_arguments[1][1], entry.lease_id,
    "the direct attempt released the same grant")
  assert_equal(entry.claim_id, "poll-token-v1:rollback-claim", "claim fence")
  assert_equal(entry.backend, s.backend, "same backend")
  assert_equal(entry.give_up_at, 5000 + 30 + 1,
    "gives up at admission + lease_ttl + 1 s skew margin")
end

-- Standalone runs the same V7 admission and keepalive as Cluster (3.2).
do
  local s = load_redis_access_scenario({
    circuit_state = "half_open_probe",
  })
  local standalone_conf = {
    strategy = "redis",
    redis_mode = "standalone",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    limit = 10,
    lease_ttl = 30,
  }
  local result = s.handler(s.backend, standalone_conf, "standalone-request",
    labels, "client-id", "connection")
  assert_equal(result, true, "standalone admission result")
  -- Renewal in every Redis mode, so a standalone request
  -- longer than the 30 s default lease keeps its slot.
  assert_equal(#s.renewal_starts, 1, "standalone starts lease renewal")
  assert_true(s.renewal_starts[1].request_id:match("^standalone%-request#%d+$"),
    "standalone renewal uses a grant id")
  assert_equal(s.renewal_starts[1].ttl, 30, "standalone renewal TTL")
  assert_true(ngx.ctx.wr_lease_renewal ~= nil,
    "standalone stores its renewal handle")
  assert_equal(#s.admit_arguments[1], 4,
    "standalone admission uses the V7 argument shape")
  assert_equal(s.admit_arguments[1][5], nil,
    "standalone ignores a half-open recovery state")
end

-- No local queue-full shortcut in any mode: an already-queued identity must
-- reach the idempotent Redis EVAL to recover its token/position.
do
  for _, mode in ipairs({ "cluster", "standalone" }) do
    local s = load_redis_access_scenario({})
    local conf = {}
    for key, value in pairs(cluster_conf) do conf[key] = value end
    conf.redis_mode = mode
    local result = s.handler(s.backend, conf, mode .. "-full", labels,
      "existing-client", "header")
    assert_equal(result, true, mode .. " request reaches Redis")
    assert_equal(s.admit_calls(), 1, mode .. " has no local full shortcut")
  end
end

-- Release stops renewal before the Redis release EVAL (sent later by the
-- release queue).  This ordering plus the V7 XX fence covers both sides of
-- the release/renew race.
do
  local order = {}
  _G.ngx = {
    now = function() return 1001 end,
    ctx = {
      has_slot = true,
      request_id = "response-request",
      wr_lease_id = "response-request#3",
      wr_claim_id = "poll-token-v1:response-claim",
      wr_lease_renewal = { id = "response-handle" },
      strategy = "redis",
      metrics_labels = labels,
    },
    timer = { at = function() return true end },
    log = function() end,
    WARN = "WARN",
  }
  _G.kong = {
    log = setmetatable({}, {
      __index = function() return function() end end,
    }),
    response = { get_source = function() return "service" end },
  }
  local response_release
  local backend = {
    route_key = "route:service",
    release_slot_only = function(_, lease_id, slot_lifetime, claim_id)
      order[#order + 1] = "release"
      response_release = {
        lease_id = lease_id,
        slot_lifetime = slot_lifetime,
        claim_id = claim_id,
      }
      return { released = true, inflight = 0, queue_size = 0,
        queue_remove_seq = 4 }
    end,
  }
  ngx.ctx.backend = backend
  package.loaded["kong.plugins.waiting-room.helpers"] = {
    metrics = setmetatable({}, {
      __index = function() return function() end end,
    }),
    queue_token = { redact = function(value) return tostring(value) end },
    DEFAULT_LEASE_TTL = 300,
    set_metrics_headers = function() end,
    get_queue_max_size = function() return 1000 end,
  }
  package.loaded["kong.plugins.waiting-room.lease_renewal"] = {
    expires_at = function() return 1030 end,
    stop = function()
      order[#order + 1] = "stop"
      return true
    end,
  }
  -- The queue sends the release later; run it inline to check the order.
  package.loaded["kong.plugins.waiting-room.release_queue"] = {
    now = function() return 1001 end,
    enqueue = function(entry)
      local result = entry.backend:release_slot_only(entry.lease_id,
        entry.slot_lifetime, entry.claim_id)
      entry.on_released(result)
      return true
    end,
  }
  local response = assert(loadfile("kong/plugins/waiting-room/response.lua"))()
  response.release(cluster_conf)
  assert_equal(order[1], "stop", "response stops renewal first")
  assert_equal(order[2], "release", "response releases after stop")
  assert_equal(response_release.lease_id, "response-request#3",
    "response releases the request's grant")
  assert_equal(response_release.claim_id, "poll-token-v1:response-claim",
    "response release carries the logical claim fence")
  assert_true(ngx.ctx.wr_lease_renewal == nil,
    "response clears renewal handle")
end

io.stdout:write("lease_renewal_integration_contract: PASS\n")
