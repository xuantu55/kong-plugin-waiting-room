-- Release path through the handler: no response phase,
-- headers in header_filter, release at body end with log as the fallback.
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

-- Fresh modules per case. Each case swaps ngx.ctx the way nginx does, so a
-- test cannot pass by reading state from the wrong request context.
local function load_handler()
  local noop = function() end
  local stub = setmetatable({}, { __index = function() return noop end })
  _G.ngx = { now = function() return 500 end, ctx = {}, arg = {},
    var = { request_id = "req-h" } }
  local headers = {}
  _G.kong = {
    log = stub,
    response = {
      get_source = function() return "service" end,
      set_header = function(name, value) headers[name] = value end,
    },
  }

  local order = {}
  local enqueued = {}
  local stopped = {}
  package.loaded["kong.plugins.waiting-room.release_queue"] = {
    now = function() return 9000 end,
    enqueue = function(entry)
      order[#order + 1] = "enqueue"
      enqueued[#enqueued + 1] = entry
      return true
    end,
  }
  package.loaded["kong.plugins.waiting-room.lease_renewal"] = {
    expires_at = function(handle) return handle.expires or 9020 end,
    stop = function(handle)
      order[#order + 1] = "stop"
      stopped[#stopped + 1] = handle
      return true
    end,
  }
  package.loaded["kong.plugins.waiting-room.helpers"] = setmetatable({
    metrics = stub,
    queue_token = stub,
    DEFAULT_LEASE_TTL = 30,
    set_metrics_headers = function(inflight, queue_size, limit)
      headers["X-Inflight"] = tostring(inflight)
      headers["X-Queue-Size"] = tostring(queue_size)
      headers["X-Limit"] = tostring(limit)
    end,
    get_queue_max_size = function() return 1000 end,
  }, { __index = function() return stub end })
  package.loaded["kong.plugins.waiting-room.background_coordinator"] = stub
  package.loaded["kong.plugins.waiting-room.redis_access"] = noop
  local registry = assert(loadfile("kong/plugins/waiting-room/slot_registry.lua"))()
  package.loaded["kong.plugins.waiting-room.slot_registry"] = registry
  package.loaded["kong.plugins.waiting-room.response"] = nil
  package.loaded["kong.plugins.waiting-room.response"] =
    assert(loadfile("kong/plugins/waiting-room/response.lua"))()

  return {
    handler = assert(loadfile("kong/plugins/waiting-room/handler.lua"))(),
    registry = registry,
    headers = headers,
    order = order,
    enqueued = enqueued,
    stopped = stopped,
  }
end

local conf = { strategy = "redis", wait_mode = "polling", redis_mode = "cluster",
  include_metrics = true, lease_ttl = 30 }
local backend = { route_key = "route:service" }

local function admitted_ctx(request_id)
  return {
    has_slot = true,
    request_id = request_id,
    wr_lease_id = request_id .. "#1",
    wr_claim_id = "claim-" .. request_id,
    backend = backend,
    wr_lease_renewal = { id = "handle-" .. request_id },
    metrics = { inflight = 3, queue_size = 4, limit = 5 },
    waiting_room_slot_start = 490,
  }
end

-- The handler has no response phase (Kong would buffer every response);
-- the release is enqueued once at body end, with log as the fallback.
do
  local t = load_handler()
  local handler = t.handler
  assert_equal(handler.response, nil, "handler has no response method")
  assert_equal(type(handler.header_filter), "function", "headers set in header_filter")
  assert_equal(type(handler.body_filter), "function", "release at body end")
  assert_equal(type(handler.log), "function", "log fallback")

  local ctx = admitted_ctx("req-h")
  ngx.ctx = ctx

  handler:header_filter(conf)
  assert_equal(t.headers["X-Inflight"], "3", "metrics headers set in header_filter")
  assert_equal(#t.enqueued, 0, "header_filter does not release")

  ngx.arg[2] = false
  handler:body_filter(conf)
  assert_equal(#t.enqueued, 0, "no release before eof")

  ngx.arg[2] = true
  handler:body_filter(conf)
  assert_equal(#t.enqueued, 1, "release enqueued at eof")
  assert_equal(t.order[1], "stop", "renewal stopped before the release")
  assert_equal(t.order[2], "enqueue", "release enqueued after stop")
  assert_true(ctx.wr_lease_renewal == nil, "renewal handle cleared")
  local entry = t.enqueued[1]
  assert_equal(entry.lease_id, "req-h#1", "the grant's own lease")
  assert_equal(entry.claim_id, "claim-req-h", "logical claim fence")
  assert_equal(entry.backend, backend, "backend identity")
  assert_equal(entry.give_up_at, 9020, "give up at the renewal's upper bound")
  assert_true(entry.slot_lifetime and entry.slot_lifetime > 0, "slot lifetime")

  handler:log(conf)
  assert_equal(#t.enqueued, 1, "log does not release twice")
end

-- Aborted path: body_filter never saw eof, log releases. Without a renewal
-- handle the lease was never renewed: it ends within lease_ttl (+1 s skew)
-- of now.
do
  local t = load_handler()
  local ctx = admitted_ctx("req-aborted")
  ctx.wr_lease_renewal = nil
  ngx.ctx = ctx
  t.handler:log(conf)
  assert_equal(#t.enqueued, 1, "log fallback releases")
  assert_equal(t.enqueued[1].give_up_at, 9000 + 30 + 1,
    "expiry without a renewal handle: now + lease_ttl + 1")
end

-- Review finding 4: an internal redirect replaces ngx.ctx after admission.
-- Body end and log still release the lease exactly once, with its claim
-- fence, and stop its renewal.
do
  local t = load_handler()
  local ctx = admitted_ctx("req-r")
  ngx.ctx = ctx
  ngx.var.request_id = "req-r"
  assert_true(t.registry.track(ctx), "admission tracked")

  ngx.ctx = {} -- internal redirect
  ngx.arg[2] = true
  t.handler:body_filter(conf)
  ngx.ctx = {} -- log runs with yet another table in this model
  t.handler:log(conf)

  assert_equal(#t.enqueued, 1, "released once after the redirect")
  assert_equal(t.enqueued[1].lease_id, "req-r#1", "the grant's own lease")
  assert_equal(t.enqueued[1].claim_id, "claim-req-r", "claim fence")
  assert_equal(#t.stopped, 1, "renewal stopped once")
  assert_equal(t.stopped[1].id, "handle-req-r", "the request's own renewal")
  assert_equal(t.registry.get("req-r"), nil, "registry entry removed")
end

-- No redirect: the registry entry is removed by the normal release.
do
  local t = load_handler()
  local ctx = admitted_ctx("req-n")
  ngx.ctx = ctx
  ngx.var.request_id = "req-n"
  t.registry.track(ctx)
  ngx.arg[2] = true
  t.handler:body_filter(conf)
  t.handler:log(conf)
  assert_equal(#t.enqueued, 1, "one release")
  assert_equal(t.registry.size(), 0, "registry empty after release")
end

-- Finding 7: a standalone route releases through the same queue, with its own
-- conf and backend, for both fail policies.
for _, policy in ipairs({ "fail_closed", "fail_open" }) do
  local t = load_handler()
  local standalone = { strategy = "redis", wait_mode = "polling",
    redis_mode = "standalone", fail_policy = policy, lease_ttl = 30 }
  local sa_backend = { route_key = "sa-" .. policy .. ":service" }
  local ctx = admitted_ctx("req-sa-" .. policy)
  ctx.backend = sa_backend
  ngx.ctx = ctx
  ngx.arg[2] = true
  t.handler:body_filter(standalone)
  t.handler:log(standalone)
  assert_equal(#t.enqueued, 1, "standalone release enqueued once: " .. policy)
  assert_equal(t.order[1], "stop", "renewal stopped first: " .. policy)
  assert_equal(t.enqueued[1].backend, sa_backend, "own backend: " .. policy)
  assert_equal(t.enqueued[1].route_key, sa_backend.route_key,
    "own route key: " .. policy)
  assert_equal(t.enqueued[1].conf, standalone, "standalone conf: " .. policy)
  assert_equal(t.enqueued[1].claim_id, "claim-req-sa-" .. policy,
    "claim fence: " .. policy)
end

-- Review (release-fix1) new 3: a subrequest shares its parent's $request_id
-- and may run the plugin's filters with a fresh ngx.ctx. It must never pick
-- up the parent's slot: no renewal stop, no release of the live parent.
do
  local t = load_handler()
  local parent = admitted_ctx("req-p")
  ngx.ctx = parent
  ngx.var.request_id = "req-p"
  assert_true(t.registry.track(parent, conf, 30), "parent tracked")

  ngx.is_subrequest = true
  ngx.ctx = {}
  ngx.arg[2] = true
  t.handler:body_filter(conf)
  t.handler:log(conf)
  assert_equal(#t.enqueued, 0, "subrequest does not release the parent")
  assert_equal(#t.stopped, 0, "subrequest does not stop the parent's renewal")

  ngx.is_subrequest = nil
  ngx.ctx = parent
  t.handler:log(conf)
  assert_equal(#t.enqueued, 1, "parent releases its own slot")
end

-- Review (release-fix1) new 4: after a redirect the release runs in another
-- location, possibly under another route's config; the lease is released
-- with the config of the route that admitted it.
do
  local t = load_handler()
  local own_conf = { strategy = "redis", redis_mode = "cluster", lease_ttl = 30 }
  local other_conf = { strategy = "redis", redis_mode = "standalone",
    lease_ttl = 60 }
  local ctx = admitted_ctx("req-c")
  ctx.wr_conf = own_conf
  ngx.ctx = ctx
  ngx.var.request_id = "req-c"
  assert_true(t.registry.track(ctx, own_conf, 30), "tracked")
  ngx.ctx = {} -- internal redirect into another route's location
  t.handler:log(other_conf)
  assert_equal(#t.enqueued, 1, "released once")
  assert_equal(t.enqueued[1].conf, own_conf, "released with its own config")
  assert_equal(t.enqueued[1].backend, backend, "with its own backend")
end

-- A redirect that never reaches the release path: its entry ends with the
-- lease's renewal (tests/release_identity_contract.lua T6), not by a sweep.
-- forget_grant ends only the grant it names.
do
  local t = load_handler()
  local orphan = admitted_ctx("req-o")
  assert_true(t.registry.track(orphan), "orphan tracked")
  assert_equal(t.registry.forget_grant("req-o", "req-o#2"), nil,
    "another grant's end leaves the entry")
  assert_equal(t.registry.get("req-o"), orphan, "still indexed")
  assert_equal(t.registry.forget_grant("req-o", "req-o#1"), orphan,
    "its own grant's end removes it")
  assert_equal(t.registry.size(), 0, "index empty")
end

io.stdout:write("release_path_contract: PASS\n")
