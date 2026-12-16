-- Redis circuit breaker contract: closed / open / half-open, one probe per
-- Kong node (shared dict), scope = queue owner (route or capacity group).
--
-- Run from the plugin directory:
--   docker run --rm --entrypoint sh -v "$PWD:/work" -w /work kong:3.9.1 \
--     -lc 'luajit tests/redis_circuit_contract.lua'

local clock = 100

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

local function digest(value)
  value = tostring(value or "")
  local left = 17
  local right = 29
  for index = 1, #value do
    local byte = value:byte(index)
    left = (left * 131 + byte + index) % 0x1000000
    right = (right * 137 + byte * index) % 0x1000000
  end
  return string.format("%06x%06x%06x%06x", left, right,
    (left + right) % 0x1000000, (left * 3 + right) % 0x1000000)
end

local Dict = {}
Dict.__index = Dict

function Dict.new()
  return setmetatable({ values = {}, writes = 0 }, Dict)
end

function Dict:_entry(key)
  local entry = self.values[key]
  if entry and entry.expires_at and entry.expires_at <= clock then
    self.values[key] = nil
    return nil
  end
  return entry
end

function Dict:get(key)
  local entry = self:_entry(key)
  return entry and entry.value or nil
end

function Dict:set(key, value, exptime)
  self.writes = self.writes + 1
  self.values[key] = {
    value = value,
    expires_at = exptime and exptime > 0 and clock + exptime or nil,
  }
  return true
end

function Dict:add(key, value, exptime)
  if self:_entry(key) then return nil, "exists" end
  return self:set(key, value, exptime)
end

function Dict:incr(key, amount, initial, init_ttl)
  self.writes = self.writes + 1
  local entry = self:_entry(key)
  if not entry then
    if initial == nil then return nil, "not found" end
    self:set(key, initial, init_ttl)
    entry = self:_entry(key)
  end
  entry.value = entry.value + amount
  return entry.value
end

function Dict:delete(key)
  self.writes = self.writes + 1
  self.values[key] = nil
end

function Dict:count()
  local count = 0
  for key in pairs(self.values) do
    if self:_entry(key) then count = count + 1 end
  end
  return count
end

local dict = Dict.new()
local events = {}
local states = {}

_G.ngx = {
  null = {},
  now = function() return clock end,
  md5 = digest,
  worker = { pid = function() return 42 end },
  shared = { waiting_room_store = dict },
}

package.loaded["kong.plugins.waiting-room.metrics"] = {
  record_redis_circuit_event = function(route, service, endpoint, event)
    events[#events + 1] = { route = route, service = service,
      endpoint = endpoint, event = event }
  end,
  set_redis_circuit_open = function(route, service, endpoint, state)
    states[#states + 1] = { route = route, endpoint = endpoint, state = state }
  end,
}

package.path = "./?.lua;" .. package.path
package.loaded["kong.plugins.waiting-room.redis_identity"] =
  assert(loadfile("kong/plugins/waiting-room/redis_identity.lua"))()
local nest_redis_config = assert(loadfile("tests/support/nest_redis_config.lua"))()

local circuit = assert(loadfile("kong/plugins/waiting-room/redis_circuit.lua"))()

local passed = 0
local function test(name, fn)
  dict.values = {}
  dict.writes = 0
  events = {}
  states = {}
  clock = clock + 1000
  local ok, err = pcall(fn)
  if not ok then
    io.stderr:write("FAIL ", name, ": ", tostring(err), "\n")
    os.exit(1)
  end
  passed = passed + 1
end

local function cluster_conf(overrides)
  local conf = {
    strategy = "redis",
    redis_mode = "cluster",
    redis_password = "secret",
    redis_cluster_seeds = { { host = "10.0.0.1", port = 6379 } },
    redis_timeout = 2000,
    redis_circuit_breaker_enabled = true,
    redis_circuit_breaker_error_threshold = 5,
    redis_circuit_breaker_window = 10,
    redis_circuit_breaker_open_ttl = 2,
  }
  for key, value in pairs(overrides or {}) do conf[key] = value end
  return nest_redis_config(conf)
end

local LABELS = { route = "r1", service = "s1" }
local ROUTE = "route-1:service-1"

local function fail_n(conf, route, count, ...)
  -- default kind: shard_unavailable; an explicit nil stays nil (neutral)
  local kind = "shard_unavailable"
  if select("#", ...) > 0 then kind = ... end
  for _ = 1, count do
    local allowed, ticket = circuit.acquire(route, conf, LABELS)
    assert_true(allowed, "closed circuit allows")
    circuit.record_failure(route, conf, LABELS, ticket, kind)
  end
end

local function event_count(name)
  local count = 0
  for _, event in ipairs(events) do
    if event.event == name then count = count + 1 end
  end
  return count
end

test("API surface: no recovery hooks remain", function()
  for _, name in ipairs({ "acquire", "record_success", "record_failure",
      "record_error", "record_short_circuit", "is_open", "is_enabled",
      "endpoint_hash" }) do
    assert_equal(type(circuit[name]), "function", name)
  end
  for _, name in ipairs({ "recovery_options", "record_deferred" }) do
    assert_equal(circuit[name], nil, name .. " removed")
  end
  local source = assert(io.open("kong/plugins/waiting-room/redis_circuit.lua")):read("*a")
  for _, token in ipairs({ "recovery", "lineage", "anchor", "generation",
      "watch", "outage_class", "probe_worker" }) do
    assert_true(not source:find(token, 1, true), "no '" .. token .. "' in breaker")
  end
end)

test("disabled breaker always allows", function()
  local conf = cluster_conf({ redis_circuit_breaker_enabled = false })
  local allowed, ticket, state = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(allowed, true, "disabled allows")
  assert_equal(ticket, nil, "no ticket")
  assert_equal(state, "disabled", "disabled state")
  fail_n(conf, ROUTE, 10)
  assert_equal(dict:count(), 0, "disabled breaker writes nothing")
end)

test("healthy path: no shared-dict writes", function()
  local conf = cluster_conf()
  for _ = 1, 20 do
    local allowed, ticket, state = circuit.acquire(ROUTE, conf, LABELS)
    assert_equal(allowed, true, "allowed")
    assert_equal(state, "closed", "closed")
    circuit.record_success(ROUTE, conf, LABELS, ticket)
  end
  assert_equal(dict.writes, 0, "no writes while healthy")
end)

test("opens after threshold errors inside the window", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 4)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true, "4 errors keep it closed")
  fail_n(conf, ROUTE, 1)
  local allowed, ticket, state = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(allowed, false, "5th error opens")
  assert_equal(ticket, nil, "no ticket while open")
  assert_equal(state, "open", "open state")
  assert_equal(event_count("open"), 1, "one open event")
  assert_equal(circuit.is_open(ROUTE, conf, LABELS), true, "is_open")
end)

test("errors outside the window do not accumulate", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 4)
  clock = clock + 10.5
  fail_n(conf, ROUTE, 4)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true, "window expired")
end)

test("a success clears a partial error window", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 4)
  local _, ticket = circuit.acquire(ROUTE, conf, LABELS)
  circuit.record_success(ROUTE, conf, LABELS, ticket)
  fail_n(conf, ROUTE, 4)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true, "count restarted")
end)

test("open for open_ttl, then exactly one half-open probe per node", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  clock = clock + 1.9
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false, "still open at 1.9 s")
  clock = clock + 0.2
  local allowed, probe, state = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(allowed, true, "probe allowed after 2 s")
  assert_equal(state, "half_open_probe", "probe state")
  assert_true(type(probe) == "table", "probe ticket")
  local other, other_ticket, other_state = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(other, false, "second caller waits")
  assert_equal(other_ticket, nil, "no second ticket")
  assert_equal(other_state, "half_open_wait", "wait state")
  assert_equal(event_count("half_open_probe"), 1, "probe event")
end)

test("a probe elected after the circuit reopens drops the probe and stays open", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  clock = clock + 2.1
  local open_storage_key
  for key in pairs(dict.values) do
    if key:find(":open_until", 1, true) then
      open_storage_key = key
      break
    end
  end
  assert_true(open_storage_key ~= nil, "open key present")
  local real_add = dict.add
  dict.add = function(self, key, ...)
    dict.add = real_add
    dict:set(open_storage_key, clock + 5, 60)
    return real_add(self, key, ...)
  end
  local allowed, ticket, state = circuit.acquire(ROUTE, conf, LABELS)
  dict.add = real_add
  assert_equal(allowed, false, "not allowed through")
  assert_equal(ticket, nil, "no probe ticket")
  assert_equal(state, "open", "circuit is open again")
  local probe_left = false
  for key in pairs(dict.values) do
    if key:find(":probe", 1, true) and dict:get(key) then probe_left = true end
  end
  assert_true(not probe_left, "stale probe key removed")
end)

test("a probe elected on a stale open read becomes a closed ticket", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  clock = clock + 2.1
  -- Another worker's probe closes the circuit between this caller's read of
  -- the expired open key and its probe election.
  local real_add = dict.add
  dict.add = function(self, key, ...)
    dict.add = real_add
    local _, other = circuit.acquire(ROUTE, conf, LABELS)
    assert_true(other and other.kind == "probe", "other worker probes first")
    assert_true(circuit.record_success(ROUTE, conf, LABELS, other), "other probe closes")
    return real_add(self, key, ...)
  end
  local allowed, ticket, state = circuit.acquire(ROUTE, conf, LABELS)
  dict.add = real_add
  assert_equal(allowed, true, "allowed")
  assert_equal(state, "closed", "stale election reports closed")
  assert_equal(ticket.kind, "closed", "closed ticket, not a probe")
  local probe_left = false
  for key in pairs(dict.values) do
    if key:find(":probe", 1, true) and dict:get(key) then probe_left = true end
  end
  assert_true(not probe_left, "stale probe key removed")
  circuit.record_failure(ROUTE, conf, LABELS, ticket, "shard_unavailable")
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true,
    "one failure of the stale caller does not reopen a closed circuit")
  assert_equal(event_count("reopen"), 0, "no reopen")
end)

test("an open key that vanishes between the post-election reads is closed, not a probe", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  clock = clock + 2.1
  local open_storage_key
  for key in pairs(dict.values) do
    if key:find(":open_until", 1, true) then open_storage_key = key end
  end
  assert_true(open_storage_key ~= nil, "open key present")
  local real_add, real_get = dict.add, dict.get
  local armed = false
  dict.add = function(self, key, ...)
    dict.add = real_add
    armed = true
    return real_add(self, key, ...)
  end
  dict.get = function(self, key, ...)
    local value = real_get(self, key, ...)
    if armed and key == open_storage_key then
      -- first read after election sees the key; it expires right after
      armed = false
      dict:delete(open_storage_key)
    end
    return value
  end
  local allowed, ticket, state = circuit.acquire(ROUTE, conf, LABELS)
  dict.add, dict.get = real_add, real_get
  assert_equal(allowed, true, "allowed")
  assert_equal(state, "closed", "reports closed")
  assert_equal(ticket.kind, "closed", "closed ticket, not a probe")
  local probe_left = false
  for key in pairs(dict.values) do
    if key:find(":probe", 1, true) and dict:get(key) then probe_left = true end
  end
  assert_true(not probe_left, "probe lease released")
end)

test("successful probe closes; failed probe reopens for another open_ttl", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  clock = clock + 2.1
  local _, probe = circuit.acquire(ROUTE, conf, LABELS)
  circuit.record_failure(ROUTE, conf, LABELS, probe, "shard_unavailable")
  assert_equal(event_count("reopen"), 1, "reopen event")
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false, "open again")
  clock = clock + 1.9
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false, "full open_ttl again")
  clock = clock + 0.2
  local allowed, second_probe = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(allowed, true, "next probe")
  circuit.record_success(ROUTE, conf, LABELS, second_probe)
  assert_equal(event_count("close"), 1, "close event")
  local closed, ticket, state = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(closed, true, "closed after probe success")
  assert_equal(state, "closed", "closed state")
  circuit.record_success(ROUTE, conf, LABELS, ticket)
  fail_n(conf, ROUTE, 4)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true,
    "error window starts empty after close")
end)

test("an abandoned probe expires and another caller can probe", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  clock = clock + 2.1
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true, "probe elected")
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false, "others wait")
  clock = clock + circuit.probe_lease_seconds(conf) + 0.1
  local allowed, _, state = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(allowed, true, "lease expired, new probe")
  assert_equal(state, "half_open_probe", "probe state")
end)

test("probe lease covers the worst blocking time of one call", function()
  local conf = cluster_conf({ redis_timeout = 2000 })
  assert_true(circuit.probe_lease_seconds(conf) >= 10, "lease at least 10 s")
  local slow = cluster_conf({ redis_timeout = 60000 })
  assert_true(circuit.probe_lease_seconds(slow) > 60 * 4,
    "lease grows with redis_timeout")
end)

test("late results of stale tickets cannot close or extend the circuit", function()
  local conf = cluster_conf()
  local _, stale = circuit.acquire(ROUTE, conf, LABELS)
  fail_n(conf, ROUTE, 5)
  -- a closed ticket taken before the open succeeds late
  circuit.record_success(ROUTE, conf, LABELS, stale)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false,
    "closed-ticket success does not close an open circuit")
  -- a closed ticket failing late does not push retry_at out
  circuit.record_failure(ROUTE, conf, LABELS, stale, "shard_unavailable")
  clock = clock + 2.1
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true,
    "late failure did not extend the open interval")
  -- a probe ticket from an earlier half-open turn cannot close a newer one
  local old_probe = { kind = "probe", base = "forged", owner = "x" }
  circuit.record_success(ROUTE, conf, LABELS, old_probe)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false,
    "forged probe does not close")
end)

test("scope is the queue owner: route, or capacity group in cluster mode", function()
  local conf = cluster_conf()
  fail_n(conf, "route-a:svc", 5)
  assert_equal(circuit.acquire("route-a:svc", conf, LABELS), false, "route a open")
  assert_equal(circuit.acquire("route-b:svc", conf, LABELS), true,
    "another route on the same cluster is not blocked")

  local grouped = cluster_conf({ capacity_group = "checkout" })
  fail_n(grouped, "route-c:svc", 5)
  assert_equal(circuit.acquire("route-d:svc", grouped, LABELS), false,
    "routes of one capacity group share the owner circuit")
  local other_group = cluster_conf({ capacity_group = "search" })
  assert_equal(circuit.acquire("route-c:svc", other_group, LABELS), true,
    "another capacity group is independent")
end)

test("the circuit is separate per Redis endpoint and policy", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  local other_cluster = cluster_conf({
    redis_cluster_seeds = { { host = "10.9.9.9", port = 6379 } } })
  assert_equal(circuit.acquire(ROUTE, other_cluster, LABELS), true,
    "different seeds, different circuit")
  local other_policy = cluster_conf({ redis_circuit_breaker_open_ttl = 5 })
  assert_equal(circuit.acquire(ROUTE, other_policy, LABELS), true,
    "different policy, different circuit")
end)

test("cluster error kinds: shard failures count, route errors are success", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 3, "shard_unavailable")
  fail_n(conf, ROUTE, 2, "shard_write_unavailable")
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false,
    "write quorum failures count as breaker failures")

  clock = clock + 2.1
  local _, probe = circuit.acquire(ROUTE, conf, LABELS)
  circuit.record_failure(ROUTE, conf, LABELS, probe, "route_application")
  assert_equal(event_count("close"), 1,
    "a definite Redis reply proves the shard reachable and closes")
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true, "closed")
end)

test("cluster neutral failures neither count nor close", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 10, nil)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true,
    "untyped local failures never open a cluster circuit")
  fail_n(conf, ROUTE, 5, "shard_unavailable")
  clock = clock + 2.1
  local _, probe = circuit.acquire(ROUTE, conf, LABELS)
  circuit.record_failure(ROUTE, conf, LABELS, probe, nil)
  assert_equal(event_count("close"), 0, "neutral probe result does not close")
  local allowed, _, state = circuit.acquire(ROUTE, conf, LABELS)
  assert_equal(allowed, false, "neutral probe re-arms the open interval")
  assert_equal(state, "open", "open after neutral probe")
  clock = clock + 2.1
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true,
    "a new probe is elected after the interval")
end)

test("standalone: typed outcomes as on Cluster, scope stays the route", function()
  local conf = {
    strategy = "redis",
    redis_mode = "standalone",
    redis_host = "127.0.0.1",
    redis_port = 6379,
    redis_circuit_breaker_error_threshold = 2,
  }
  nest_redis_config(conf)
  fail_n(conf, ROUTE, 2, nil)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true,
    "untyped failures are neutral on standalone too (V7 types its errors)")
  fail_n(conf, ROUTE, 2, "route_application")
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true,
    "a definite reply proves Redis is reachable")
  fail_n(conf, ROUTE, 2, "shard_unavailable")
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), false, "standalone opens")
  assert_equal(circuit.acquire("other:route", conf, LABELS), true,
    "standalone is route scoped")
end)

test("record_error and record_success without a ticket are no-ops", function()
  local conf = cluster_conf()
  for _ = 1, 10 do circuit.record_error(ROUTE, conf, LABELS) end
  circuit.record_success(ROUTE, conf, LABELS)
  assert_equal(circuit.acquire(ROUTE, conf, LABELS), true, "no ticket, no change")
  assert_equal(dict:count(), 0, "nothing stored")
end)

test("short circuit and state metrics use the route labels", function()
  local conf = cluster_conf()
  fail_n(conf, ROUTE, 5)
  circuit.record_short_circuit(ROUTE, conf, LABELS)
  assert_equal(event_count("short_circuit"), 1, "short circuit event")
  local last = states[#states]
  assert_equal(last.state, 1, "open gauge")
  assert_equal(last.route, "r1", "route label")
  assert_equal(last.endpoint, circuit.endpoint_hash(conf), "endpoint label")
  assert_true(not last.endpoint:find("secret", 1, true), "no secret in label")
end)

test("missing shared dict disables the optimisation only", function()
  local saved = ngx.shared.waiting_room_store
  ngx.shared.waiting_room_store = nil
  local allowed, ticket, state = circuit.acquire(ROUTE, cluster_conf(), LABELS)
  ngx.shared.waiting_room_store = saved
  assert_equal(allowed, true, "allowed")
  assert_equal(ticket, nil, "no ticket")
  assert_equal(state, "unavailable", "unavailable")
end)

print("redis_circuit_contract: " .. passed .. " tests passed")
