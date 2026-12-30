-- The metrics.
local T = require "t"
local metrics = require "kong.plugins.waiting-room.metrics"
local it, eq = T.it, T.eq
local GAUGES = { "serving", "tail", "waiting", "sync_age_seconds", "recovering", "config_conflict", "enforce" }
local COUNTERS = { "issued_total", "admitted_total", "late_total", "expired_total", "would_wait_total", "recovery_windows_total", "passed_total" }
local WITH_REASON = { rejected_total = "queue,reason,role", would_reject_total = "queue,reason" }

local function fake()
  local p = { reg = {}, val = {} }
  p.dict = { get_keys = function() return {} end, safe_set = function(_, k, v) p.val[k] = v; return true end }
  local function make(kind) return function(_, name, help, labels)
    assert(type(help) == "string" and #help > 0, "help text of " .. name)
    if p.reg[name] then error("registered twice " .. name) end
    labels = labels or {}; p.reg[name] = kind .. ":" .. table.concat(labels, ",")
    local function key(l) l = l or {}; eq(#l, #labels, "labels of " .. name); return name .. "/" .. table.concat(l, ",") end
    return { set = function(_, v, l) assert(type(v) == "number", name); p.val[key(l)] = v end,
             inc = function(_, v, l) p.val[key(l)] = (p.val[key(l)] or 0) + v end, del = function(_, l) p.val[key(l)] = nil end }
  end end
  p.gauge, p.counter = make("gauge"), make("counter")
  return p
end
local function new() local p = fake(); return metrics.new(function() return p end, "2.0.0-rc.1"), p end
local function row(o)
  local r = { queue = "q", serving = 1000.75, tail = 5000, sync_age = 0.2, recovering = false, config_conflict = false, enforce = true }
  for k, v in pairs(o or {}) do if v == "none" then r[k] = nil else r[k] = v end end
  return r
end
local function gauges(p, queue) local o = {}; for _, g in ipairs(GAUGES) do o[g] = p.val["waiting_room_" .. g .. "/" .. queue] end; return o end

it("T8.1 exactly these metrics, with their labels", function()
  local m, p = new(); eq(m:register(), true)
  local want = { waiting_room_dict_free_bytes = "gauge:", waiting_room_build_info = "gauge:version" }
  for _, n in ipairs(GAUGES) do want["waiting_room_" .. n] = "gauge:queue" end
  for _, n in ipairs(COUNTERS) do want["waiting_room_" .. n] = "counter:queue" end
  for n, labels in pairs(WITH_REASON) do want["waiting_room_" .. n] = "counter:" .. labels end
  eq(p.reg, want); eq(m:register(), true, "a second call registers nothing twice")
end)
it("T54 a worker tells which version it runs, also when no queue is there", function()
  local m, p = new(); m:register(); eq(p.val, { ['waiting_room_build_info{version="2.0.0-rc.1"}'] = 1 })
end)
-- The library of Kong, on the shared dict that Kong gives it. Each call loads one more copy, which knows nothing of the others.
local LIB = "kong.plugins.prometheus.prometheus"
local function real()
  package.loaded.prometheus_resty_counter = require "resty.counter"
  package.loaded[LIB] = nil
  local p = require(LIB).init("prometheus_metrics", "kong_")
  p._counter = { sync = function() end, incr = function() end }       -- it makes this one only while a worker starts; no test here needs its counters
  return p
end
local function told(p)
  local out, o = {}, {}
  p:metric_data(function(text) out[#out + 1] = text end)
  for version, v in table.concat(out):gmatch('kong_waiting_room_build_info{version="([^"]*)"} (%S+)') do o[version] = v end
  return o
end
local function start(version) local p = real(); local m = metrics.new(function() return p end, version); m:register(); return m end
local function key(version) return 'waiting_room_build_info{version="' .. version .. '"}' end
it("T55 another plugin that serves the metrics from its own copy of the library tells the version too", function()
  ngx.shared.prometheus_metrics:flush_all()
  start("2.0.0-rc.1"); eq(told(real()), { ["2.0.0-rc.1"] = "1" })
end)
it("T55 a node that only counts passes tells its version too", function()
  ngx.shared.prometheus_metrics:flush_all()
  local p = real(); metrics.new(function() return p end, "2.0.0-rc.1"):count("q", "passed_total"); eq(told(real()), { ["2.0.0-rc.1"] = "1" })
end)
-- After a reload the workers of both versions live for a while. Each one tells only of itself, and what nobody tells any more goes away.
it("T55 a version lives for 30 s after a worker told it, and each worker tells its own every 10 s", function()
  local dict = ngx.shared.prometheus_metrics; dict:flush_all()
  local every, timers = ngx.timer.every, {}
  ngx.timer.every = function(...) timers[#timers + 1] = { ... }; return true end
  local ok, err = pcall(function()
    local old, new = start("2.0.0-rc.1"), start("2.0.0-rc.2")
    eq(told(real()), { ["2.0.0-rc.1"] = "1", ["2.0.0-rc.2"] = "1" }, "right after the reload")
    eq({ old:start(), new:start(), #timers, timers[1][1], timers[2][1] }, { true, true, 2, 10, 10 })
    for i, version in ipairs({ "2.0.0-rc.1", "2.0.0-rc.2" }) do
      local ttl = dict:ttl(key(version)); eq(ttl > 25 and ttl <= 30, true, "it lives for " .. ttl)
      dict:delete(key(version)); timers[i][2](true); eq(dict:get(key(version)), nil, "a worker that leaves tells nothing")
    end
    timers[2][2](false); eq(told(real()), { ["2.0.0-rc.2"] = "1" }, "only the new one is there to tell")
    local ttl = dict:ttl(key("2.0.0-rc.2")); eq(ttl > 25 and ttl <= 30, true, "and again for " .. ttl)
  end)
  ngx.timer.every = every
  assert(ok, err)
end)
it("T55 no timer: the caller hears it", function()
  local every = ngx.timer.every; ngx.timer.every = function() return nil, "too many" end
  local got = { pcall(function() return start("2.0.0-rc.1"):start() end) }
  ngx.timer.every = every; eq(got, { true, nil, "too many" })
end)
-- Fills the dict with keys as long as the one of the version. Kong logs that it is full, and so do all other plugins.
local function fill(dict)
  local n = 0
  while dict:safe_set(('waiting_room_filler_of_x{version="%06d"}'):format(n), 1) do n = n + 1 end
  eq(n > 1000, true, "the dict is full after many keys, not " .. n)
end
it("T55 a dict that fills up later does not cost the version: it is written over in its place", function()
  local dict = ngx.shared.prometheus_metrics; dict:flush_all(); dict:flush_expired()
  local m = start("2.0.0-rc.1"); fill(dict)
  dict:expire(key("2.0.0-rc.1"), 5); m:tell_version()
  local ttl = dict:ttl(key("2.0.0-rc.1")); eq(ttl > 25 and ttl <= 30, true, "it lives for " .. ttl); eq(told(real()), { ["2.0.0-rc.1"] = "1" })
  dict:flush_all(); dict:flush_expired()
end)
it("T55 a full dict: a version that was never in it comes when there is room", function()
  local dict = ngx.shared.prometheus_metrics; dict:flush_all(); dict:flush_expired()
  fill(dict)
  local m = start("2.0.0-rc.1"); eq(told(real()), {})
  dict:delete('waiting_room_filler_of_x{version="000007"}')
  m:tell_version(); eq(told(real()), { ["2.0.0-rc.1"] = "1" })
  dict:flush_all(); dict:flush_expired()
end)
it("T8.1 the gauges of a queue", function()
  local m, p = new(); m:push({ row(), row({ queue = "r", recovering = true, config_conflict = true, enforce = false, serving = 0, tail = 0 }) }, 12345)
  eq(gauges(p, "q"), { serving = 1000.75, tail = 5000, waiting = 4000, sync_age_seconds = 0.2, recovering = 0, config_conflict = 0, enforce = 1 })
  eq(gauges(p, "r"), { serving = 0, tail = 0, waiting = 0, sync_age_seconds = 0.2, recovering = 1, config_conflict = 1, enforce = 0 })
  eq(p.val["waiting_room_dict_free_bytes/"], 12345)
end)
it("T8.1 waiting is never negative: serving may run ahead of tail", function()
  local m, p = new(); m:push({ row({ serving = 5001.5 }) }, 1); eq(gauges(p, "q").waiting, 0)
end)
it("T8.1 no answer from Redis yet: no age, instead of a wrong one", function()
  local m, p = new(); m:push({ row({ sync_age = "none" }) }, 1); eq(gauges(p, "q").sync_age_seconds, nil); eq(gauges(p, "q").tail, 5000)
  m:push({ row({ sync_age = 3 }) }, 1); eq(gauges(p, "q").sync_age_seconds, 3)
  m:push({ row({ sync_age = "none" }) }, 1); eq(gauges(p, "q").sync_age_seconds, nil, "the old age is removed")
end)
it("T8.1 a queue that left the config loses its gauges, the others stay", function()
  local m, p = new(); m:push({ row(), row({ queue = "r" }) }, 1); m:push({ row({ queue = "r" }) }, 1)
  eq(gauges(p, "q"), {}); eq(gauges(p, "r").tail, 5000); m:push({}, 1); eq(gauges(p, "r"), {})
  m:push({ row() }, 1); eq(gauges(p, "q").tail, 5000, "it may come back")
end)
it("T8.1 the counters: by 1 or by a number, with a reason and a role where there is one", function()
  local m, p = new(); m:count("q", "issued_total", 7); m:count("q", "issued_total"); eq(p.val["waiting_room_issued_total/q"], 8)
  m:count("q", "rejected_total", 1, "identity_missing", "pass_check"); m:count("q", "rejected_total", nil, "identity_missing", "pass_check")
  m:count("q", "rejected_total", 1, "identity_missing", "queue_endpoint")
  eq(p.val["waiting_room_rejected_total/q,identity_missing,pass_check"], 2); eq(p.val["waiting_room_rejected_total/q,identity_missing,queue_endpoint"], 1)
  m:count("q", "would_reject_total", 1, "pass_missing"); eq(p.val["waiting_room_would_reject_total/q,pass_missing"], 1)
  for _, n in ipairs(COUNTERS) do m:count("z", n); eq(p.val["waiting_room_" .. n .. "/z"], 1, n) end
end)
it("T8.1 the counters of a queue start at 0, so that the first event is a rise", function()
  local m, p = new(); m:count("q", "issued_total", 7); m:push({ row(), row({ queue = "r" }) }, 1); m:push({ row(), row({ queue = "r" }) }, 1)
  for _, n in ipairs(COUNTERS) do
    eq(p.val["waiting_room_" .. n .. "/q"], n == "issued_total" and 7 or 0, n); eq(p.val["waiting_room_" .. n .. "/r"], 0, n)
  end
end)
it("T8.1 a counter that does not exist is an error, not a lost count", function()
  local m = new(); eq(pcall(m.count, m, "q", "issued"), false)
end)
it("T8.1 no prometheus, or one that fails to load: no error, and not ready", function()
  for _, get in ipairs({ function() end, function() error("not ready") end }) do
    local m = metrics.new(get); eq(m:register(), false); m:count("q", "issued_total"); m:push({ row() }, 1)
  end
end)
it("T8.1 a prometheus that starts later is still found by each of the three calls", function()
  for name, call in pairs({ register = function(m) m:register() end, count = function(m) m:count("q", "issued_total") end, push = function(m) m:push({ row() }, 1) end }) do
    local p, up = fake(), false
    local m = metrics.new(function() if not up then error("not ready") end; return p end, "2.0.0-rc.1")
    call(m); eq(p.reg, {}, name); up = true; call(m); eq(p.reg.waiting_room_tail, "gauge:queue", name)
  end
end)
it("T8.1 a queue removed while prometheus was not there yet leaves nothing behind", function()
  local p, up = fake(), true
  local m = metrics.new(function() return up and p or nil end, "2.0.0-rc.1"); m:push({ row() }, 1); up = false; m:push({}, 1); up = true; m:push({}, 1)
  eq(gauges(p, "q"), {})
end)
T.done()
