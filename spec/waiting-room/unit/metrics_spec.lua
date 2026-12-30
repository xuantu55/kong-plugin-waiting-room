-- The metrics.
local T = require "t"
local metrics = require "kong.plugins.waiting-room.metrics"
local it, eq = T.it, T.eq
local GAUGES = { "serving", "tail", "waiting", "sync_age_seconds", "recovering", "config_conflict", "enforce" }
local COUNTERS = { "issued_total", "admitted_total", "late_total", "expired_total", "would_wait_total", "recovery_windows_total", "passed_total" }
local WITH_REASON = { rejected_total = "queue,reason,role", would_reject_total = "queue,reason" }

local function fake()
  local p = { reg = {}, val = {}, LOCAL_STORAGE = true }
  local function make(kind) return function(_, name, help, labels, here)
    assert(type(help) == "string" and #help > 0, "help text of " .. name)
    if p.reg[name] then error("registered twice " .. name) end
    labels = labels or {}; p.reg[name] = kind .. ":" .. table.concat(labels, ",") .. (here and " in each worker" or "")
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
  local want = { waiting_room_dict_free_bytes = "gauge:", waiting_room_build_info = "gauge:version in each worker" }
  for _, n in ipairs(GAUGES) do want["waiting_room_" .. n] = "gauge:queue" end
  for _, n in ipairs(COUNTERS) do want["waiting_room_" .. n] = "counter:queue" end
  for n, labels in pairs(WITH_REASON) do want["waiting_room_" .. n] = "counter:" .. labels end
  eq(p.reg, want); eq(m:register(), true, "a second call registers nothing twice")
end)
it("T54 a worker tells which version it runs, also when no queue is there", function()
  local m, p = new(); m:register(); eq(p.val, { ["waiting_room_build_info/2.0.0-rc.1"] = 1 })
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
