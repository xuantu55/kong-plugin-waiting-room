-- The beat of a node: one worker calls the script for every queue each 0.25 s, and tells the metrics what it sees.
local T = require "t"
local it, eq, near = T.it, T.eq, T.near
local sync = require "kong.plugins.waiting-room.sync"
local locks, dict = ngx.shared.kong_locks, ngx.shared.kong_waiting_room
local KEY, GEN = "waiting-room:sync", ("A"):rep(22)
local function queue(name, over) local q = { id = ("%012x"):format(#name * 256 + name:byte(-1)), name = name, conflict = false }; for k, v in pairs(over or {}) do q[k] = v end; return q end
local function ok(conflict) return { GEN, 1, 0, 0, 0, 0, 0, conflict or 0, 0, 0 } end

local function rig(over)
  over = over or {}; locks:flush_all(); ngx.update_time()
  local r = { calls = {}, pushes = {}, counts = {}, logs = {}, now = 1000, list = { queue("a") }, views = {}, registered = 0, ready = true }
  local opts = {
    locks = locks, dict = dict, queues = function() return r.list end, clock = function() return r.now end,
    log = function(...) local t = { ... }; for i = 1, #t do t[i] = tostring(t[i]) end; r.logs[#r.logs + 1] = table.concat(t) end,
    call = function(q, take)       -- the real one notes a conflict too
      r.calls[#r.calls + 1] = q.name; eq(take, 0); local rep, err = ok(), nil; if r.answer then rep, err = r.answer(q) end
      if rep and rep[8] == 1 then sync.note(locks, q, r.now) end; return rep, err
    end,
    state = { get = function(_, q) return r.views[q.name] or { serving = 0, tail = 0, recovering = false, redis_ok = true, can_take = true, age = 0.1 } end },
    metrics = { register = function() r.registered = r.registered + 1; return r.ready end,
      push = function(_, rows, free) r.pushes[#r.pushes + 1] = { rows = rows, free = free } end,
      count = function(_, name, what, by) r.counts[#r.counts + 1] = name .. " " .. what .. " " .. (by or 1) end },
  }
  for k, v in pairs(over) do opts[k] = v end
  r.Y = sync.new(opts); function r.other() return sync.new(opts) end       -- the sync of another worker
  function r.row(name) for _, row in ipairs(r.pushes[#r.pushes].rows) do if row.queue == name then return row end end end
  return r
end
-- One beat; the calls that end at once have ended when it returns: each goes 1 ms later, in a timer.
local function beat(r, premature) r.Y:tick(premature or false); ngx.sleep(0.005) end
local function as(pid, fn) local real = ngx.worker.pid; ngx.worker.pid = function() return pid end; local good, err = pcall(fn); ngx.worker.pid = real; assert(good, err) end

it("T9.6 start: a beat of 0.25 s for ever and a timer of nginx that hears of the exit, or the reason why not", function()
  local real, native, got = ngx.timer.every, _G.native_timer_every, {}; local r = rig(); local left = 0; r.Y.leave = function() left = left + 1 end
  local function good(kind) return function(s, fn, ...) got[kind] = { s, fn, ... }; return 1 end end
  local function bad() return nil, "no timers left" end
  ngx.timer.every, _G.native_timer_every = good("kong"), good("nginx"); local a = r.Y:start()
  ngx.timer.every = bad; local b, err = r.Y:start(); ngx.timer.every, _G.native_timer_every = good("kong"), bad; local c, err2 = r.Y:start()
  _G.native_timer_every = nil; local n = 0; ngx.timer.every = function() n = n + 1; return 1 end; local d = r.Y:start(); ngx.timer.every, _G.native_timer_every = real, native
  eq({ a, d, n }, { true, true, 2 }); eq({ b, c }, {}); for _, e in ipairs({ err, err2 }) do assert(e:find("no timers left", 1, true)) end; eq(#r.calls, 0)
  eq(got.kong[1], 0.25); got.kong[2](false); ngx.sleep(0.005); eq(#r.calls, 1, "the function of the timer is a beat")
  got.nginx[2](false); eq(left, 0); got.nginx[2](true); eq(left, 1); got.kong[2](true); ngx.sleep(0.001); eq({ left, #r.calls }, { 2, 1 }, "either timer tells of the exit")
end)
it("a call leaves nothing behind: Kong runs the beat in a thread of 2000 runs, and a thread that nobody waits for stays as long as that one", function()
  local r = rig(); local kept = setmetatable({}, { __mode = "k" }); r.answer = function() kept[coroutine.running()] = true; return ok() end
  as(1, function() for _ = 1, 50 do beat(r) end end); eq(#r.calls, 50); collectgarbage(); collectgarbage()
  local n = 0; for _ in pairs(kept) do n = n + 1 end; assert(n <= 2, n .. " of 50 calls are still there")
end)
it("a call goes in a timer of nginx, not in one of Kong; without a timer, and in a worker that exits, it goes at once", function()
  local r = rig(); local native, real, got = _G.native_timer_at, ngx.timer.at, {}
  _G.native_timer_at = function(s, fn) got[#got + 1] = { s, fn }; return 1 end; ngx.timer.at = function() error("a timer of Kong") end
  local good, err = pcall(function()
    as(1, function() beat(r) end); eq({ #got, #r.calls }, { 1, 0 }); eq(got[1][1] > 0 and got[1][1] <= 0.001, true, "soon, and never 0"); eq(r.Y.flying[r.list[1].id], nil); got[1][2](true); eq(#r.calls, 1, "also when the worker exits meanwhile"); eq(r.Y.flying[r.list[1].id], 0)
    _G.native_timer_at = function() return nil, "too many pending timers" end; as(1, function() beat(r) end); eq(#r.calls, 2, "no timer left")
    _G.native_timer_at = function() error("no new timer in a worker that exits") end; r.Y.leaving = true; as(1, function() r.Y:step() end); eq(#r.calls, 3)
  end); _G.native_timer_at, ngx.timer.at = native, real; assert(good, err)
end)
it("a queue with seven calls in flight gets no thread and no timer more", function()
  local r = rig(); r.Y.flying[r.list[1].id] = 7; local native, spawn, n = _G.native_timer_at, ngx.thread.spawn, 0
  local function no() n = n + 1; return nil end; _G.native_timer_at, ngx.thread.spawn = no, no
  local good, err = pcall(r.Y.fly, r.Y, r.list[1]); _G.native_timer_at, ngx.thread.spawn = native, spawn; assert(good, err); eq({ n, #r.calls }, { 0, 0 })
end)
it("nginx takes a timer and then drops it, as when too many run: the queue is called again as soon as timers run", function()
  local r = rig(); local native = _G.native_timer_at; _G.native_timer_at = function() return 1 end
  local good, err = pcall(function() as(1, function() for _ = 1, 20 do beat(r) end end) end); _G.native_timer_at = native; assert(good, err)
  eq(#r.calls, 0); as(1, function() beat(r) end); eq(#r.calls, 1)
end)
it("T9.6 one worker calls for every queue, busy or not; the others do not", function()
  local r = rig(); r.list = { queue("a"), queue("bb") }
  for _ = 1, 3 do for pid = 1, 4 do as(pid, function() beat(r) end) end end
  table.sort(r.calls); eq(r.calls, { "a", "a", "a", "bb", "bb", "bb" }); eq(#r.pushes, 3, "only the holder tells the metrics")
end)
it("T9.6 the lock lives 0.75 s and each beat makes it live on", function()
  local r = rig()
  local function lives()     -- 0.75 s from some moment in the beat: a slow machine takes its time off, and no more than that
    ngx.update_time(); local from = ngx.now(); as(1, function() beat(r) end); ngx.update_time(); local left = locks:ttl(KEY); local took = ngx.now() - from
    assert(left <= 0.751 and left >= 0.749 - took, ("lives %.3f s after %.3f s"):format(left, took))
  end
  lives(); eq(tostring(locks:get(KEY)), "1"); ngx.sleep(0.4)
  lives(); ngx.sleep(0.5); as(2, function() beat(r) end); eq(tostring(locks:get(KEY)), "1", "1 still holds it")
end)
it("T9.6 the holder is gone: another worker takes over when the lock ends", function()
  local r = rig(); as(1, function() beat(r) end); ngx.sleep(0.6); as(2, function() beat(r) end); eq(tostring(locks:get(KEY)), "1")
  ngx.sleep(0.2); as(2, function() beat(r) end); eq(tostring(locks:get(KEY)), "2"); local n = #r.calls; as(1, function() beat(r) end); eq(#r.calls, n, "the old holder comes back and is no holder")
end)
local A, B = queue("a"), queue("bb")
local function said(q) return "waiting-room:answer:" .. q.id end
local function answered(r, Y) for _, q in ipairs(r.list) do Y.answered[q.id] = true end end
-- Runs `leave` of pid 1. The clock is the one of the test, so a turn of the loop costs 0.25 s of real time. In `during`, do not sleep inside `as`.
local function leaving(r, during)
  local real, one, two, over, co = ngx.worker.pid, r.Y, r.other(), false, nil
  ngx.worker.pid = function() return coroutine.running() == co and 1 or real() end
  local th = ngx.thread.spawn(function() co = coroutine.running(); one:leave(); over = true end)
  local good, err = pcall(during, two, function() return over end); r.now = r.now + 100; ngx.sleep(0.3)
  if not over then ngx.thread.kill(th) end; ngx.worker.pid = real; assert(good, err); assert(over, "does not end")
end
it("K3 the holder leaves: it goes on with the lock for 5 s, whoever else can call, and then gives it back", function()
  local r = rig(); as(1, function() beat(r) end); leaving(r, function(two, over)
    ngx.sleep(0.6); eq(over(), false); eq(#r.calls, 4, "goes on, a call each 0.25 s"); answered(r, two); r.now = 1004.9; as(2, function() two:tick(false) end); ngx.sleep(0.3)
    eq(over(), false); near(locks:ttl(KEY), 0.6, 0.15); eq(tostring(locks:get(KEY)), "1"); r.now = 1005; ngx.sleep(0.3); eq(over(), true); eq(locks:get(KEY), nil); locks:delete(said(A))
    local n = #r.calls; as(1, function() r.Y:tick(false) end); ngx.sleep(0.001); eq(#r.calls, n, "it is no worker any more"); eq(locks:get(KEY), nil)
  end)
end)
it("K3 the holder leaves: it calls the queues it has now", function()
  local r = rig(); r.list = {}; as(1, function() beat(r) end); r.list = { B }; leaving(r, function()
    ngx.sleep(0.01); eq(r.calls, { "bb" }); r.list = { A }; ngx.sleep(0.3); eq(r.calls, { "bb", "a" })
  end)
end)
it("K3 two reloads, one after the other: a worker that could call, and then exits without the queue, relieves nobody", function()
  local r = rig(); as(1, function() beat(r) end); leaving(r, function(two, over)
    answered(r, two); r.now = 1000.4; as(2, function() two:tick(false) end); two.queues = function() return {} end; r.now = 1003; ngx.sleep(0.3)
    eq(over(), false); local n = #r.calls; ngx.sleep(0.5); assert(#r.calls >= n + 1, "still calls")
  end)
end)
it("K3 a worker without the lock that leaves goes on too, takes the lock when it is free, and lets the lock of another be", function()
  local r = rig(); answered(r, r.Y); locks:set(KEY, 99); locks:set(said(A), true); leaving(r, function(_, over)
    ngx.sleep(0.6); eq(over(), false); eq(#r.calls, 0, "the queue answers another worker"); r.now = 1004.9; ngx.sleep(0.3); eq(over(), false, "the whole 5 s"); eq(locks:get(KEY), 99); locks:delete(KEY); ngx.sleep(0.3); eq(over(), false)
    assert(#r.calls >= 1, "takes over"); eq(tostring(locks:get(KEY)), "1"); locks:set(KEY, 99); r.now = 1005; ngx.sleep(0.3); eq(over(), true); eq(locks:get(KEY), 99)
  end)
end)
it("K3 a worker that leaves before its first answer asks on, and calls while a silent worker has the lock", function()
  local r = rig(); local bad = true; r.answer = function() if bad then return nil, "timeout" end; return ok() end; locks:set(KEY, 99); leaving(r, function(_, over)
    ngx.sleep(0.3); assert(#r.calls >= 2, "asks on"); eq(locks:get(said(A)), nil); bad = false; ngx.sleep(0.3); eq(locks:get(said(A)), true);
    local n = #r.calls; ngx.sleep(1.6); local more = #r.calls - n; assert(more >= 2 and more <= 4, "a call when nobody had an answer for 0.5 s, not " .. more); eq(over(), false)
  end)
end)
it("K3 the timer of Kong and the one of nginx both tell of the exit: `leave` runs once", function()
  local r = rig(); leaving(r, function(_, over)
    ngx.sleep(0.01); eq(#r.calls, 1); local ended = 0; local ths = {}
    for i, fn in ipairs({ function() r.Y:tick(true) end, function() r.Y:tick(false) end, function() r.Y:leave() end }) do ths[i] = ngx.thread.spawn(function() fn(); ended = ended + 1 end) end
    ngx.sleep(0.01); for _, th in ipairs(ths) do ngx.thread.kill(th) end; eq(ended, 3, "nothing to wait for"); eq(#r.calls, 1); eq(over(), false)
  end)
end)
it("K3 a worker without the lock calls each queue that has not answered it yet, one call at a time", function()
  local r = rig(); r.list = { A, B }; locks:set(KEY, 99); locks:set(said(A), true); locks:set(said(B), true); local says, gate = {}, require("ngx.semaphore").new(0)
  r.answer = function(q) if q.name == "a" then return ok() end; if says.wait then gate:wait(5) end; if says.good then return ok() end; return nil, "timeout" end
  local function names() local s = table.concat(r.calls, " "); r.calls = {}; return s end
  beat(r); eq(names(), "a bb"); beat(r); eq(names(), "bb")
  says = { wait = true, good = true }; beat(r); beat(r); eq(names(), "bb", "not a second one while it waits"); gate:post(1); ngx.sleep(0.001)
  r.now = 1001; beat(r); eq(names(), ""); eq(#r.pushes, 0)
end)
it("K3 the holder is silent for one queue: another worker calls that one, and only when nobody had an answer for 0.5 s", function()
  local r = rig(); r.list = { A, B }; answered(r, r.Y); locks:set(KEY, 99); locks:set(said(A), true); beat(r); eq(r.calls, { "bb" })
  near(locks:ttl(said(B)), 0.5, 0.05); beat(r); eq(#r.calls, 1); ngx.sleep(0.4); beat(r); eq(#r.calls, 1); ngx.sleep(0.15); beat(r); eq(r.calls, { "bb", "bb" })
  r.answer = function() return nil, "timeout" end; ngx.sleep(0.55); beat(r); beat(r); eq(#r.calls, 4, "an error is no answer"); eq(locks:get(said(B)), nil)
end)
it("K3 what the holder hears counts for all: the others are quiet", function()
  local r = rig(); local two = r.other(); answered(r, two); as(1, function() beat(r) end); as(2, function() two:tick(false) end); eq(#r.calls, 1); eq(locks:get(said(A)), true)
end)
it("K3 a call that raises is no answer", function()
  local r = rig(); r.answer = function() error("boom") end; for _ = 1, 3 do beat(r) end; eq(#r.calls, 3); eq(locks:get(said(A)), nil)
end)
it("T9.7 a beat does not wait for the call before; seven calls of a queue at most", function()
  local r = rig(); local gate, open = require("ngx.semaphore").new(0), 0
  r.list = { queue("a"), queue("bb") }; r.answer = function(q) if q.name == "a" then open = open + 1; gate:wait(5); open = open - 1; return nil, "timeout" end; return ok() end
  for _ = 1, 12 do beat(r) end; eq(open, 7); local b = 0; for _, n in ipairs(r.calls) do if n == "bb" then b = b + 1 end end; eq(b, 12, "the other queue goes on")
  gate:post(1); ngx.sleep(0.01); eq(open, 6); beat(r); eq(open, 7); gate:post(7); ngx.sleep(0.01); eq(open, 0)
end)
it("T9.7 a call that raises frees its place and does no harm to the others", function()
  local r = rig(); r.list = { queue("a"), queue("bb") }; r.answer = function(q) if q.name == "a" then error("boom") end; return ok() end
  for _ = 1, 20 do beat(r) end; eq(#r.calls, 40)
end)
it("T9.7 metrics that raise do not stop the calls", function()
  local r = rig({ metrics = { register = function() error("x") end, push = function() error("y") end, count = function() error("z") end } })
  for _ = 1, 3 do pcall(beat, r) end; eq(#r.calls, 3)
end)
it("T9.7 a queue whose memory cannot be read is still called, and the others keep their row", function()
  local r = rig({ state = { get = function(_, q) if q.name == "a" then error("boom") end; return { serving = 1, tail = 2, recovering = false, age = 0 } end } })
  r.list = { queue("a"), queue("bb") }; beat(r); beat(r); eq(r.calls, { "a", "bb", "a", "bb" }); eq(#r.pushes[2].rows, 1); eq(r.row("bb").tail, 2)
end)
it("T9.8 a queue that leaves the config is not called any more; a new one is called at the next beat", function()
  local r = rig(); beat(r); r.list = { queue("bb") }; beat(r); eq(r.calls, { "a", "bb" }); r.list = {}; beat(r); eq(#r.calls, 2); eq(#r.pushes[3].rows, 0, "the metrics hear that it left")
end)
it("T9.10 the config of the beat is the one that is sent", function()
  local r, rates = rig(), {}; r.answer = function(q) rates[#rates + 1] = q.admit_rate; return ok() end
  r.list = { queue("a", { admit_rate = 50 }) }; beat(r); r.list = { queue("a", { admit_rate = 0 }) }; beat(r); eq(rates, { 50, 0 })
end)
it("T9.6 every worker asks for the metrics until they are there, and then stops", function()
  local r = rig(); r.ready = false; as(1, function() beat(r) end); eq(r.registered, 1)
  local s = rig(); s.ready = false; locks:set(KEY, 99); beat(s); beat(s); eq(s.registered, 2, "no holder, asks too"); s.ready = true; beat(s); beat(s); eq(s.registered, 3)
end)
it("T9.6 what the metrics are told", function()
  local r = rig(); r.list = { queue("a", { enforce = true }) }; r.views.a = { serving = 5, tail = 9, recovering = true, age = 0.4 }; beat(r); local p = r.pushes[1]
  eq(p.rows, { { queue = "a", serving = 5, tail = 9, sync_age = 0.4, recovering = true, config_conflict = false, enforce = true } }); near(p.free, dict:free_space(), 65536)
end)
it("T9.6 no reply yet: the age counts from when the queue was first seen", function()
  local r = rig(); local none = { serving = 0, tail = 0, recovering = true }; r.views.a = none; beat(r); eq(r.row("a").sync_age, 0); r.now = 1007.5; beat(r); eq(r.row("a").sync_age, 7.5)
  r.list = {}; beat(r); r.now = 1100; r.list = { queue("a") }; beat(r); eq(r.row("a").sync_age, 0, "it left and came back")
end)
it("T9.6 a recovery is counted once, when it starts", function()
  local r = rig(); local function see(v) r.views.a = { serving = 0, tail = 0, recovering = v, age = 0 }; beat(r) end
  see(true); see(false); see(false); eq(#r.counts, 0, "a new queue starts in recovery"); see(true); see(true); eq(r.counts, { "a recovery_windows_total 1" }); see(false); see(true); eq(#r.counts, 2)
end)
it("T9.6 a new holder has seen no change yet; what its own first call brings is one", function()
  local r = rig(); r.views.a = { serving = 0, tail = 0, recovering = false, age = 1.6 }
  r.answer = function() r.views.a = { serving = 0, tail = 0, recovering = true, age = 0 }; return ok() end; beat(r); beat(r); eq(#r.counts, 1)
end)
it("T9.6 a worker that lost the lock and gets it back: what changed meanwhile was counted by the other holder", function()
  local r = rig(); local function see(v) r.views.a = { serving = 0, tail = 0, recovering = v, age = 0 }; beat(r) end
  see(false); locks:set(KEY, 99); see(false); locks:delete(KEY); see(true); eq(#r.counts, 0)
end)
it("T9.9 plugins of this node disagree: the flag is up at once", function()
  local r = rig(); r.list = { queue("a", { conflict = true }) }; beat(r); eq(r.row("a").config_conflict, true)
end)
it("T9.9 nodes disagree: the flag stays for 30 s after the last reply that said so", function()
  local r, said = rig(), 1; r.answer = function() return ok(said) end; beat(r); beat(r); eq(r.row("a").config_conflict, true); said = 0
  r.now = 1030.9; beat(r); eq(r.row("a").config_conflict, true); r.now = 1031; beat(r); eq(r.row("a").config_conflict, false); eq(#r.logs, 0)
end)
it("T9.9 more than 60 s: one line in the log for the whole time, and one more for the next time", function()
  local r, said = rig(), 1; r.answer = function() return ok(said) end
  local function go(from, to) for t = from, to, 5 do r.now = t; said = t % 20 == 0 and 1 or 0; beat(r); beat(r) end end    -- one reply in four says so
  go(1000, 1060); eq(#r.logs, 0, "60 s is not more than 60 s"); go(1065, 1500); eq(#r.logs, 1); assert(r.logs[1]:find("a", 1, true))
  said = 0; r.now = 1600; beat(r)
  for _, k in ipairs(locks:get_keys(0)) do if k:find("conflict", 1, true) then locks:delete(k) end end       -- 200 s later all the marks have ended
  go(1700, 1760); eq(#r.logs, 1); go(1765, 1800); eq(#r.logs, 2)
end)
it("T9.9 plugins of this node that disagree for more than 60 s are logged once too", function()
  local r = rig(); r.list = { queue("a", { conflict = true }) }; for t = 1000, 1200, 5 do r.now = t; beat(r) end; eq(#r.logs, 1)
end)
it("T9.9 a short disagreement is not logged, however long the flag stays", function()
  local r, said = rig(), 1; r.answer = function() return ok(said) end; beat(r); r.now = 1050; said = 0; beat(r); r.now = 1070; beat(r); said = 1; beat(r); beat(r); eq(#r.logs, 0)
end)
it("T9.9 two workers at the second disagreement, whatever the step at which one cuts in: one line for each", function()
  for step = 1, 260 do
    local r = rig(); local q = queue("a"); r.list = { q }; for _, t in ipairs({ 1000, 1020, 1040, 1062 }) do sync.note(locks, q, t) end; r.now = 1062; beat(r); eq(#r.logs, 1)
    for _, t in ipairs({ 1100, 1120, 1140, 1162 }) do sync.note(locks, q, t) end
    local one, two, n = r.other(), r.other(), 0
    one.locks = setmetatable({}, { __index = function(_, name) return function(_, ...)
      n = n + 1; if n == step then two:conflict(q, 1162) end; return locks[name](locks, ...)
    end end })
    one:conflict(q, 1162); one:conflict(q, 1162.2); two:conflict(q, 1162.4); eq(#r.logs, 2, "cut in at step " .. step)
  end
end)
it("T9.9 three disagreements, one soon after the other: three lines, and who told a later one is known as long as its signs", function()
  local r = rig(); local q = queue("a"); r.list = { q }
  for i, from in ipairs({ 1000, 1093, 1186 }) do for t = from, from + 62, 2 do r.now = t; sync.note(locks, q, t); beat(r) end; eq(#r.logs, i) end
  local n = 0; for _, k in ipairs(locks:get_keys(0)) do if k:find("after", 1, true) then n = n + 1; assert(locks:ttl(k) > 121) end end; eq(n, 3)
end)
-- A dict that ends its keys by the clock of the test.
local function timed_dict(r)
  local d, ends = {}, {}
  local function live(k) if ends[k] and ends[k] <= r.now then d[k], ends[k] = nil, nil end; return d[k] end
  local function put(k, v, ttl) d[k], ends[k] = v, ttl and r.now + ttl or nil; return true end
  return { get = function(_, k) return live(k) end, set = function(_, k, v, ttl) return put(k, v, ttl) end,
    add = function(_, k, v, ttl) if live(k) ~= nil then return false, "exists" end; return put(k, v, ttl) end }
end
it("T9.9 a holder that stops for as long as its lock lives, at any step: one line for each disagreement, also when marks end meanwhile", function()
  -- quiet: from then until `from` nobody looks, so the first claim is made by the one that stops
  for _, case in ipairs({ { 1061 }, { 1092 }, { 1109 }, { 1170 }, { 1186 }, { 1234 }, { 1295 }, { 1062.5, 0 }, { 1080, 0 }, { 1171, 1109 }, { 1180, 1109 } }) do for step = 1, 200 do
    local from, quiet = case[1], case[2] or 1e9
    local r = rig(); local d, q, n = timed_dict(r), queue("a"), 0; local one, two = r.other(), r.other(); two.locks = d
    local function go(to) while r.now < to do r.now = r.now + 0.75; if r.now < 1062 or r.now >= 1109 then sync.note(d, q, r.now) end; if r.now < quiet then two:conflict(q, r.now) end end end
    one.locks = setmetatable({}, { __index = function(_, name) return function(_, ...) n = n + 1; if n == step then quiet = 1e9; go(r.now + 0.7) end; return d[name](d, ...) end end })
    go(from); local logged = #r.logs; one:conflict(q, r.now); if case[2] then eq(#r.logs, logged + 1, "the first claim") end; quiet = 1e9; go(1300); eq(#r.logs, 2, "from " .. from .. ", step " .. step)
  end end
end)
it("T9.9 a holder that looks 30 s late still tells, and once", function()
  for _, at in ipairs({ 1062, 1092, 1093, 1097 }) do
    local r = rig(); local q = queue("a"); r.list = { q }; for _, t in ipairs({ 1000, 1020, 1040, 1062 }) do sync.note(locks, q, t) end
    for _, t in ipairs({ at, at + 0.2, at + 5 }) do r.now = t; beat(r); eq(#r.logs, 1, "looks at " .. at) end
  end
end)
it("T9.9 the quiet time after the last sign does not make a disagreement longer", function()
  local r = rig(); local q = queue("a"); r.list = { q }; for t = 1000, 1040, 5 do r.now = t; sync.note(locks, q, t); beat(r) end
  r.now = 1065; beat(r); eq(#r.logs, 0); eq(r.row("a").config_conflict, true)
end)
it("T9.9 the holder of the lock changes: the disagreement goes on, and is told once", function()
  local r = rig(); r.list = { queue("a", { conflict = true }) }
  local Y = { r.Y, r.other(), r.other() }
  for t = 1000, 1200, 5 do
    local pid = 1 + math.floor(t / 50) % 3; r.now, r.Y = t, Y[pid]; locks:delete(KEY); as(pid, function() beat(r) end); eq(#r.logs, t > 1060 and 1 or 0, "at " .. t)
  end
end)
it("T9.9 two workers at the same moment, whatever the step at which one cuts in: the line comes once", function()
  for step = 1, 140 do
    local r = rig(); local q = queue("a", { conflict = true }); r.list = { q }; for t = 1000, 1060, 5 do r.now = t; beat(r) end
    local one, two, n = r.other(), r.other(), 0
    one.locks = setmetatable({}, { __index = function(_, name) return function(_, ...)
      n = n + 1; if n == step then sync.note(locks, q, 1065); two:conflict(q, 1065) end; return locks[name](locks, ...)
    end end })
    one:conflict(q, 1065); one:conflict(q, 1070); two:conflict(q, 1070); eq(#r.logs, 1, "cut in at step " .. step)
  end
end)
it("T9.9 what is known lives as long as it is needed, also that it was told", function()
  local r = rig(); local q = queue("a", { conflict = true }); r.list = { q }; for t = 1000, 1070, 5 do r.now = t; sync.note(locks, q, t); beat(r) end
  local function conflict_keys(f) for _, k in ipairs(locks:get_keys(0)) do if k:find("conflict", 1, true) then f(k) end end end
  local n = 0; conflict_keys(function(k) n = n + 1; local left = locks:ttl(k); assert(left > 121, k .. " ends too soon"); locks:expire(k, 2) end); eq(n, 34)
  r.now = 1075; beat(r); n = 0; conflict_keys(function(k) local left = locks:ttl(k); if left > 121 then n = n + 1 end end); eq(n, 3, "the new second, the mark of the queue, and told")
end)
it("T9.9 a disagreement of one queue says nothing about another", function()
  local r = rig(); r.list = { queue("a"), queue("bb") }; r.answer = function(q) return ok(q.name == "bb" and 1 or 0) end; beat(r); beat(r)
  eq({ r.row("a").config_conflict, r.row("bb").config_conflict }, { false, true })
end)
it("T9.9 signs a hair less than 30 s apart are one disagreement", function()
  local r = rig(); local q = queue("a"); r.list = { q }
  for _, t in ipairs({ 1000.0004, 1030.0003, 1060.0002, 1090.0001 }) do r.now = t; sync.note(locks, q, t); beat(r) end; eq(#r.logs, 1)
end)
it("T9.9 a worker writes its reply a moment after a later one: still one disagreement", function()
  local r = rig(); local q = queue("a"); r.list = { q }
  for _, at in ipairs({ { 1200 }, { 1220.002, 1220 }, { 1250.001 }, { 1261 } }) do
    for _, t in ipairs(at) do sync.note(locks, q, t) end; r.now = at[1]; beat(r); eq(r.row("a").config_conflict, true)
  end
  eq(#r.logs, 1)
end)
it("T9.9 no order of writing and no beat that comes late loses a sign: told when the whole seconds are more than 60 apart", function()
  for _, signs in ipairs({
    { { 1200 }, { 1220 }, { 1240 }, { 1260.002, 1260 }, { 1261 } }, { { 1000, 1000.1 }, { 1020 }, { 1040 }, { 1061.05 } },
    { { 1200 }, { 1220.002, 1220 }, { 1250.502 }, { 1270 } }, { { 1000, 1000.6 }, { 1020 }, { 1040 }, { 1061 } }, { { 1061, 1020, 1000, 1040 } },
  }) do
    local r = rig(); local q = queue("a"); r.list = { q }
    for i, at in ipairs(signs) do
      eq(#r.logs, 0); for _, t in ipairs(at) do sync.note(locks, q, t) end; r.now = math.max(unpack(at)); beat(r); eq(r.row("a").config_conflict, true)
      eq(#r.logs, i == #signs and 1 or 0)
    end
  end
end)
it("T9.9 what was heard before the last sign of this node does not turn the time back", function()
  local r = rig(); local q = queue("a", { conflict = true }); r.list = { q }
  for t = 1000, 1055, 5 do r.now = t; if t == 1030 then sync.note(locks, q, t) end; beat(r) end
  q.conflict = false; r.now = 1056; beat(r); eq(#r.logs, 0); r.now = 1062; sync.note(locks, q, 1062); beat(r); eq(#r.logs, 1)
end)
it("T9.9 two short disagreements are never told as a long one, whatever the step at which the next one starts", function()
  for step = 1, 140 do
    local r = rig(); local q = queue("a"); r.list = { q }; for _, t in ipairs({ 1000, 1020, 1040 }) do r.now = t; sync.note(locks, q, t); beat(r) end
    local Y, n = r.other(), 0
    Y.locks = setmetatable({}, { __index = function(_, name) return function(_, ...)
      n = n + 1; if n == step then sync.note(locks, q, 1071) end; return locks[name](locks, ...)
    end end })
    Y:conflict(q, 1071); Y:conflict(q, 1071.2); eq(#r.logs, 0, "starts at step " .. step)
  end
end)
it("T9.9 a worker that is no holder heard of it from a take: the flag is up, and it is told after 60 s", function()
  local r = rig(); local other = queue("a")
  for t = 1000, 1060, 5 do r.now = t; sync.note(locks, other, t); beat(r); eq(r.row("a").config_conflict, true) end; eq(#r.logs, 0)
  sync.note(locks, other, 1065); r.now = 1065; beat(r); beat(r); eq(#r.logs, 1); r.now = 1096; beat(r); eq(r.row("a").config_conflict, false)
end)
it("T9.9 plugins of this node agree again: the flag goes down at once, only what replies say stays for 30 s", function()
  local r = rig(); r.list = { queue("a", { conflict = true }) }; beat(r); r.list = { queue("a") }; r.now = 1001; beat(r); eq(r.row("a").config_conflict, false)
end)
it("T9.9 calls that fail say nothing about the config", function()
  local r = rig(); r.answer = function() return nil, "timeout" end; beat(r); beat(r); eq(r.row("a").config_conflict, false)
end)
T.done()
