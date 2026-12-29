-- The script on real Redis, one rule at a time: what the model does not have, or cannot show (T5.4, T5.5, T5.6, T5.8, T5.9).
-- kinds: standalone
local T = require "t"
local redis = require "resty.redis"
local it, eq, near = T.it, T.eq, T.near
local G, BASE = ("G"):rep(22), 1800000000
local CLOCK = "local t = redis.call('TIME'); local now = t[1] + t[2] / 1000000\n"

local function source() return require("kong.plugins.waiting-room.script").source end
local function clocked()                 -- the same script, with the time in ARGV[13]
  local s = source(); local from, to = s:find(CLOCK, 1, true)
  assert(from and not s:find(CLOCK, to, true), "exactly one line must read the clock: " .. CLOCK)
  return s:sub(1, from - 1) .. "local now = tonumber(ARGV[13])\n" .. s:sub(to + 1)
end
local function open(host, password)
  local red = redis:new(); red:set_timeouts(1000, 20000, 20000); assert(red:connect(host, 6379))
  if password then assert(red:auth(password)) end
  return red
end
local serial = 0
local function new_gen() serial = serial + 1; return ("N%021d"):format(serial) end
local NAMES = { "gen", "known", "serving", "tail", "late", "expired", "recovering", "conflict", "first", "count" }

-- One queue: q(now, args) runs the script and returns the reply by name.
local function queue(red, key, text)
  assert(red:del(key))
  return function(now, o)
    o = o or {}
    local rep, err = red:eval(text, 1, key, o.gen or G, o.known or 1, ("%d"):format(o.serving or 0), ("%d"):format(o.tail or 0), o.late or 0, o.expired or 0,
      o.rate or 50, o.window or 120, o.max or 1000, o.ttl or 14400, o.take or 0, o.new or new_gen(), now and ("%.17g"):format(BASE + now))
    assert(rep, err); eq(#rep, 10, "length of the reply")
    local r = {}
    for i, name in ipairs(NAMES) do r[name] = rep[i]; eq(type(rep[i]), i == 1 and "string" or "number", name) end
    return r
  end
end
-- 31 calls, 0.25 s apart: recovery is over with the last one, at 7.5.
local function run_in(q, from, o)
  local r
  for i = 0, 30 do
    r = q(from + i / 4, o); eq(r.recovering, i < 30 and 1 or 0, "recovering at call " .. i)
  end
  return r
end
local function hash(red, key) return red:array_to_hash(assert(red:hgetall(key))) end

-- T5.5 needs 10 s of real time, so it runs next to the other cases.
local real = ngx.thread.spawn(function()
  return pcall(function()
    local red = open("locked", "test-only"); local key = "wr:{wr:real}"; local q = queue(red, key, source())
    local function clock() local t = assert(red:time()); return t[1] + t[2] / 1000000 end
    local o = { take = 3000, max = 100000 }
    q(nil, o); assert(red:hset(key, "wait", "0"))   -- recovery itself is T5.1; skip its 7.5 s
    ngx.update_time(); local from, before = ngx.now(), clock()
    local r = q(nil, o); eq(r.count, 3000); local a, after = hash(red, key), clock()
    assert(before <= tonumber(a.last) and tonumber(a.last) <= after, "last is the time of Redis, to the microsecond: " .. a.last)
    for _ = 1, 40 do ngx.sleep(0.25); r = q(); eq(r.recovering, 0) end
    ngx.update_time(); local took, b = ngx.now() - from, hash(red, key)
    assert(took >= 10, "10 s of real time")
    near((b.serving - a.serving) / (50 * took), 1, 0.01, "turns handed out against admit_rate x time")
    near(b.serving - a.serving, 50 * (b.last - a.last), 0.001, "turns against the time of Redis")
    near(b.up - a.up, b.last - a.last, 0.0001, "up")
  end)
end)

it("T5.4 a queue that is full gives out what is left, never less than 0", function()
  local red = open("plain"); local key = "wr:{wr:full}"; local q = queue(red, key, clocked())
  local r = run_in(q, 0); r = q(8); eq({ r.serving, r.tail }, { 25, 0 }, "an idle queue stops at its headroom")
  -- 25 turns are open already: 25 go in at once, 10 wait. That is max_queue, not more.
  r = q(8, { max = 10, take = 1000 }); eq({ r.first, r.count, r.tail - r.serving }, { 1, 35, 10 })
  r = q(8, { max = 10, take = 5 }); eq({ r.count, r.tail }, { 0, 35 }, "full")
  r = q(8.125, { max = 10, take = 1000 }); eq({ r.serving, r.first, r.count, r.tail }, { 31, 36, 6, 41 }, "six turns later")
  r = q(8.125, { max = 3, take = 5 }); eq({ r.count, r.tail }, { 0, 41 }, "a smaller max_queue takes nothing back")
  r = q(8.25, { max = 1000, take = 4 }); eq({ r.first, r.count, r.tail }, { 42, 4, 45 }, "room for all")
end)
it("T5.4 every number is whole, also when serving is not", function()
  local red = open("plain"); local key = "wr:{wr:whole}"; local q = queue(red, key, clocked())
  run_in(q, 0, { rate = 33.3 })
  local broken = 0
  for i = 1, 40 do
    local r = q(7.5 + i * 0.13, { rate = 33.3, max = 10, take = 1000 }); local h = hash(red, key)
    eq(r.tail - r.serving, 10, "waiting after call " .. i); eq(r.serving, math.floor(tonumber(h.serving)), "serving is rounded down")
    for _, name in ipairs({ "tail", "late", "expired" }) do assert(h[name]:match("^%d+$"), name .. " is " .. h[name]) end
    if h.serving:find(".", 1, true) then broken = broken + 1 end
  end
  assert(broken > 20, "serving in the hash keeps its fraction")
end)
it("T5.4 numbers of 16 digits lose nothing", function()
  local red = open("plain"); local key = "wr:{wr:big}"; local q = queue(red, key, clocked()); local big = 2 ^ 52 + 1
  run_in(q, 0, { serving = big, tail = big + 6, expired = "3" })
  local r = q(7.5, { take = 2 }); eq({ r.first, r.count, r.tail }, { big + 7, 2, big + 8 })
  eq(hash(red, key).tail, ("%d"):format(big + 8))
end)
it("T5.4 a paused queue first drops the open turns that nobody holds", function()
  local red = open("plain"); local key = "wr:{wr:pause}"; local q = queue(red, key, clocked())
  run_in(q, 0); eq(q(8).serving, 25)
  local r = q(8.25, { rate = 0, take = 20, max = 10 }); eq({ r.serving, r.first, r.count, r.tail }, { 25, 26, 10, 35 })
  r = q(9, { rate = 0 }); eq({ r.serving, r.tail }, { 25, 35 }, "nothing moves")
  q = queue(red, key, clocked()); run_in(q, 0); q(8)
  r = q(8.25, { rate = 0 }); eq({ r.serving, r.tail, r.first, r.count }, { 25, 25, 0, 0 }, "also by a call that takes nothing")
end)

it("T5.6 every call renews the life of the key", function()
  local red = open("plain"); local key = "wr:{wr:life}"; local q = queue(red, key, clocked())
  local function life(ttl) near(assert(red:ttl(key)), ttl + 3600, 1, "TTL"); assert(red:expire(key, 50)) end
  q(0); life(14400); q(0.25); life(14400)
  run_in(q, 100, { ttl = 600 }); life(600); q(107.75, { take = 3, ttl = 86400 }); life(86400)
end)
it("T5.6 the hash has 11 fields and two rings of 700 and 20 slots, however many wait", function()
  local red = open("plain"); local key = "wr:{wr:size}"; local q = queue(red, key, clocked())
  assert(red:hset(key .. ":other", "x", 1))
  for i = 0, 1500 do q(i, { take = 500, max = 1000000 }) end
  local fields, rings = {}, { r = 0, u = 0 }
  for name in pairs(hash(red, key)) do
    local ring = name:match("^([ru]):%d+$")
    if ring then rings[ring] = rings[ring] + 1 else fields[name] = true end
  end
  eq(rings, { r = 700, u = 20 }); eq(assert(red:hlen(key)), 731)
  eq(fields, { gen = true, known = true, serving = true, tail = true, late = true, expired = true, last = true, wait = true, up = true, cfg = true, run = true })
  eq(#assert(red:keys(key .. "*")), 2, "no other key"); assert(red:del(key .. ":other"))
end)
it("T5.6 seconds without a call: a slot 8 s older still counts, one of another round does not", function()
  -- claim_window goes from 600 to 30 in the last call only, so that call is the first to look at these slots.
  local function expired(last)
    local red = open("plain"); local key = "wr:{wr:slots}"; local q = queue(red, key, clocked()); local long = { window = 600 }
    run_in(q, -20, long); q(-12, { window = 600, take = 5000, max = 100000 })
    for at = -11, 20 do q(at, long) end                              -- seconds 0 to 20: the same slots as 700 to 720
    for at = 690, 700.75, 0.25 do q(at, long) end
    local served = q(700.75, long).serving; assert(served > 500, "turns were served")
    for at = 709, last - 0.25, 0.25 do eq(q(at, long).expired, 0) end -- nothing from second 701 to 708
    return q(last, { window = 30 }).expired, served
  end
  local got, served = expired(738); eq(got, served, "seconds 700 to 707 are looked at")
  eq(expired(739), 0, "seconds 701 to 708 are empty; 1 to 8 are in their slots")
end)
it("T5.6 another config than the call before raises conflict", function()
  local red = open("plain"); local key = "wr:{wr:config}"; local q = queue(red, key, clocked())
  eq(q(0).conflict, 0, "a new queue"); eq(q(0.25).conflict, 0, "the same config")
  local at = 0.25
  for name, value in pairs({ rate = 51, window = 121, max = 1001, ttl = 14401 }) do
    for _, step in ipairs({ { value, 1 }, { value, 0 }, { nil, 1 }, { nil, 0 } }) do
      at = at + 0.25; eq(q(at, { [name] = step[1] }).conflict, step[2], name .. " at " .. at)
    end
  end
  for _, text in ipairs({ "50.0", "5e1", "50" }) do at = at + 0.25; eq(q(at, { rate = text }).conflict, 0, "the same number, written as " .. text) end
  q(at + 0.25, { rate = "0" }); eq(q(at + 0.5, { rate = "-0.0" }).conflict, 0, "0 has no sign")
end)

it("T5.9 a new queue takes new_gen of the call that makes it", function()
  local red = open("plain"); local key = "wr:{wr:gen}"; local q = queue(red, key, clocked()); local seen = {}
  for i = 1, 3 do
    assert(red:del(key)); local new = new_gen()
    local r = q(i * 100, { gen = "", known = 0, new = new }); eq({ r.gen, r.known, r.recovering }, { new, 0, 1 }); eq(seen[new], nil); seen[new] = true
    r = q(i * 100 + 0.25, { gen = "", known = 0 }); eq({ r.gen, r.known }, { new, 0 }, "the next node takes the same one")
    r = q(i * 100 + 0.5, { gen = new, known = 0 }); eq({ r.gen, r.known }, { new, 0 })
  end
end)
it("T5.9 a node that has a generation keeps it", function()
  local red = open("plain"); local key = "wr:{wr:keep}"
  for known = 0, 1 do
    local r = queue(red, key, clocked())(0, { known = known, serving = 7, tail = 9, late = 5, expired = 3 })
    eq({ r.gen, r.known, r.serving, r.tail, r.late, r.expired, r.recovering, r.first, r.count }, { G, known, 7, 9, 5, 3, 1, 0, 0 })
  end
end)
it("T5.9 the script makes no random number itself", function()
  local s = source(); eq(s:find("random", 1, true), nil)
end)

local function linked(one)            -- the replica has all that its primary has
  for _ = 1, 400 do
    if assert(one:info("replication")):find("state=online", 1, true) and one:set("wr:pad", 1) and one:wait(1, 1000) == 1 then return end
    ngx.sleep(0.05)
  end
  error("the replica does not follow")
end
-- run_id cannot tell this one: it is the process of before. The time since the last call that is left does.
it("T5.8 another primary and back to the first one, with no call in between: recovery opens if that took over 1.5 s", function()
  local text, one, two = clocked(), open("plain"), open("replica"); local key = "wr:{wr:back}"
  assert(one:config("set", "repl-diskless-sync-delay", 0)); assert(two:config("set", "repl-diskless-sync-delay", 0)); linked(one)
  local q = queue(one, key, text); run_in(q, 0); eq(q(7.75, { take = 100 }).tail, 100); linked(one)
  local run = hash(one, key).run
  local ok, err = pcall(function()
    assert(two:replicaof("no", "one")); eq(q(8, { tail = 100, take = 50 }).tail, 150)      -- 50 numbers that only one node has seen
    assert(one:replicaof("replica", 6379)); linked(two); assert(one:replicaof("no", "one")); assert(two:replicaof("plain", 6379)); linked(one)
    eq({ hash(one, key).tail, hash(one, key).run }, { "100", run }, "the 50 are lost, and the process is the same")
    local r = q(9.3, { tail = 100, take = 5 }); eq({ r.recovering, r.count }, { 1, 0 }, "a node that has not seen them")
    r = run_in(q, 9.5, { tail = 150 }); eq(r.tail, 150, "the node that has seen them")
  end)
  assert(one:replicaof("no", "one")); assert(two:replicaof("plain", 6379)); linked(one)
  if not ok then error(err, 0) end
end)

it("T5.8 two primaries give out the same numbers, and it ends when they are one again", function()
  local text, one, two = clocked(), open("plain"), open("replica"); local key = "wr:{wr:split}"
  assert(one:config("set", "repl-diskless-sync-delay", 0)); linked(one)
  local a = queue(one, key, text); run_in(a, 0); local r = a(7.75, { take = 100 }); eq(r.tail, 100); linked(one)
  local ok, err = pcall(function()
    assert(two:replicaof("no", "one"))
    local b = function(now, o)            -- not queue(): it would remove the key
      local rep, e = two:eval(text, 1, key, G, 1, 0, 100, 0, 0, 50, 120, 1000, 14400, o.take, new_gen(), ("%.17g"):format(BASE + now)); return assert(rep, e)
    end
    local given, twice = {}, 0
    local function give(first, count) for n = first, first + count - 1 do if given[n] then twice = twice + 1 end; given[n] = true end end
    local seen
    for i = 0, 60 do
      local x, y = a(8 + i / 4, { take = 2 }), b(8 + i / 4, { take = 5 })
      give(x.first, x.count); give(y[9], y[10]); seen = y
    end
    eq(seen[7], 0, "the second one is out of recovery"); assert(seen[4] > 100, "the second one gave numbers")
    print("info two primaries for 15 s: " .. twice .. " numbers were given twice"); assert(twice > 0, "the case does not show what it should")
    assert(two:replicaof("plain", 6379)); linked(one); eq(assert(two:hget(key, "tail")), assert(one:hget(key, "tail")), "one again")
    local most = 0; for n in pairs(given) do most = math.max(most, n) end
    local o = { serving = seen[3], tail = seen[4], take = 3 }
    r = a(23.25, o); assert(seen[4] > 222, "the node has seen more than this Redis has"); eq({ r.recovering, r.count, r.tail }, { 1, 0, seen[4] })
    for i = 1, 30 do r = a(23.25 + i / 4, o); if r.recovering == 0 then break end end
    eq({ r.recovering, r.count }, { 0, 3 }); assert(r.first > most, "a number given twice after the two were one again")
  end)
  assert(two:replicaof("plain", 6379)); linked(one)
  if not ok then error(err, 0) end
end)

it("T5.5 with the real clock serving grows by admit_rate", function()
  local _, ok, err = ngx.thread.wait(real); if not ok then error(err, 0) end
end)
T.done()
