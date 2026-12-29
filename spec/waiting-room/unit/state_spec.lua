-- What one node remembers of a queue: one string of a fixed length in a shared dict, written under a file lock.
-- Real workers, stopped and killed, are in workers/state_hammer.py; the comparison with the model is script/node_trace.py.
local T = require "t"
local state = require "kong.plugins.waiting-room.state"
local it, eq, near = T.it, T.eq, T.near
local dict, small = ngx.shared.kong_waiting_room, ngx.shared.small
local LOCK, SEC = "/tmp/state_spec.lock", 1000000
local A, B, D = ("A"):rep(22), ("B"):rep(21) .. "A", ("_-"):rep(10) .. "zA"
local Q, Q2 = { id = "aaaaaaaaaaaa", name = "a" }, { id = "bbbbbbbbbbbb", name = "b" }
local START = 7000000000123        -- 81 days of uptime, in microseconds
local now
local function clock() return now end
local function own_lock() return state.new_lock(LOCK) end
-- A dict that takes only the calls that can never push out a key, and checks what is written.
local CALLS = { get = true, safe_add = true, safe_set = true, replace = true }
local function guard(d, seen)
  return setmetatable({}, { __index = function(_, name) return function(_, key, value, ttl, ...)
    assert(CALLS[name], "dict:" .. name .. " is not allowed here")
    if name ~= "get" then eq(#value, 152, "length of the string"); eq(ttl or 0, 0, "the string has no end") end
    if seen then seen[#seen + 1] = name end
    return d[name](d, key, value, ttl, ...)
  end end })
end
local function fresh(o)
  o = o or {}; now = START; local d = o.dict or dict; d:flush_all(); d:flush_expired()
  return state.new({ dict = guard(d, o.seen), lock = o.lock or own_lock(), clock = clock })
end
local FIELDS = { "serving", "tail", "late", "expired", "sent", "heard", "since", "answered" }
local function parse(v)
  local r = { gen = v:sub(1, 22), known = tonumber(v:sub(23, 23)), recovering = tonumber(v:sub(24, 24)) }
  for i, name in ipairs(FIELDS) do r[name] = tonumber(v:sub(9 + 16 * i, 24 + 16 * i)) end
  return r
end
local function string_of() local keys = dict:get_keys(0); eq(#keys, 1, "keys of a queue"); return (dict:get(keys[1])) end
local function raw() return parse(string_of()) end
-- A reply of the script; what is not given is a settled queue A outside a recovery.
local function reply(o)
  o = o or {}
  return { o.gen or A, o.known or 1, o.serving or 100, o.tail or 500, o.late or 50, o.expired or 20, o.recovering or 0, 0, o.first or 0, o.count or 0 }
end
-- S with a queue that has had one good reply.
local function settled(o, r) local S = fresh(o); eq(S:apply(Q, S:begin(Q), reply(r)), true, "the first reply"); return S end
local function numbers(S, q) local g = S:get(q or Q); return { g.gen, g.serving, g.tail, g.late, g.expired } end

it("T6.2 a queue nobody has heard of", function()
  local S = fresh(); local g = S:get(Q)
  eq(g, { known = false, serving = 0, tail = 0, late = 0, expired = 0, recovering = true, redis_ok = false, can_take = false }); eq(#dict:get_keys(0), 0, "get writes nothing")
  eq(S:begin(Q), { no = 1, made = START, known = 0, serving = 0, tail = 0, late = 0, expired = 0 }); eq(S:get(Q), g, "a call without a reply teaches nothing")
end)
it("T6.2 the first reply, and what the next call reports", function()
  local S = fresh(); local c = S:begin(Q); now = now + 0.5 * SEC
  eq(S:apply(Q, c, reply({ serving = 2 ^ 50 + 1, tail = 2 ^ 50 + 3 })), true)
  eq(S:get(Q), { gen = A, known = true, serving = 2 ^ 50 + 1, tail = 2 ^ 50 + 3, late = 50, expired = 20, recovering = false, redis_ok = true, can_take = true, age = 0.5 })
  eq(S:begin(Q), { no = 2, made = now, gen = A, known = 1, serving = 2 ^ 50 + 1, tail = 2 ^ 50 + 3, late = 50, expired = 20 })
end)
it("T6.2 one string of 152 characters per queue, without an end, in a fixed order", function()
  local S = fresh(); S:begin(Q); eq(#string_of(), 152); eq(dict:ttl(dict:get_keys(0)[1]), 0)
  S:begin(Q); S:apply(Q, S:begin(Q), reply({ gen = D, recovering = 1 }))
  eq(raw(), { gen = D, known = 1, recovering = 1, serving = 100, tail = 500, late = 50, expired = 20, sent = 3, heard = 3, since = 3, answered = START })
end)
it("T6.2 two queues know nothing of each other, two workers share everything", function()
  local S = settled(); local other = state.new({ dict = guard(dict), lock = own_lock(), clock = clock })
  eq(S:get(Q2).gen, nil); eq(S:begin(Q2).no, 1); eq(other:get(Q), S:get(Q)); eq(other:begin(Q).no, 2); eq(S:begin(Q).no, 3)
end)
it("T6.2 no number goes back, each one by itself", function()
  local S = settled(nil, { serving = 100, tail = 500, late = 50, expired = 20 })
  eq(S:apply(Q, S:begin(Q), reply({ serving = 99, tail = 501, late = 49, expired = 21 })), true); eq(numbers(S), { A, 100, 501, 50, 21 })
  eq(S:apply(Q, S:begin(Q), reply({ serving = 101, tail = 400, late = 51, expired = 0 })), true); eq(numbers(S), { A, 101, 501, 51, 21 })
end)
it("T6.2 a settled generation stays settled", function()
  local S = settled(nil, { known = 0, recovering = 1 }); eq(S:get(Q).known, false); eq(S:begin(Q).known, 0)
  S:apply(Q, S:begin(Q), reply({ known = 1 })); eq(S:get(Q).known, true)
  S:apply(Q, S:begin(Q), reply({ known = 0 })); eq(S:get(Q).known, true); eq(S:begin(Q).known, 1)
end)
it("T6.2 a reply that is late still brings its numbers", function()
  local S = settled(); local old, new = S:begin(Q), S:begin(Q)
  S:apply(Q, new, reply({ serving = 120 })); eq(S:apply(Q, old, reply({ serving = 110, tail = 900 })), true); eq(numbers(S), { A, 120, 900, 50, 20 })
end)
it("T6.2 the news of a recovery is always believed, also from an overtaken call", function()
  local S = settled(); local old, new = S:begin(Q), S:begin(Q); S:apply(Q, new, reply()); eq(S:get(Q).recovering, false)
  eq(S:apply(Q, old, reply({ recovering = 1 })), true); eq(S:get(Q).recovering, true); eq(S:get(Q).can_take, false); eq(S:get(Q).redis_ok, true)
  eq(raw().since, 3, "since is the newest call made, not the one answered")
end)
it("T6.2 the end of a recovery is believed only from a call made after the news", function()
  local S = settled(); local first, before = S:begin(Q), S:begin(Q); S:apply(Q, first, reply({ recovering = 1 }))
  eq(S:apply(Q, before, reply({ serving = 130 })), true, "its numbers count"); eq(S:get(Q).serving, 130); eq(S:get(Q).recovering, true)
  S:apply(Q, S:begin(Q), reply()); eq(S:get(Q).recovering, false); eq(S:get(Q).can_take, true)
end)
it("T6.2 every reply about a recovery moves the mark", function()
  local S = settled(); S:apply(Q, S:begin(Q), reply({ recovering = 1 })); local a, b = S:begin(Q), S:begin(Q)
  S:apply(Q, a, reply({ recovering = 1 })); S:apply(Q, b, reply()); eq(S:get(Q).recovering, true); eq(raw().since, 4)
end)

-- The change of a generation. Each case below keeps three of the four conditions and breaks one.
local NEW = { gen = B, serving = 7, tail = 9, late = 3, expired = 1 }
local function dropped(S, c, r)
  local before = S:get(Q); eq(S:apply(Q, c, reply(r)), false, "a reply that must be dropped"); local after = S:get(Q)
  before.age, after.age = nil, nil; eq(after, before, "a dropped reply changes no number")
end
it("T6.2 all four conditions: everything is replaced, also by smaller numbers", function()
  local S = settled(); eq(S:apply(Q, S:begin(Q), reply(NEW)), true); eq(numbers(S), { B, 7, 9, 3, 1 }); eq(S:get(Q).known, true)
  local before = S:begin(Q); S:begin(Q); local r = { gen = D, recovering = 1, known = 1 }
  eq(S:apply(Q, before, reply(r)), true); eq(S:get(Q).recovering, true); eq(raw().since, 4, "the change moves the mark")
end)
it("T6.2 after a change, a call made before it does not end the recovery", function()
  local S = settled(); local a, b = S:begin(Q), S:begin(Q); S:apply(Q, a, reply({ gen = B, recovering = 1 }))
  eq(S:apply(Q, b, reply({ gen = B })), true); eq(S:get(Q).recovering, true); S:apply(Q, S:begin(Q), reply({ gen = B })); eq(S:get(Q).recovering, false)
end)
it("T6.2 a change without a recovery moves the mark too", function()
  local S = settled(); local a, b = S:begin(Q), S:begin(Q); eq(S:apply(Q, a, reply(NEW)), true); eq(raw().since, 3); eq(S:get(Q).recovering, false)
  dropped(S, b, { gen = A })
end)
it("T6.2 a tentative generation gives way to a tentative one and to a settled one", function()
  for _, known in ipairs({ 0, 1 }) do
    local S = settled(nil, { known = 0 }); eq(S:apply(Q, S:begin(Q), reply({ gen = B, known = known, serving = 1 })), true)
    eq(S:get(Q).gen, B); eq(S:get(Q).known, known == 1); eq(S:get(Q).serving, 1)
  end
end)
it("T6.2 condition 1 missing: a settled generation does not give way to a tentative one", function()
  local S = settled(); dropped(S, S:begin(Q), { gen = B, known = 0 })
end)
it("T6.2 condition 2 missing: the call was made before the news", function()
  local S = settled(); local first, second = S:begin(Q), S:begin(Q); S:apply(Q, first, reply({ recovering = 1 }))
  dropped(S, second, NEW)        -- the newest call answered so far, and it reported A
end)
it("T6.2 condition 3 missing: a call made later has been answered", function()
  local S = settled(); local first, second = S:begin(Q), S:begin(Q); S:apply(Q, second, reply()); dropped(S, first, NEW)
end)
it("T6.2 condition 4 missing: the call reported another generation", function()
  local S = settled(); local c = S:begin(Q); c.gen = D; dropped(S, c, NEW)
  c = S:begin(Q); c.gen = nil; dropped(S, c, NEW)
end)
it("T6.2 a dropped reply still tells that Redis answered", function()
  local S = settled(); now = now + 3 * SEC; eq(S:get(Q).redis_ok, false); local c = S:begin(Q)
  dropped({ get = function(_, q) local g = S:get(q); g.redis_ok, g.can_take = nil, nil; return g end, apply = function(_, ...) return S:apply(...) end }, c, { gen = B, known = 0 })
  eq(S:get(Q).redis_ok, true); eq(raw().heard, 2); eq(raw().answered, now)
end)

-- T6.5: tickets first, then strings as long as ours, until neither fits.
local function fill(d)
  local n, ok, err = 0, true, nil
  for _, value in ipairs({ ("t"):rep(8), ("t"):rep(152), ("t"):rep(400), "" }) do
    repeat n = n + 1; ok, err = d:safe_add(("ticket:%025d"):format(n), value, 14400); assert(n < 10000, "never full") until not ok
    eq(err, "no memory")
  end
  return n
end
it("T6.5 a full dict: a queue that has its string goes on", function()
  local S = settled({ dict = small }); local n = fill(small); local kept = #small:get_keys(0)
  local function works(i)
    now = now + SEC; local c = S:begin(Q); eq(c.no, i + 1); eq(S:apply(Q, c, reply({ serving = 100 + i, tail = 10 ^ 14 + i })), true)
    local g = S:get(Q); eq(g.serving, 100 + i); eq(g.tail, 10 ^ 14 + i); eq(g.redis_ok, true)
  end
  for i = 1, 1000 do works(i) end
  for i = 1, 100000 do small:safe_add(("ticket:%025d"):format(n + i), i % 2 == 0 and "tttttttt" or ("t"):rep(152), 14400) end
  for i = 1001, 2000 do works(i) end
  eq(#small:get_keys(0), kept, "nobody was pushed out")
end)
it("T6.5 a full dict: a new queue gets a clear error, and works once there is room", function()
  local S = fresh({ dict = small }); fill(small); local kept = #small:get_keys(0)
  for _ = 1, 3 do
    local c, err = S:begin(Q); eq(c, nil); eq(type(err) == "string" and err:find("no memory", 1, true) ~= nil, true, "the reason in the error: " .. tostring(err))
    eq(S:get(Q).redis_ok, false); eq(S:get(Q).can_take, false)
  end
  eq(#small:get_keys(0), kept, "nobody was pushed out"); small:flush_all(); small:flush_expired()
  eq(S:begin(Q).no, 1); eq(S:apply(Q, S:begin(Q), reply()), true); eq(S:get(Q).redis_ok, true)
end)

it("T6.7 no reply yet: Redis counts as lost, however young the calls are", function()
  local S = fresh(); eq(S:get(Q).redis_ok, false); S:begin(Q); local g = S:get(Q); eq(g.redis_ok, false); eq(g.can_take, false); eq(g.age, nil)
end)
it("T6.7 exactly 2 s after the call was made it is still there, 1 microsecond later it is not", function()
  local S = settled(); now = START + 2 * SEC; eq(S:get(Q).redis_ok, true); eq(S:get(Q).can_take, true); eq(S:get(Q).age, 2)
  now = now + 1; local g = S:get(Q); eq(g.redis_ok, false); eq(g.can_take, false); eq(g.recovering, false); eq(g.serving, 100, "the numbers stay"); near(g.age, 2.000001, 1e-9)
end)
it("T6.7 the time a call was made counts, not the time its reply lands", function()
  local S = fresh(); local c = S:begin(Q); now = START + 1.6 * SEC; eq(S:apply(Q, c, reply()), true); eq(S:get(Q).redis_ok, true); near(S:get(Q).age, 1.6, 1e-9)
  now = START + 2.01 * SEC; eq(S:get(Q).redis_ok, false)
end)
it("T6.7 the reply of an older call does not take the time back", function()
  local S = fresh(); local old = S:begin(Q); now = START + SEC; local new = S:begin(Q); now = START + 1.2 * SEC
  eq(S:apply(Q, new, reply()), true); eq(S:apply(Q, old, reply()), true); eq(raw().answered, START + SEC); eq(raw().heard, 2)
  now = START + 2.5 * SEC; eq(S:get(Q).redis_ok, true)
end)
it("T6.7 a reply is used until exactly 1.7 s after the call, then dropped whole", function()
  local S = settled(); local a = S:begin(Q); now = a.made + 1.7 * SEC; eq(S:apply(Q, a, reply({ serving = 101 })), true); eq(S:get(Q).serving, 101)
  for _, r in ipairs({ reply({ serving = 999 }), reply({ recovering = 1 }), reply(NEW) }) do
    local b = S:begin(Q); now = b.made + 1.7 * SEC + 1; local before = string_of(); eq(S:apply(Q, b, r), false); eq(string_of(), before, "nothing is written")
  end
end)
it("T6.7 both times are read once the lock is held", function()
  local late, waits = 0, {}
  local slow = { run = function(_, fn, wait) waits[#waits + 1] = wait; now = now + late; return true, fn() end }
  local S = fresh({ lock = slow }); late = 0.15 * SEC; local c = S:begin(Q); eq(c.made, START + late, "made")
  now = c.made + 1.6 * SEC; eq(S:apply(Q, c, reply()), false, "1.75 s when the lock is taken"); eq(raw().heard, 0)
  eq(waits, { 0.2, 0.2 }, "longest wait for the lock, in seconds")
end)
it("T6.7 no lock within 0.2 s: begin says why, apply returns false, nothing is written; get needs no lock", function()
  local seen = {}; local S = settled({ seen = seen }); local c = S:begin(Q); local before = string_of()
  local held = own_lock():run(function()
    for _, call in ipairs({ function() local r, err = S:begin(Q); eq(r, nil); eq(type(err), "string"); eq(#err > 0, true) end,
                            function() eq(S:apply(Q, c, reply({ serving = 999 })), false) end }) do
      ngx.update_time(); local t = ngx.now(); call(); ngx.update_time(); near(ngx.now() - t, 0.2, 0.1, "wait")
    end
    for i = #seen, 1, -1 do seen[i] = nil end
    eq(S:get(Q).serving, 100); eq(seen, { "get" }, "get is one read")
  end, 0.2)
  eq(held, true); eq(string_of(), before); eq(S:begin(Q).no, 3, "no number is lost")
end)
it("T6.7 a lock that is waited for is taken as soon as it is free", function()
  local S = settled(); local t = ngx.thread.spawn(function() own_lock():run(function() ngx.sleep(0.05) end, 0.2) end)
  eq(S:begin(Q).no, 2); assert(ngx.thread.wait(t))
end)
it("T6.7 a lock that is free only after 0.2 s is not taken, also when nobody could look at the limit in between", function()
  local S = settled(); local before = string_of()
  local t = ngx.thread.spawn(function() own_lock():run(function()
    ngx.sleep(0.15); ngx.update_time(); local from = ngx.now(); while ngx.now() - from < 0.1 do ngx.update_time() end -- the worker is busy
  end, 0.2) end)
  local r, err = S:begin(Q); eq(r, nil); eq(type(err), "string"); assert(ngx.thread.wait(t)); eq(string_of(), before)
  eq((own_lock():run(function() end, 0)), true, "free for another open file, as another worker has"); eq(S:begin(Q).no, 2)
end)
it("T6.7 the limit counts for the first try too: a worker may be stopped just before it", function()
  local lock, ran, late = own_lock(), 0, 0          -- a limit under a microsecond away: the clock often passes it during the first try
  for _ = 1, 2000 do
    local ok, err = lock:run(function() ran = ran + 1 end, 1e-9)
    if not ok then late = late + 1; eq(type(err), "string") end
  end
  eq(late > 0, true, "none was late"); eq(ran + late, 2000, "a late one does not run the function"); eq((own_lock():run(function() end, 0)), true)
end)
it("T6.7 the lock: the result of the function, and free again after an error in it", function()
  local lock = own_lock(); local ok, r = lock:run(function() return "x" end, 0.2); eq(ok, true); eq(r, "x")
  local bad, err = lock:run(function() error("boom") end, 0.2); eq(bad, false); eq(tostring(err):find("boom", 1, true) ~= nil, true, tostring(err)); eq((own_lock():run(function() end, 0)), true)
end)
it("T6.7 a lock file that cannot be opened: begin names it, apply returns false, no error is thrown", function()
  local path = "/no/such/directory/x.lock"; local S = fresh({ lock = state.new_lock(path) }); local c, err = S:begin(Q)
  eq(c, nil); eq(tostring(err):find(path, 1, true) ~= nil, true, "the path in: " .. tostring(err)); eq(S:apply(Q, { no = 1, made = now }, reply()), false)
  eq(S:get(Q).redis_ok, false); eq(#dict:get_keys(0), 0)
end)
it("T6.7 without a clock given: whole microseconds of CLOCK_MONOTONIC", function()
  fresh(); local S = state.new({ dict = guard(dict), lock = own_lock() })
  local f = assert(io.popen("perl -MTime::HiRes=clock_gettime,CLOCK_MONOTONIC -e 'print clock_gettime(CLOCK_MONOTONIC)'")); local up = f:read("*n"); f:close()
  local made = S:begin(Q).made; eq(made % 1, 0); near(made / SEC, up, 1)
end)
-- Every call takes 1.49 s and one starts each 0.25 s; `lost` never gets its answer.
local function steady(lost)
  local S, calls, first = fresh(), {}, lost == 0 and 174 or 149              -- first: when the first reply lands
  for tick = 0, 1000 do                                                     -- steps of 10 ms
    now = START + tick * 10000
    if tick % 25 == 0 then calls[tick] = S:begin(Q) end
    if tick > first then eq(S:get(Q).redis_ok, true, "at " .. tick / 100 .. " s, before a reply is used") end
    local c = calls[tick - 149]; if c and tick - 149 ~= lost then eq(S:apply(Q, c, reply({ serving = tick })), true) end
    if tick >= first then eq(S:get(Q).redis_ok, true, "at " .. tick / 100 .. " s") end
  end
end
it("T6.7 slow answers alone do not make Redis lost", function() steady() end)
it("T6.7 nor does one lost call among them, whichever it is", function() for i = 0, 34 do steady(i * 25) end end)
T.done()
