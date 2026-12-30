-- The one way to call the script (new_call), and the lots that turn many guests into one call.
local T = require "t"
local it, eq, near = T.it, T.eq, T.near
local semaphore = require "ngx.semaphore"
local redis = require "kong.plugins.waiting-room.redis"
local script = require "kong.plugins.waiting-room.script"
local b64 = require "ngx.base64"
local batch = require "kong.plugins.waiting-room.batch"
local sync = require "kong.plugins.waiting-room.sync"
local locks = ngx.shared.kong_locks
local GEN = ("A"):rep(22)
local Q = { id = "aaaaaaaaaaaa", name = "q", key = "waiting-room:{wr:q}", redis = { host = "h" }, admit_rate = 50, claim_window = 120, max_queue = 1000, ticket_ttl = 14400 }
local function queue(over) local q = {}; for k, v in pairs(Q) do q[k] = v end; for k, v in pairs(over or {}) do q[k] = v end; return q end
local function reply(first, count, recovering) return { GEN, 1, 0, first + count - 1, 0, 0, recovering or 0, 0, first, count } end

-- What a lot needs around it. `answer(q, take, i)` is what the i-th call does. log: every step, in order.
local function rig(answer, over)
  local r = { calls = {}, log = {}, saved = {}, issued = 0 }
  local users = {
    save = function(_, q, sub, t) r.log[#r.log + 1] = "save " .. sub; r.saved[sub] = { q = q.id, g = t.g, n = t.n }; return true end,
    unmark = function(_, _, sub, id) r.log[#r.log + 1] = "unmark " .. sub .. " " .. id end,
  }
  local metrics = { count = function(_, name, what, by, reason) eq({ name, what, reason }, { "q", "issued_total" }); r.issued = r.issued + (by or 1) end }
  local next_n = 1
  local opts = { users = users, metrics = metrics, call = function(q, take, on_send)
    if r.before_send then r.before_send() end; on_send()
    local i = #r.calls + 1; r.calls[i] = { q = q, take = take, at = redis.clock() }
    if answer then return answer(q, take, i) end
    local first = next_n; next_n = next_n + take; return reply(first, take)
  end }
  for k, v in pairs(over or {}) do opts[k] = v end
  r.B, r.out = batch.new(opts), {}
  -- A guest in a thread of its own. out[sub] = { n | nil, err, seconds waited }
  function r.guest(sub, q)
    return ngx.thread.spawn(function()
      local t0 = redis.clock(); local got, err = r.B:take(q or Q, { sub = sub, id = "id-" .. sub })
      r.log[#r.log + 1] = "wake " .. sub; r.out[sub] = { n = got and got.n, g = got and got.g, err = err, waited = redis.clock() - t0 }
    end)
  end
  return r
end
local function all(threads) for _, t in ipairs(threads) do assert(ngx.thread.wait(t)) end end
local function count(t) local n = 0; for _ in pairs(t) do n = n + 1 end; return n end

-- new_call -------------------------------------------------------------------------------------------------------------
local SENT = { no = 3, made = 1, gen = GEN, known = 1, serving = 11, tail = 99999999999999, late = 5, expired = 4 }
local function caller(over)
  local c = { evals = {}, applied = {} }; over = over or {}
  c.call = batch.new_call({
    state = { begin = over.begin or function() return SENT end,
      apply = over.apply or function(_, q, sent, rep) c.applied[#c.applied + 1] = { q, sent, rep }; return true end },
    eval = over.eval or function(...) c.evals[#c.evals + 1] = { ... }; return reply(1, 1) end,
    random = over.random or require("resty.random").bytes, locks = locks, clock = function() return 500 end })
  return c
end
it("T9.11 what one call sends, and in which order", function()
  local c = caller(); local rep = c.call(Q, 7); eq(rep, reply(1, 1)); eq(#c.evals, 1)
  local conf, source, sha, key, args, _, budget = unpack(c.evals[1])
  assert(rawequal(conf, Q.redis), "the table of the config itself, where Kong renews the secrets"); eq(source, script.source)
  eq(sha, require("resty.string").to_hex(ngx.sha1_bin(script.source))); eq(key, Q.key); eq(budget, 1.5); eq(#args, 12)
  eq(args[1], GEN); local numbers = {}; for i = 2, 11 do numbers[i - 1] = tonumber(args[i]) end
  eq(numbers, { 1, 11, 99999999999999, 5, 4, 50, 120, 1000, 14400, 7 })
  assert(rawequal(c.applied[1][1], Q) and rawequal(c.applied[1][2], SENT) and rawequal(c.applied[1][3], rep), "apply gets the queue, what begin gave, and the reply")
end)
it("T9.11 no generation yet: an empty string, never the word nil", function()
  local c = caller({ begin = function() return { no = 1, made = 1, known = 0, serving = 0, tail = 0, late = 0, expired = 0 } end })
  c.call(Q, 0); eq(c.evals[1][5][1], ""); eq(tonumber(c.evals[1][5][2]), 0); eq(tonumber(c.evals[1][5][11]), 0)
end)
it("T9.11 a rate keeps all its digits", function()
  local c = caller(); c.call(queue({ admit_rate = 0.1 + 0.2 }), 0); eq(tonumber(c.evals[1][5][7]), 0.1 + 0.2)
end)
it("T9.11 a new generation of 16 random bytes for every call", function()
  local c, seen = caller(), {}
  for i = 1, 2000 do
    c.call(Q, i % 2); local g = c.evals[i][5][12]
    assert(#g == 22 and not g:find("[^%w_-]") and #b64.decode_base64url(g) == 16, "not 22 characters of base64url: " .. tostring(g))
    assert(not seen[g], "twice"); seen[g] = true
  end
end)
it("T9.11 the generation is the bytes that random gave", function()
  local asked; local c = caller({ random = function(n, strong) asked = n; return ("\255"):rep(16) end })
  c.call(Q, 0); eq(asked, 16); eq(c.evals[1][5][12], b64.encode_base64url(("\255"):rep(16)))
end)
it("T9.11 no random bytes: nothing is sent", function()
  local c = caller({ random = function() return nil, "no entropy" end }); local rep, err = c.call(Q, 1)
  eq(rep, nil); eq(type(err), "string"); eq(#c.evals, 0)
end)
it("T9.1 the lot hears when its command goes: after the wait for the lock, before Redis", function()
  local order = {}; local function add(what, v) return function() order[#order + 1] = what; return v end end
  local c = caller({ begin = add("begin", SENT), eval = add("eval", reply(1, 1)) }); c.call(Q, 1, add("sent")); eq(order, { "begin", "sent", "eval" })
  c = caller({ begin = add("no begin") }); c.call(Q, 1, add("sent")); eq(order[#order], "no begin", "nothing went")
end)
it("T9.3 no number for the call (begin fails): nothing is sent", function()
  local c = caller({ begin = function() return nil, "the lock is busy" end }); eq((c.call(Q, 1)), nil); eq(#c.evals, 0)
end)
it("T9.3 a call that fails is not sent again and not applied", function()
  local n = 0; local c = caller({ eval = function() n = n + 1; return nil, "timeout" end }); local rep, err = c.call(Q, 1)
  eq(rep, nil); assert(tostring(err):find("timeout", 1, true), "the reason is told"); eq(n, 1); eq(#c.applied, 0)
end)
it("T9.2 a reply that the state drops is not given out", function()
  local c = caller({ apply = function() return false end }); eq((c.call(Q, 1)), nil); eq(#c.evals, 1)
end)
it("T9.9 every reply that says the config differs is noted, also one that the state drops", function()
  for _, take in ipairs({ 0, 3 }) do for _, applied in ipairs({ true, false }) do
    locks:flush_all(); local says = 0
    local c = caller({ apply = function() return applied end, eval = function() local rep = reply(1, 1); rep[8] = says; return rep end })
    c.call(Q, take); eq(sync.heard(locks, Q, 500), false); says = 1; c.call(Q, take); eq(sync.heard(locks, Q, 500), true)
  end end
end)
it("T9.7 takes and syncs, and two queues of one Redis, do not share a lane", function()
  local c = caller(); local other = queue({ id = "bbbbbbbbbbbb" }); c.call(Q, 1); c.call(Q, 0); c.call(other, 1); c.call(other, 0); c.call(Q, 5)
  local lanes = {}; for i = 1, 4 do local lane = c.evals[i][6]; assert(lane and not lanes[lane], "lane " .. i); lanes[lane] = true end
  eq(c.evals[5][6], c.evals[1][6], "any take of a queue uses the same lane")
end)
it("T9.10 each call carries the four numbers of the config it is given", function()
  local c = caller(); local i = 0
  for at, f in ipairs({ "admit_rate", "claim_window", "max_queue", "ticket_ttl" }) do
    for _, take in ipairs({ 0, 3 }) do
      c.call(queue({ [f] = 777 }), take); i = i + 1; eq(tonumber(c.evals[i][5][6 + at]), 777, f)
      c.call(Q, take); i = i + 1; eq(tonumber(c.evals[i][5][6 + at]), Q[f], f .. " of the other node")
    end
  end
end)

-- lots -----------------------------------------------------------------------------------------------------------------
it("T9.1 a quiet queue sends at once", function()
  local r = rig(); all({ r.guest("a") }); eq(#r.calls, 1); eq(r.calls[1].take, 1); eq(r.out.a.n, 1); eq(r.out.a.g, GEN)
  assert(r.out.a.waited < 0.06, "waited " .. r.out.a.waited); eq(r.issued, 1)
  ngx.sleep(0.15); local t0 = redis.clock(); all({ r.guest("b") }); assert(redis.clock() - t0 < 0.06, "quiet again")
end)
it("T9.1 a busy queue sends 0.1 s after the last lot was sent", function()
  local r = rig(); local g = {}
  for i = 1, 40 do g[i] = r.guest("u" .. i); ngx.sleep(0.01) end
  all(g); assert(#r.calls >= 4 and #r.calls <= 7, #r.calls .. " calls in 0.4 s")
  -- A timer of nginx counts from the time that nginx has kept, so on a busy machine it comes a few ms early.
  for i = 2, #r.calls do local d = r.calls[i].at - r.calls[i - 1].at; assert(d >= 0.09 and d < 0.16, "gap " .. d) end
  eq(count(r.out), 40); eq(r.issued, 40)
end)
it("T9.1 the 0.1 s count from the sending, not from the reply", function()
  local r = rig(function(_, take, i) ngx.sleep(0.25); return reply(i * 10, take) end); local a = r.guest("a"); ngx.sleep(0.05); all({ a, r.guest("b") })
  near(r.calls[2].at - r.calls[1].at, 0.25, 0.05)
end)
it("T9.1 the 0.1 s count from the sending, not from the wait for the lock before it", function()
  local r = rig(); r.before_send = function() ngx.sleep(0.15) end; local a = r.guest("a"); ngx.sleep(0.05); r.B.clock = redis.clock; all({ a, r.guest("b") })
  local d = r.calls[2].at - r.calls[1].at; assert(d >= 0.24, "0.1 s and the wait of 0.15 s, got " .. d)
end)
it("T9.1 one lot of a queue in flight at a time; another queue does not wait for it", function()
  local out, most = 0, 0
  local r = rig(function(q, take, i) if q.id == Q.id then out = out + 1; most = math.max(most, out); ngx.sleep(0.3); out = out - 1 end; return reply(i * 1000, take) end)
  local g = {}; for i = 1, 6 do g[i] = r.guest("u" .. i); ngx.sleep(0.05) end
  local other = r.guest("x", queue({ id = "bbbbbbbbbbbb" })); all({ other }); assert(r.out.x.waited < 0.06, "the other queue waited " .. r.out.x.waited)
  all(g); eq(most, 1); eq(r.saved.x.q, "bbbbbbbbbbbb")
end)
it("T9.2 numbers go out in the order of arrival", function()
  local r = rig(); all({ r.guest("first") }); local g = {}; for i = 1, 20 do g[i] = r.guest("u" .. i) end; all(g)
  eq(#r.calls, 2); eq(r.calls[2].take, 20); for i = 1, 20 do eq(r.out["u" .. i].n, i + 1) end
end)
it("T9.2 fewer numbers than guests: the last ones hear queue_full", function()
  local r = rig(function(_, _, i) return i == 1 and reply(1, 1) or reply(2, 3) end); all({ r.guest("first") })
  local g = {}; for i = 1, 5 do g[i] = r.guest("u" .. i) end; all(g)
  eq({ r.out.u1.n, r.out.u2.n, r.out.u3.n }, { 2, 3, 4 }); eq({ r.out.u4.err, r.out.u5.err }, { "queue_full", "queue_full" }); eq(r.saved.u4, nil)
  eq(r.issued, 4); local text = table.concat(r.log, ","); assert(text:find("unmark u5 id-u5", 1, true), "the mark of a refused guest stays")
end)
it("T9.2 recovering, or no applied reply: the whole lot hears unavailable", function()
  for what, answer in pairs({ recovering = function() return { GEN, 1, 5, 9, 0, 0, 1, 0, 0, 0 } end, dropped = function() return nil, "x" end, raises = function() error("boom") end }) do
    local r = rig(answer); all({ r.guest("a"), r.guest("b") })
    for _, sub in ipairs({ "a", "b" }) do
      eq({ r.out[sub].n, r.out[sub].err }, { nil, "unavailable" }, what); assert(r.out[sub].waited < 0.3, what .. " waited " .. r.out[sub].waited)
      assert(table.concat(r.log, ","):find("unmark " .. sub .. " id-" .. sub, 1, true), what .. ": the mark stays")
    end
    eq(count(r.saved), 0, what); eq(r.issued, 0, what)
  end
end)
it("T9.3 a lot that failed is not sent again; the next one goes on", function()
  local r = rig(function(_, take, i) if i == 1 then return nil, "timeout" elseif i == 2 then error("boom") end; return reply(50, take) end)
  all({ r.guest("a") }); all({ r.guest("b") }); ngx.sleep(0.25); eq(#r.calls, 2, "nobody waits, so nothing is sent"); all({ r.guest("c") }); eq(#r.calls, 3); eq(r.out.c.n, 50)
end)
it("T9.3 number 1,001 of the waiting lot is refused at once; the lot in flight does not count", function()
  local r = rig(function(_, take, i) ngx.sleep(0.3); return reply(i * 10000, take) end); local g = { r.guest("fly") }; ngx.sleep(0.05); eq(#r.calls, 1)
  for i = 1, 1000 do g[#g + 1] = r.guest("u" .. i) end
  local late = r.guest("late"); all({ late }); eq(r.out.late.err, "unavailable"); assert(r.out.late.waited < 0.1, "waited " .. r.out.late.waited)
  assert(table.concat(r.log, ","):find("unmark late id-late", 1, true), "the mark of a refused guest stays")
  local other = r.guest("x", queue({ id = "bbbbbbbbbbbb" })); g[#g + 1] = other
  all(g); eq(r.out.u1000.n, 30999, "the third call, after the one of the other queue"); eq(r.calls[#r.calls].take, 1000); eq(r.out.x.err, nil, "the limit is for each queue")
end)
it("T9.4 the ticket is saved, then the mark goes, then the guest wakes", function()
  local r = rig(); all({ r.guest("a") }); eq(r.log, { "save a", "unmark a id-a", "wake a" })
end)
it("T9.4 a guest who gave up after 4 s still gets the ticket saved", function()
  local r = rig(function(_, take) ngx.sleep(4.5); return reply(7, take) end); local a = r.guest("a"); ngx.sleep(3.8); eq(r.out.a, nil, "waits 4 s")
  all({ a }); eq(r.out.a.err, "unavailable"); near(r.out.a.waited, 4, 0.15); eq(r.saved.a, nil); eq(#r.log, 1, "the mark is left to the lot")
  ngx.sleep(0.8); eq(r.saved.a, { q = Q.id, g = GEN, n = 7 }); eq(r.log[3], "unmark a id-a")
end)
it("T9.4 a dict that is full, or raises, keeps nobody waiting; the number is still good", function()
  local n = 0; local users = { save = function() n = n + 1; if n == 1 then return false end; error("boom") end, unmark = function() end }
  local r = rig(nil, { users = users }); all({ r.guest("a") }); eq(r.out.a.n, 1); all({ r.guest("b"), r.guest("c") })
  for _, sub in ipairs({ "b", "c" }) do assert(r.out[sub].waited < 0.3, sub .. " waited " .. r.out[sub].waited) end
  all({ r.guest("d") }); eq(#r.calls, 3, "the queue goes on")
end)
-- The module may keep ngx.timer.at in a local, so it is loaded again with ours in place.
local function with_timer(at, fn)
  local name, real = "kong.plugins.waiting-room.batch", ngx.timer.at; local kept = package.loaded[name]
  package.loaded[name], ngx.timer.at = nil, at; local old = batch; batch = require(name)
  local ok, err = pcall(fn); batch, ngx.timer.at, package.loaded[name] = old, real, kept; assert(ok, err)
end
it("T9.5 no timer (the worker is leaving): 503 at once, and the next guest tries again", function()
  local broken, real = true, ngx.timer.at
  with_timer(function(...) if broken then return nil, "process exiting" end; return real(...) end, function()
    local r = rig(); all({ r.guest("a") }); eq(r.out.a.err, "unavailable"); assert(r.out.a.waited < 0.1); eq(#r.calls, 0)
    assert(table.concat(r.log, ","):find("unmark a id-a", 1, true), "the mark stays"); broken = false; all({ r.guest("b") }); eq(r.out.b.n, 1); eq(r.calls[1].take, 1, "a is not in the lot")
  end)
end)
it("T9.5 no timer for the next lot when the one in flight ends: its guests hear 503 at once", function()
  local real, n = ngx.timer.at, 0
  with_timer(function(...) n = n + 1; if n == 2 then return nil, "process exiting" end; return real(...) end, function()
    local r = rig(function(_, take, i) ngx.sleep(0.2); return reply(i, take) end); local a = r.guest("a"); ngx.sleep(0.05); all({ a, r.guest("b") })
    eq(r.out.a.n, 1); eq(r.out.b.err, "unavailable"); assert(r.out.b.waited < 0.4, "waited " .. r.out.b.waited); assert(table.concat(r.log, ","):find("unmark b id-b", 1, true), "the mark stays")
    all({ r.guest("c") }); eq(r.out.c.n, 2, "the queue goes on")
  end)
end)
it("T9.5 the timer fires early because the worker is leaving: 503 at once", function()
  local real = ngx.timer.at
  with_timer(function(_, fn, ...) return real(0.001, function(_, ...) return fn(true, ...) end, ...) end, function()
    local r = rig(); all({ r.guest("a"), r.guest("b") }); for _, sub in ipairs({ "a", "b" }) do eq(r.out[sub].err, "unavailable"); assert(r.out[sub].waited < 0.2) end
    eq(#r.calls, 0); assert(table.concat(r.log, ","):find("unmark b id-b", 1, true), "the mark stays")
  end)
end)
it("T9.10 a new config is used by the next lot", function()
  local r = rig(function(_, take, i) ngx.sleep(0.2); return reply(i * 10, take) end); local a = r.guest("a"); ngx.sleep(0.05); local new = queue({ admit_rate = 0 })
  all({ a, r.guest("b"), r.guest("c", new) }); eq(#r.calls, 2); eq(r.calls[1].q.admit_rate, 50); eq(r.calls[2].q.admit_rate, 0)
end)
T.done()
