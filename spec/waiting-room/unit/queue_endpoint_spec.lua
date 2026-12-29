-- POST takes a number, GET asks for the turn.
-- Real: identity, token, decide, response, users with its dict. Fake: state, batch, metrics, Kong, the clock, random, new_id.
local T = require "t"
local token = require "kong.plugins.waiting-room.token"
local identity = require "kong.plugins.waiting-room.identity"
local decide = require "kong.plugins.waiting-room.decide"
local users = require "kong.plugins.waiting-room.users"
local queue_endpoint = require "kong.plugins.waiting-room.queue_endpoint"
local it, eq, near = T.it, T.eq, T.near
local NOW, G, G2 = 1700000000.25, ("A"):rep(22), ("B"):rep(21) .. "A"
local A, B, EMPTY = { id = "a", secret = ("a"):rep(32) }, { id = "b", secret = ("b"):rep(32) }, { id = "e", secret = "" }
local COUNTERS = { admitted_total = 1, late_total = 1, expired_total = 1, would_wait_total = 1, rejected_total = 2 }   -- 2: with a reason

local function only(name, t) return setmetatable(t, { __index = function(_, k) error(name .. "." .. tostring(k) .. " may not be used", 2) end }) end
local function with(t, o) local c = {}; for k, v in pairs(t) do c[k] = v end; for k, v in pairs(o or {}) do c[k] = v end; return c end
local function rejected(reason) return { ["rejected_total{" .. reason .. "}"] = 1 } end
local EXPIRED = { ["rejected_total{ticket_expired}"] = 1, expired_total = 1 }
local LET_IN = { would_wait_total = 1, admitted_total = 1 }

-- Kong with only what the module may use. who = false: nobody.
local function kong_of(who, method, headers, log)
  return only("kong", {
    client = only("kong.client", {
      get_consumer = function() if who ~= false then return { id = who or "guest-u1" } end end,
      get_credential = function() if who ~= false then return { id = "k" } end end,
    }),
    request = only("kong.request", { get_method = function() return method end, get_header = function(name) return headers[name:lower()] end }),
    ctx = only("kong.ctx", { shared = {} }),
    service = only("kong.service", { request = only("kong.service.request", { clear_header = function() end }) }),
    log = setmetatable({}, { __index = function() return log end, __call = function(_, ...) log(...) end }),
  })
end
-- The numbers of the queue are those of q. A plugin that disagrees has others in its config, and they do not count.
local CONF = { role = "queue_endpoint", queue = "loan", identity = { source = "consumer" }, signing_keys = { A }, enforce = true, pass_ttl = 600,
  admit_rate = 77, claim_window = 300, max_queue = 5, ticket_ttl = 900 }
local function sub(who) return identity.sub("loan", identity.get(CONF, kong_of(who))) end
local SUB = sub()

-- One node. Fields to change: now, view, q, conf, on, before = { [call of users] = function run after or before it }, take = what the batch does.
local function node(o)
  local w = { now = NOW, dict = ngx.shared.kong_waiting_room, conf = CONF, on = {}, before = {}, takes = 0, ids = 0, held = {},
    q = { id = "aaaaaaaaaaaa", name = "loan", key = "waiting-room:{wr:loan}", admit_rate = 10, claim_window = 120, max_queue = 1000, ticket_ttl = 14400, conflict = false },
    view = { gen = G, known = true, serving = 100, tail = 200, late = 50, expired = 20, recovering = false, redis_ok = true, can_take = true, age = 0.1 } }
  for k, v in pairs(o or {}) do w[k] = v end
  if not w.keep then w.dict:flush_all(); w.dict:flush_expired() end
  w.users = users.new({ dict = w.dict })
  local state = only("state", { get = function(_, q) eq(q, w.q, "queue of state:get"); return with(w.view) end })
  local function through(name) return function(_, ...)
    assert(name ~= "mark" or w.method == "POST", "only a POST takes a number")
    if w.before[name] then w.before[name]() end
    local a = w.users[name](w.users, ...); if w.on[name] then w.on[name]() end; return a
  end end
  -- The batch writes the ticket before it wakes the guest, so a save here would be a late second one.
  local seen = only("users", { find = through("find"), renew = through("renew"), mark = through("mark"), unmark = through("unmark") })
  local batch = only("batch", { take = function(_, q, item)
    assert(w.method == "POST", "a GET never asks Redis"); assert(w.take, "no new number is wanted here"); eq(q, w.q, "queue of batch:take")
    eq(item, { sub = item.sub, id = "r" .. w.ids }, "item"); w.takes = w.takes + 1
    w.users:unmark(q, item.sub, item.id); eq(w.users:mark(q, item.sub, item.id), true, "the mark is there, with the id of the request")
    return w.take(item)
  end })
  local metrics = only("metrics", { count = function(_, queue, name, by, reason, role)
    eq(queue, "loan", "label queue"); eq(role, reason and "queue_endpoint", "label role"); eq({ name, reason ~= nil }, { name, COUNTERS[name] == 2 }, "reason"); assert(COUNTERS[name], "not counted here: " .. name)
    local key = name .. (reason and "{" .. reason .. "}" or ""); w.counts[key] = (w.counts[key] or 0) + (by or 1)
  end })
  local deps = { metrics = metrics, random = function() return 0.5 end, new_id = function() w.ids = w.ids + 1; return "r" .. w.ids end }
  if not w.wall then deps.now = function() return w.now end end
  if not w.no_dict then deps.state, deps.users, deps.batch = state, seen, batch end
  w.E = queue_endpoint.new(deps)
  return w
end
-- What the batch does with a number: write the ticket, remove the mark, wake the guest.
local function gives(w, n, g, before)
  w.take = function(item)
    if before then before() end
    w.users:save(w.q, item.sub, { g = g or G, n = n }); w.users:unmark(w.q, item.sub, item.id); return { g = g or G, n = n }
  end
  return w
end
local function marked(w) local free = w.users:mark(w.q, SUB, "probe"); w.users:unmark(w.q, SUB, "probe"); return not free end
local function have(w, n, o) assert(w.users:save(w.q, SUB, with({ g = G, n = n }, o))); return w end

-- o: ticket, who, conf (changes) -> { code, body, headers, counts }
local function ask(w, method, o)
  o = o or {}; w.method, w.counts = method, {}
  local conf, logs = with(w.conf, o.conf), {}
  local function log(...) for _, v in ipairs({ ... }) do logs[#logs + 1] = tostring(v) end end
  local q = w.q; if o.no_queue then q = nil end
  local code, body, headers = w.E:handle(conf, q, kong_of(o.who, method, { ["x-waiting-room-ticket"] = o.ticket }, log))
  eq({ body.schema_version, body.source, headers["Cache-Control"] }, { 1, "waiting-room", "no-store" }, "every answer")
  local text = table.concat(logs, " ")
  for _, private in ipairs({ A.secret, B.secret, sub(o.who or nil), o.who or "guest-u1", o.ticket or "eyJ", body.ticket or "eyJ", body.pass or "eyJ" }) do
    assert(not text:find(private, 1, true), "something private in the log: " .. text)
  end
  return { code = code, body = body, headers = headers, counts = w.counts }
end
local function post(w, o) return ask(w, "POST", o) end
local function get(w, ticket, o) return ask(w, "GET", with({ ticket = ticket }, o)) end
-- A ticket with `left` seconds to go at NOW + 0.75 (its end is a whole second).
local function ticket(n, o)
  o = o or {}
  return (assert(token.sign_ticket({ o.key or A }, { q = o.queue or "loan", sub = o.sub or SUB, g = o.g or G, n = n, nb = o.nb }, NOW, o.left or 14400)))
end
local function claims(w, jwt, typ, keys) local c, err = token.check(keys or { A }, jwt, typ, "loan", SUB, w.now); eq(err, nil, typ); return c end

local function refused(r, code, reason, after, counts)
  eq({ r.code, r.body.status, r.body.reason }, { code, "error", reason }, "answer"); eq(r.body.retry, { after_seconds = after }, "retry")
  eq(r.headers["Retry-After"], tostring(math.ceil(after))); eq(r.counts, counts or rejected(reason), "counters")
end
-- o: from (now), dry, counts
local function admitted(w, r, o)
  o = o or {}; local from = math.floor(o.from or w.now); eq({ r.code, r.body.status, r.body.ticket }, { 200, "admitted" }, "answer")
  eq(claims(w, r.body.pass, "wr-pass"), { typ = "wr-pass", q = "loan", sub = SUB, iat = from, exp = from + 600, dry = o.dry }, "pass")
  eq(r.body.pass_expires_in, from + 600 - math.floor(w.now), "pass_expires_in"); eq(r.counts, o.counts or { admitted_total = 1 }, "counters")
end
local function dry_pass(w, r, counts) admitted(w, r, { dry = true, counts = counts or LET_IN }) end
-- o: ticket = { n, g, nb } or nil for "none", eta, after, counts. -> the claims of the new ticket
local function waits(w, r, position, o)
  eq({ r.code, r.body.status, r.body.pass, r.body.position }, { 200, "waiting", nil, position }, "answer")
  if o.eta then eq(r.body.eta_seconds, o.eta, "eta") end
  if o.after then eq(r.body.retry.after_seconds, o.after, "after") end
  eq(r.counts, o.counts or {}, "counters"); eq(r.body.ticket ~= nil, o.ticket ~= nil, "a new ticket")
  if not o.ticket then return end
  local c = claims(w, r.body.ticket, "wr-ticket", o.keys); eq({ c.g, c.n, c.nb }, { o.ticket.g or G, o.ticket.n, o.ticket.nb }, "g, n, nb")
  eq(c.iat, math.floor(w.now), "signed now"); assert(c.exp >= c.iat + w.q.ticket_ttl, "a whole life"); return c
end
-- The life of the only ticket in the dict: the key with the place.
local function life(w)
  local found; for _, k in ipairs(w.dict:get_keys(0)) do if k:sub(1, 1) == "h" then assert(not found, "two tickets"); found = w.dict:ttl(k) end end
  return found
end
local function slot(w, n) return math.ceil(decide.slot(n, w.now, w.q.claim_window) * 1000) / 1000 end

it("T10.1 POST takes a number and answers with the ticket", function()
  local w = gives(node(), 150); local r = post(w); waits(w, r, 50, { ticket = { n = 150 }, eta = 5, after = 5.3 })
  eq(w.takes, 1); eq(marked(w), false); eq(w.users:find(w.q, SUB), { g = G, n = 150 })
end)
it("T10.1 a ticket of this node that is still good: no Redis, also when there is no Redis", function()
  for _, view in ipairs({ {}, { redis_ok = false, can_take = false }, { recovering = true, can_take = false } }) do
    local w = have(node(), 150); w.view = with(w.view, view); waits(w, post(w), 50, { ticket = { n = 150 } }); eq(marked(w), false)
    w = have(node(), 80); w.view = with(w.view, view); admitted(w, post(w)); admitted(w, post(w))
  end
end)
it("T10.1 no number while the node has no Redis or recovers: 503 at once, no mark", function()
  for _, view in ipairs({ { redis_ok = false }, { recovering = true }, { gen = false, known = false, recovering = true, redis_ok = false } }) do
    local w = node(); w.view = with(w.view, view); w.view.can_take = false; w.view.gen = w.view.gen or nil
    refused(post(w), 503, "unavailable", 1.5); eq(w.dict:get_keys(0), {}, "nothing written")
  end
end)
it("T10.1 another request of this user is taking a number: 503, again after exactly 1 s, its mark stays", function()
  local w = node(); w.users:mark(w.q, SUB, "other"); refused(post(w), 503, "unavailable", 1, rejected("busy")) -- no failure: its own reason in the metric
  eq(marked(w), true, "the mark of the other is still there")
end)
it("T10.1 the batch gives no number: its reason, and the mark is left to the batch", function()
  for reason, after in pairs({ unavailable = 1.5, queue_full = 7.8 }) do
    local w = node(); w.take = function() return nil, reason end
    refused(post(w), 503, reason, after); eq(w.takes, 1, "asked once"); eq(marked(w), true, "after batch:take the mark is not ours")
  end
end)
it("T10.1 a ticket of this node that lost its turn: a new number, no 410", function()
  for what, case in pairs({ expired = { 20 }, slot_missed = { 40, { nb = NOW - 10.01 } }, other_queue_life = { 150, { g = G2 } } }) do
    local w = gives(have(node(), case[1], case[2]), 160); local ok, err = pcall(function() waits(w, post(w), 60, { ticket = { n = 160 } }); eq(w.takes, 1) end)
    assert(ok, what .. ": " .. tostring(err))
  end
end)
it("T10.1 a lost ticket and no Redis: 503", function()
  local w = have(node(), 20); w.view.redis_ok, w.view.can_take = false, false; refused(post(w), 503, "unavailable", 1.5)
end)
it("T10.1 a ticket that the node cannot judge yet is not thrown away: 503 after 1 s", function()
  for _, view in ipairs({ { gen = G2 }, {} }) do
    local w = have(node(), 150); w.view = with(w.view, view); if not view.gen then w.view.gen = nil end
    w.view.recovering, w.view.can_take = true, false; refused(post(w), 503, "unavailable", 1); eq(w.users:find(w.q, SUB).n, 150)
  end
end)
it("T10.1 after the wait in the batch, the clock and the numbers are read again", function()
  local w = node(); gives(w, 150, G, function() w.now = NOW + 3.5; w.view.serving = 150 end); admitted(w, post(w), { from = NOW + 3.5 })
  w = node(); gives(w, 150, G2, function() w.now = NOW + 3.5; w.view.gen = G2; w.view.serving = 140 end); waits(w, post(w), 10, { ticket = { n = 150, g = G2 } })
end)
it("T10.1 the new number is already over, or of a queue the node does not know: one answer, one number", function()
  local w = gives(node(), 20); refused(post(w), 410, "ticket_expired", 1.3, EXPIRED); eq(w.takes, 1)
  w = gives(node(), 150, G2, function() w.view.recovering = true end); refused(post(w), 503, "unavailable", 1); eq(w.takes, 1)
end)
it("T10.1 without the shared dict, or without the queue: 503", function()
  for _, w in ipairs({ node({ no_dict = true }), node() }) do
    for _, r in ipairs({ post(w, { no_queue = not w.no_dict }), get(w, ticket(150), { no_queue = not w.no_dict }) }) do
      eq({ r.code, r.body.reason, r.counts }, { 503, "unavailable", rejected("unavailable") }); near(r.body.retry.after_seconds, 1.5, 0.5)
    end
  end
end)
it("T10.1 no clock given: the wall clock", function()
  local w = gives(node({ wall = true }), 150); ngx.update_time(); w.now = ngx.now(); local r = post(w)
  near(claims(w, r.body.ticket, "wr-ticket").iat, ngx.now(), 1.1)
end)
it("T10.2 the request before has just finished: its ticket is used, the mark goes, no second number", function()
  for n, position in pairs({ [150] = 50, [100] = false }) do
    local w = node(); w.on.mark = function() have(w, n) end
    local r = post(w); if position then waits(w, r, position, { ticket = { n = n } }) else admitted(w, r) end; eq(marked(w), false)
  end
end)
it("T10.2 the same, and the queue has a new life since the first look", function()
  local w = node(); w.on.mark = function() w.view.gen = G2; have(w, 150, { g = G2 }) end
  waits(w, post(w), 50, { ticket = { n = 150, g = G2 } }); eq(marked(w), false)
  -- Another worker may do it between any two steps, so the numbers must be read after the ticket.
  w = node(); local second = false; w.on.mark = function() second = true end
  w.before.find = function() if second then w.view.gen = G2; have(w, 150, { g = G2 }) end end
  waits(w, post(w), 50, { ticket = { n = 150, g = G2 } }); eq(marked(w), false)
end)
it("T10.2 the node may take no more numbers by the time the mark is set: 503 at once, the mark goes, no question to Redis", function()
  for _, first in ipairs({ 20, false }) do
    local w = node(); if first then have(w, first) end; w.on.mark = function() w.view.recovering, w.view.can_take = true, false end
    refused(post(w), 503, "unavailable", 1.5); eq(marked(w), false)
  end
end)
it("T10.2 the same, and the node cannot judge that ticket yet: 503, the mark goes", function()
  local w = node(); w.on.mark = function() w.view.recovering = true; have(w, 150, { g = G2 }) end
  refused(post(w), 503, "unavailable", 1); eq(marked(w), false)
end)
it("T10.3 a number that is let in already: the pass comes with the POST", function()
  local w = gives(node(), 100); admitted(w, post(w)); w = gives(node(), 101); waits(w, post(w), 1, { ticket = { n = 101 }, eta = 1, after = 0.8 })
end)
it("T10.4 GET with a missing or wrong ticket: 400", function()
  local w, good = node(), ticket(150)
  local pass = assert(token.sign_pass({ A }, { q = "loan", sub = SUB }, NOW, 600))
  for what, t in pairs({ none = false, text = "abc", cut = good:sub(1, -5), key = ticket(150, { key = B }), user = ticket(150, { sub = sub("u2") }),
    queue = ticket(150, { queue = "card" }), pass = pass }) do
    local ok, err = pcall(function() refused(get(w, t or nil), 400, "ticket_invalid", 1.3) end); assert(ok, what .. ": " .. tostring(err))
  end
end)
it("T10.4 GET with a ticket past its end: 410, after 5 s for the clocks", function()
  local w, t = node(), ticket(150, { left = 600 }); w.now = 1700000605; waits(w, get(w, t), 50, { ticket = { n = 150 } })
  w.now = 1700000605.001; refused(get(w, t), 410, "ticket_expired", 1.3, EXPIRED)
end)
it("T10.4 GET with a lost turn: 410", function()
  local w = node(); refused(get(w, ticket(20)), 410, "ticket_expired", 1.3, EXPIRED); refused(get(w, ticket(150, { g = G2 })), 410, "ticket_expired", 1.3, EXPIRED)
  refused(get(w, ticket(40, { nb = NOW - 10.25 })), 410, "ticket_expired", 1.3, EXPIRED)
end)
it("T10.4 GET while the life of the queue is not known, or may come back: 503, again after exactly 1 s", function()
  local w = node(); w.view.recovering, w.view.can_take = true, false
  refused(get(w, ticket(150, { g = G2 })), 503, "unavailable", 1); w.view.gen = nil; refused(get(w, ticket(150)), 503, "unavailable", 1)
end)
it("T10.4 GET, the numbers at the edges: expired, late, serving", function()
  local w = node(); eq(get(w, ticket(20)).code, 410)
  for _, n in ipairs({ 21, 50 }) do local nb = slot(w, n); waits(w, get(w, ticket(n)), 0, { ticket = { n = n, nb = nb }, counts = { late_total = 1 } }) end
  admitted(w, get(w, ticket(51))); admitted(w, get(w, ticket(100))); waits(w, get(w, ticket(101)), 1, { eta = 1, after = 0.8 })
end)
it("T10.4 GET in a paused queue: no ETA, but a time to ask again", function()
  local w = node(); w.q.admit_rate = 0; waits(w, get(w, ticket(101)), 1, { eta = ngx.null, after = 7.8 })
end)
it("T10.4 another method: 405 with Allow, before the identity, and no number", function()
  for _, method in ipairs({ "PUT", "DELETE", "HEAD", "OPTIONS", "PATCH" }) do for _, who in ipairs({ "u1", false }) do for _, enforce in ipairs({ true, false }) do
    local w = node(); local r = ask(w, method, { who = who, ticket = ticket(80), conf = { enforce = enforce } })
    refused(r, 405, "method_not_allowed", 1.3, enforce and rejected("method_not_allowed") or {}); eq(r.headers.Allow, "GET, POST"); eq(w.dict:get_keys(0), {})
  end end end
end)
it("T10.5 GET signs the ticket again under half of its life, not at exactly half", function()
  local w, t = node(), ticket(150); w.now = 1700007200; waits(w, get(w, t), 50, {})
  w.now = 1700007200.25; local c = waits(w, get(w, t), 50, { ticket = { n = 150 } }); eq(c.exp, 1700007200 + 14400)
end)
it("T10.5 a guest who waits longer than ticket_ttl keeps the number, also for a POST", function()
  local w = gives(node({ wall = true }), 150); w.q.ticket_ttl = 2; ngx.update_time(); w.now = ngx.now()
  local t = post(w).body.ticket; w.take = nil
  for _ = 1, 8 do ngx.sleep(0.45); w.now = ngx.now(); local r = get(w, t); eq(r.body.position, 50); t = r.body.ticket or t end
  eq(post(w).body.position, 50)
end)
it("T10.5 a new key at the front signs, the old one behind it still counts", function()
  local w, both = node(), { signing_keys = { B, A } }
  waits(w, get(w, ticket(150, { left = 7000 }), { conf = both }), 50, { ticket = { n = 150 }, keys = { B } })
  waits(w, get(w, ticket(150, { left = 7000 })), 50, { ticket = { n = 150 }, keys = { A } })
end)
it("T10.6 GET too late: a ticket with nb, the dict knows it, POST at that time gets the pass", function()
  local w = have(node(), 40); local nb = slot(w, 40); local wait = math.ceil(nb - NOW)
  local r = get(w, ticket(40)); waits(w, r, 0, { ticket = { n = 40, nb = nb }, counts = { late_total = 1 } })
  near(r.body.retry.after_seconds, wait, 1); eq(r.body.eta_seconds, r.body.retry.after_seconds); near(w.users:find(w.q, SUB).nb, nb, 0.0011)
  w.view.expired = 45; w.now = nb + 0.01; admitted(w, post(w), { from = nb }); admitted(w, get(w, r.body.ticket), { from = nb })
end)
it("T10.6 ticket and dict hold the very same appointment: POST and GET agree up to its last moment", function()
  local w = node(); w.view.late, w.view.serving = 400, 500; have(w, 384); local r = get(w, ticket(384)); local nb = claims(w, r.body.ticket, "wr-ticket").nb
  assert(nb ~= decide.slot(384, NOW, 120), "pick a slot that is no whole millisecond"); assert(w.users:find(w.q, SUB).nb == nb, "not the same")
  w.now = nb + 10; admitted(w, get(w, r.body.ticket), { from = nb }); admitted(w, post(w), { from = nb })
end)
it("T10.6 the same in 2038 and later, where a time in ms needs one bit more", function()
  for i = 0, 200 do
    local now = 2147483700.25 + i; local w = node({ now = now }); w.view.late, w.view.serving, w.view.expired = 400, 500, 0; have(w, 30)
    local r = get(w, (assert(token.sign_ticket({ A }, { q = "loan", sub = SUB, g = G, n = 30 }, now, 14400))))
    assert(claims(w, r.body.ticket, "wr-ticket").nb == w.users:find(w.q, SUB).nb, "not the same at " .. now)
  end
end)
it("T10.6 the slot is open from nb to nb + 10 s, and the pass counts from nb", function()
  local w, nb = node(), NOW + 30; local t = ticket(40, { nb = nb }); w.now = nb - 0.25; waits(w, get(w, t), 0, { eta = 1, after = 1 })
  for _, late in ipairs({ 0, 7, 10 }) do w.now = nb + late; admitted(w, get(w, t), { from = nb }) end
  w.now = nb + 10.25; refused(get(w, t), 410, "ticket_expired", 1.3, EXPIRED)
end)
it("T10.6 an appointment that was told before is not counted again, and it does not move", function()
  local w, nb = node(), NOW + 100; waits(w, get(w, ticket(40, { nb = nb })), 0, {})
  waits(w, get(w, ticket(40, { nb = nb, left = 7000 })), 0, { ticket = { n = 40, nb = nb } })
  have(w, 40, { nb = nb }); waits(w, post(w), 0, { ticket = { n = 40, nb = nb } })
end)
it("T10.6 POST too late: an appointment, counted the first time only", function()
  local w = have(node(), 40); local nb = slot(w, 40); waits(w, post(w), 0, { ticket = { n = 40, nb = nb }, counts = { late_total = 1 } })
  near(w.users:find(w.q, SUB).nb, nb, 0.0011); eq(post(w).counts, {})
end)
it("T10.6 the dict is full: nb is still written", function()
  local w = have(node({ dict = ngx.shared.small }), 40); local i = 0
  repeat i = i + 1 until not w.users:save(w.q, sub("x" .. i), { g = G, n = 1000 + i })
  local nb = slot(w, 40); get(w, ticket(40)); near((w.users:find(w.q, SUB) or {}).nb, nb, 0.0011)
end)
it("T10.6 an appointment later than ticket_ttl: ticket and dict live to the end of the slot", function()
  local w = node(); w.q.claim_window, w.q.ticket_ttl = 600, 600; local n = 21
  while slot(w, n) - NOW < 700 do n = n + 1; w.view.late, w.view.serving = n, n + 50 end
  have(w, n); local nb = slot(w, n); local c = waits(w, get(w, ticket(n)), 0, { ticket = { n = n, nb = nb }, counts = { late_total = 1 } })
  assert(c.exp >= nb + 10); near(life(w), c.exp - w.now, 1.5)
end)
it("T10.7 nobody: 401, no number, also without enforce", function()
  for _, enforce in ipairs({ true, false }) do for _, method in ipairs({ "POST", "GET" }) do for _, no_dict in ipairs({ false, true }) do
    local w = node({ no_dict = no_dict }); local r = ask(w, method, { who = false, ticket = ticket(80), conf = { enforce = enforce } })
    refused(r, 401, "identity_missing", 1.3, enforce and rejected("identity_missing") or {}); eq(w.dict:get_keys(0), {})
  end end end
end)
local DRY = { conf = { enforce = false } }
it("T10.8 enforce off: a real number, and a dry pass at once", function()
  local w = gives(node(), 150); dry_pass(w, post(w, DRY)); eq(w.takes, 1); eq(w.users:find(w.q, SUB).n, 150)
  w.take = nil; dry_pass(w, post(w, DRY)); dry_pass(w, get(w, ticket(150), DRY))
end)
it("T10.8 enforce off: a turn that has come is a dry pass too, but nobody would have waited", function()
  local w = gives(node(), 100); dry_pass(w, post(w, DRY), { admitted_total = 1 }); dry_pass(w, get(w, ticket(100), DRY), { admitted_total = 1 })
  w.now = NOW + 7; admitted(w, get(w, ticket(40, { nb = NOW + 2 }), DRY), { dry = true, from = NOW + 2 })
end)
it("T10.8 enforce off: every failure is a dry pass", function()
  local function check(what, w, r) local ok, err = pcall(dry_pass, w, r); assert(ok, what .. ": " .. tostring(err)) end
  for _, reason in ipairs({ "unavailable", "queue_full" }) do local w = node(); w.take = function() return nil, reason end; check(reason, w, post(w, DRY)) end
  local w = node(); w.view.redis_ok, w.view.can_take = false, false; check("no Redis", w, post(w, DRY))
  w = node(); w.users:mark(w.q, SUB, "other"); check("mark", w, post(w, DRY))
  w = node({ no_dict = true }); check("no dict, POST", w, post(w, DRY)); check("no dict, GET", w, get(w, ticket(150), DRY))
  w = node(); check("no queue", w, post(w, { conf = DRY.conf, no_queue = true }))
  check("no ticket", w, get(w, nil, DRY)); check("bad ticket", w, get(w, "abc", DRY)); check("lost turn", w, get(w, ticket(20), DRY))
  check("other life", w, get(w, ticket(150, { g = G2 }), DRY)); w.view.gen = nil; check("no life known", w, get(w, ticket(150), DRY))
  w = node(); local old = ticket(150, { left = 600 }); w.now = NOW + 700; check("ticket past its end", w, get(w, old, DRY))
end)
it("T10.8 enforce off: the dict is written as with enforce, but late is not counted", function()
  local w = have(node(), 40, { ttl = 100 }); dry_pass(w, get(w, ticket(40), DRY)); near(w.users:find(w.q, SUB).nb, slot(w, 40), 0.0011); near(life(w), 14400, 2)
end)
it("T10.8 nothing can be signed: 503 in both modes, nothing is said to be given", function()
  for _, enforce in ipairs({ true, false }) do
    local o = { conf = { enforce = enforce, signing_keys = { EMPTY, A } } }; local counts = enforce and rejected("unavailable") or {}
    local w = gives(node(), 150); refused(post(w, o), 503, "unavailable", 1.5, counts); refused(get(w, ticket(100), o), 503, "unavailable", 1.5, counts)
    refused(get(w, ticket(40), o), 503, "unavailable", 1.5, counts); refused(get(w, ticket(150, { left = 7000 }), o), 503, "unavailable", 1.5, counts)
  end
end)
it("T10.8 a waiting guest whose ticket is not signed again does not need the key", function()
  waits(node(), get(node(), ticket(150), { conf = { signing_keys = { EMPTY, A } } }), 50, {})
end)
it("T10.9 POST that still waits always brings a fresh ticket", function()
  local w = gives(node(), 150); post(w); w.take = nil
  for i = 1, 3 do w.now = NOW + i; local c = waits(w, post(w), 50, { ticket = { n = 150 } }); eq(c.exp, math.floor(w.now) + 14400) end
end)
it("T10.10 every waiting answer renews the same number in the dict, also without a new ticket", function()
  local w = have(node(), 150, { ttl = 100 }); waits(w, get(w, ticket(150, { left = 8000 })), 50, {}); near(life(w), 14400, 2)
  w = have(node(), 150, { ttl = 100 }); waits(w, get(w, ticket(150, { left = 7000 })), 50, { ticket = { n = 150 } }); near(life(w), 14400, 2)
  w = have(node(), 150, { ttl = 100 }); waits(w, post(w), 50, { ticket = { n = 150 } }); near(life(w), 14400, 2)
end)
it("T10.10 the dict lives at least as long as the ticket the guest holds, also when ticket_ttl got shorter", function()
  local w = have(node(), 150, { ttl = 100 }); w.q.ticket_ttl = 600; waits(w, get(w, ticket(150, { left = 14400 })), 50, {}); near(life(w), 14400, 2)
end)
it("T10.10 the dict has another number: it stays as it is", function()
  for _, o in ipairs({ { 160 }, { 150, G2 } }) do
    local w = have(node(), o[1], { g = o[2], ttl = 100 }); get(w, ticket(150)); get(w, ticket(150, { left = 7000 })); get(w, ticket(40))
    eq(w.users:find(w.q, SUB), { g = o[2] or G, n = o[1] }); near(life(w), 100, 2)
  end
  local w = node(); get(w, ticket(150)); eq(w.dict:get_keys(0), {}, "a GET makes no ticket")
end)
it("T10.10 known limit: a guest who asks only other nodes for ticket_ttl gets a second number here", function()
  local here, there = gives(node(), 150), node({ dict = ngx.shared.small }); here.q.ticket_ttl = 1
  local t = post(here).body.ticket; ngx.sleep(0.6); eq(get(there, t).body.position, 50); ngx.sleep(0.6)
  gives(here, 170); eq(post(here).body.position, 70); eq(here.takes, 2)
end)
it("T10.11 no Redis: a turn that has come is good for a pass at every question, the next number waits", function()
  local w = node(); w.view.redis_ok, w.view.can_take = false, false; local t, late = ticket(100), ticket(40, { nb = NOW - 3 })
  for i = 1, 3 do w.now = NOW + i; admitted(w, get(w, t)); admitted(w, get(w, late), { from = NOW - 3 }) end
  waits(w, get(w, ticket(101)), 1, { eta = ngx.null, after = 0.8 }); have(w, 100); admitted(w, post(w))
end)
T.done()
