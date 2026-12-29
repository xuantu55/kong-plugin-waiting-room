-- The decision table, in its order, and the slot of a late number.
local T = require "t"
local decide = require "kong.plugins.waiting-room.decide"
local it, eq, near = T.it, T.eq, T.near
local NOW, G, OLD = 1700000000.25, ("A"):rep(22), ("B"):rep(22)

local function view(o)
  local v = { gen = G, known = true, serving = 1000, tail = 5000, late = 800, expired = 500, recovering = false, redis_ok = true, can_take = true }
  for k, x in pairs(o or {}) do if x == "none" then v[k] = nil else v[k] = x end end
  return v
end
local function q(o)
  local c = { admit_rate = 50, claim_window = 120, max_queue = 100000, ticket_ttl = 14400 }
  for k, x in pairs(o or {}) do c[k] = x end
  return c
end
local function half() return 0.5 end
local function run(ticket, v, conf, random, now)
  ticket.g = ticket.g or G
  return decide.run(view(v), ticket, q(conf), now or NOW, random or half)
end
local function status(ticket, v, conf) return run(ticket, v, conf).status end

it("T3.1 a node that knows no generation: unknown, asked again after exactly 1 s", function()
  eq(run({ n = 1 }, { gen = "none", serving = 0, tail = 0, late = 0, expired = 0, redis_ok = false, can_take = false, recovering = true }), { status = "unknown", after = 1 })
  eq(run({ n = 1, nb = NOW }, { gen = "none", recovering = false }), { status = "unknown", after = 1 })
end)
it("T3.1 another generation: unknown while recovering, expired after it", function()
  eq(run({ g = OLD, n = 900 }, { recovering = true }), { status = "unknown", after = 1 })
  eq(run({ g = OLD, n = 900 }), { status = "expired" })
end)
it("T3.1 the edges of expired, late and serving", function()
  eq(status({ n = 499 }), "expired"); eq(status({ n = 500 }), "expired")
  eq(status({ n = 501 }), "waiting"); eq(status({ n = 800 }), "waiting")
  for _, n in ipairs({ 501, 800 }) do
    local r = run({ n = n }); eq(r.nb, decide.slot(n, NOW, 120), "nb of " .. n); eq(r.position, 0)
  end
  for _, n in ipairs({ 801, 1000 }) do eq(run({ n = n }), { status = "admitted", from = NOW }, tostring(n)) end
  local r = run({ n = 1001 }); eq(r.status, "waiting"); eq(r.position, 1); eq(r.nb, nil)
  eq(run({ n = 1240 }).position, 240)
end)
it("T3.1 the edges of a ticket with nb", function()
  local function at(d) return run({ n = 700, nb = NOW - d }) end
  eq(at(-0.001).status, "waiting"); eq(at(-0.001).nb, NOW + 0.001)
  eq(at(0), { status = "admitted", from = NOW })
  eq(at(9.75), { status = "admitted", from = NOW - 9.75 })
  eq(at(10), { status = "admitted", from = NOW - 10 })
  eq(at(10.001), { status = "expired" })
end)
it("T3.1 a number that is served but not late yet is admitted, also while recovering and without Redis", function()
  eq(status({ n = 900 }, { recovering = true, can_take = false }), "admitted")
  eq(status({ n = 900 }, { redis_ok = false, can_take = false }), "admitted")
  eq(status({ n = 700, nb = NOW - 1 }, { redis_ok = false, recovering = true, can_take = false }), "admitted")
end)
it("T3.2 the order of the rows", function()
  eq(run({ n = 100, nb = NOW - 5 }), { status = "admitted", from = NOW - 5 }, "an open slot wins from expired")
  eq(status({ n = 100, nb = NOW + 5 }), "waiting", "a slot to come wins from expired")
  eq(status({ n = 2000, nb = NOW - 11 }), "expired", "a missed slot, although the number still waits")
  eq(status({ g = OLD, n = 900, nb = NOW - 5 }), "expired", "the generation goes before the slot")
  eq(status({ g = OLD, n = 900, nb = NOW - 5 }, { recovering = true }), "unknown")
  eq(status({ n = 900 }, { late = 900, expired = 900 }), "expired", "expired goes before late")
end)
it("T3.3 slot is the one of the Python model", function()
  local list = require "unit.slot_vectors"; eq(#list, 1000)
  for i, x in ipairs(list) do eq(decide.slot(x[1], x[2], x[3]), x[4], "vector " .. i) end
end)
it("T3.3 asking at another moment moves no slot", function()
  for n = 1, 200 do
    local first = decide.slot(n, NOW, 120); local cycle = math.floor(first / 120)
    eq(first >= NOW, true)
    for _, part in ipairs({ 0, 0.3, 0.9, 1 }) do
      eq(decide.slot(n, NOW + (first - NOW) * part, 120), first, "asked before it")
    end
    local start = cycle * 120
    eq(decide.slot(n, start, 120), first, "asked at the start of its cycle")
    local after = decide.slot(n, first + 0.001, 120)
    eq(math.floor(after / 120), cycle + 1, "asked after it: the next cycle")
  end
end)
it("T3.4 paused: those whose turn came go in, the others wait without an ETA", function()
  eq(run({ n = 1000 }, nil, { admit_rate = 0 }), { status = "admitted", from = NOW })
  eq(run({ n = 1001 }, nil, { admit_rate = 0 }), { status = "waiting", position = 1, after = 7.75 })
  eq(run({ n = 1001 }, nil, { admit_rate = 0 }, function() return 0 end).after, 7)
  local late = run({ n = 700 }, nil, { admit_rate = 0 }); eq(late.eta, late.nb - NOW, "a slot is a fixed moment, also when paused")
end)
it("T3.5 when to ask again", function()
  local function after(ahead, random, rate) return run({ n = 1000 + ahead }, nil, { admit_rate = rate or 50 }, function() return random end).after end
  near(after(1, 0), 0.5, 1e-9, "never sooner than 0.5 s"); near(after(1, 0.999), 0.9995, 1e-9)
  near(after(25, 0), 0.5, 1e-9); near(after(100, 0), 2, 1e-9); near(after(100, 0.5), 2.25, 1e-9)
  near(after(400, 0), 8, 1e-9, "8 s is not above 8 s"); near(after(400, 0.999), 8.4995, 1e-9)
  near(after(401, 0), 7, 1e-9); near(after(401, 0.5), 7.75, 1e-9); near(after(4000, 0.999), 8.4985, 1e-9)
  near(after(3, 0, 0.5), 6, 1e-9, "a rate below one")
  for ahead = 1, 1000 do local a = after(ahead, 0.999999); eq(a >= 0.5 and a <= 8.5, true, "after for " .. ahead) end
end)
it("T3.5 the ETA is null without Redis and the pace of asking stays", function()
  eq(run({ n = 1100 }), { status = "waiting", position = 100, eta = 2, after = 2.25 })
  eq(run({ n = 1100 }, { redis_ok = false, can_take = false }), { status = "waiting", position = 100, after = 2.25 })
  eq(run({ n = 1100 }, { recovering = true, can_take = false }), { status = "waiting", position = 100, eta = 2, after = 2.25 }, "recovery alone hides no ETA")
  eq(run({ n = 1001 }).eta, 0.02, "not rounded here")
  eq(run({ n = 1001 }, nil, { admit_rate = 0.5 }), { status = "waiting", position = 1, eta = 2, after = 2.25 }, "less than one guest a second")
end)
it("T3.5 a rate so small that the ETA is no number: null, as when paused, and the pace of asking stays", function()
  eq(run({ n = 11000 }, nil, { admit_rate = 1e-305 }), { status = "waiting", position = 10000, after = 7.75 })
  eq(run({ n = 11000 }, nil, { admit_rate = 1e-300 }).eta, 10000 / 1e-300, "a big number is still a number")
end)
it("T3.5 a ticket with nb: position 0, ETA and next question at nb, with or without Redis", function()
  for _, ok in ipairs({ true, false }) do
    eq(run({ n = 700, nb = NOW + 42.5 }, { redis_ok = ok }), { status = "waiting", position = 0, eta = 42.5, after = 42.5, nb = NOW + 42.5 })
    local r = run({ n = 700 }, { redis_ok = ok }); local nb = decide.slot(700, NOW, 120)
    eq(r, { status = "waiting", position = 0, eta = nb - NOW, after = nb - NOW, nb = nb }, "just given its slot")
  end
end)
T.done()
