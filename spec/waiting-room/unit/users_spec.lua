-- The ticket and the "is taking a number" mark of each user, in one shared dict. No lock: every step is one dict call.
local T = require "t"
local users = require "kong.plugins.waiting-room.users"
local it, eq, near = T.it, T.eq, T.near
local dict, small = ngx.shared.kong_waiting_room, ngx.shared.small
local G, G2, TWIN = ("A"):rep(22), ("B"):rep(21) .. "A", ("A"):rep(12) .. "BBBBBBBBBA"   -- TWIN: the first 8 bytes are those of G
local Q = { id = "aaaaaaaaaaaa", ticket_ttl = 14400 }
local function sub(i) return ("%032x"):format(i) end
local function fresh(d) d = d or dict; ngx.update_time(); d:flush_all(); d:flush_expired(); return users.new({ dict = d }), d end
-- A dict that calls before(name, i) ahead of its i-th call, and once more, with i = count + 1, when told to finish.
local WRITES = { set = true, add = true, incr = true, lpush = true, rpush = true }
local function spy(d, before)
  local p = { n = 0, names = {} }
  return setmetatable(p, { __index = function(_, name) return function(_, ...)
    assert(not WRITES[name], "dict:" .. name .. " may push out the ticket of somebody else")
    p.n = p.n + 1; p.names[p.n] = name; if before then before(p.n) end
    return d[name](d, ...)
  end end })
end

it("T7.1 save, then find", function()
  local u = fresh(); eq(u:find(Q, sub(1)), nil)
  eq(u:save(Q, sub(1), { g = G, n = 7 }), true); eq(u:find(Q, sub(1)), { g = G, n = 7 })
  eq(u:save(Q, sub(1), { g = G2, n = 2 ^ 50 + 1, nb = 1700000042.123456 }), true)
  eq(u:find(Q, sub(1)), { g = G2, n = 2 ^ 50 + 1, nb = 1700000042.123456 }, "the newest ticket wins, no digit is lost")
  eq(u:find(Q, sub(2)), nil, "another user")
end)
it("T7.1 one user in two queues has two tickets", function()
  local u = fresh(); local other = { id = "bbbbbbbbbbbb", ticket_ttl = 14400 }
  u:save(Q, sub(1), { g = G, n = 7 }); eq(u:find(other, sub(1)), nil)
  u:save(other, sub(1), { g = G, n = 9 }); eq(u:find(Q, sub(1)).n, 7); eq(u:find(other, sub(1)).n, 9)
end)
it("T7.1 a ticket lives for ttl, or for ticket_ttl when no ttl is given", function()
  local u = fresh(); local short = { id = Q.id, ticket_ttl = 0.2 }
  u:save(short, sub(1), { g = G, n = 1 }); u:save(short, sub(2), { g = G, n = 2, ttl = 0.6 }); u:save(Q, sub(3), { g = G, n = 3, ttl = 0.2 })
  eq(u:find(Q, sub(1)).n, 1); ngx.sleep(0.35)
  eq(u:find(Q, sub(1)), nil); eq(u:find(Q, sub(2)).n, 2); eq(u:find(Q, sub(3)), nil); ngx.sleep(0.4); eq(u:find(Q, sub(2)), nil)
end)
it("T7.1 one of the two keys alone is no ticket", function()
  local u, d = fresh(); u:save(Q, sub(1), { g = G, n = 7 }); local keys = d:get_keys(0); eq(#keys, 2, "keys of a user")
  for _, k in ipairs(keys) do u:save(Q, sub(1), { g = G, n = 7 }); d:delete(k); eq(u:find(Q, sub(1)), nil, "without one key") end
end)
it("T7.2 the mark: one holder, removed by its own id only", function()
  local u = fresh(); eq(u:mark(Q, sub(1), "r1"), true); eq(u:mark(Q, sub(1), "r2"), false); eq(u:mark(Q, sub(2), "r2"), true)
  eq(u:mark({ id = "bbbbbbbbbbbb", ticket_ttl = 1 }, sub(1), "r2"), true, "another queue")
  u:unmark(Q, sub(1), "r2"); eq(u:mark(Q, sub(1), "r3"), false, "a wrong id removes nothing")
  u:unmark(Q, sub(1), "r1"); eq(u:mark(Q, sub(1), "r3"), true); u:unmark(Q, sub(9), "r1")
  eq(u:find(Q, sub(1)), nil, "a mark is no ticket")
end)
it("T7.2 the mark ends by itself after 4 s", function()
  local u, d = fresh(); u:mark(Q, sub(1), "r1"); local keys = d:get_keys(0); eq(#keys, 1); near(d:ttl(keys[1]), 4, 0.1)
end)
it("T7.2 a mark that is removed right after the refusal does not read as a full dict", function()
  local u, d = fresh(); u:mark(Q, sub(1), "r1")
  local other = users.new({ dict = spy(d, function(i) if i == 2 then u:unmark(Q, sub(1), "r1") end end) })
  eq(other:mark(Q, sub(1), "r2"), false, "refused, so r2 may not go on without a mark")
end)
-- Fills the 32k dict with tickets; returns how many went in.
local function fill(u)
  local n = 0; while u:save(Q, sub(n + 1), { g = G, n = n + 1 }) do n = n + 1; assert(n < 10000, "never full") end
  return n
end
it("T7.3 a full dict: save fails quietly and whole, everybody else keeps the ticket", function()
  local _, d = fresh(small); local u = users.new({ dict = spy(d) }); local n = fill(u); eq(n > 20, true)
  local before = #d:get_keys(0); eq(before, 2 * n, "no half ticket after the failure")
  for i = 1, 300 do eq(u:save(Q, sub(n + i), { g = G, n = n + i }), false) end
  eq(#d:get_keys(0), before); for i = 1, n do eq(u:find(Q, sub(i)), { g = G, n = i }) end
end)
it("T7.3 a user costs two pieces of 128 bytes: 100,000 users fit in 32 MB", function()
  local u, d = fresh(); local n = 0; while u:save(Q, sub(n + 1), { g = G, n = n + 1, nb = 1700000000.5 }) do n = n + 1 end
  local each = d:capacity() / n; eq(each < 270, true, ("%.1f bytes for each user"):format(each)); d:flush_all(); d:flush_expired()
end)
it("T7.3 a full dict with room for one key only: save takes both keys or none", function()
  local _, d = fresh(small); local u = users.new({ dict = d }); local n = fill(u)
  for _, k in ipairs(d:get_keys(0)) do
    local v, ttl = d:get(k), d:ttl(k); d:delete(k); d:flush_expired(); local there = #d:get_keys(0)
    local ok = u:save(Q, sub(n + 7), { g = G, n = n + 7 }); eq(#d:get_keys(0), ok and there + 2 or there, "keys")
    eq(u:find(Q, sub(n + 7)) ~= nil, ok)
    if ok then break end
    assert(d:safe_set(k, v, ttl))
  end
end)
it("T7.3 a full dict: a saved ticket still takes nb and a new life, and a mark lets the user go on", function()
  local _, d = fresh(small); local u = users.new({ dict = spy(d) }); local n = fill(u)
  for i = 1, n do eq(u:renew(Q, sub(i), { g = G, n = i, nb = 1700000000.5 + i, ttl = 20000 }), true) end
  for i = 1, n do eq(u:find(Q, sub(i)), { g = G, n = i, nb = 1700000000.5 + i }) end
  for _, k in ipairs(d:get_keys(0)) do assert(d:ttl(k) > 19990, "the new life was not written") end
  local i = 0; repeat i = i + 1; local ok = d:safe_add("x" .. i, "r1") until not ok
  eq(u:mark(Q, sub(n + 1), "r1"), true); eq(u:mark(Q, sub(n + 1), "r2"), true, "nothing was written, so nobody is refused")
  for k = 1, n do eq(u:find(Q, sub(k)).n, k) end
end)
it("T7.4 renew writes only for the very same number", function()
  local u = fresh(); eq(u:renew(Q, sub(1), { g = G, n = 7, nb = 5 }), false); eq(u:find(Q, sub(1)), nil, "renew makes no ticket")
  u:save(Q, sub(1), { g = G, n = 7 })
  for _, t in ipairs({ { g = G, n = 8 }, { g = G2, n = 7 }, { g = TWIN, n = 7 } }) do
    t.nb = 99; eq(u:renew(Q, sub(1), t), false); eq(u:find(Q, sub(1)), { g = G, n = 7 })
  end
  eq(u:renew(Q, sub(1), { g = G, n = 7, nb = 42.5 }), true); eq(u:find(Q, sub(1)), { g = G, n = 7, nb = 42.5 })
  eq(u:renew(Q, sub(1), { g = G, n = 7 }), true); eq(u:find(Q, sub(1)), { g = G, n = 7 }, "a ticket signed again without nb")
end)
it("T7.4 renew gives a new life; without the kept place there is nothing to renew", function()
  local u = fresh(); local short = { id = Q.id, ticket_ttl = 0.3 }
  u:save(short, sub(1), { g = G, n = 7 }); u:save(short, sub(2), { g = G, n = 8 }); ngx.sleep(0.15)
  eq(u:renew(Q, sub(1), { g = G, n = 7, ttl = 0.5 }), true); ngx.sleep(0.3)
  eq(u:find(Q, sub(1)), { g = G, n = 7 }); eq(u:find(Q, sub(2)), nil); eq(u:renew(Q, sub(2), { g = G, n = 8 }), false); ngx.sleep(0.3)
  eq(u:find(Q, sub(1)), nil, "over after the new life, though the key with the number lives on")
  eq(u:renew(Q, sub(1), { g = G, n = 7 }), false, "and it does not come back"); eq(u:find(Q, sub(1)), nil)
end)
-- A save of a new ticket lands ahead of, between and after the dict calls of a renew of the old one.
it("T7.5 a save in the middle of a renew always wins", function()
  local u, d = fresh(); local list, id = {}, 0
  local count = spy(d); u:save(Q, sub(0), { g = G, n = 7 }); users.new({ dict = count }):renew(Q, sub(0), { g = G, n = 7, nb = 9 }); eq(count.n >= 2, true)
  for _, new in ipairs({ { g = G, n = 8 }, { g = G2, n = 7 }, { g = TWIN, n = 7 } }) do
    for at = 1, count.n + 1 do for _, dies in ipairs({ false, true }) do
      id = id + 1; local me = sub(id); local t = { g = new.g, n = new.n, ttl = 1.5 }
      u:save(Q, me, { g = G, n = 7, ttl = 1 })
      local function land() assert(u:save(Q, me, t)) end
      local p = spy(d, function(i) if i == at then land(); if dies then error("the worker died") end end end)
      local ok = pcall(users.new({ dict = p }).renew, users.new({ dict = p }), { id = Q.id, ticket_ttl = 0.3 }, me, { g = G, n = 7, nb = 9 })
      if p.n < at then land() else eq(ok, not dies) end
      list[#list + 1] = { me = me, want = { g = new.g, n = new.n }, what = ("n %d g %s, ahead of call %d, dies %s"):format(new.n, new.g, at, tostring(dies)) }
    end end
  end
  ngx.update_time(); for _, x in ipairs(list) do eq(u:find(Q, x.me), x.want, x.what) end
  ngx.sleep(1.1); for _, x in ipairs(list) do eq(u:find(Q, x.me), x.want, "after the life of the old one: " .. x.what) end
  ngx.sleep(0.6); for _, x in ipairs(list) do eq(u:find(Q, x.me), nil, "after its own life: " .. x.what) end
end)
T.done()
