-- The plugin configs of a node, turned into its list of queues.
local T = require "t"
local queues = require "kong.plugins.waiting-room.queues"
local it, eq = T.it, T.eq
local null = ngx.null

local function redis(o)
  -- What Kong hands over: every field that is not set is ngx.null or absent.
  local r = { mode = "standalone", host = "r1", port = 6379, database = 0, key_prefix = "waiting-room", timeout = 500, ssl = false, ssl_verify = true, username = null }
  for k, v in pairs(o or {}) do r[k] = v end
  return r
end
local function conf(id, o)
  local c = { __plugin_id = id, role = "queue_endpoint", queue = "loan", admit_rate = 50, claim_window = 120, max_queue = 100000, ticket_ttl = 14400, pass_ttl = 600, enforce = true, redis = redis() }
  for k, v in pairs(o or {}) do c[k] = v end
  return c
end
local function one(o) local b = queues.build({ conf("a", o) }); eq(#b.list, 1); return b.list[1] end

it("T1.6 no config gives no queue", function() eq(queues.build(nil), { list = {}, by_plugin = {} }); eq(queues.build({}), { list = {}, by_plugin = {} }) end)
it("T1.6 the fields of a queue", function()
  local c = conf("a", { admit_rate = 0.5 }); local b = queues.build({ c }); local q = b.list[1]
  eq(q.id:match("^%x%x%x%x%x%x%x%x%x%x%x%x$") ~= nil, true, "id " .. tostring(q.id)); eq(q.redis == c.redis, true, "the very table of the config: Kong renews secrets in place")
  eq(q, { id = q.id, name = "loan", key = "waiting-room:{wr:loan}", redis = c.redis, admit_rate = 0.5, claim_window = 120, max_queue = 100000, ticket_ttl = 14400, conflict = false, enforce = true })
  eq(b.by_plugin.a == q, true)
end)
it("T1.6 pass_check has no queue here", function()
  local p = conf("p", { role = "pass_check", redis = null, admit_rate = null }); local b = queues.build({ p, conf("a") })
  eq(#b.list, 1); eq(b.by_plugin.p, nil); eq(b.list[1].conflict, false); eq(queues.build({ p }).list, {})
end)
it("T1.6 two plugins with one name on one Redis share the very same queue", function()
  local b = queues.build({ conf("a"), conf("b", { enforce = false, pass_ttl = 900 }) }); eq(#b.list, 1); eq(b.by_plugin.a == b.by_plugin.b, true); eq(b.list[1].conflict, false)
end)
it("T1.6 people wait as soon as one plugin of the queue enforces", function()
  local off = { enforce = false }; eq(one(off).enforce, false); eq(queues.build({ conf("a", off), conf("b", off) }).list[1].enforce, false)
  for _, order in ipairs({ { off }, { nil, off } }) do eq(queues.build({ conf("a", order[1]), conf("b", order[2]) }).list[1].enforce, true) end
end)
it("T1.6 other numbers in the second plugin are a conflict, and the smallest plugin id wins in any order", function()
  for name, v in pairs({ admit_rate = 20, claim_window = 60, max_queue = 5, ticket_ttl = 700 }) do
    for _, order in ipairs({ { 1, 2 }, { 2, 1 } }) do
      local c = { conf("a"), conf("b", { [name] = v }) }; local b = queues.build({ c[order[1]], c[order[2]] })
      eq(#b.list, 1, name); eq(b.list[1].conflict, true, name); eq(b.list[1][name], c[1][name], name)
    end
  end
  local a, b = conf("a", { redis = redis({ timeout = 100 }) }), conf("b", { redis = redis({ timeout = 900 }) })
  eq(queues.build({ b, a }).list[1].redis.timeout, 100); eq(queues.build({ a, b }).list[1].conflict, false, "how to connect is no conflict")
end)
it("T1.6 what does not change the id: how to log in and how to connect", function()
  local id = one().id
  for k, v in pairs({ password = "test-only", username = "u", ssl = true, ssl_verify = false, server_name = "s", timeout = 900 }) do eq(one({ redis = redis({ [k] = v }) }).id, id, k) end
  for k, v in pairs({ admit_rate = 1, claim_window = 60, max_queue = 5, ticket_ttl = 700 }) do eq(one({ [k] = v }).id, id, k) end
  eq(queues.build({ conf("z") }).list[1].id, id, "the id of the plugin")
  local function sentinel(k, v) return one({ redis = redis({ mode = "sentinel", host = null, sentinel_master = "m", sentinel_nodes = { { host = "x", port = 1 } }, [k] = v }) }).id end
  for _, k in ipairs({ "sentinel_password", "sentinel_username", "password" }) do eq(sentinel(k, "p1"), sentinel(k, "p2"), k); eq(sentinel(k, "p1"), sentinel(k, null), k) end
end)
it("T1.6 what changes the id: another place in Redis", function()
  local id, seen = one().id, {}
  for k, v in pairs({ key_prefix = "other", database = 1, host = "r2", port = 6380 }) do local x = one({ redis = redis({ [k] = v }) }).id; eq(x ~= id and not seen[x], true, k); seen[x] = true end
  eq(one({ redis = redis({ database = 1e14 }) }).id ~= one({ redis = redis({ database = 1e14 + 1 }) }).id, true, "no digit of a number is lost")
  eq(one({ redis = redis({ database = tonumber("-0") }) }).id, id, "minus zero is zero")
  eq(one({ queue = "loan2" }).id ~= id, true); eq(one({ redis = redis({ key_prefix = "other" }) }).key, "other:{wr:loan}")
end)
it("T1.6 one name on two Redis: two queues, both in conflict, because their metrics share a label", function()
  local b = queues.build({ conf("a"), conf("b", { redis = redis({ host = "r2" }) }), conf("c", { queue = "other" }) })
  eq(#b.list, 3); eq(b.by_plugin.a ~= b.by_plugin.b, true); eq(b.by_plugin.a.conflict, true); eq(b.by_plugin.b.conflict, true); eq(b.by_plugin.c.conflict, false)
end)
it("T1.6 the order of the nodes does not matter, a cluster and sentinel do", function()
  local X, Y = { host = "x", port = 1 }, { host = "y", port = 1 }
  local function cluster(...) return one({ redis = redis({ mode = "cluster", host = null, cluster_nodes = { ... } }) }).id end
  local function sentinel(master, db, ...) return one({ redis = redis({ mode = "sentinel", host = null, sentinel_master = master, database = db, sentinel_nodes = { ... } }) }).id end
  local nodes = { X, Y }; one({ redis = redis({ mode = "cluster", host = null, cluster_nodes = { Y, X } }) })
  eq(cluster(X, Y), cluster(Y, X)); eq(cluster(X, Y) ~= cluster(X), true); eq(sentinel("m", 0, X, Y), sentinel("m", 0, Y, X)); eq(nodes[1], X)
  eq(sentinel("m", 0, X) ~= sentinel("n", 0, X), true); eq(sentinel("m", 0, X) ~= sentinel("m", 1, X), true); eq(sentinel("m", 0, X) ~= cluster(X), true)
end)
it("T1.6 the same input gives the same id on every node, and the input is not changed", function()
  local r = redis({ mode = "cluster", host = null, cluster_nodes = { { host = "y", port = 1 }, { host = "x", port = 1 } } }); local c = conf("a", { redis = r })
  local x, y = queues.build({ c }).list[1].id, queues.build({ c }).list[1].id; eq(x, y); eq(r.cluster_nodes[1].host, "y")
  local given = { conf("b"), conf("a") }; queues.build(given); eq(given[1].__plugin_id, "b", "the list keeps its order")
end)
it("T1.6 a field that is null is the same place as its default", function()
  local id = one().id
  for _, k in ipairs({ "database", "port", "key_prefix" }) do eq(one({ redis = redis({ [k] = null }) }).id, id, k) end
  eq(one({ redis = redis({ key_prefix = null }) }).key, "waiting-room:{wr:loan}")
end)
T.done()
