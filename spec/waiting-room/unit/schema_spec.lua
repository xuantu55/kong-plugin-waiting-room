-- The settings.
local T = require "t"
_G.kong = _G.kong or { configuration = {}, log = {} }
local Entity = require "kong.db.schema.entity"
local def = require "kong.plugins.waiting-room.schema"
local it, eq = T.it, T.eq
local record; for _, f in ipairs(def.fields) do if f.config then record = f.config end end
local S = assert(Entity.new({ name = "cfg", primary_key = { "queue" }, fields = record.fields, entity_checks = record.entity_checks }))
local SECRET, NONE = ("s"):rep(32), {}

local function merge(base, o)
  for k, v in pairs(o or {}) do if v == NONE then base[k] = nil else base[k] = v end end
  return base
end
local function red(o) return merge({ mode = "standalone", host = "r" }, o) end
local function keys() return { { id = "k1", secret = SECRET } } end
local function endpoint(o)
  return merge({ role = "queue_endpoint", queue = "q", identity = { source = "consumer" }, signing_keys = keys(), admit_rate = 50, redis = red() }, o)
end
local function check(o) return merge({ role = "pass_check", queue = "q", identity = { source = "consumer" }, signing_keys = keys() }, o) end
local function try(o)
  local v, err = S:process_auto_fields(o, "insert"); if not v then return nil, err end
  local ok, e = S:validate(v); return ok and v or nil, e
end
local function text(e) return e and require("inspect")(e) or "" end
local function good(o) local v, e = try(o); if not v then error("refused: " .. text(e), 2) end; return v end
-- Every refusal names what is wrong, so a case cannot pass because of another mistake in its config.
local function bad(o, word)
  local v, e = try(o); if v then error("accepted, but " .. word .. " is wrong", 2) end
  if not text(e):find(word, 1, true) then error("the error does not name " .. word .. ": " .. text(e), 2) end
end

it("T1.1 the defaults", function()
  local v = good(endpoint()); eq(v.enforce, true); eq(v.max_queue, 100000); eq(v.claim_window, 120); eq(v.ticket_ttl, 14400); eq(v.pass_ttl, 600)
  eq(good(check()).enforce, true)
end)
it("T1.1 role, queue, identity.source and signing_keys are required, for both roles", function()
  for _, make in ipairs({ endpoint, check }) do
    bad(make({ role = NONE }), "role"); bad(make({ queue = NONE }), "queue"); bad(make({ identity = NONE }), "identity")
    bad(make({ identity = {} }), "source"); bad(make({ signing_keys = NONE }), "signing_keys")
  end
  bad(endpoint({ role = "both" }), "role"); bad(endpoint({ identity = { source = "ip" } }), "source")
end)
it("T1.1 the name of the queue", function()
  for _, v in ipairs({ "a", "Loan_api.v1-x", ("a"):rep(64) }) do good(endpoint({ queue = v })) end
  for _, v in ipairs({ "", ("a"):rep(65), "a b", "a{b}", "a:b", "a/b", "ă", "a\n" }) do bad(endpoint({ queue = v }), "queue") end
end)
it("T1.1 the numbers: the edges, just outside of them, and the wrong type", function()
  local RANGE = { max_queue = { 1 }, claim_window = { 30, 600 }, ticket_ttl = { 600, 86400 }, pass_ttl = { 30, 86400 }, admit_rate = { 0, 10000 } }
  for name, r in pairs(RANGE) do
    local free = { claim_window = 30, pass_ttl = 700 } -- keeps the rule on both numbers (T1.7) out of the way
    local function with(v) return endpoint(merge(merge({}, free), { [name] = v })) end
    for _, v in ipairs(r) do if not (name == "pass_ttl" and v == 30) then eq(good(with(v))[name], v, name) end end
    bad(with(r[1] - 1), name); if r[2] then bad(with(r[2] + 1), name) end
    bad(with("x"), name); if name ~= "admit_rate" then bad(with(700.5), name) end
  end
  good(check({ pass_ttl = 30 })); eq(good(endpoint({ admit_rate = 0.5 })).admit_rate, 0.5); bad(endpoint({ admit_rate = 10000.1 }), "admit_rate")
  bad(endpoint({ enforce = "yes" }), "enforce"); eq(good(endpoint({ max_queue = 2 ^ 31 })).max_queue, 2 ^ 31, "no ceiling")
end)
it("T1.2 queue_endpoint needs redis and admit_rate; pass_check may not have redis", function()
  bad(endpoint({ redis = NONE }), "redis"); bad(endpoint({ admit_rate = NONE }), "admit_rate"); bad(endpoint({ redis = ngx.null }), "redis")
  good(check()); bad(check({ redis = red() }), "redis"); good(check({ redis = ngx.null }))
end)
it("T1.3 identity.name goes with jwt_claim and header, and is needed there", function()
  for _, make in ipairs({ endpoint, check }) do
    for _, source in ipairs({ "jwt_claim", "header" }) do
      bad(make({ identity = { source = source } }), "name"); bad(make({ identity = { source = source, name = "" } }), "name")
      good(make({ identity = { source = source, name = "sub" } }))
    end
    for _, source in ipairs({ "consumer", "credential" }) do good(make({ identity = { source = source } })) end
  end
end)
it("T1.4 the signing keys: at least one, 32 bytes, no id twice", function()
  for _, make in ipairs({ endpoint, check }) do
    local function with(...) return make({ signing_keys = { ... } }) end
    bad(with(), "signing_keys"); good(with({ id = "a", secret = SECRET }, { id = "b", secret = SECRET }))
    bad(with({ id = "a", secret = ("s"):rep(31) }), "secret"); bad(with({ id = "a" }), "secret"); bad(with({ secret = SECRET }), "id"); bad(with({ id = "", secret = SECRET }), "id")
    bad(with({ id = "a", secret = SECRET }, { id = "b", secret = SECRET }, { id = "a", secret = ("t"):rep(32) }), "signing_keys")
    good(with({ id = "a", secret = "{vault://env/k}" }))
  end
end)
it("T1.4 every secret is encrypted and may come from a vault", function()
  local seen = {}
  local function walk(fields) for _, f in ipairs(fields) do for name, d in pairs(f) do
    if name == "secret" or name:find("password") or name:find("username") then seen[name] = true; eq(d.encrypted, true, name); eq(d.referenceable, true, name) end
    if d.fields then walk(d.fields) end; if d.elements and d.elements.fields then walk(d.elements.fields) end
  end end end
  walk(record.fields); eq(seen, { secret = true, username = true, password = true, sentinel_username = true, sentinel_password = true })
end)
it("T1.5 the defaults of redis", function()
  local r = good(endpoint()).redis
  eq(r.port, 6379); eq(r.database, 0); eq(r.ssl, false); eq(r.ssl_verify, true); eq(r.timeout, 500); eq(r.key_prefix, "waiting-room")
end)
local NODES = { { host = "a", port = 6379 } }
local function with_redis(r) return endpoint({ redis = r }) end
it("T1.5 the three kinds of redis do not mix", function()
  bad(with_redis({ host = "r" }), "mode"); bad(with_redis({ mode = "standalone" }), "host"); bad(with_redis(red({ cluster_nodes = NODES })), "cluster_nodes")
  good(with_redis({ mode = "cluster", cluster_nodes = NODES })); bad(with_redis({ mode = "cluster" }), "cluster_nodes"); bad(with_redis({ mode = "cluster", cluster_nodes = {} }), "cluster_nodes")
  bad(with_redis({ mode = "cluster", host = "r", cluster_nodes = NODES }), "host"); bad(with_redis({ mode = "cluster", database = 1, cluster_nodes = NODES }), "database")
  bad(with_redis({ mode = "cluster", cluster_nodes = { { port = 6379 } } }), "host")
end)
it("T1.5 sentinel: a master name and nodes, a database is fine", function()
  local function sen(o) return with_redis(merge({ mode = "sentinel", sentinel_master = "m", sentinel_nodes = { { host = "s1" } } }, o)) end
  local r = good(sen({ database = 2 })).redis; eq(r.sentinel_nodes[1].port, 26379); eq(r.database, 2)
  bad(sen({ sentinel_master = NONE }), "sentinel_master"); bad(sen({ sentinel_nodes = NONE }), "sentinel_nodes"); bad(sen({ sentinel_nodes = {} }), "sentinel_nodes")
  bad(sen({ host = "r" }), "host"); bad(sen({ cluster_nodes = NODES }), "cluster_nodes")
  for k, v in pairs({ sentinel_master = "m", sentinel_nodes = { { host = "s1" } }, sentinel_username = "u", sentinel_password = "p" }) do
    bad(with_redis(red({ [k] = v })), k); bad(with_redis({ mode = "cluster", cluster_nodes = NODES, [k] = v }), k)
  end
end)
it("T1.5 redis timeout and key_prefix", function()
  for _, v in ipairs({ 50, 1000 }) do good(with_redis(red({ timeout = v }))) end; for _, v in ipairs({ 49, 1001 }) do bad(with_redis(red({ timeout = v })), "timeout") end
  good(with_redis(red({ key_prefix = "a:b.c_d-1" }))); for _, v in ipairs({ "", "a{b}", ("a"):rep(65) }) do bad(with_redis(red({ key_prefix = v })), "key_prefix") end
end)
it("T1.7 a pass outlives the claim window by 10 s, or its owner is sent to the late lane", function()
  good(endpoint({ claim_window = 120, pass_ttl = 130 })); good(endpoint({ claim_window = 590 }))
  for _, o in ipairs({ { claim_window = 120, pass_ttl = 129 }, { claim_window = 600 }, { claim_window = 591 }, { pass_ttl = 30 } }) do
    bad(endpoint(merge({}, o)), "pass_ttl"); bad(endpoint(merge({}, o)), "claim_window")
  end
  good(check({ claim_window = 600 })); good(check({ pass_ttl = 30 }))
end)
it("T1.1 the plugin: its name, not on a consumer, http only", function()
  eq(def.name, "waiting-room"); local seen = {}; for _, f in ipairs(def.fields) do for k, v in pairs(f) do seen[k] = v end end
  eq(seen.consumer ~= nil and seen.consumer.eq == ngx.null, true); eq(seen.protocols.default, { "http", "https" })
end)
it("T1.1 a field with a default is never left as null", function()
  for _, k in ipairs({ "pass_ttl", "claim_window", "ticket_ttl", "max_queue", "enforce" }) do
    local v, e = try(endpoint({ [k] = ngx.null })); if v then assert(v[k] ~= ngx.null, k .. " is null") else assert(text(e):find(k, 1, true), text(e)) end
  end
  for _, k in ipairs({ "database", "port", "key_prefix", "timeout", "ssl", "ssl_verify" }) do
    local v, e = try(endpoint({ redis = red({ [k] = ngx.null }) })); if v then assert(v.redis[k] ~= ngx.null, k .. " is null") else assert(text(e):find(k, 1, true), text(e)) end
  end
end)
it("T1.4 only a whole vault reference may be short", function()
  local function key(v) return endpoint({ signing_keys = { { id = "k", secret = v } } }) end
  good(key("{vault://env/k}")); bad(key("{vault://env/k"), "secret"); bad(key("{vault://}"), "secret"); bad(key("x{vault://env/k}"), "secret")
end)
T.done()
