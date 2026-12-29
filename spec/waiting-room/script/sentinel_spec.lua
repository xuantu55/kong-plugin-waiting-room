-- kong.plugins.waiting-room.redis against real Sentinels: how it finds the primary, and what it does when that changes.
-- kinds: sentinel
-- Faults are made in the clients of this process. The hook of a case is found by `server_name`, which the module passes to
-- every connect and which gives each case its own state, so cases can run at the same time. The last cases fail over the primary.
local T = require "t"
local R = require "resty.redis"
local hooks, new = {}, R.new
R.new = function(...)
  local r, err = new(...); if not r then return r, err end
  local set = r.set_timeouts
  r.set_timeouts = function(self, a, b, c) self.connect_ms = a; return set(self, a, b, c) end
  r.connect = function(self, h, p, o)
    self.connect = nil -- back to the real one, unless the hook puts its own
    local hook = hooks[o and o.server_name]; if hook then hook(self) end
    return self.connect(self, h, p, o)
  end
  return r
end
local redis = require "kong.plugins.waiting-room.redis"
local it, eq = T.it, T.eq
local DEAD = "203.0.113.1" -- drops packets
local SRC = "local n = redis.call('INCR', KEYS[1]) return {n, ARGV[1]}"
local SHA = require("resty.string").to_hex(ngx.sha1_bin(SRC))
local function s(i) return { host = "s" .. i, port = 26379 } end
local function conf(name, o)
  local c = { mode = "sentinel", sentinel_master = "main", sentinel_password = "sentinel-only", password = "test-only", port = 6379, database = 0,
    sentinel_nodes = { s(1), s(2), s(3) }, timeout = 300, ssl = false, key_prefix = "k", server_name = name }
  for k, v in pairs(o or {}) do c[k] = v end
  return c
end
local function cli(host, port, pass) local r = R:new(); r:set_timeouts(500, 500, 500); assert(r:connect(host, port)); assert(r:auth(pass)); return r end
local function primary() local r = cli("s2", 26379, "sentinel-only"); local a = assert(r:sentinel("get-master-addr-by-name", "main")); r:close(); return a[1] end
local function send(c, key, lane) return redis.eval(c, SRC, SHA, "k:{" .. key .. "}", { key }, lane or 1, 1.5) end
local function fails(c, key, lane) local r, err = send(c, key, lane); eq(r, nil); eq(type(err), "string"); return err end
local function works(c, key, lane) local r, err = send(c, key, lane); eq(err, nil, key); eq(r[2], key); return r[1] end
local function has(err, what) eq(err:find(what, 1, true) ~= nil, true, err) end
local function took(fn) ngx.update_time(); local t = ngx.now(); fn(); ngx.update_time(); return ngx.now() - t end
local function patched(name, hook, fn) hooks[name] = hook; fn(); hooks[name] = nil end
local function refuse(what) return function(r) local connect = r.connect; r.connect = function(self, h, p, o) if what(h, p) then return nil, "refused" end return connect(self, h, p, o) end end end
local function count(name) local n = { 0 }; hooks[name] = function(r) local ask = r.sentinel; r.sentinel = function(...) n[1] = n[1] + 1; return ask(...) end end; return n end
-- Sends until a call works again; returns the seconds it took.
local function recover(c, key)
  local r, err
  local t = took(function() for _ = 1, 200 do r, err = send(c, key); if r then return end; ngx.sleep(0.1) end end)
  eq(err, nil); return t
end

assert(ngx.timer.at(60, function() print("FAIL still running after 60 s: a call does not end"); os.exit(1) end))
local cases = {}
local function case(name, fn) cases[#cases + 1] = { name, fn } end
case("T4.1 calls run on the primary, once each", function()
  local c = conf("a"); for i = 1, 5 do eq(works(c, "a"), i) end
  eq(cli(primary(), 6379, "test-only"):get("k:{a}"), "5")
end)
case("T4.1 a dead first sentinel costs one timeout, once", function()
  local c = conf("dead", { sentinel_nodes = { { host = DEAD, port = 26379 }, s(1) } }); works(c, "dead")
  eq(took(function() works(c, "dead") end) < 0.2, true)
end)
case("T4.1 no sentinel answers: an error, not an exception", function() has(fails(conf("none", { sentinel_nodes = { { host = DEAD, port = 26379 } } }), "x"), "sentinel") end)
case("T4.1 an unknown master name is named in the error", function() has(fails(conf("other", { sentinel_master = "other" }), "x"), "other") end)
case("T4.1 wrong or missing passwords are errors that do not show the password", function()
  for _, o in ipairs({ { sentinel_password = "wrong-pw" }, { sentinel_password = ngx.null }, { password = "wrong-pw" }, { password = ngx.null } }) do
    local err = fails(conf("pw", o), "x"); eq(err:find("wrong-pw", 1, true), nil); eq(err:find("sentinel-only", 1, true), nil); eq(err:find("test-only", 1, true), nil)
  end
end)
case("T4.1 a sentinel that still names a replica: nothing runs there", function()
  local rep = assert(cli("s1", 26379, "sentinel-only"):sentinel("replicas", "main"))[1]; local ip; for i = 1, #rep, 2 do if rep[i] == "ip" then ip = rep[i + 1] end end
  local ran, c = false, conf("rep")
  patched("rep", function(r)
    r.sentinel = function() return { ip, "6379" } end
    for _, cmd in ipairs({ "evalsha", "eval" }) do local fn = r[cmd]; r[cmd] = function(...) ran = true; return fn(...) end end
  end, function() fails(c, "rep") end)
  eq(ran, false); eq(works(c, "rep"), 1)
end)
case("T4.1 a known primary is used on while no sentinel answers", function()
  local c = conf("alone"); works(c, "alone"); ngx.sleep(2.2)
  patched("alone", refuse(function(_, p) return p == 26379 end), function() works(c, "alone") end)
end)
case("K2 a primary that still answers: the sentinels are asked again after 2 s, not before", function()
  local c = conf("again"); works(c, "again"); local asked = count("again")
  ngx.sleep(1.5); works(c, "again"); eq(asked[1], 0); ngx.sleep(0.7); works(c, "again"); works(c, "again"); eq(asked[1], 1)
end)
case("T4.2 slow sentinels: the call ends at 1.5 s", function()
  patched("slow", function(r)
    local t = r.connect_ms / 1000
    r.connect = function() ngx.sleep(math.min(0.9, t)); if t > 0.9 then return 1 end return nil, "timeout" end
    r.get_reused_times = function() return 0 end
    r.auth = function() ngx.sleep(t); return nil, "timeout" end
  end, function() eq(took(function() fails(conf("slow", { timeout = 1000 }), "slow") end) < 1.6, true) end)
end)
case("T4.2 a sentinel that sends its answer in small pieces: the call ends at 1.5 s too", function()
  patched("drip", function(r) r.sentinel = function() ngx.sleep(3); return nil, "closed" end end,
    function() eq(took(function() fails(conf("drip"), "drip") end) < 1.6, true) end)
end)
case("T4.1 without sentinels a primary that works again is not looked up for every call", function()
  local c, down, asked = conf("calm"), true, 0; works(c, "calm")
  patched("calm", refuse(function(_, p) if p == 26379 then asked = asked + 1; return true end return down end),
    function() fails(c, "calm"); down = false; works(c, "calm"); asked = 0; works(c, "calm"); eq(asked, 0) end)
end)
case("T4.1 a refusal that arrives after another lane has looked up the primary is not forgotten", function()
  local c, asked, slow, down = conf("sig"), 0, true, false; works(c, "sig")
  patched("sig", function(r)
    refuse(function(_, p) return down and p == 6379 end)(r)
    local ask, commit, evalsha = r.sentinel, r.commit_pipeline, r.evalsha
    r.sentinel = function(...) asked = asked + 1; return ask(...) end
    if slow then
      slow = false
      r.commit_pipeline = function(...) commit(...); ngx.sleep(0.5); return { { false, "READONLY no" } } end
      r.evalsha = function(self, ...) if rawget(self, "_reqs") then return evalsha(self, ...) end evalsha(self, ...); ngx.sleep(0.5); return false, "READONLY no" end
    end
  end, function()
    local a = ngx.thread.spawn(function() return fails(c, "sig", 1) end); ngx.sleep(0.1)
    down = true; fails(c, "sig", 2); down = false; works(c, "sig", 2); eq(asked, 1)
    local ok, err = ngx.thread.wait(a); eq(ok, true, tostring(err)); has(err, "READONLY no"); works(c, "sig", 2); eq(asked, 2)
  end)
end)
case("T4.1 a late answer does not replace a newer one", function()
  local c, now, n = conf("late"), primary(), 0
  patched("late", function(r) r.sentinel = function() n = n + 1; if n == 1 then ngx.sleep(0.5); return { DEAD, "6379" } end return { now, "6379" } end end, function()
    local function lane(l) return ngx.thread.spawn(function() works(c, "late" .. l, l) end) end
    local a = lane(1); ngx.sleep(0.1); local b = lane(2)
    for _, t in ipairs({ b, a }) do local ok, err = ngx.thread.wait(t); assert(ok, err) end
    works(c, "late"); eq(n, 2)
  end)
end)
case("T4.1 the known primary is tried again after a failure, even while no sentinel answers", function()
  local c, down = conf("back"), true; works(c, "back")
  patched("back", refuse(function(_, p) return p == 26379 or down end), function() fails(c, "back"); down = false; works(c, "back") end)
end)
case("T4.1 the order of the sentinels does not matter: both orders share the known primary", function()
  local c, d = conf("order"), conf("order", { sentinel_nodes = { s(3), s(1), s(2) } }); works(c, "order")
  local asked = count("order"); works(d, "order"); eq(asked[1], 0)
  eq(c.sentinel_nodes, { s(1), s(2), s(3) }, "the config is not changed"); eq(d.sentinel_nodes, { s(3), s(1), s(2) })
end)
case("T4.5 given up while a sentinel hangs: the next call asks another one, also with another order of the list", function()
  patched("hang", function(r) local connect = r.connect; r.connect = function(self, h, p, o) if h == "s1" then ngx.sleep(3); return nil, "timeout" end return connect(self, h, p, o) end end, function()
    send(conf("hang", { sentinel_nodes = { s(1), s(2) } }), "hang", 1); works(conf("hang", { sentinel_nodes = { s(2), s(1) } }), "hang", 2)
  end)
end)
local all = {}
for i, c in ipairs(cases) do all[i] = ngx.thread.spawn(function() it(c[1], c[2]) end) end
for _, t in ipairs(all) do assert(ngx.thread.wait(t)) end

-- From here on the servers themselves change, so one after the other.
for name, o in pairs({ few = { "min-replicas-to-write", 5, "NOREPLICAS", "without enough replicas" }, oom = { "maxmemory", 1, "OOM", "that is full" } }) do
  it("T4.1 a primary " .. o[4] .. " refuses the call: the next call asks the sentinels", function()
    local c = conf(name); works(c, name); local p = cli(primary(), 6379, "test-only")
    assert(p:config("set", o[1], o[2])); local _, err = send(c, name); assert(p:config("set", o[1], 0)); has(tostring(err), o[3])
    local asked = count(name); eq(works(c, name), 2); eq(asked[1], 1)
  end)
end
it("T4.1 planned failover: calls move to the new primary", function()
  local c, old = conf("plan"), primary(); works(c, "plan")
  assert(cli("s2", 26379, "sentinel-only"):sentinel("failover", "main"))
  for _ = 1, 150 do if primary() ~= old then break end; ngx.sleep(0.1) end
  local now = primary(); eq(now ~= old, true, "failover happened")
  local t = recover(c, "plan"); ngx.sleep(2.2); works(c, "moved")
  eq(cli(now, 6379, "test-only"):get("k:{moved}"), "1"); print(("     works again after %.1f s"):format(t))
end)
it("T4.1 crash of the primary: calls work again on another one", function()
  ngx.sleep(6) -- the replicas follow the new primary, and Sentinel allows the next failover
  local c, old = conf("crash"), primary(); works(c, "crash")
  cli(old, 6379, "test-only"):shutdown("nosave"); fails(c, "crash")
  local t = recover(c, "crash"); eq(t < 20, true)
  -- The call may have asked another sentinel: the one that primary() asks can learn of the failover a little later.
  for _ = 1, 100 do if primary() ~= old then break end; ngx.sleep(0.1) end
  eq(primary() ~= old, true, "failover happened"); print(("     works again after %.1f s"):format(t))
end)
T.done()
