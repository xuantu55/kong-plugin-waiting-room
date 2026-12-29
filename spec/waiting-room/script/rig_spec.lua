-- The Redis that run-redis.sh starts is the one its head describes.
-- kinds: standalone sentinel cluster
local T = require "t"
local redis = require "resty.redis"
local it, eq = T.it, T.eq
local kind = arg[1]

local function open(host, port, password)
  local red = redis:new(); red:set_timeouts(1000, 1000, 1000); assert(red:connect(host, port or 6379))
  if password then assert(red:auth(password)) end
  return red
end
local function role(red) return assert(red:role())[1] end

if kind == "standalone" then
  it("rig: plain is a primary and replica follows it", function()
    local red = open("plain"); eq(role(red), "master"); assert(red:set("rig", "1")); eq(assert(red:wait(1, 1000)), 1)
    local copy = open("replica"); eq(role(copy), "slave"); eq(assert(copy:get("rig")), "1")
  end)
  it("rig: locked wants its password", function()
    local _, err = open("locked"):get("x"); eq(tostring(err):match("^NOAUTH") ~= nil, true); eq(role(open("locked", nil, "test-only")), "master")
  end)
elseif kind == "sentinel" then
  it("rig: three sentinels name h1, which has two replicas", function()
    for i = 1, 3 do
      local at = assert(open("s" .. i, 26379, "sentinel-only"):sentinel("get-master-addr-by-name", "main"))
      eq(role(open(at[1], tonumber(at[2]), "test-only")), "master")
    end
    eq(#assert(open("h1", nil, "test-only"):role())[3], 2)
  end)
elseif kind == "cluster" then
  it("rig: three primaries share the slots", function()
    for i = 1, 3 do
      local red = open("c" .. i); eq(role(red), "master"); eq(assert(red:cluster("info")):match("cluster_slots_ok:(%d+)"), "16384")
    end
    local _, err = open("c1"):set("rig", "1"); local _, err2 = open("c2"):set("rig", "1")
    eq((tostring(err) .. tostring(err2)):find("MOVED", 1, true) ~= nil, true, "one of two nodes redirects")
  end)
end
T.done()
