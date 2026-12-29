-- A user who may not run one of the commands gets an error and changes nothing (T5.7).
-- kinds: standalone cluster
local T = require "t"
local redis = require "resty.redis"
local it, eq = T.it, T.eq
local G = ("G"):rep(22)
local HOST = arg[1] == "cluster" and "c1" or "plain"

local function open(user)
  local red = redis:new(); red:set_timeouts(1000, 5000, 5000); assert(red:connect(HOST, 6379))
  if user then assert(red:auth(user, "test-only")) end
  return red
end
local admin = open()
local function key_here(name)            -- a key whose slot this node owns
  for i = 1, 1000 do
    local key = "wr:{wr:" .. name .. i .. "}"
    if admin:del(key) then return key end
  end
  error("no key for " .. HOST)
end
local function user(name, ...)
  assert(admin:acl("setuser", name, "reset", "on", ">test-only", "~*", ...)); return open(name)
end
local function run(red, key, tail)
  return red:eval(require("kong.plugins.waiting-room.script").source, 1, key, G, 1, 0, tail or 0, 0, 0, 50, 120, 1000, 14400, 5, ("N"):rep(22))
end
local function refused(red, key, tail)
  local rep, err = run(red, key, tail); eq(rep, false, "reply")
  err = tostring(err):lower(); print("info the error: " .. err)
  assert(err:find("can't run this command", 1, true) or err:find("no permissions", 1, true), "the error must be the one Redis gives: " .. err)
end

it("T5.7 without INFO no queue is made", function()
  local key = key_here("none"); refused(user("wr-blind", "+@all", "-info"), key); eq(assert(admin:exists(key)), 0)
end)
it("T5.7 without INFO a queue does not change", function()
  local key = key_here("kept"); assert(run(admin, key, 7)); assert(admin:expire(key, 1000))
  local before = admin:array_to_hash(assert(admin:hgetall(key)))
  local red = user("wr-blind", "+@all", "-info")
  refused(red, key, 7); refused(red, key, 9)      -- as the node before, and as a node that has seen more
  eq(admin:array_to_hash(assert(admin:hgetall(key))), before); assert(assert(admin:ttl(key)) <= 1000, "the life of the key was renewed")
end)
it("T5.7 without EXPIRE or without HSET no queue is made, and no number changes", function()
  for _, right in ipairs({ "expire", "hset" }) do
    local red = user("wr-blind", "+@all", "-" .. right)
    local key = key_here("new" .. right); refused(red, key); eq(assert(admin:exists(key)), 0, right)
    key = key_here("old" .. right); assert(run(admin, key, 7)); local before = admin:array_to_hash(assert(admin:hgetall(key)))
    assert(admin:expire(key, 1000)); refused(red, key, 9); eq(admin:array_to_hash(assert(admin:hgetall(key))), before, right)
    assert(assert(admin:ttl(key)) <= 1000, "the life of the key was changed without " .. right)
  end
end)
it("T5.7 the rights that are enough: EVAL, EVALSHA, INFO, TIME, EXPIRE and the hash commands", function()
  local key = key_here("few"); local red = user("wr-few", "+eval", "+evalsha", "+info", "+time", "+expire", "+@hash")
  local rep, err = run(red, key, 7); assert(rep, err); eq({ rep[1], rep[4] }, { G, 7 }); eq(assert(admin:exists(key)), 1)
end)
admin:acl("deluser", "wr-blind", "wr-few")
T.done()
