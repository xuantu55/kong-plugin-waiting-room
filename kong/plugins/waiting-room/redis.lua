-- Copied from backend-guard 0.1.2, kong/plugins/backend-guard/redis.lua @ 51460b2.
-- One script call on a standalone Redis, the primary behind Redis Sentinel, or a Redis Cluster shard, with one deadline for
-- everything that it takes (connect, TLS, Sentinel, slots, redirects): EVALSHA first, EVAL when Redis says NOSCRIPT.
-- The call runs in a thread of its own. A thread that is past its deadline is left alone and never killed: a kill in the
-- middle of a refresh of the Cluster slots leaves the lock of that refresh in `kong_locks`, and no refresh gets past it.
local resty_redis = require "resty.redis"
local ffi = require "ffi"
local to_hex = require("resty.string").to_hex

local unpack = unpack
local ngx_sha1_bin = ngx.sha1_bin
local spawn = ngx.thread.spawn
local semaphore = require "ngx.semaphore"
local concat = table.concat
local tostring = tostring
local type = type
local tonumber = tonumber
local pcall = pcall
local max = math.max

local KEEPALIVE_MS = 60000
-- Every beat calls for all queues at once. A smaller pool closes the connections it has no room for: with 200 queues and room for 64,
-- a node opened 650 connections a second and ran out of ports in a minute. As many as resty.rediscluster keeps.
local POOL_SIZE = 1000

local _M = {}

-- A name of our own: `struct timespec` belongs to kong.tools.time, which does not load when somebody else declared it first.
pcall(ffi.cdef, [[int wr_redis_clock(int, int64_t *) __asm__("clock_gettime");]])
local CLOCK_MONOTONIC = ffi.os == "OSX" and 6 or 1
local ts = ffi.new("int64_t[2]")

-- Seconds with a fraction, from a clock that a change of the system time does not move.
function _M.clock()
  ffi.C.wr_redis_clock(CLOCK_MONOTONIC, ts)
  return tonumber(ts[0]) + tonumber(ts[1]) * 1e-9
end

-- Cluster clients by "<config hash>:<lane>"; a pipeline keeps state in the instance. A client is taken out of the table
-- while a call uses it and comes back only when that call is done and the client is good, so no client is ever used by
-- two calls at once, and a call that is given up keeps its client until it ends.
local clients = {}
-- Same keys: how many calls failed. The library asks the nodes in list order and stops at
-- the first one that connects but cannot serve, so each failure moves the start by one node.
local failed = {}
-- One refresh of the slots, in ms: ends inside the deadline of a call, and a refresh that is given up lets go of its lock soon.
local REFRESH_MS = 1400

-- Sentinel mode, state by config hash: { host =, port = the last known primary, n = number of the question
-- that gave it, at = time Sentinel was last asked, first = index of the sentinel to ask first,
-- fails = failed calls so far, seen = value of `fails` that the last finished question knew about }.
local primaries = {}
local questions = 0
local ASK_AGAIN = 2  -- s; an old primary may go on answering after a failover, and a node must be back within 5 s (K2)

-- Sorted, as in pools.lua: configs that differ only in the order share the known primary and
-- the place in this list where the next question starts.
local function sentinels(conf)
  local list = {}
  for i, n in ipairs(conf.sentinel_nodes or {}) do
    local port = n.port or 26379
    list[i] = { host = n.host, port = port, name = tostring(n.host) .. ":" .. tostring(port) }
  end
  table.sort(list, function(a, b) return a.name < b.name end)
  return list
end

local function conf_hash(conf, with_database)
  local parts = { conf.mode or "", conf.host or "", tostring(conf.port or ""),
                  conf.username or "", conf.password or "", tostring(conf.ssl),
                  tostring(conf.ssl_verify), conf.server_name or "", tostring(conf.timeout) }
  if with_database then parts[#parts + 1] = tostring(conf.database or 0) end
  for _, n in ipairs(conf.cluster_nodes or {}) do
    parts[#parts + 1] = tostring(n.host) .. ":" .. tostring(n.port or 6379)
  end
  if conf.mode == "sentinel" then
    parts[#parts + 1] = conf.sentinel_master or ""
    parts[#parts + 1] = conf.sentinel_username or ""
    parts[#parts + 1] = conf.sentinel_password or ""
    for _, n in ipairs(sentinels(conf)) do parts[#parts + 1] = n.name end
  end
  -- Hashing keeps the password out of pool and cluster names.
  return to_hex(ngx_sha1_bin(concat(parts, "\0")))
end

-- Kong passes ngx.null for unset fields.
local function clean(conf)
  local c = {}
  for k, v in pairs(conf) do
    if v ~= ngx.null then c[k] = v end
  end
  return c
end

local function is_err(r)
  return type(r) == "table" and r[1] == false and type(r[2]) == "string"
end

-- How long a socket waits for the reply of the script, in ms: until the call is given up, and not `timeout`, which is for the
-- steps before it. A little longer than that, so that a reply that is just in time does not race with this timer.
local function patience(conf) return max(math.ceil((conf.deadline - _M.clock()) * 1000), 0) + 100 end

-- One try of the script, in a pipeline of one command: with `max_redirection = 1` the Cluster library follows a MOVED
-- only in a pipeline. Returns the reply, or nil, err, broken. `broken` says that the connection or client must not be
-- used again; an error reply of Redis is no such failure.
local function round(cli, use_eval, script, sha, key, args)
  cli:init_pipeline()
  local _, err
  if use_eval then
    _, err = cli:eval(script, 1, key, unpack(args))
  else
    _, err = cli:evalsha(sha, 1, key, unpack(args))
  end
  if err then
    cli:cancel_pipeline()
    return nil, tostring(err), true
  end
  local res
  res, err = cli:commit_pipeline()
  if not res then return nil, tostring(err), true end
  local r = res[1]
  if is_err(r) then return nil, r[2], false end
  if r == nil then return nil, "missing reply", true end
  return r
end

-- Same code for resty.redis and resty.rediscluster. Only a NOSCRIPT is sent again, as the whole script: Redis has not run
-- the call. A reply that is lost is not sent again, as the call may have run. Nobody can tell the NOSCRIPT of Redis from one that a
-- script makes up, so a script that is given to this module must never return an error that starts with "NOSCRIPT ".
local function run(cli, script, sha, key, args)
  local reply, err, broken = round(cli, false, script, sha, key, args)
  -- The Cluster library says it as the second value when the node that a MOVED sent it to does not know the script.
  if reply == nil and err:sub(1, 9) == "NOSCRIPT " then
    reply, err, broken = round(cli, true, script, sha, key, args)
  end
  return reply, err, broken
end

-- What a call that runs out of time was waiting for. A lookup in a DNS that is silent never fails within a call: Kong goes on
-- asking for 10 s. So this is all that such a call can tell. A step that begins after the deadline is not what used up the time.
local function step(conf, text)
  if _M.clock() <= conf.deadline then conf.st.step = text end
end

-- A client that is connected and logged in, or nil, err.
local function open(conf, host, port, pool, username, password)
  local name = tostring(host) .. ":" .. tostring(port)
  local red = resty_redis:new()
  local t = conf.timeout or 500
  red:set_timeouts(t, t, t)

  step(conf, "connecting to " .. name .. " (or looking up its name)")
  local ok, err = red:connect(host, port, {
    pool = pool,
    pool_size = POOL_SIZE,
    ssl = conf.ssl or false,
    ssl_verify = conf.ssl_verify,
    server_name = conf.server_name,
  })
  if not ok then return nil, "connect failed: " .. tostring(err) end
  step(conf, "waiting for a reply of " .. name)

  if red:get_reused_times() == 0 and password and password ~= "" then
    if username and username ~= "" then
      ok, err = red:auth(username, password)
    else
      ok, err = red:auth(password)
    end
    if not ok then red:close(); return nil, "auth failed: " .. tostring(err) end
  end
  return red
end

local function keep(red)
  if not red:set_keepalive(KEEPALIVE_MS, POOL_SIZE) then red:close() end
end

local function open_redis(conf, host, port, pool)
  local red, err = open(conf, host, port, pool, conf.username, conf.password)
  if not red then return nil, err end
  local database = conf.database or 0
  if database ~= 0 and red:get_reused_times() == 0 then
    local ok
    ok, err = red:select(database)
    if not ok then red:close(); return nil, "select failed: " .. tostring(err) end
  end
  return red
end

local function standalone(conf, script, sha, key, args)
  local red, err = open_redis(conf, conf.host, conf.port or 6379, "wr:" .. conf_hash(conf, true))
  if not red then return nil, err end

  local reply, broken
  red:set_timeouts(conf.timeout or 500, conf.timeout or 500, patience(conf))
  reply, err, broken = run(red, script, sha, key, args)
  if broken then red:close() else keep(red) end
  return reply, err
end

-- Asks the sentinels in turn where the primary is. Returns host, port or nil, err.
local function ask_each(conf, hash, s)
  local nodes, start = sentinels(conf), s.first
  local last = "no sentinel_nodes"
  for i = 0, #nodes - 1 do
    local at = (start - 1 + i) % #nodes + 1
    local n = nodes[at]
    s.first = at % #nodes + 1  -- when the time runs out here, the next question starts after this one
    local red, err = open(conf, n.host, n.port, "wrs:" .. hash .. ":" .. n.name,
                          conf.sentinel_username, conf.sentinel_password)
    if red then
      local addr
      addr, err = red:sentinel("get-master-addr-by-name", conf.sentinel_master)
      if type(addr) == "table" and addr[1] and addr[2] then
        keep(red)
        s.first = at
        local host = addr[1]
        if host:find(":", 1, true) then host = "[" .. host .. "]" end  -- IPv6
        return host, tonumber(addr[2])
      end
      red:close()
      if addr == ngx.null then err = "does not know master " .. conf.sentinel_master end
    end
    last = n.name .. " " .. tostring(err)
  end
  return nil, "sentinel: " .. last
end

-- Returns host, port, state or nil, err.
local function find_primary(conf, hash)
  local s, now = primaries[hash], ngx.now()
  if not s then
    s = { n = 0, at = 0, first = 1, fails = 0, seen = 0 }
    primaries[hash] = s
  end
  if not s.host or s.fails ~= s.seen or now - s.at >= ASK_AGAIN or now < s.at then
    s.at = now  -- the other lanes need not ask too
    questions = questions + 1
    local n, fails = questions, s.fails
    local host, port = ask_each(conf, hash, s)
    if host and n > s.n then s.host, s.port, s.n = host, port, n end  -- unless a later question was answered first
    -- No answer: Sentinel is down, maybe not Redis, so go on with the last known primary.
    if not s.host then return nil, port end
    -- A call that failed meanwhile is not covered by this question.
    if fails > s.seen then s.seen = fails end
  end
  return s.host, s.port, s
end

-- Any error counts, also of the script: a server that takes no writes says so in many ways
-- (READONLY, NOREPLICAS, OOM ...), and one more question to Sentinel is cheap.
-- A failed call is not sent again here, or the script could run twice. It is only counted,
-- so that the next call asks Sentinel.
local function sentinel(conf, script, sha, key, args)
  local hash = conf_hash(conf, true)
  local host, port, s = find_primary(conf, hash)
  if not host then return nil, port end

  local function failed_on(red)
    if red then red:close() end
    s.fails = s.fails + 1
  end

  local red, err = open_redis(conf, host, port, "wr:" .. hash .. ":" .. host .. ":" .. port)
  if not red then failed_on(); return nil, err end
  -- Sentinel may still name the old primary. Redis closes the connections of a primary that is
  -- demoted by Sentinel, so asking once for each connection is enough.
  if red:get_reused_times() == 0 then
    local role
    role, err = red:role()
    if type(role) ~= "table" or role[1] ~= "master" then
      failed_on(red)
      return nil, type(role) == "table" and "sentinel: " .. host .. ":" .. port .. " is not the primary"
                  or "role failed: " .. tostring(err)
    end
  end

  local reply
  red:set_timeouts(conf.timeout or 500, conf.timeout or 500, patience(conf))
  reply, err = run(red, script, sha, key, args)
  if err then failed_on(red); return nil, err end
  keep(red)
  return reply
end

local function client_id(conf, lane)
  local hash = conf_hash(conf)
  return hash .. ":" .. tostring(lane or 1), hash
end

local function new_client(conf, hash, id)
  local serv_list = {}
  local nodes, skip = conf.cluster_nodes or {}, failed[id] or 0
  for i = 1, #nodes do
    local n = nodes[(i - 1 + skip) % #nodes + 1]
    serv_list[i] = { ip = n.host, port = n.port or 6379 }
  end
  local t = conf.timeout or 500
  -- rediscluster.new mutates its config: build a fresh one each time.
  local rc = require "resty.rediscluster"
  local c, err = rc:new({
    name = hash,
    serv_list = serv_list,
    dict_name = "kong_locks",
    connect_timeout = t,
    send_timeout = t,
    read_timeout = t,
    max_connection_attempts = 1,
    max_connection_timeout = REFRESH_MS,
    max_redirection = 1,
    username = conf.username,
    password = conf.password,
    connect_opts = {
      ssl = conf.ssl or false,
      ssl_verify = conf.ssl_verify,
      server_name = conf.server_name,
    },
  })
  if not c then return nil, "cluster client failed: " .. tostring(err) end
  -- The library has one read timeout for all. Asking for the slots in the middle of a call keeps the short one, or a node
  -- that hangs would take all the time of the call and hold the lock of the refresh with it.
  local refresh = c.refresh_slots
  c.refresh_slots = function(self)
    local ms = self.config.read_timeout
    self.config.read_timeout = t
    local ok, e = refresh(self)
    self.config.read_timeout = ms
    return ok, e
  end
  return c
end

local function cluster(conf, script, sha, key, args, lane)
  local id, hash = client_id(conf, lane)
  local cli, err = clients[id], nil
  if cli then
    clients[id] = nil  -- busy until this call is done
  else
    -- Also the lane that is busy gets a client of its own, here: no waiting.
    step(conf, "finding the nodes of the cluster (looking up names, connecting, asking for the slots)")
    cli, err = new_client(conf, hash, id)
    if not cli then failed[id] = (failed[id] or 0) + 1; return nil, err end
  end

  local reply, broken
  cli.config.read_timeout = patience(conf)
  step(conf, "waiting for the cluster (or connecting to one of its nodes)")
  reply, err, broken = run(cli, script, sha, key, args)
  if broken then
    failed[id] = (failed[id] or 0) + 1  -- the client and its half-built pipeline are dropped; the next one starts at the next node
  elseif not clients[id] then
    clients[id] = cli
  end
  return reply, err
end

local function attempt(st, deadline, conf, script, sha, key, args, lane)
  conf = clean(conf)
  conf.st, conf.deadline = st, deadline  -- in our copy
  local fn = conf.mode == "cluster" and cluster or conf.mode == "sentinel" and sentinel or standalone
  return fn(conf, script, sha, key, args, lane)
end

-- An error that may hold a password is not shown at all: cutting the password out of it can leave a piece. Redis quotes the
-- arguments of a command that it does not know, such as an AUTH that was renamed; a proxy may put the password in its own text.
local function hide(err, conf)
  local found = err:find("with args beginning with", 1, true)
  for _, name in ipairs({ "password", "sentinel_password" }) do
    local secret = conf[name]
    found = found or type(secret) == "string" and secret ~= "" and err:find(secret, 1, true)
  end
  return found and "redis error: not shown, because its text may hold a password; is AUTH renamed, or is there a proxy?" or err
end

-- The body of the thread of a call: its outcome and the time of it go in `st`.
local function work(st, deadline, conf, ...)
  local ok, reply, err = pcall(attempt, st, deadline, conf, ...)
  if not ok then reply, err = nil, "redis error: " .. tostring(reply) end
  if reply == nil and not err then err = "no reply" end
  st.reply, st.err, st.at, st.done = reply, err and hide(tostring(err), conf), _M.clock(), true
  st.sema:post(1)
end

-- Returns the reply of the script, or nil, err. `budget` is in seconds from now and covers all of the call. A reply that
-- arrives at the deadline is used; one that arrives after it is dropped, also when the timer has not fired yet.
function _M.eval(conf, script, sha, key, args, lane, budget)
  if type(budget) ~= "number" or budget <= 0 then return nil, "redis error: no time for the call" end
  local deadline = _M.clock() + budget
  -- The thread of the call is never waited for with ngx.thread.wait: when it is given up and ends later, it must not touch
  -- the thread of a later call. It says that it is done through a semaphore that only this call knows.
  local st = { sema = semaphore.new(0), step = "starting" }
  local thread, err = spawn(work, st, deadline, conf, script, sha, key, args, lane)
  if not thread then return nil, "redis error: " .. tostring(err) end

  -- The timer can fire before a reply that is on time: a little early, or in the same round of the event loop as the reply, whose
  -- thread is still waiting for its turn. So the wait goes on, 1 ms at least, until the clock itself says that it is over.
  while not st.done and _M.clock() <= deadline do
    st.sema:wait(max(deadline - _M.clock(), 0.001))
  end

  if not st.done or st.at > deadline then
    return nil, "timeout: no reply within " .. tostring(budget) .. " s, while " .. st.step
  end
  return st.reply, st.err
end

return _M
