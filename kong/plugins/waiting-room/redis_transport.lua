---
-- Redis transport, one interface for both modes. Cluster: a thin adapter on
-- the vendored, patched kong-redis-cluster library (vendor/README.md).
-- Standalone (redis_mode=standalone): resty.redis with pooled
-- connections, the same outcomes, classification and per-call deadline;
-- a failed connect, AUTH or SELECT is rejected (nothing was sent), a socket
-- error after the send is ambiguous and the socket is not pooled. Each step
-- gets only what is left of the deadline; once it has passed no script is
-- sent (rejected, "Redis operation deadline exceeded").
--
--   transport.new(conf)                      -> transport | nil, err  (no I/O)
--   transport:eval(script, keys, args, opts) -> result | nil, err, outcome
--
-- outcome when result is nil:
--   definite                 Redis replied with an error of the script or
--                            command; a local programming error (key slots)
--   rejected                 refused before the command ran (READONLY,
--                            CLUSTERDOWN, LOADING, TRYAGAIN, MASTERDOWN,
--                            auth, redirect limit, connect failed on every
--                            attempt, no slot map)
--   write_quorum_unavailable NOREPLICAS
--   ambiguous                the command may have run (timeout or closed
--                            socket after send) or the error is unknown
--
-- The adapter never re-sends a command, except EVAL after NOSCRIPT (the
-- script did not run). Library timeouts (D4): send and read are
-- redis_timeout; connect is capped at MAX_CONNECT_TIMEOUT_MS. A refresh walk
-- uses max_connection_timeout. opts.deadline_ms below redis_timeout lowers
-- send, read, walk and connect cap for that one call
-- (the storage keeps part of its budget for one idempotent replay).

local identity = require "kong.plugins.waiting-room.redis_identity"
local xmodem = require "kong.plugins.waiting-room.vendor.resty.xmodem"

local ngx = ngx
local type = type
local tostring = tostring
local ipairs = ipairs
local setmetatable = setmetatable
local getmetatable = getmetatable
local tonumber = tonumber
local floor = math.floor
local unpack = unpack or table.unpack
local byte = string.byte
local find = string.find
local match = string.match
local sub = string.sub
local format = string.format
local min = math.min

local metrics_ok, metrics = pcall(require, "kong.plugins.waiting-room.metrics")
if not metrics_ok then metrics = nil end

local LIBRARY_MODULE = "kong.plugins.waiting-room.vendor.resty.rediscluster"

local _M = {
  LIBRARY_MODULE = LIBRARY_MODULE,
  -- Redirects/connect attempts per call (design D4: 2). A dead primary costs
  -- one connect timeout per attempt.
  MAX_REDIRECTION = 2,
  -- Connect phase cap (design A, kill-rig measured): affected-shard recovery
  -- 9.4 s -> 5.1 s, max stall 9.4 s -> 4.3 s vs full redis_timeout connect.
  MAX_CONNECT_TIMEOUT_MS = 500,
  -- Library default for refresh lock wait (seconds); adapter never exceeds it.
  MAX_REFRESH_LOCK_TIMEOUT_SEC = 5,
  -- Minimum seconds between two forced slot refreshes of one cluster in one
  -- worker (D8). The library refreshes on its own after connect failures and
  -- error replies; this only covers the frozen-primary case it misses.
  REFRESH_MIN_INTERVAL = 1,
  -- Seconds after which an in-flight refresh is treated as lost: OpenResty
  -- can accept a zero-delay timer and never run it (running-timer limit).
  -- A duplicate refresh is harmless (the library refresh is single-flight).
  REFRESH_INFLIGHT_STALE = 5,
  -- Background refresh walk budget: one frozen seed can spend a full per-step
  -- timeout, so allow (seeds + 1) steps, never more than this cap (ms).
  BACKGROUND_WALK_MAX_MS = 30000,
  -- Library clients cached per worker; distinct transport identities beyond
  -- this reset the cache (the slot maps themselves live in the library).
  MAX_CLIENTS = 64,
  -- Shared dict for the library's slot locks; always present in Kong.
  LOCK_DICT = "kong_locks",
}

local Transport = {}
Transport.__index = Transport

local library
local clients = {}
local client_count = 0
local refresh_state = {}
local construct_offset = {}
local sha_cache = {}
local sha_count = 0

local function now()
  return ngx.now()
end

local function load_library()
  if not library then
    library = require(LIBRARY_MODULE)
  end
  return library
end

-------------------------------------------------------------------------------
-- Classification

-- Redis error codes (first word of an error reply). ERR and WRONGTYPE can
-- come from a script that already wrote: ambiguous (see classify).
local REDIS_CODES = {
  ERR = "ambiguous",
  WRONGTYPE = "ambiguous",
  NOSCRIPT = "definite",
  READONLY = "rejected",
  CLUSTERDOWN = "rejected",
  LOADING = "rejected",
  TRYAGAIN = "rejected",
  MASTERDOWN = "rejected",
  MOVED = "rejected",
  ASK = "rejected",
  NOAUTH = "rejected",
  WRONGPASS = "rejected",
  NOPERM = "rejected",
  BUSY = "rejected",
  NOREPLICAS = "write_quorum_unavailable",
}

-- Texts produced by the library itself (see vendor/resty/rediscluster.lua).
local LIBRARY_PREFIXES = {
  { "Cannot execute eval", "definite" },
  { "Cannot executing command, cluster status is failed!", "rejected" },
  { "failed to execute command, reaches maximum redirection attempts", "rejected" },
  { "nested asking redirection occurred", "rejected" },
  { " cannot parse ask redirection", "rejected" },
  { "failed to fetch slots", "rejected" },
  { "not slots information present", "rejected" },
  { "serv_list is empty", "rejected" },
  { "failed to acquire the lock", "rejected" },
  { "failed to create lock", "rejected" },
  { " redis cluster config", "rejected" },
}

-- ERR replies on the connection (AUTH, client limit): the command was never
-- sent, so they are refusals, not script or command errors.
local CONNECTION_ERR_PREFIXES = {
  "ERR invalid password",
  "ERR Client sent AUTH, but no password is set",
  "ERR AUTH <password> called without any password configured",
  "ERR max number of clients reached",
}

-- Codes Redis checks at a script's first write (replica, min-replicas): a
-- script refused with one of them has written nothing.
local SCRIPT_PRE_WRITE_CODES = {
  READONLY = true,
  NOREPLICAS = true,
}

-- Redis does not roll a script back: a runtime error (Redis 7 appends
-- "script: <sha>, on @user_script:<line>.", Redis 6 wraps it in "Error
-- running script") keeps the writes made before it. Only the scripts' own
-- WR_V7_* codes are raised before their first write (checked for every
-- raise in storage_redis_scripts_v7.lua), so only they are definite.
function _M.classify(err)
  if type(err) ~= "string" or err == "" then
    return "ambiguous"
  end
  for _, prefix in ipairs(CONNECTION_ERR_PREFIXES) do
    if sub(err, 1, #prefix) == prefix then
      return "rejected"
    end
  end
  if match(err, "^ERR .-user_script:%d+: WR_V7_%u") then
    return "definite"
  end
  if sub(err, 1, 26) == "ERR Error compiling script" then
    return "definite"
  end
  local code = match(err, "^(%u+)[%s:]") or match(err, "^(%u+)$")
  if (find(err, "user_script", 1, true)
      or find(err, "Error running script", 1, true))
      and not SCRIPT_PRE_WRITE_CODES[code] then
    return "ambiguous"
  end
  if code and REDIS_CODES[code] then
    return REDIS_CODES[code]
  end
  -- "tried N times: <connect error>": connect failed on every attempt, so
  -- nothing was sent.
  if match(err, "^tried %d+ times: ") then
    return "rejected"
  end
  for _, entry in ipairs(LIBRARY_PREFIXES) do
    if sub(err, 1, #entry[1]) == entry[1] then
      return entry[2]
    end
  end
  return "ambiguous"
end

-- A frozen node accepts TCP and never answers; the library does not refresh
-- its slot map when AUTH on a new connection times out (D8).
local function is_timeout(err)
  return err == "timeout" or match(err, "^tried %d+ times: timeout$") ~= nil
end

-------------------------------------------------------------------------------
-- Library config and client cache

local function build_config(conf, validated, name)
  local serv_list = {}
  for index, endpoint in ipairs(validated.seeds) do
    serv_list[index] = { ip = endpoint.host, port = endpoint.port }
  end
  local timeout = validated.timeout_ms
  return {
    name = name,
    serv_list = serv_list,
    dict_name = _M.LOCK_DICT,
    refresh_lock_key = "waiting-room:refresh:" .. sub(name, -16) .. ":",
    -- Seconds a failing call waits for another request's slot refresh
    -- (vendor change 4); the library default is 5 s per waiter.
    refresh_lock_timeout = min(timeout / 1000, _M.MAX_REFRESH_LOCK_TIMEOUT_SEC),
    connect_timeout = min(timeout, _M.MAX_CONNECT_TIMEOUT_MS),
    send_timeout = timeout,
    read_timeout = timeout,
    max_connection_timeout = timeout,
    max_connection_attempts = 1,
    max_redirection = min(validated.max_redirects, _M.MAX_REDIRECTION),
    keepalive_timeout = validated.keepalive_ms,
    keepalive_cons = validated.pool_size,
    username = identity.conf_string(conf, "username"),
    password = identity.conf_string(conf, "password"),
    connect_opts = {
      ssl = identity.redis(conf).ssl == true,
      ssl_verify = identity.redis(conf).ssl_verify == true,
      server_name = identity.conf_string(conf, "server_name"),
      pool_size = validated.pool_size,
      backlog = validated.pool_backlog,
    },
  }
end
_M.build_config = build_config

local function rotate(list)
  if type(list) == "table" and #list > 1 then
    local first = list[1]
    for index = 1, #list - 1 do
      list[index] = list[index + 1]
    end
    list[#list] = first
  end
end

local function get_client(self)
  local client = clients[self.client_key]
  if client then return client end

  local lib = load_library()
  -- The library mutates its config table: build a fresh one per client.
  local config = build_config(self.conf, self.validated, self.name)
  -- After a failed construction start the next walk at the next seed, so a
  -- frozen first seed cannot keep a cold worker without a client.
  local offset = construct_offset[self.client_key] or 0
  for _ = 1, offset % #config.serv_list do
    rotate(config.serv_list)
  end
  local created, err = lib:new(config)
  if not created then
    construct_offset[self.client_key] = offset + 1
    return nil, tostring(err or "failed to create Redis Cluster client")
  end
  construct_offset[self.client_key] = nil
  if clients[self.client_key] then
    -- another request of this worker won the race while new() did I/O
    return clients[self.client_key]
  end
  if client_count >= _M.MAX_CLIENTS then
    clients = {}
    client_count = 0
  end
  clients[self.client_key] = created
  client_count = client_count + 1
  return created
end

-------------------------------------------------------------------------------
-- Slot refresh after a timeout (D8): zero-delay timer, single-flight and
-- throttled per worker and cluster. The failing request never waits for it.

-- Per-call view for a background walk: only max_connection_timeout differs,
-- so the shared client config is never written (overlapping timers, requests).
local function refresh_view(client)
  local base = client.config
  local step = base.max_connection_timeout
  if type(step) ~= "number" then return client end
  local seeds = type(base.serv_list) == "table" and #base.serv_list or 1
  local config = setmetatable({
    max_connection_timeout = min(step * (seeds + 1), _M.BACKGROUND_WALK_MAX_MS),
    -- never adopt a short-budget request walk's failure: run the wider walk
    refresh_reuse_failed = false,
  }, { __index = base })
  return setmetatable({ config = config }, getmetatable(client))
end

local function refresh_timer(premature, name, client, token)
  local state = refresh_state[name]
  if premature or not state then
    if state and state.refresh_token == token then
      state.inflight = false
    end
    return
  end
  -- The patched walk passes a node that fails AUTH (vendor change 3), but a
  -- frozen first seed still costs one timeout per walk. Start the walk at
  -- the next seed each time.
  rotate(client.config and client.config.serv_list)
  local view = client.config and refresh_view(client) or client
  local ok, raised, err = pcall(view.refresh_slots, view)
  if not ok then err = raised end
  if err ~= nil and ngx.log then
    ngx.log(ngx.WARN, "waiting-room Redis Cluster slot refresh failed: ",
      tostring(err))
  end
  if state.refresh_token == token then
    state.inflight = false
    state.last_at = now()
  end
end

local function schedule_refresh(self, client)
  local state = refresh_state[self.name]
  if not state then
    state = {}
    refresh_state[self.name] = state
  end
  local timestamp = now()
  if state.inflight and state.inflight_at
      and timestamp - state.inflight_at >= _M.REFRESH_INFLIGHT_STALE then
    state.inflight = false
  end
  if state.inflight
      or (state.last_at and timestamp - state.last_at < _M.REFRESH_MIN_INTERVAL) then
    return false
  end
  state.inflight = true
  state.inflight_at = timestamp
  state.last_at = timestamp
  state.refresh_token = (state.refresh_token or 0) + 1
  local token = state.refresh_token
  local ok = ngx.timer and ngx.timer.at
    and ngx.timer.at(0, refresh_timer, self.name, client, token)
  if not ok then
    state.inflight = false
    state.last_at = nil
    return false
  end
  return true
end

-------------------------------------------------------------------------------

local function sha1_hex(script)
  local cached = sha_cache[script]
  if cached then return cached end
  local digest = ngx.sha1_bin(script)
  local hex = digest:gsub(".", function(char)
    return format("%02x", byte(char))
  end)
  if sha_count >= 256 then
    sha_cache = {}
    sha_count = 0
  end
  sha_cache[script] = hex
  sha_count = sha_count + 1
  return hex
end

local function hash_slot(key)
  local open = find(key, "{", 1, true)
  if open then
    local close = find(key, "}", open + 1, true)
    if close and close > open + 1 then
      key = sub(key, open + 1, close - 1)
    end
  end
  return xmodem.redis_crc(key)
end

local function record(outcome, started)
  if metrics and metrics.record_redis_transport_call then
    pcall(metrics.record_redis_transport_call, outcome, now() - started)
  end
end

local function finish(started, result, err, outcome)
  record(outcome, started)
  return result, err, outcome
end

-- Effective timeout of one call: min(redis_timeout, opts.deadline_ms), at
-- least 1 ms (0 would mean "no timeout" to the cosocket API).
local function call_timeout_ms(self, opts)
  local timeout = self.timeout_ms
  local deadline = type(opts) == "table" and tonumber(opts.deadline_ms) or nil
  if deadline then
    deadline = floor(deadline)
    if deadline < 1 then deadline = 1 end
    if deadline < timeout then timeout = deadline end
  end
  return timeout
end

-- A per-call view of the cached client whose config overrides only the
-- timeouts. The library reads self.config.* at call time and keys its slot
-- cache, pools and locks by config.name / base_pool, which the view inherits,
-- so the shared client of the worker is never mutated.
local function call_view(client, timeout_ms)
  local base = client.config
  local lock_wait = min(timeout_ms / 1000, _M.MAX_REFRESH_LOCK_TIMEOUT_SEC)
  if type(base.refresh_lock_timeout) == "number"
      and base.refresh_lock_timeout < lock_wait then
    lock_wait = base.refresh_lock_timeout
  end
  local config = setmetatable({
    connect_timeout = min(timeout_ms, _M.MAX_CONNECT_TIMEOUT_MS),
    send_timeout = timeout_ms,
    read_timeout = timeout_ms,
    max_connection_timeout = timeout_ms,
    refresh_lock_timeout = lock_wait,
  }, { __index = base })
  return setmetatable({ config = config }, getmetatable(client))
end

-- Both modes refuse the same calls locally, so a script set that works on
-- standalone also routes on Cluster.
local function check_call(script, keys)
  if type(script) ~= "string" or script == "" then
    return "Redis script is required"
  end
  if type(keys) ~= "table" or #keys == 0 then
    return "Redis eval requires at least one key"
  end
  local slot
  for index = 1, #keys do
    local key = keys[index]
    if type(key) ~= "string" or key == "" then
      return "Redis eval keys must be non-empty strings"
    end
    local key_slot = hash_slot(key)
    if slot == nil then
      slot = key_slot
    elseif key_slot ~= slot then
      return "Redis eval keys are in different hash slots"
    end
  end
  return nil
end

local function build_argv(first, keys, args)
  local key_count = #keys
  local arg_count = type(args) == "table" and #args or 0
  local argv = { first, key_count }
  for index = 1, key_count do argv[2 + index] = keys[index] end
  for index = 1, arg_count do argv[2 + key_count + index] = args[index] end
  return argv, 2 + key_count + arg_count
end

function Transport:eval(script, keys, args, opts)
  local call_err = check_call(script, keys)
  if call_err then
    return nil, call_err, "definite"
  end

  local started = now()
  local client, client_err = get_client(self)
  if not client then
    return finish(started, nil, client_err, _M.classify(client_err))
  end

  local argv, total = build_argv(sha1_hex(script), keys, args)

  local timeout = call_timeout_ms(self, opts)
  local caller = client
  if timeout < self.timeout_ms then
    caller = call_view(client, timeout)
  end

  local result, err = caller:evalsha(unpack(argv, 1, total))
  if err ~= nil and type(err) == "string" and sub(err, 1, 8) == "NOSCRIPT" then
    -- The script did not run: send it once with EVAL.
    argv[1] = script
    result, err = caller:eval(unpack(argv, 1, total))
  end

  if err ~= nil then
    err = tostring(err)
    local outcome = _M.classify(err)
    if is_timeout(err) then
      schedule_refresh(self, client)
    end
    return finish(started, nil, err, outcome)
  end
  if result == nil then
    return finish(started, nil, "empty Redis Cluster reply", "ambiguous")
  end
  record("success", started)
  return result
end

-------------------------------------------------------------------------------
-- Standalone transport: resty.redis with pooled connections. Same interface,
-- outcomes, classification and per-call deadline as Cluster; no slot map.

local Standalone = {}
Standalone.__index = Standalone

local resty_redis

local DEADLINE_EXCEEDED = "Redis operation deadline exceeded"
_M.DEADLINE_EXCEEDED = DEADLINE_EXCEEDED

-- A failure before the script was sent: the connection is dropped and the
-- call is a refusal whatever the text says.
local function standalone_refused(red, started, err)
  red:close()
  return finish(started, nil, tostring(err), "rejected")
end

-- Milliseconds left of the call's deadline (0 when passed), applied to the
-- socket before each step: connect, AUTH, SELECT, EVALSHA and EVAL each get
-- only what the earlier steps left. Rounded to the ms against float drift.
local function standalone_budget(red, call)
  local remaining = floor((call.deadline_at - now()) * 1000 + 0.5)
  if remaining < 1 then return 0 end
  if remaining > call.timeout_ms then remaining = call.timeout_ms end
  if remaining ~= call.applied_ms then
    call.applied_ms = remaining
    red:set_timeouts(min(remaining, _M.MAX_CONNECT_TIMEOUT_MS), remaining,
      remaining)
  end
  return remaining
end

-- resty.redis returns nil, err for socket errors and false, err for error
-- replies. Returns the reply or nil, err, socket_failed.
-- red:evalsha / red:eval send and read inside one call, so the budget left
-- when the send began would apply to the read again. Wrap the socket so the
-- read timeout is re-applied as what the send left of the deadline.
local function share_budget(red, call)
  local sock = rawget(red, "_sock")
  if type(sock) ~= "table" and type(sock) ~= "userdata" then return nil end
  local proxy = setmetatable({
    send = function(_, ...)
      local ok, err = sock:send(...)
      if ok then
        local left = floor((call.deadline_at - now()) * 1000 + 0.5)
        if left < 1 then left = 1 end
        sock:settimeouts(left, left, left)
      end
      return ok, err
    end,
  }, { __index = function(_, key)
    local value = sock[key]
    if type(value) == "function" then
      return function(_, ...) return value(sock, ...) end
    end
    return value
  end })
  red._sock = proxy
  return sock
end

local function standalone_command(red, method, call, ...)
  local real
  if call and (method == "evalsha" or method == "eval") then
    real = share_budget(red, call)
  end
  local result, err = red[method](red, ...)
  if real then red._sock = real end
  if result == nil then
    return nil, err ~= nil and tostring(err) or "empty Redis reply", true
  end
  if result == false then
    return nil, tostring(err or "Redis error reply"), false
  end
  return result
end

function Standalone:eval(script, keys, args, opts)
  local call_err = check_call(script, keys)
  if call_err then
    return nil, call_err, "definite"
  end

  local started = now()
  resty_redis = resty_redis or require("resty.redis")
  local red = resty_redis.new()
  local timeout = call_timeout_ms(self, opts)
  local call = { timeout_ms = timeout, deadline_at = started + timeout / 1000 }
  standalone_budget(red, call)
  local connected, connect_err = red:connect(self.host, self.port,
    self.connect_opts)
  if not connected then
    -- Anchored prefix: resty.redis connect errors are bare socket words.
    return finish(started, nil,
      "Redis connect failed: " .. tostring(connect_err or "unknown"),
      "rejected")
  end

  -- AUTH and SELECT only on a fresh connection: pools are per credentials
  -- and database (client_key in the pool name). A connection whose setup
  -- did not finish is closed, never pooled.
  local reused = red:get_reused_times()
  if not reused or reused == 0 then
    if self.password then
      if standalone_budget(red, call) == 0 then
        return standalone_refused(red, started, DEADLINE_EXCEEDED)
      end
      local ok, auth_err
      if self.username then
        ok, auth_err = standalone_command(red, "auth", nil, self.username,
          self.password)
      else
        ok, auth_err = standalone_command(red, "auth", nil, self.password)
      end
      if not ok then return standalone_refused(red, started, auth_err) end
    end
    if self.database ~= 0 then
      if standalone_budget(red, call) == 0 then
        return standalone_refused(red, started, DEADLINE_EXCEEDED)
      end
      local ok, select_err = standalone_command(red, "select", nil, self.database)
      if not ok then return standalone_refused(red, started, select_err) end
    end
  end

  if standalone_budget(red, call) == 0 then
    -- Nothing was sent and setup (if any) finished: the connection is clean,
    -- so pool it instead of paying a reconnect plus AUTH/SELECT next call.
    red:set_keepalive(self.keepalive_ms, self.pool_size)
    return finish(started, nil, DEADLINE_EXCEEDED, "rejected")
  end
  local argv, total = build_argv(sha1_hex(script), keys, args)
  local result, err, socket_failed = standalone_command(red, "evalsha", call,
    unpack(argv, 1, total))
  if result == nil and not socket_failed and sub(err, 1, 8) == "NOSCRIPT" then
    if standalone_budget(red, call) == 0 then
      -- The script did not run and the connection is clean.
      red:set_keepalive(self.keepalive_ms, self.pool_size)
      return finish(started, nil, DEADLINE_EXCEEDED, "rejected")
    end
    -- The script did not run: send it once with EVAL.
    argv[1] = script
    result, err, socket_failed = standalone_command(red, "eval", call,
      unpack(argv, 1, total))
  end

  if result == nil then
    if socket_failed then
      -- Sent, reply lost: the script may have run. Never pool this socket.
      red:close()
      return finish(started, nil, err, "ambiguous")
    end
    red:set_keepalive(self.keepalive_ms, self.pool_size)
    return finish(started, nil, err, _M.classify(err))
  end
  red:set_keepalive(self.keepalive_ms, self.pool_size)
  record("success", started)
  return result
end

local function new_standalone(conf, validated)
  local client_key = identity.client_key(conf, validated)
  return setmetatable({
    mode = "standalone",
    conf = conf,
    validated = validated,
    cache_key = identity.cache_key(conf, validated),
    timeout_ms = validated.timeout_ms,
    client_key = client_key,
    host = validated.endpoint.host,
    port = validated.endpoint.port,
    database = validated.database,
    username = identity.conf_string(conf, "username"),
    password = identity.conf_string(conf, "password"),
    keepalive_ms = validated.keepalive_ms,
    pool_size = validated.pool_size,
    connect_opts = {
      pool = "waiting-room:standalone:" .. client_key,
      pool_size = validated.pool_size,
      backlog = validated.pool_backlog,
      ssl = identity.redis(conf).ssl == true,
      ssl_verify = identity.redis(conf).ssl_verify == true,
      server_name = identity.conf_string(conf, "server_name"),
    },
  }, Standalone)
end

function _M.new(conf)
  local validated, err = identity.validate(conf)
  if not validated then
    return nil, err
  end
  if validated.mode == "standalone" then
    return new_standalone(conf, validated)
  end
  local cache_key = identity.cache_key(conf, validated)
  return setmetatable({
    mode = "cluster",
    conf = conf,
    validated = validated,
    cache_key = cache_key,
    timeout_ms = validated.timeout_ms,
    client_key = identity.client_key(conf, validated),
    name = "waiting-room:" .. cache_key,
  }, Transport)
end

-- Contract-test hook: forget this worker's clients and refresh state.
function _M._reset_worker_state()
  clients = {}
  client_count = 0
  refresh_state = {}
  construct_offset = {}
end

return _M
