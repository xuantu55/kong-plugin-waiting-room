-- The handler only puts the modules together; no rule of the queue is decided here.
local process = require "ngx.process"
local random = require "resty.random"
local queues = require "kong.plugins.waiting-room.queues"
local redis = require "kong.plugins.waiting-room.redis"
local state = require "kong.plugins.waiting-room.state"
local users = require "kong.plugins.waiting-room.users"
local batch = require "kong.plugins.waiting-room.batch"
local sync = require "kong.plugins.waiting-room.sync"
local metrics = require "kong.plugins.waiting-room.metrics"
local pass_check = require "kong.plugins.waiting-room.pass_check"
local queue_endpoint = require "kong.plugins.waiting-room.queue_endpoint"

local DICT, TOLD = "kong_waiting_room", 30
local VERSION = "2.0.0-rc.10"
local handler = { PRIORITY = 900, VERSION = VERSION }      -- Kong cuts the -rc.N off this field when it loads the plugin

local built = queues.build(nil)
local P, E

local function get_prometheus()
  if not kong.configuration.loaded_plugins.prometheus then return nil end
  return require("kong.plugins.prometheus.exporter").get_prometheus()
end

-- Kong renews the secrets of a config only when a request comes, and our timers run before the first one. It reads the
-- cache and never yields, so it is safe in the middle of a call.
local function wrap(raw, locks)
  return function(q, take, on_send)
    pcall(kong.vault.update, q.redis)
    local ok, rep, err = pcall(raw, q, take, on_send)
    if not ok then rep, err = nil, tostring(rep) end
    if rep then return rep end
    err = err or "no reply"
    -- One line for each queue on each node in 30 s: the timer calls every 0.2 s.
    if locks:add("waiting-room:told:" .. q.id, true, TOLD) then
      ngx.log(ngx.WARN, "waiting-room: a call for queue ", q.name, " failed: ", err)
    end
    return nil, err
  end
end

-- Each request of the node gets its own id: pid and start tell workers apart, the counter tells requests apart.
local function id_maker()
  local prefix, n = ngx.worker.pid() .. "." .. math.floor(ngx.now() * 1000) .. ".", 0
  return function() n = n + 1; return prefix .. n end
end

local function lock_path() return kong.configuration.prefix .. "/waiting-room.lock" end
-- Kong loads this file in the master before it starts the workers, and again at a reload.
if ngx.get_phase() == "init" and ngx.shared[DICT] and kong.configuration.role ~= "control_plane" then
  state.make_files(lock_path())
end

function handler:init_worker()
  local m = metrics.new(get_prometheus, VERSION)
  P = pass_check.new({ metrics = m })
  local new_id = id_maker()
  E = queue_endpoint.new({ metrics = m, new_id = new_id })
  if process.type() ~= "worker" or kong.configuration.role == "control_plane" then return end   -- neither serves guests
  local telling, why = m:start()
  if not telling then ngx.log(ngx.WARN, "waiting-room: the timer of the version metric did not start: ", why) end
  if kong.version_num < 3005000 then
    ngx.log(ngx.ERR, "waiting-room: no queue opens, this needs Kong 3.5 or later")  -- an older one never calls `configure`
    return
  end
  local dict, locks = ngx.shared[DICT], ngx.shared.kong_locks
  if not dict then
    ngx.log(ngx.WARN, "waiting-room: the shared dict ", DICT, " is missing, queues answer 503")
    return
  end
  local S = state.new({ dict = dict, lock = state.new_lock(lock_path()) })
  local call = wrap(batch.new_call({ state = S, eval = redis.eval, random = random.bytes, locks = locks }), locks)
  local U = users.new({ dict = dict })
  local B = batch.new({ call = call, users = U, metrics = m })
  E = queue_endpoint.new({ state = S, users = U, batch = B, metrics = m, new_id = new_id })
  local ok, err = sync.new({ call = call, state = S, metrics = m, locks = locks, dict = dict,
    queues = function() return built.list end }):start()
  if not ok then ngx.log(ngx.WARN, "waiting-room: the sync timer did not start: ", err) end
end

function handler:configure(configs) built = queues.build(configs) end

function handler:access(conf)
  local code, body, headers
  if conf.role == "pass_check" then
    code, body, headers = P:handle(conf, kong)
  else
    code, body, headers = E:handle(conf, queues.of(built, conf), kong)
  end
  if code then return kong.response.exit(code, body, headers) end
end

return handler
