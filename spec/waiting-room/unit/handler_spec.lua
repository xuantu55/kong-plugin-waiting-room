-- The handler puts the modules together. Real modules, but for the parts that need a running Kong: those are fakes that keep what they get.
local T = require "t"
local it, eq = T.it, T.eq
local P = "kong.plugins.waiting-room."
local real, G = ngx.shared, ("A"):rep(22)
local KEY = { id = "a", secret = ("a"):rep(32) }

-- In place before the handler loads, so that a handler that keeps a function in a local gets the fake too.
local now                     -- what this case got: opts of the modules, log lines, answers
local batch, sync, metrics, endpoint, redis = require(P .. "batch"), require(P .. "sync"), require(P .. "metrics"), require(P .. "queue_endpoint"), require(P .. "redis")
local state, process = require(P .. "state"), require "ngx.process"
local function spy(module, name, note)
  local was = module[name]
  module[name] = function(o, ...) note(o, ...); return was(o, ...) end
end
spy(batch, "new_call", function(o) now.call_opts = o end)
spy(batch, "new", function(o) now.batch_opts = o end)
metrics.start = function() now.telling = now.telling + 1; if now.no_telling then return nil, "no telling today" end return true end
spy(metrics, "new", function(o, version) now.get_prometheus, now.version = o, version end)
spy(endpoint, "new", function(o) now.new_id = o.new_id end)
spy(require(P .. "pass_check"), "new", function(o) now.door_opts = o end)
spy(state, "new_lock", function(path) now.lock_path = path end)
sync.new = function(o)
  now.sync = o
  return { start = function() now.starts = now.starts + 1; if now.no_timer then return nil, "no timer today" end return true end }
end
redis.eval = function(...) now.evals = now.evals + 1; return now.eval(...) end
process.type = function() return now.process end
local function sink(...)
  local s = {}
  for i = 1, select("#", ...) do s[i] = tostring((select(i, ...))) end
  now.logs[#now.logs + 1] = table.concat(s)
end
ngx.log = function(_, ...) sink(...) end

local function reply(o) o = o or {}; return { G, 1, o.serving or 10, o.tail or 0, 0, 0, 0, 0, o.first, o.count } end
local function start(o)
  o = o or {}
  real.kong_waiting_room:flush_all(); real.kong_locks:flush_all()
  now = { logs = {}, starts = 0, evals = 0, fresh = {}, process = o.process or "worker", no_timer = o.no_timer, no_telling = o.no_telling, telling = 0, eval = function() return reply() end }
  ngx.shared = { kong_locks = real.kong_locks, kong_waiting_room = not o.no_dict and real.kong_waiting_room or nil }
  _G.kong = {
    version_num = o.kong or 3005000,
    configuration = { role = o.role or "traditional", prefix = "/tmp", loaded_plugins = o.plugins or {} },
    log = setmetatable({}, { __call = function(_, ...) sink(...) end, __index = function() return sink end }),
    vault = { update = function(t) now.fresh[#now.fresh + 1] = t; if now.vault_breaks then error("vault") end return t end },
    client = { get_consumer = function() return { id = now.who or "guest-u1" } end, get_credential = function() return { id = "k" } end },
    request = { get_method = function() return now.method or "POST" end,
      get_header = function(name) return (now.headers or {})[name:lower()] end },
    service = { request = { clear_header = function() end } },
    response = { exit = function(...) now.exits = now.exits + 1; now.exit = { ... } return "exited" end },
  }
  package.loaded[P .. "handler"] = nil
  local H = require(P .. "handler")
  now.full, H.VERSION = H.VERSION, H.VERSION:match("^[%d.]+")       -- as Kong does with each plugin that it loads
  H:init_worker()
  return H
end
local function queue(id, name, o)
  local c = { __plugin_id = id, role = "queue_endpoint", queue = name or "loan", identity = { source = "consumer" }, signing_keys = { KEY },
    enforce = true, admit_rate = 5, claim_window = 60, max_queue = 1000, ticket_ttl = 3600, pass_ttl = 600,
    redis = { mode = "standalone", host = "r-" .. (name or "loan"), port = 6379, database = 0, key_prefix = "waiting-room" } }
  for k, v in pairs(o or {}) do c[k] = v end
  return c
end
local function door() return { __plugin_id = "p", role = "pass_check", queue = "loan", identity = { source = "consumer" }, signing_keys = { KEY }, enforce = true, pass_ttl = 600 } end
local function ask(H, conf, method, headers)
  now.exits, now.exit, now.method, now.headers = 0, nil, method, headers
  H:access(conf)
  if now.exits == 0 then return nil end
  eq(now.exits, 1, "answers"); return unpack(now.exit, 1, 3)
end

it("T12.1 priority and version", function()
  local H = start()
  local env = {}; setfenv(assert(loadfile("/w/" .. io.popen("ls /w | grep '^kong-plugin-waiting-room-.*rockspec$'"):read("*l"))), env)()
  eq(H.PRIORITY, 900); eq((now.full:gsub("%-rc%.", "rc")) .. "-1", env.version)
end)

it("T54 the metrics tell the whole version, also when Kong has cut off the -rc.N", function()
  start(); eq(now.version, now.full)
end)
it("T55 each worker that serves guests goes on telling its version, whatever else it cannot do", function()
  for name, o in pairs({ plain = {}, no_dict = { no_dict = true }, old_kong = { kong = 3004002 }, data_plane = { role = "data_plane" } }) do start(o); eq(now.telling, 1, name) end
  for name, o in pairs({ control_plane = { role = "control_plane" }, agent = { process = "privileged agent" } }) do start(o); eq(now.telling, 0, name) end
  start({ no_telling = true }); eq({ now.starts, #now.logs }, { 1, 1 }, "the queue does not need it"); eq(now.logs[1]:find("no telling today", 1, true) ~= nil, true, now.logs[1])
end)
it("T12.1 without the dict: one warning, the queue answers 503, passes are still checked", function()
  local H = start({ no_dict = true })
  eq(#now.logs, 1, "warnings"); eq(now.logs[1]:find("kong_waiting_room", 1, true) ~= nil, true, "the dict is named")
  eq({ now.starts, now.evals }, { 0, 0 }, "timer and calls")
  local c, d = queue("q"), door()
  H:configure({ c, d })
  local code, body, headers = ask(H, c, "POST")
  eq({ code, body.reason, headers["Retry-After"] ~= nil }, { 503, "unavailable", true }, "queue")
  code, body = ask(H, d, "GET"); eq({ code, body.reason }, { 403, "pass_missing" }, "no pass")
  local id = require(P .. "identity")
  local pass = require(P .. "token").sign_pass({ KEY }, { q = "loan", sub = id.sub("loan", id.get(d, kong)) }, ngx.now(), 600)
  eq(ask(H, d, "GET", { ["x-waiting-room-pass"] = pass }), nil, "a good pass goes on")
  eq(#now.logs, 1, "no line for a request")
end)

it("T31 a Kong before 3.5, which tells a plugin nothing of its config: one line for each worker, no timer", function()
  start({ kong = 3004002 }); eq({ now.starts, #now.logs }, { 0, 1 }); eq(now.logs[1]:find("Kong 3.5", 1, true) ~= nil, true, now.logs[1])
  start({ kong = 3004002, process = "privileged agent" }); eq(#now.logs, 0, "only a normal worker")
end)

it("T32 a control plane serves no guests: no timer, and no word about the dict that only the others need", function()
  start({ role = "control_plane", no_dict = true }); eq({ now.starts, #now.logs }, { 0, 0 }, "without the dict")
  start({ role = "control_plane" }); eq({ now.starts, #now.logs }, { 0, 0 }, "with it")
  start({ role = "data_plane" }); eq({ now.starts, #now.logs }, { 1, 0 }, "a data plane")
end)

it("T44 the master makes the lock files, and no process that has no queue", function()
  local phase, make, made = ngx.get_phase, state.make_files, {}
  state.make_files = function(path) made[#made + 1] = path end
  local function files(in_phase, o) made = {}; ngx.get_phase = function() return in_phase end; start(o); ngx.get_phase = phase; return #made end
  eq(files("init"), 1, "the master"); eq(made[1], now.lock_path, "the files that the workers open")
  eq(files("init", { role = "data_plane" }), 1, "of a data plane")
  eq({ files("init", { role = "control_plane" }), files("init", { no_dict = true }), files("init_worker"), files("timer") }, { 0, 0, 0, 0 }, "a control plane, no dict, a worker, the CLI")
  state.make_files = make
end)

it("T12.2 every module gets its parts, and the same ones", function()
  start({ plugins = { prometheus = false } })
  eq(now.starts, 1, "the timer starts once"); eq(#now.logs, 0, "log")
  local s, c, b = now.sync, now.call_opts, now.batch_opts
  eq({ s.locks == real.kong_locks, c.locks == real.kong_locks, s.dict == real.kong_waiting_room }, { true, true, true }, "dicts")
  eq({ c.state == s.state, b.call == s.call, b.metrics == s.metrics, now.door_opts.metrics == s.metrics, type(b.users.find) },
    { true, true, true, true, "function" }, "shared parts")
  eq(#c.random(16, true), 16, "random bytes"); eq(now.lock_path:match("^/tmp/[%w_.-]+$") ~= nil, true, "the lock file is in the prefix")
end)

it("T12.2 only a normal worker runs the queues", function()
  start({ process = "privileged agent" }); eq({ now.starts, #now.logs }, { 0, 0 })
  start({ process = "privileged agent", no_dict = true }); eq({ now.starts, #now.logs }, { 0, 0 }, "without the dict")
end)

it("T12.2 a timer that does not start is told", function()
  start({ no_timer = true }); eq(#now.logs, 1); eq(now.logs[1]:find("no timer today", 1, true) ~= nil, true, now.logs[1])
end)

it("T12.2 the list of queues follows each change of the config", function()
  local H = start()
  eq(now.sync.queues(), {}, "before the first config")
  local a, b = queue("1", "loan"), queue("2", "card")
  H:configure({ a, door(), b }); eq(#now.sync.queues(), 2)
  H:configure({ b }); eq(#now.sync.queues(), 1); eq(now.sync.queues()[1].redis == b.redis, true, "the table of the config itself")
  eq((ask(H, a, "POST")), 503, "a plugin that is gone")
  H:configure(nil); eq(now.sync.queues(), {}, "no plugin left")
end)

it("T12.2 a request that still holds the old config takes no number of another queue", function()
  local H = start(); H:configure({ queue("1", "card") })
  now.sync.call(now.sync.queues()[1], 0)
  now.eval = function() return reply({ tail = 40, first = 40, count = 1 }) end
  local before = now.evals
  eq((ask(H, queue("1", "loan"), "POST")), 503); eq(now.evals, before, "calls")
  eq((ask(H, queue("1", "card"), "POST")), 200, "the new config")
end)

it("T39 a request whose plugin is gone finds its queue under another plugin, and no queue in another place", function()
  local H = start(); H:configure({ queue("2", "loan"), queue("3", "card") })
  now.sync.call(now.sync.queues()[1], 0)
  now.eval = function() return reply({ tail = 40, first = 40, count = 1 }) end
  local before = now.evals
  local moved = queue("1", "loan"); moved.redis.host = "r-other"
  eq((ask(H, moved, "POST")), 503, "another place"); eq((ask(H, queue("1", "home"), "POST")), 503, "another name"); eq(now.evals, before, "calls")
  eq((ask(H, queue("1", "loan"), "POST")), 200, "the plugin has another id now")
end)

it("T12.2 POST gives a number, GET with the ticket asks for the turn", function()
  local H = start()
  local c = queue("q"); H:configure({ c })
  eq((ask(H, c, "POST")), 503, "Redis was not heard yet")
  eq(type(now.sync.call(now.sync.queues()[1], 0)), "table", "the call of the timer")
  now.eval = function() return reply({ tail = 40, first = 40, count = 1 }) end
  local code, body, headers = ask(H, c, "POST")
  eq({ code, body.status, body.position, headers["Cache-Control"] }, { 200, "waiting", 30, "no-store" }, "POST")
  local taken = now.evals
  code, body = ask(H, c, "GET", { ["x-waiting-room-ticket"] = body.ticket })
  eq({ code, body.status, now.evals }, { 200, "waiting", taken }, "GET, without Redis")
  code, body = ask(H, c, "POST"); eq({ code, body.position, now.evals }, { 200, 30, taken }, "POST again keeps the number")
end)

it("T12.2 no two requests of a node share the id of their mark", function()
  start()
  local ids, n, pid, time = {}, 0, ngx.worker.pid, ngx.now
  ngx.now = function() return 1700000000 end
  local ok, err = pcall(function()
    for p = 1, 3 do
      ngx.worker.pid = function() return p end
      package.loaded[P .. "handler"] = nil; require(P .. "handler"):init_worker()
      for _ = 1, 100 do local id = now.new_id(); eq(type(id), "string"); if not ids[id] then n = n + 1; ids[id] = true end end
    end
  end)
  ngx.worker.pid, ngx.now = pid, time
  assert(ok, err); eq(n, 300, "ids that differ")
end)

it("T12.4 the secrets of Redis are renewed before each call", function()
  local H = start(); local c = queue("q"); H:configure({ c })
  local q, before = now.sync.queues()[1]
  now.eval = function(conf) before = #now.fresh; eq(conf == c.redis, true, "the config of the queue"); return reply() end
  for i = 1, 2 do
    now.sync.call(q, 0); eq(before, i, "renewed before the command"); eq(now.fresh[i] == c.redis, true, "what is renewed")
  end
  now.vault_breaks = true; eq(type(now.sync.call(q, 0)), "table", "a vault that fails does not stop the call")
end)

it("T12.5 a call that fails is told once per queue in 30 s, with its reason", function()
  local H = start(); H:configure({ queue("1", "loan"), queue("2", "card") })
  local list = now.sync.queues()
  now.eval = function() return nil, "connection refused" end
  for _ = 1, 3 do
    local rep, err = now.sync.call(list[1], 0); eq({ rep == nil, err }, { true, "connection refused" }, "what the caller gets")
  end
  eq(#now.logs, 1, "lines"); for _, word in ipairs({ list[1].name, "connection refused" }) do eq(now.logs[1]:find(word, 1, true) ~= nil, true, word) end
  now.eval = function() error("a bug") end
  local rep, err = now.sync.call(list[2], 0); eq({ rep == nil, err:find("a bug", 1, true) ~= nil }, { true, true }, "an error of the code")
  eq(#now.logs, 2, "each queue has its own line")
  local n = 0
  for _, key in ipairs(real.kong_locks:get_keys()) do
    local left = real.kong_locks:ttl(key); if left > 25 and left <= 30 then n = n + 1 end
  end
  eq(n, 2, "marks of 30 s, for the whole node"); real.kong_locks:flush_all()
  now.sync.call(list[1], 0); eq(#now.logs, 3, "told again later")
end)

it("T12.5 a call that works is not told, and gets all it was given", function()
  local H = start(); H:configure({ queue("q") })
  local sent, take = 0
  now.eval = function(_, _, _, _, args) take = args[11]; return reply() end
  eq(now.sync.call(now.sync.queues()[1], 3, function() sent = sent + 1 end)[1], G); eq({ sent, take, #now.logs }, { 1, "3", 0 })
end)

it("T12.2 metrics go to the prometheus of Kong, when it is there", function()
  package.loaded["kong.plugins.prometheus.exporter"] = { get_prometheus = function() return "it" end }
  start(); eq(now.get_prometheus(), nil, "the plugin is not loaded")
  start({ plugins = { prometheus = true } }); eq(now.get_prometheus(), "it")
end)

T.done()
