-- kong.plugins.waiting-room.redis against real servers: one script call, one reply, one deadline.
-- kinds: standalone sentinel cluster
-- Faults are made in the sockets of this process: a hook sees each command and can hold back, lose or refuse its reply.
-- The hook of a case is found by `server_name`, which the module passes to every connect, so cases can run at the same time.
local kind, tls = arg[1], "/tmp/wr-tls"
local HOSTS = { standalone = { "plain" }, sentinel = { "h1", "h2", "h3", "s1", "s2", "s3" }, cluster = { "c1", "c2", "c3" } }

if not arg[2] then
  -- First run: a TLS server in front of each host, then this file again with more connections and a certificate to trust.
  -- 127.0.0.1:7001... has the certificate that is trusted, :7101... one that is not. Both are for "redis.test".
  local conf = { "daemon on; pid " .. tls .. "/pid; error_log " .. tls .. "/log; events { worker_connections 512; } stream {" }
  for i, host in ipairs(HOSTS[kind]) do
    for base, name in pairs({ [7000] = "good", [7100] = "bad" }) do
      conf[#conf + 1] = ("server { listen 127.0.0.1:%d ssl; ssl_certificate %s/%s.crt; ssl_certificate_key %s/%s.key; proxy_pass %s:%d; }")
        :format(base + i, tls, name, tls, name, host, host:sub(1, 1) == "s" and 26379 or 6379)
    end
  end
  os.execute("mkdir -p " .. tls)
  local f = assert(io.open(tls .. "/conf", "w")); f:write(table.concat(conf, "\n"), "\n}\n"); f:close()
  local made = os.execute(([[cd %s && for n in good bad; do openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=redis.test \
    -addext subjectAltName=DNS:redis.test -keyout $n.key -out $n.crt 2>>openssl.log || exit 1; done; nginx -p %s -c %s/conf 2>>log]]):format(tls, tls, tls))
  if made ~= 0 and made ~= true then os.execute("cat " .. tls .. "/*log"); error("no TLS server") end
  local code = os.execute(("resty -c 1024 --http-conf 'lua_ssl_trusted_certificate %s/good.crt;' --shdict 'kong_locks 1m' " ..
    "-I /w -I /w/spec/waiting-room -I /w/spec/waiting-room/vendor %s %s again"):format(tls, arg[0], kind))
  os.exit((code == 0 or code == true) and 0 or 1)
end

---------------------------------------------------------------- sockets with faults, before anything loads resty.redis
local faults, seen, real_tcp = {}, {}, ngx.socket.tcp
local function text(v) if type(v) ~= "table" then return tostring(v) end local o = {}; for i = 1, #v do o[i] = text(v[i]) end return table.concat(o) end
local Sock = { fault = false, seen = false, hold = false, sick = false, read_ms = 60000 }
Sock.__index = function(_, name)
  if Sock[name] ~= nil then return Sock[name] end
  return function(self, ...) return self.real[name](self.real, ...) end
end
function Sock:settimeout(ms) self.read_ms = ms; return self.real:settimeout(ms) end
function Sock:settimeouts(c, s, r) self.read_ms = r; return self.real:settimeouts(c, s, r) end
function Sock:connect(host, port, opts)
  local name = opts and opts.server_name
  self.fault = faults[name]
  if name then seen[name] = seen[name] or { pools = {}, sent = {} }; self.seen = seen[name]; table.insert(self.seen.pools, { pool = opts.pool, port = port }) end
  if self.fault and self.fault.connect then
    local h, p = self.fault.connect(self, host, port); if not h then return nil, p end
    host, port = h, p
  end
  return self.real:connect(host, port, opts)
end
function Sock:send(data)
  local s = text(data); if self.seen then table.insert(self.seen.sent, s) end
  self.hold = self.fault and self.fault.reply and self.fault.reply(s:lower(), self) or nil
  return self.real:send(data)
end
function Sock:receive(...)
  local hold = self.hold; self.hold = nil
  if hold then local ok, err = hold(self); if not ok then return nil, err end end
  return self.real:receive(...)
end
ngx.socket.tcp = function() return setmetatable({ real = real_tcp() }, Sock) end -- luacheck: ignore

local skew, real_now = 0, ngx.now
ngx.now = function() return real_now() + skew end -- luacheck: ignore

-- A Cluster client holds state, so two calls must never be inside one client at the same time.
local rc, shared, clients = require "resty.rediscluster", 0, {}
local rc_new = rc.new
rc.new = function(...)
  local c, err = rc_new(...); if not c then return c, err end
  local inside = 0
  for _, name in ipairs({ "commit_pipeline", "eval", "evalsha" }) do
    local fn = c[name]
    c[name] = function(...)
      if inside > 0 then shared = shared + 1 end
      inside = inside + 1
      local r, e = fn(...); inside = inside - 1; return r, e
    end
  end
  clients[(...) == rc and select(2, ...).connect_opts.server_name or ""] = c
  return c
end

---------------------------------------------------------------- helpers
local T = require "t"
local R = require "resty.redis"
local redis = require "kong.plugins.waiting-room.redis"
local it, eq, near = T.it, T.eq, T.near
local DEAD = "203.0.113.1" -- drops packets
local sleep = ngx.sleep

-- INCR shows how many times a call really ran. Each `tag` is another script, so the first call with it finds no script.
local function script(tag) local s = "-- " .. tag .. "\nlocal n = redis.call('INCR', KEYS[1]) return {n, ARGV[1]}"; return s, ngx.sha1_bin(s):gsub(".", function(c) return ("%02x"):format(c:byte()) end) end
local function conf(name, o)
  local c = { mode = kind, database = 0, timeout = 2000, ssl = false, key_prefix = "k", server_name = name }
  if kind == "standalone" then c.host, c.port = "plain", 6379
  elseif kind == "cluster" then c.cluster_nodes = { { host = "c1", port = 6379 } }
  else
    c.port, c.sentinel_master, c.sentinel_password, c.password = 6379, "main", "sentinel-only", "test-only"
    c.sentinel_nodes = { { host = "s1", port = 26379 }, { host = "s2", port = 26379 }, { host = "s3", port = 26379 } }
  end
  for k, v in pairs(o or {}) do c[k] = v end
  return c
end
local function key(name) return "k:{" .. name .. "}" end
local function call(c, k, arg1, lane, budget, tag)
  local src, sha = script(tag or "common")
  return redis.eval(c, src, sha, key(k), { arg1 }, lane or 1, budget or 1.5)
end
local function works(c, k, lane, budget, tag) local r, err = call(c, k, k, lane, budget, tag); eq(err, nil, k); eq(r, { 1, k }, k) end
local function cli(host, password) local r = R:new(); r:set_timeouts(1000, 1000, 1000); assert(r:connect(host, 6379)); if password then assert(r:auth(password)) end return r end
local function each_node(fn)
  for _, h in ipairs(kind == "cluster" and HOSTS.cluster or kind == "sentinel" and { "h1" } or { "plain" }) do
    local r = cli(h, kind == "sentinel" and "test-only" or nil); local v = fn(r, h); r:close(); if v ~= nil then return v end
  end
end
-- How many times the calls with this key ran.
local function ran(k) return tonumber(each_node(function(r) local v = r:get(key(k)); if v == ngx.null then return 0 end return v or nil end)) end
local function took(fn) ngx.update_time(); local t = real_now(); local a, b = fn(); ngx.update_time(); return real_now() - t, a, b end
local function go(fn) return ngx.thread.spawn(fn) end
local function wait(t) local ok, a, b = ngx.thread.wait(t); assert(ok, a); return a, b end
local function together(cases) local all = {}; for i, c in ipairs(cases) do all[i] = go(function() it(c[1], c[2]) end) end for _, t in ipairs(all) do wait(t) end end
local function is_call(s) return s:find("\nevalsha\r", 1, true) or s:find("\neval\r", 1, true) end

-- Faults of one reply. A hold gets the socket and returns true, or nil and the error that the reader sees.
local function late(seconds) return function(sock)
  local limit = sock.read_ms / 1000
  if seconds > limit then sleep(limit); return nil, "timeout" end
  sleep(seconds); return true
end end
-- The first line of the reply is there, so the call has run; the client never sees it.
local function lost(err) return function(sock) assert(sock.real:receive()); return nil, err end end
local function on_call(hold, times)
  times = times or math.huge
  return { reply = function(s) if is_call(s) and times > 0 then times = times - 1; return hold end end }
end
local function error_in_time(c, k, lo, hi, budget, tag)
  local t, r, err = took(function() return call(c, k, "x", 1, budget, tag) end)
  eq(r, nil, "reply"); eq(type(err), "string", "error"); if t < lo or t > hi then error(("took %.3f s, want %.2f-%.2f"):format(t, lo, hi), 2) end
end

---------------------------------------------------------------- T4.1 what the guard already does, and T4.2-T4.4 with the real clock
assert(ngx.timer.at(60, function() print("FAIL still running after 60 s: a call does not end"); os.exit(1) end))
local cases = {}
local function case(name, fn) cases[#cases + 1] = { name, fn } end

case("T4.1 a script that Redis does not know is sent, runs once, and is then called by its hash", function()
  local c = conf("noscript"); works(c, "noscript", 1, 1.5, "noscript")
  seen.noscript.sent = {}; eq({ call(c, "noscript", "b", 1, 1.5, "noscript") }, { { 2, "b" } })
  local s = table.concat(seen.noscript.sent); eq(s:find("INCR", 1, true), nil, "the source is not sent again"); eq(s:lower():find("evalsha", 1, true) ~= nil, true)
end)
case("T4.1 all arguments arrive in order, also none", function()
  local src = "return {KEYS[1], #KEYS, #ARGV, ARGV[1] or 'none', ARGV[12] or 'none'}"; local sha = ngx.sha1_bin(src):gsub(".", function(c) return ("%02x"):format(c:byte()) end)
  local a = {}; for i = 1, 12 do a[i] = "a" .. i end
  eq({ redis.eval(conf("args"), src, sha, key("args"), a, 1, 1.5) }, { { key("args"), 1, 12, "a1", "a12" } })
  eq({ redis.eval(conf("args"), src, sha, key("args"), {}, 1, 1.5) }, { { key("args"), 1, 0, "none", "none" } })
end)
case("T4.1 an error of the script is nil and its text, and the next call works", function()
  local c = conf("wrong"); each_node(function(r) if r:lpush(key("wrong"), 1) then return true end end)
  for _ = 1, 2 do local r, err = call(c, "wrong", "x"); eq(r, nil); eq(tostring(err):find("WRONGTYPE", 1, true) ~= nil, true, tostring(err)) end
  works(c, "wrong2")
end)
case("T4.1 an error of the script that only starts like NOSCRIPT is not sent again", function()
  local src = "redis.call('INCR', KEYS[1]) return redis.error_reply('NOSCRIPTING denied')"; local sha = ngx.sha1_bin(src):gsub(".", function(c) return ("%02x"):format(c:byte()) end)
  for i = 1, 2 do -- the second time Redis knows the script
    local r, err = redis.eval(conf("nearly"), src, sha, key("nearly"), {}, 1, 1.5); eq(r, nil); eq(tostring(err):find("NOSCRIPTING", 1, true) ~= nil, true, tostring(err)); eq(ran("nearly"), i)
  end
end)
case("T4.1 an error of AUTH does not show the password, also when Redis or a proxy puts it in the text", function()
  -- Redis does so for a command that it does not know, such as an AUTH that was renamed, and cuts long arguments off.
  for name, says in pairs({ unknown = function(pw) return "ERR unknown command 'AUTH', with args beginning with: '" .. pw:sub(1, 12) .. "' " end,
                            proxy = function(pw) return "ERR bad login: AUTH " .. pw end }) do
    faults[name] = { reply = function(s) local pw = s:match("\nauth\r\n.-([^\r\n]+)\r\n$"); if pw then return function() return nil, says(pw) end end end }
    -- One password can be the start of the other, or share a piece with the text or with the other.
    for _, pw in ipairs(kind == "sentinel" and { "very-(secret)%", "bad login: AUTH very-(secret)", "very-(secret)%-password" } or { "very-(secret)%-password" }) do
      local r, err = call(conf(name, { password = pw, sentinel_password = kind == "sentinel" and "very-(secret)%-password" or nil }), name, "x")
      eq(r, nil); eq(tostring(err):find("password", 1, true) ~= nil, true, "it says why the text is missing: " .. tostring(err))
      for _, piece in ipairs({ "very", "secret", "%-password" }) do eq(err:find(piece, 1, true), nil, err) end
    end
  end
end)
case("T4.1 ngx.null, as Kong passes for unset fields, means not set; the config is not changed", function()
  local n = ngx.null
  local c = conf("null", { username = n, sentinel_username = n })
  for _, f in ipairs({ "host", "port", "password", "cluster_nodes", "sentinel_nodes", "sentinel_master", "sentinel_password" }) do if c[f] == nil then c[f] = n end end
  local before = {}; for k, v in pairs(c) do before[k] = v end
  works(c, "null"); eq(c, before)
end)
case("T4.1 the names of the pools start with wr and do not show a password", function()
  works(conf("pool", { password = kind == "sentinel" and "test-only" or nil }), "pool")
  eq(#seen.pool.pools > 0, true)
  for _, p in ipairs(seen.pool.pools) do
    if kind ~= "cluster" then eq(p.pool:sub(1, p.port == 26379 and 2 or 3), p.port == 26379 and "wr" or "wr:", p.pool) end -- the Cluster library makes its own
    eq(p.pool:find("test-only", 1, true) or p.pool:find("sentinel-only", 1, true), nil)
  end
end)

local ip_of = {}
for i, h in ipairs(HOSTS[kind]) do local f = io.popen("getent hosts " .. h); ip_of[f:read("*a"):match("^(%S+)")] = i; ip_of[h] = i; f:close() end
local function through_tls(base) return { connect = function(_, host) return "127.0.0.1", base + assert(ip_of[host], host) end } end
-- "closed": on a busy machine the handshake can end inside the call that starts it. OpenResty 1.25.3.2 then returns true for a certificate
-- that it refuses (ngx_http_lua_socket_tcp.c, end of ffi_socket_tcp_sslhandshake), but it has closed the socket, so nothing is sent.
local function handshake_error(err)
  err = tostring(err):lower(); eq((err:find("certificate", 1, true) or err:find("handshake", 1, true) or err:find("closed", 1, true)) ~= nil, true, err)
end
case("T4.1 TLS: works, and the certificate is checked", function()
  faults["redis.test"] = through_tls(7000)
  works(conf("redis.test", { ssl = true, ssl_verify = true }), "tls1"); works(conf("redis.test", { ssl = true, ssl_verify = true }), "tls2")
  faults["other.test"] = through_tls(7000)
  local r, err = call(conf("other.test", { ssl = true, ssl_verify = true }), "tls3", "x"); eq(r, nil, "wrong name"); handshake_error(err); eq(ran("tls3"), 0)
end)
case("T4.1 TLS: a certificate that is not trusted is refused only with ssl_verify", function()
  faults["redis.test."] = through_tls(7100)
  local r, err = call(conf("redis.test.", { ssl = true, ssl_verify = true }), "tls4", "x"); eq(r, nil); handshake_error(err); eq(ran("tls4"), 0)
  works(conf("redis.test.", { ssl = true, ssl_verify = false }), "tls5")
end)

if kind ~= "cluster" then
  case("T4.1 the database is selected, and databases do not share connections", function()
    for i = 1, 3 do
      eq({ call(conf("db", { database = 3 }), "db", "x") }, { { i, "x" } }); eq({ call(conf("db"), "db0", "x") }, { { i, "x" } })
    end
    each_node(function(r) eq(r:exists(key("db")), 0); eq(r:exists(key("db0")), 1); r:select(3); eq(r:exists(key("db")), 1); eq(r:exists(key("db0")), 0) end)
  end)
end
if kind == "standalone" then
  case("T4.1 password: the right one works, a wrong or a missing one is an error that does not show it", function()
    works(conf("pw", { host = "locked", password = "test-only" }), "pw")
    for _, p in ipairs({ "wrong-pw", ngx.null }) do
      local r, err = call(conf("pw", { host = "locked", password = p }), "pw", "x"); eq(r, nil); eq(type(err), "string"); eq(err:find("wrong-pw", 1, true), nil)
    end
    eq(cli("locked", "test-only"):get(key("pw")), "1")
  end)
  case("T4.1 a dead host is an error within `timeout`, not an exception", function() error_in_time(conf("dead", { host = DEAD, timeout = 300 }), "dead", 0, 0.5) end)
end
if kind == "cluster" then
  case("T4.1 only dead nodes: an error, not an exception", function() error_in_time(conf("dead", { cluster_nodes = { { host = DEAD, port = 6379 } }, timeout = 300 }), "dead", 0, 1.6) end)
  case("T4.1 a first node that cannot serve is skipped at the next try", function()
    -- A Redis that is no member of the cluster: it answers, but says that its cluster is not well.
    faults.sick = { reply = function(s, sock) if sock.sick and s:find("cluster", 1, true) then return function() return nil, "closed" end end end,
      connect = function(sock, h, p) sock.sick = h == "c2"; return h, p end }
    local c = conf("sick", { cluster_nodes = { { host = "c2", port = 6379 }, { host = "c1", port = 6379 } } })
    call(c, "sick0", "x"); works(c, "sick")
  end)
end

if kind == "cluster" then
  case("T4.2 a node that hangs when it is asked for the slots costs one `timeout`, not the rest of the call", function()
    local c, asked = conf("hangs", { timeout = 300 }), 0; works(c, "hangs0")
    faults.hangs = { reply = function(s)
      if is_call(s) then return lost("closed") end
      if s:lower():find("cluster", 1, true) then asked = asked + 1; if asked == 1 then return late(9) end end
    end }
    error_in_time(c, "hangs", 0.25, 1); eq(asked > 0, true, "the slots were asked for")
  end)
end

-- T4.2, real clock
case("T4.2 Redis takes the call and stays silent: an error at 1.5 s", function() faults.silent = on_call(late(9)); error_in_time(conf("silent", { timeout = 5000 }), "silent", 1.45, 1.6) end)
case("T4.2 the time to connect counts too", function()
  faults.noconnect = { connect = function(_, _, port) return DEAD, port end }
  error_in_time(conf("noconnect", { timeout = 5000 }), "noconnect", 0, 1.6) -- the search for the primary or the slots may end earlier
end)
case("T4.2 the error of a call that ran out of time says what it was waiting for", function()
  -- As when the DNS is silent: Kong gives up a lookup only after 10 s, so the call never hears of it.
  faults.lookup = { connect = function() sleep(3); return nil, "too late" end }
  faults.quiet = on_call(late(9)); works(conf("quiet0"), "quiet0")
  local first = ({ standalone = "connecting to plain:6379", sentinel = "connecting to s1:26379", cluster = "finding the nodes of the cluster" })[kind]
  local then_ = kind == "cluster" and "waiting for the cluster" or "waiting for a reply of "
  for name, want in pairs({ lookup = first, quiet = then_ }) do
    local r, err = call(conf(name, { timeout = 5000 }), name, "x", 1, 0.5); eq(r, nil)
    eq(err:find("timeout: no reply within 0.5 s, while " .. want, 1, true), 1, err)
  end
end)
case("T4.2 many short steps share one limit", function()
  faults.steps = { connect = function(_, h, p) sleep(0.6); return h, p end, reply = function(s) if is_call(s) then return late(0.6) end end }
  error_in_time(conf("steps", { timeout = 1000 }), "steps", 1.45, 1.6, 1.5, "steps")
end)
case("T4.2 the limit is the one of the call", function() faults.short = on_call(late(9)); error_in_time(conf("short"), "short", 0.45, 0.6, 0.5) end)
case("T4.2 a reply at 1.4 s is used", function()
  local c = conf("used"); works(c, "used0"); faults.used = on_call(late(1.4))
  local t = took(function() works(c, "used") end); near(t, 1.4, 0.1)
end)
case("T4.2 `timeout` does not cut the wait for the reply of the script", function()
  local c = conf("patient", { timeout = 300 }); works(c, "patient0"); faults.patient = on_call(late(1))
  local t = took(function() works(c, "patient") end); near(t, 1, 0.1)
  faults.patient = on_call(late(9)); error_in_time(c, "patient", 1.45, 1.6)
end)
case("T4.2 a reply at 1.6 s is dropped and is not the reply of a later call", function()
  local c = conf("dropped"); works(c, "dropped0"); faults.dropped = on_call(late(1.6), 1)
  error_in_time(c, "dropped", 1.45, 1.6); faults.dropped = nil
  for i = 1, 40 do -- while the late reply comes in, on its own lane (when that is free) and on others
    for lane = 1, 3 do
      local k = "after" .. i .. "-" .. lane; local r, err = call(c, k, k, lane)
      eq(err, nil, k); eq(r, { 1, k })
    end
    sleep(0.01)
  end
  eq(ran("dropped"), 1)
end)

-- T4.3: the call ran, its reply is lost. In each case the second round would be possible within the limit.
for name, hold in pairs({ closed = lost("closed"), timeout = lost("timeout"), ["connection reset by peer"] = lost("connection reset by peer") }) do
  local id = name:sub(1, 7)
  case("T4.3 the reply is lost (" .. name .. "): an error, and the call ran once", function()
    local c = conf("lost" .. id); works(c, "warm" .. id); faults["lost" .. id] = on_call(hold, 1)
    local r, err = call(c, "lost" .. id, "x"); eq(r, nil); eq(type(err), "string"); sleep(0.5); eq(ran("lost" .. id), 1); works(c, "next" .. id)
  end)
end
case("T4.3 the reply is lost after its first line: the call ran once", function()
  local c = conf("half"); works(c, "half0")
  faults.half = on_call(function(sock) sock.hold = function() return nil, "closed" end; return true end, 1) -- the second read fails
  local r, err = call(c, "half", "x"); eq(r, nil); eq(type(err), "string"); sleep(0.5); eq(ran("half"), 1)
end)
case("T4.3 the reply to the script itself is lost, after NOSCRIPT: the call ran once", function()
  local c, n = conf("second"), 0; works(c, "second0")
  faults.second = { reply = function(s) if s:find("\neval\r", 1, true) then n = n + 1; return lost("closed") end end }
  local r, err = call(c, "second", "x", 1, 1.5, "second"); eq(r, nil); eq(type(err), "string"); sleep(0.5); eq(n, 1); eq(ran("second"), 1)
end)
case("T4.3 the reply never comes: the call ran once, also after its socket has given up", function()
  local c = conf("never", { timeout = 700 }); works(c, "never0"); faults.never = on_call(late(9), 1)
  local r, err = call(c, "never", "x"); eq(r, nil); eq(type(err), "string"); sleep(1.5); eq(ran("never"), 1)
end)

-- T4.4
case("T4.4 many calls at once on their own lanes: each gets its own reply", function()
  local c = conf("many"); works(c, "many0")
  for round = 1, 2 do -- the replies come in the reverse order, first on new and then on kept connections
    faults.many = { reply = function(s) local i = is_call(s) and s:match("many%-(%d+)"); if i then return late((24 - i) * 0.01) end end }
    local all = {}
    for i = 1, 24 do all[i] = go(function() return { call(c, "many-" .. i, "v" .. i, i) } end) end
    for i = 1, 24 do eq(wait(all[i]), { { round, "v" .. i } }) end
  end
end)
case("T4.4 a lane that is still busy is not used again: the next call gets a connection of its own", function()
  local c = conf("busy"); works(c, "busy0", "b")
  faults.busy = { reply = function(s) if is_call(s) and s:find("{slow", 1, true) then return late(0.8) end end }
  local running = go(function() return { call(c, "slow1", "a", "b") } end)
  local function second(k)
    local t, r, err = took(function() return call(c, k, k, "b") end)
    eq(err, nil, k); eq(r, { 1, k })
    eq(t < 0.3, true, "no waiting for the lane")
  end
  sleep(0.1); second("busy1"); eq(wait(running), { { 1, "a" } })   -- a call in time
  eq((call(c, "slow2", "a", "b", 0.3)), nil); second("busy2") -- a call that was given up and still runs
  sleep(0.8); works(c, "busy3", "b"); eq(ran("slow2"), 1)
end)
-- Every node knows the script that most cases share. Without it the first reply that a case loses can be a NOSCRIPT, for a call that did not run.
each_node(function(r) assert(r:script("load", (script("common")))) end)
together(cases)

---------------------------------------------------------------- alone: a fake clock, moved slots, a held refresh lock
it("T4.2 the clock gives seconds and does not follow the wall clock back", function()
  local a = redis.clock(); sleep(0.1); near(redis.clock() - a, 0.1, 0.05); a = redis.clock(); skew = -3600; local b = redis.clock(); skew = 0; eq(b >= a, true)
end)
-- The time of the fake clock when the reply comes, and the real delay of the reply. Both timers are due when the worker wakes up from a
-- blocking wait, so they fire in the same turn of the event loop: first the one that was due first. The clock then says `woke`.
local function fake(name, budget, at, delay, woke)
  local c, clock, now = conf(name), redis.clock, 1000; works(c, name .. "0")
  faults[name] = on_call(function() sleep(delay); now = at; return true end)
  redis.clock = function() return now end
  local block = go(function() sleep(budget - 0.1); now = math.max(now, woke or 1000 + budget); ngx.update_time(); local t = real_now(); while real_now() - t < 0.2 do ngx.update_time() end end)
  local r, err = call(c, name, "x", 1, budget)
  redis.clock = clock; faults[name] = nil; wait(block); return r, err
end
it("T4.2 fake clock: a connection that comes after the limit does not change what the call was waiting for", function()
  local clock, now = redis.clock, 1000; redis.clock = function() return now end
  faults.latecomer = { connect = function(_, h, p) sleep(0.01); now = 1002; return h, p end } -- the caller waits by then
  local ok, r, err = pcall(call, conf("latecomer"), "latecomer", "x"); redis.clock = clock; faults.latecomer = nil
  assert(ok, r); eq(r, nil); eq(err:find(kind == "cluster" and "while finding" or "while connecting", 1, true) ~= nil, true, err)
end)
it("T4.2 fake clock: a reply at exactly 1.5 s is used", function() eq({ fake("exact", 1.5, 1001.5, 1.3) }, { { 1, "x" } }) end)
it("T4.2 fake clock: a reply at exactly 1.5 s is used when the timer fires first in the same moment", function()
  for i = 1, 3 do eq({ fake("tie" .. i, 0.5, 1000.5, 0.505) }, { { 1, "x" } }) end
end)
it("T4.2 fake clock: the timer fires a little early and the reply comes much later, but before the limit: it is used", function()
  eq({ fake("early", 0.5, 1000.4999, 0.9, 1000.4995) }, { { 1, "x" } })
end)
it("T4.2 fake clock: a reply just after the limit is dropped, also when the timer has not fired yet", function()
  local r, err = fake("over", 0.5, 1000.5 + 2 ^ -20, 0.05); eq(r, nil); eq(type(err), "string")
end)

if kind == "cluster" then
  local function slot(k) return assert(cli("c1"):cluster("keyslot", key(k))) end
  local function id(h) return assert(cli(h):cluster("myid")) end
  -- Gives the slot of an unused key to another node; returns that node. With `half` the move stops on its way: the old node
  -- owns the slot and sends every call for this key on with an ASK. The second value ends the move.
  local function move(k, half)
    local n = slot(k); local from; for i = 1, 3 do local _, err = cli("c" .. i):get(key(k)); if not tostring(err):find("MOVED", 1, true) then from = i end end
    local to = from % 3 + 1
    assert(cli("c" .. to):cluster("setslot", n, "importing", id("c" .. from))); assert(cli("c" .. from):cluster("setslot", n, "migrating", id("c" .. to)))
    local function finish() for _, i in ipairs({ to, from, to % 3 + 1 }) do assert(cli("c" .. i):cluster("setslot", n, "node", id("c" .. to))) end end
    if not half then finish() end
    return "c" .. to, finish
  end
  it("T33 ASK: while the slot moves, each call goes to the new node, once, also when that node does not know the script", function()
    local c = conf("ask"); local to, finish = move("ask", true); local _, sha = script("ask"); eq(cli(to):script("exists", sha), { 0 })
    local asks = 0; for i = 1, 3 do local _, err = cli("c" .. i):get(key("ask")); if tostring(err):find("^ASK ") then asks = asks + 1 end end
    eq(asks, 1, "the old node says ASK")
    for i = 1, 5 do if i == 4 then finish() end; local r, err = call(c, "ask", "x", 1, 1.5, "ask"); eq(err, nil, "call " .. i); eq(r, { i, "x" }) end
  end)
  it("T4.3 MOVED: the call did not run, so it is sent to the new node, once", function()
    local c = conf("moved"); works(c, "moved0", 1, 1.5, "moved"); local to = move("moved"); assert(cli(to):script("load", (script("moved"))))
    works(c, "moved", 1, 1.5, "moved"); eq(ran("moved"), 1)
  end)
  it("T4.3 MOVED to a node that does not know the script: sent as a whole, once", function()
    local c = conf("moved2"); works(c, "movedb", 1, 1.5, "common"); local to = move("moved2"); local _, sha = script("moved2"); eq(cli(to):script("exists", sha), { 0 })
    works(c, "moved2", 1, 1.5, "moved2"); eq(ran("moved2"), 1)
  end)
  it("T4.3 MOVED, then the reply of the new node is lost: the call ran once", function()
    local c = conf("moved3"); works(c, "movedc"); local to = move("moved3"); assert(cli(to):script("load", (script("common"))))
    local n = 0; faults.moved3 = { reply = function(s) if is_call(s) then n = n + 1; if n > 1 then return lost("closed") end end end }
    local r, err = call(c, "moved3", "x"); eq(r, nil); eq(type(err), "string"); sleep(0.5); eq(ran("moved3"), 1)
  end)
  it("T4.1 dead first nodes do not stop a refresh of the slots", function()
    local c = conf("deadfirst", { timeout = 300, cluster_nodes = { { host = DEAD, port = 6379 }, { host = DEAD, port = 6380 }, { host = "c1", port = 6379 } } })
    works(c, "deadfirst"); local _, err = clients.deadfirst:refresh_slots(); eq(err, nil)
  end)
  -- While `sick`, a node does not answer questions about the cluster. The garbage collector would free the lock of a killed thread at some time.
  local function given_up(name, prepare, lane)
    local c, sick, asked = conf(name, { timeout = 5000 }), true, 0
    if prepare then prepare(c) end
    faults[name] = { reply = function(s)
      if s:find("\ncluster\r", 1, true) then return function() asked = asked + 1; for _ = 1, 400 do if not sick then break end; sleep(0.01) end return true end end
      if prepare and is_call(s) and s:find("{" .. name .. "x}", 1, true) then return lost("closed") end
    end }
    collectgarbage("collect"); collectgarbage("stop")
    error_in_time(c, name .. "x", 0.45, 0.6, 0.5); eq(asked, 1, "given up while the slots were read")
    sick = false; if lane == 1 then sleep(0.2) end -- its own lane may be busy until the old call has ended
    local t, r, err = took(function() return call(c, name, name, lane) end)
    collectgarbage("restart"); faults[name] = nil
    eq(err, nil); eq(r, { 1, name }); eq(t < 1.2, true, "right away")
  end
  it("T4.5 given up during a refresh of the slots: the next call can refresh them", function()
    given_up("refresh", function(c) works(c, "refresh0"); move("refresh") end, 2)
    given_up("again", function(c) works(c, "again0"); move("again") end, 1)
  end)
  it("T4.5 given up while the slots are read for the first time: the next call works", function() given_up("first", nil, 2) end)
  it("T4.4 no two calls were ever inside one Cluster client", function() eq(shared, 0) end)
end
T.done()
