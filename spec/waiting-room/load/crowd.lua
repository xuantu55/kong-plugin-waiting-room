-- Thousands of guests in one process, by the rules of the sample client (tools/fake-server/client.py), from inside Docker's network.
-- usage: resty -c 16384 crowd.lua <people> <folder with nodes-1, nodes-2, ...> <first> <step>
-- people: a line of JSON each: {name, token, at, act, back, until}. `at`, `back`, `until` are seconds of the clock.
--   act: "enter" (to the pass), "ghost" (one ticket, then gone), "leave" (a ticket, away until `back`, then to the pass),
--   "hold" (to the pass, then the API twice a second until `until`).
-- Prints one line for each request: sent, answered, name, node, method, path, status, reason, g, n, nb, after_seconds, "pass" or "-".
local cjson, http, b64 = require "cjson.safe", require "resty.http", require "ngx.base64"
local people_file, folder, first, step = arg[1], arg[2], tonumber(arg[3]), tonumber(arg[4])
io.stdout:setvbuf("full", 65536)

local function clock() ngx.update_time(); return ngx.now() end
local function rest(seconds) if seconds > 0 then ngx.sleep(seconds) end end

-- The list of the load balancer. A new list is a new file: a container on a Mac may see the old size of a file written again.
local nodes, version = nil, 0
local function look_for_nodes()
  while true do
    local f = io.open(folder .. "/nodes-" .. (version + 1))
    if not f then return end
    local list = {}
    for line in f:lines() do local name, ip = line:match("^(%S+) (%S+)$"); list[#list + 1] = {name, ip} end
    f:close()
    nodes, version = list, version + 1
  end
end
look_for_nodes()

local function claims(token)
  local body = b64.decode_base64url(token:match("%.([^.]+)%.")) or "{}"
  return cjson.decode(body) or {}
end

local function text(x) if x == nil or x == cjson.null then return "-" end return tostring(x) end

local function ask(p, method, path, header, value)
  p.sent = p.sent + 1
  local node = nodes[(p.sent + p.id) % #nodes + 1]
  local c, sent = http.new(), clock()
  c:set_timeouts(10000, 10000, 30000)
  local headers = {Authorization = "Bearer " .. p.token}
  if header then headers[header] = value end
  local r, err = c:request_uri("http://" .. node[2] .. ":8000" .. path, {method = method, headers = headers, keepalive_timeout = 5000, keepalive_pool = 4096})
  local body = r and cjson.decode(r.body)
  if type(body) ~= "table" then body = {} end
  local t = type(body.ticket) == "string" and claims(body.ticket) or {}
  local after = type(body.retry) == "table" and tonumber(body.retry.after_seconds) or nil
  print(table.concat({("%.3f"):format(sent), ("%.3f"):format(clock()), p.name, node[1], method, path, r and r.status or 0,
    r and text(body.reason) or "error:" .. text(err):gsub("%s", "_"), text(t.g), text(t.n), text(t.nb), text(after), body.pass and "pass" or "-"}, "\t"))
  return r and r.status or 0, body, after or r and tonumber(r.headers["Retry-After"]) or 5 + math.random() * 2
end

-- Asks once. Seconds until the next question, or nil with the pass in hand; false when a real client would give up.
local function look(p)
  local status, body, after
  if p.ticket then status, body, after = ask(p, "GET", "/queue", "X-Waiting-Room-Ticket", p.ticket)
  else status, body, after = ask(p, "POST", "/queue") end
  if status == 200 then
    if body.pass then p.pass, p.ticket = body.pass, nil; return nil end
    p.ticket = body.ticket or p.ticket
  elseif status == 400 or status == 410 then p.ticket = nil
  elseif status == 401 then return false end
  return after
end

local function enter(p, only_ticket)
  while not p.pass and not (only_ticket and p.ticket) do
    local wait = look(p)
    if wait == false then return end
    if wait and not (only_ticket and p.ticket) then rest(wait) end
  end
end

local function live(p)
  rest(p.at - clock())
  if p.act == "ghost" then return enter(p, true) end
  if p.act == "leave" then enter(p, true); rest(p.back - clock()) end
  enter(p)
  if p.act == "hold" then
    while clock() < p["until"] do
      ask(p, "GET", "/api", "X-Waiting-Room-Pass", p.pass)
      rest(0.5)
    end
  end
end

math.randomseed(ngx.worker.pid() + first)
local threads, i = {}, 0
for line in io.lines(people_file) do
  if i % step == first then
    local p = cjson.decode(line)
    p.id, p.sent = i, 0
    threads[#threads + 1] = ngx.thread.spawn(live, p)
  end
  i = i + 1
end
local watch = ngx.thread.spawn(function() while true do ngx.sleep(0.25); look_for_nodes() end end)
for _, th in ipairs(threads) do
  local ok, err = ngx.thread.wait(th)
  if not ok then io.stderr:write("a guest broke: ", tostring(err), "\n") end
end
ngx.thread.kill(watch)
io.stdout:flush()
