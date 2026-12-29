-- Replays the lines of node_trace.py, from stdin, on state.lua; the format is at the head of that file.
-- Ends with one line "replayed <lines> <chains that differ>". A chain stops at its first difference, which is printed.
local state = require "kong.plugins.waiting-room.state"
local dict = ngx.shared.kong_waiting_room
local now, key = 0, nil
local spy = {}                       -- the dict, remembering the key of the queue that was used last
for _, name in ipairs({ "get", "safe_add", "safe_set", "replace" }) do
  spy[name] = function(_, k, ...) key = k; return dict[name](dict, k, ...) end
end
local S = state.new({ dict = spy, lock = state.new_lock("/tmp/replay.lock"), clock = function() return now end })
local queues, calls, differs = {}, {}, nil
local function same(got, want, what)
  if got ~= want then differs = differs or ("%s: got %s, want %s"):format(what, tostring(got), tostring(want)) end
end
local function num(v) return tonumber(v) end
local function gen(v) if v ~= "-" then return v end end
local function flags(g, ok, can)      -- "-": within 1 microsecond of the limit, where rounding decides
  if ok ~= "-" then same(g.redis_ok, ok == "1", "redis_ok"); same(g.can_take, can == "1", "can_take") end
end
local RAW = { "serving", "tail", "late", "expired", "sent", "heard", "since", "answered" }
local step = {
  B = function(q, f)
    local c = S:begin(q); if not c then return same(c, "a call", "begin") end
    calls[f[2] .. " " .. f[4]] = c
    same(c.no, num(f[4]), "no"); same(c.made, now, "made"); same(c.gen, gen(f[5]), "gen"); same(c.known, num(f[6]), "known")
    for i, name in ipairs({ "serving", "tail", "late", "expired" }) do same(c[name], num(f[6 + i]), "reported " .. name) end
  end,
  A = function(q, f)
    local id = f[2] .. " " .. f[4]; local c = calls[id]; calls[id] = nil
    local rep = { f[5] }; for i = 2, 7 do rep[i] = num(f[4 + i]) end
    rep[8], rep[9], rep[10] = 0, num(f[12]), num(f[13])
    same(S:apply(q, c, rep), f[14] == "1", "apply")
    local g = S:get(q); local v = dict:get(key)
    same(g.gen, gen(f[15]), "gen"); same(g.known, f[16] == "1", "known"); same(g.recovering, f[17] == "1", "recovering")
    for i, name in ipairs(RAW) do
      if i <= 4 then same(g[name], num(f[17 + i]), name) end
      same(num(v:sub(9 + 16 * i, 24 + 16 * i)), num(f[17 + i]), name .. " in the string")
    end
    flags(g, f[26], f[27])
  end,
  Q = function(q, f) flags(S:get(q), f[4], f[5]) end,
}
local lines, bad, chain = 0, 0, "?"
for line in io.lines() do
  local f, n = {}, 0; for w in line:gmatch("%S+") do n = n + 1; f[n] = w end
  if f[1] == "E" then assert(num(f[2]) == lines, "the trace is cut short"); print("replayed " .. lines .. " " .. bad); os.exit(0) end
  lines = lines + 1
  if f[1] == "C" then
    chain, queues, calls, differs = f[2], {}, {}, nil; dict:flush_all(); dict:flush_expired()
  elseif not differs then
    now = num(f[3]); local q = queues[f[2]]
    if not q then q = { id = ("%012x"):format(num(f[2])), name = f[2] }; queues[f[2]] = q end
    local ok, err = pcall(step[f[1]], q, f); if not ok then differs = tostring(err) end
    if differs then bad = bad + 1; if bad <= 3 then print("chain " .. chain .. ", line " .. lines .. " (" .. line .. "): " .. differs) end end
  end
end
error("the trace has no end")
