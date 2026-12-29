-- The only writer of the numbers of a queue. The Python model in sim/waiting-room/model.py
-- is the reference: same steps in the same order, same double arithmetic, so that Redis and model agree to the last bit.
-- ARGV: gen known serving tail late expired admit_rate claim_window max_queue ticket_ttl take new_gen
-- reply: gen known serving tail late expired recovering conflict first count
local source = [==[
local GAP_MAX, RECOVER, COUNT_MAX, HEADROOM_S = 1.5, 7.5, 0.5, 0.5   -- seconds
local LATE_AFTER, RING, SEEN, LOOK = 10, 700, 20, 8
local key, floor, max, min = KEYS[1], math.floor, math.max, math.min
-- INFO first: a user without the right must fail before any write, because Redis does not undo a write.
local run_id = redis.call('INFO', 'server'):match('run_id:(%w+)')
local t = redis.call('TIME'); local now = t[1] + t[2] / 1000000
local node_gen, rate, window, take = ARGV[1], tonumber(ARGV[7]), tonumber(ARGV[8]), tonumber(ARGV[11])
local node = { serving = tonumber(ARGV[3]), tail = tonumber(ARGV[4]), late = tonumber(ARGV[5]), expired = tonumber(ARGV[6]) }
local settled = node_gen ~= '' and tonumber(ARGV[2]) == 1
local cfg = {}
for i = 1, 4 do cfg[i] = ('%.17g'):format(tonumber(ARGV[6 + i]) + 0) end   -- the numbers, however a node writes them; + 0 takes the sign off -0
cfg = table.concat(cfg, '|')

local f = redis.call('HMGET', key, 'gen', 'known', 'serving', 'tail', 'late', 'expired', 'last', 'wait', 'up', 'cfg', 'run')
local s, conflict = { gen = f[1] }, 0
if s.gen then
  s.known, s.serving, s.tail, s.late, s.expired = tonumber(f[2]), tonumber(f[3]), tonumber(f[4]), tonumber(f[5]), tonumber(f[6])
  s.last, s.wait, s.up, s.run = tonumber(f[7]), tonumber(f[8]), tonumber(f[9]), f[11]
  if f[10] ~= cfg then conflict = 1 end
else
  -- A node that knows no gen gets the one made for this very call: Redis cannot make a fresh one (what it would draw repeats after a restart).
  s = { gen = node_gen ~= '' and node_gen or ARGV[12], known = settled and 1 or 0, last = now, wait = RECOVER, up = 0, run = run_id }
  for k, v in pairs(node) do s[k] = v end
end

local recovering = s.wait > 0
if settled and recovering and s.known == 0 then s.gen, s.known = node_gen, 1 end
local gap, reopen = now - s.last, false

-- "Advance by d seconds": serving never moves back and never passes tail by more than the headroom.
local function advance(d)
  s.up = s.up + d
  s.serving = max(s.serving, min(s.serving + rate * d, s.tail + max(1, rate * HEADROOM_S)))
end

if node_gen == s.gen and (node.tail > s.tail or node.serving > floor(s.serving)) then
  for k, v in pairs(node) do s[k] = max(s[k], v) end   -- Redis lost data: what the node has seen wins
  reopen = true
elseif s.run ~= run_id then
  reopen = true                                        -- another primary: every node must report first
elseif gap < -GAP_MAX then
  reopen = true                                        -- the clock went back
elseif gap > GAP_MAX and not (recovering and gap <= RECOVER) then
  advance(GAP_MAX); reopen = true                      -- an outage pays at most GAP_MAX, never the whole silence
end
s.run = run_id
if reopen then
  s.last, s.wait = now, RECOVER
elseif recovering then
  s.wait = s.wait - min(COUNT_MAX, max(0, gap))        -- counted down, not a deadline: a clock jump cannot cancel it
end
recovering = s.wait > 0

local first, count = 0, 0
if recovering then
  s.last = max(s.last, now)
else
  if rate == 0 then s.tail = max(s.tail, floor(s.serving)) end   -- paused: the headroom is not for newcomers
  s.known = 1
  local d = min(GAP_MAX, max(0, gap))
  s.last = max(s.last, now)                                      -- a small step back must not be paid twice
  advance(d)
  if take > 0 then
    count = min(take, max(0, tonumber(ARGV[9]) - (s.tail - floor(s.serving))))
    first = s.tail + 1
    s.tail = s.tail + count
  end
end

-- min(serving, tail): a number inside the headroom is served before anybody holds it, so serving alone would expire it at birth.
local sec, up, mark = floor(now), floor(s.up), min(floor(s.serving), s.tail)
local cells = { ['r:' .. ('%d'):format(sec % RING)] = ('%d:%d'):format(sec, mark),
                ['u:' .. ('%d'):format(up % SEEN)] = ('%d:%d'):format(up, mark) }
-- The newest cell among LOOK seconds back from at - 1 - age: a second without a call has no cell.
local function newest(prefix, size, at, age)
  local names, from = {}, at - 1 - floor(age)
  for i = 1, LOOK do names[i] = prefix .. ('%d'):format((from - i + 1) % size) end
  local got = redis.call('HMGET', key, unpack(names))
  for i = 1, LOOK do
    local when, n = (got[i] or ''):match('^(%-?%d+):(%d+)$')
    if when and tonumber(when) == from - i + 1 then return tonumber(n) end
  end
  return 0
end
if not recovering then   -- late goes by `up`, so an outage or a recovery never makes anyone late
  s.expired = max(s.expired, newest('r:', RING, sec, window))
  s.late = max(s.late, newest('u:', SEEN, up, LATE_AFTER))
end

local args = {}
for _, k in ipairs({ 'known', 'tail', 'late', 'expired' }) do args[#args + 1] = k; args[#args + 1] = ('%d'):format(s[k]) end
for _, k in ipairs({ 'serving', 'last', 'wait', 'up' }) do args[#args + 1] = k; args[#args + 1] = ('%.17g'):format(s[k]) end
for k, v in pairs({ gen = s.gen, cfg = cfg, run = run_id }) do args[#args + 1] = k; args[#args + 1] = v end
for k, v in pairs(cells) do args[#args + 1] = k; args[#args + 1] = v end
-- A user without HSET or EXPIRE must change nothing either, so each is tried before the real write: HSET with a value that is
-- there already, then EXPIRE. A key that is new has no life yet, so it gets one after the write.
local life = ('%d'):format(tonumber(ARGV[10]) + 3600)
if f[1] then redis.call('HSET', key, 'gen', f[1]) end
local old = redis.call('EXPIRE', key, life) == 1
redis.call('HSET', key, unpack(args))
if not old then redis.call('EXPIRE', key, life) end
return { s.gen, s.known, floor(s.serving), s.tail, s.late, s.expired, recovering and 1 or 0, conflict, first, count }
]==]

return { source = source }
