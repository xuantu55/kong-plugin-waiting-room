-- The one way to call the script (new_call), and the lots that gather many guests into one call per queue.
-- A guest never sends a command itself: a request that is cut must still leave its ticket, so a timer does all the work.
local b64 = require "ngx.base64"
local semaphore = require "ngx.semaphore"
local redis = require "kong.plugins.waiting-room.redis"
local script = require "kong.plugins.waiting-room.script"
local sync = require "kong.plugins.waiting-room.sync"

local SHA = require("resty.string").to_hex(ngx.sha1_bin(script.source))
local BUDGET, GAP, LIMIT, PATIENCE = 1.5, 0.1, 1000, 4
local fmt, max = string.format, math.max

local batch = {}

-- %.17g: tostring keeps 14 digits, which breaks times and numbers near 10^14.
local function num(x) return fmt("%.17g", x) end

function batch.new_call(opts)
  local state, eval, random, locks, clock = opts.state, opts.eval, opts.random, opts.locks, opts.clock or redis.clock
  -- on_send: told when the command goes, which may be 0.2 s after the start: `begin` waits for a lock.
  return function(q, take, on_send)
    -- Strong bytes only: math.random repeats, and a generation that repeats would merge two lives of a queue.
    local bytes = random(16, true)
    if type(bytes) ~= "string" or #bytes ~= 16 then return nil, "no random bytes for the generation" end
    local sent, err = state:begin(q)
    if not sent then return nil, err end
    if on_send then on_send() end
    local args = { sent.gen or "", num(sent.known), num(sent.serving), num(sent.tail), num(sent.late), num(sent.expired),
      num(q.admit_rate), num(q.claim_window), num(q.max_queue), num(q.ticket_ttl), num(take), b64.encode_base64url(bytes) }
    -- The lane keeps a take and a sync of one queue from sharing a client; a client is never used by two calls at once.
    local rep
    rep, err = eval(q.redis, script.source, SHA, q.key, args, q.id .. (take > 0 and ":take" or ":sync"), BUDGET)
    if not rep then return nil, err or "no reply" end
    if rep[8] == 1 then sync.note(locks, q, clock()) end     -- before apply: a reply that comes too late for it still says so
    if not state:apply(q, sent, rep) then return nil, "the reply was dropped by the state" end
    return rep
  end
end

local B = {}
B.__index = B

function batch.new(opts)
  return setmetatable({ call = opts.call, users = opts.users, metrics = opts.metrics,
    clock = opts.clock or redis.clock, lots = {} }, B)
end

-- A lot is done when its guests are saved, unmarked and woken, in this order: the guest may be gone already.
function B:finish(guest, got, err)
  if got then pcall(self.users.save, self.users, guest.q, guest.sub, got) end
  pcall(self.users.unmark, self.users, guest.q, guest.sub, guest.id)
  guest.got, guest.err, guest.done = got, err, true
  guest.sema:post(1)
end

function B:settle(guests, rep)
  local first, count
  if type(rep) == "table" then first, count = rep[9], rep[10] end
  local usable = first ~= nil and rep[7] == 0 and type(first) == "number" and type(count) == "number"
  local issued = 0
  for i, guest in ipairs(guests) do
    if not usable then self:finish(guest, nil, "unavailable")
    elseif i <= count then issued = issued + 1; self:finish(guest, { g = rep[1], n = first + i - 1 })
    else self:finish(guest, nil, "queue_full") end
  end
  if issued > 0 then pcall(self.metrics.count, self.metrics, guests[1].q.name, "issued_total", issued) end
end

local arm

local function run(premature, self, lot)
  local guests, q = lot.waiting, lot.q
  lot.waiting = {}
  if premature then       -- the worker is leaving: nobody may wait for a call that will not go
    lot.armed = false
    return self:settle(guests, nil)
  end
  local function on_send() lot.last = self.clock() end
  on_send()       -- also for a call that fails before it is sent
  local ok, rep = pcall(self.call, q, #guests, on_send)
  self:settle(guests, ok and rep or nil)
  lot.armed = false
  if #lot.waiting > 0 and not arm(self, lot) then
    local late = lot.waiting; lot.waiting = {}
    self:settle(late, nil)
  end
end

-- One lot of a queue is in flight or on its way at a time, and the next goes 0.1 s after the last one was sent.
-- Never a delay of 0: nginx runs such a timer after its posted events, so a guest that it wakes sleeps on until something
-- else happens in the worker (1 s in a quiet one, measured on Kong 3.9.1 and 3.9.5).
function arm(self, lot)
  lot.armed = ngx.timer.at(max(0.001, lot.last + GAP - self.clock()), run, self, lot) and true or false
  return lot.armed
end

function B:take(q, item)
  local lot = self.lots[q.id]
  if not lot then lot = { waiting = {}, last = -math.huge, armed = false }; self.lots[q.id] = lot end
  if #lot.waiting >= LIMIT or (not lot.armed and not arm(self, lot)) then
    pcall(self.users.unmark, self.users, q, item.sub, item.id)
    return nil, "unavailable"
  end
  local guest = { q = q, sub = item.sub, id = item.id, sema = semaphore.new(0) }
  lot.q = q
  lot.waiting[#lot.waiting + 1] = guest
  guest.sema:wait(PATIENCE)
  -- A guest who gave up leaves its mark to the lot, which saves the ticket and clears the mark when the reply comes.
  if guest.done then return guest.got, guest.err end
  return nil, "unavailable"
end

return batch
