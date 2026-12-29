-- The beat of a node: one worker, the holder of a lock with an end, calls the script for every queue each 0.25 s.
local redis = require "kong.plugins.waiting-room.redis"

local KEY, LOCK_TTL, BEAT, MAX_FLYING = "waiting-room:sync", 0.75, 0.25, 7
-- LEAVE: how long a worker that exits goes on. ANSWER, for each queue: it answered some worker just now.
local LEAVE, ANSWER, FRESH = 5, "waiting-room:answer:", 0.5
-- KEEP: 60 s and one more gap of 30 s, and the holder may look 30 s late.
local FLAG_FOR, LONG, KEEP = 30, 60, 125

local sync = {}
local Y = {}
Y.__index = Y

function sync.new(opts)
  return setmetatable({
    call = opts.call, state = opts.state, metrics = opts.metrics, queues = opts.queues, locks = opts.locks, dict = opts.dict,
    clock = opts.clock or redis.clock, log = opts.log or function(...) ngx.log(ngx.WARN, ...) end,
    flying = {}, answered = {}, leaving = false, registered = false, seen = {}, was = {},
  }, Y)
end

function Y:start()
  local ok, err = ngx.timer.every(BEAT, function(premature) self:tick(premature) end)
  if not ok then return nil, err end
  -- Kong's own timers tell of the exit up to 1 s late. The one of nginx tells at once.
  ok, err = (_G.native_timer_every or ngx.timer.every)(3600, function(premature) if premature then self:leave() end end)
  if not ok then return nil, err end
  return true
end

-- Two workers that send for a moment together do no harm, so the lock need not be tight.
local function holds(locks, pid)
  if locks:add(KEY, pid, LOCK_TTL) then return true end
  return locks:get(KEY) == pid and locks:set(KEY, pid, LOCK_TTL) and true or false
end

-- What the node knows of a disagreement on the config lives in a dict: any worker may hear of it in a reply, and the holder of
-- the lock changes. Each sign marks the whole second it belongs to, and nobody takes a mark away. So the order in which workers
-- write does not matter, and no sign is lost when the holder looks late. kind: "heard" in a reply, or "here", from this node.
local function key(q, kind, second) return "waiting-room:conflict:" .. q.id .. ":" .. kind .. (second or "") end

local function mark(locks, q, kind, now)
  locks:set(key(q, kind, math.floor(now)), true, KEEP)
  locks:set(key(q, "any"), true, KEEP)       -- a queue without it costs one look in a beat
end

-- For the one who gets a reply that says the config differs.
function sync.note(locks, q, now) mark(locks, q, "heard", now) end

-- Did a reply of the last 30 s say so?
function sync.heard(locks, q, now)
  if not locks:get(key(q, "any")) then return false end
  now = math.floor(now)
  for second = now, now - FLAG_FOR, -1 do
    if locks:get(key(q, "heard", second)) then return true end
  end
  return false
end

-- -> first, last: the seconds of the last disagreement. Its signs are 30 s apart at most. Looks back no further than LONG needs.
local function episode(locks, q, now)
  local first, last
  now = math.floor(now)
  for second = now, now - KEEP, -1 do
    if locks:get(key(q, "heard", second)) or locks:get(key(q, "here", second)) then
      first, last = second, last or second
      if last - first > LONG then break end
    elseif first and first - second >= FLAG_FOR then
      break
    end
  end
  return first, last
end

-- For the holder -> the gauge. Told in the log once for each disagreement that is longer than 60 s.
function Y:conflict(q, now)
  local locks = self.locks
  if q.conflict then mark(locks, q, "here", now) end
  if not locks:get(key(q, "any")) then return false end
  local first, last = episode(locks, q, now)
  if first and last - first > LONG then
    -- "told" marks the last second of a disagreement that the log has. The next one is told by the worker that claims "the one
    -- after that second". Marks and claims are only added, so a worker that was stopped brings back nothing old.
    local before
    for second = last, last - KEEP, -1 do
      if locks:get(key(q, "told", second)) then before = second; break end
    end
    if not (before and before >= first) and locks:add(key(q, "after", before), true, KEEP) then
      self.log("waiting-room: the nodes or plugins of queue ", q.name, " have disagreed on the config for more than ", LONG, " s")
    end
    locks:set(key(q, "told", last), true, KEEP)
  end
  return q.conflict or sync.heard(locks, q, now)
end

function Y:fly(q)
  local id = q.id
  if (self.flying[id] or 0) >= MAX_FLYING then return end
  -- Counted when it runs, not before: nginx may take a timer and then drop it without a word to us, when too many run.
  local function go()
    if (self.flying[id] or 0) >= MAX_FLYING then return end      -- others may have started since
    self.flying[id] = (self.flying[id] or 0) + 1
    local ok, rep = pcall(self.call, q, 0)
    if ok and rep then
      self.answered[id] = true
      self.locks:set(ANSWER .. id, true, FRESH)
    end
    self.flying[id] = self.flying[id] - 1
  end
  -- A timer of its own for each call. nginx keeps a thread that nobody waits for until the one that made it ends, and Kong runs the
  -- beat in a thread that lives for 2000 runs. A timer of nginx: calls to a Redis that hangs would hold up the timers of Kong.
  -- A worker that exits gets no new timer. Never a delay of 0, as in batch.lua.
  if self.leaving or not (_G.native_timer_at or ngx.timer.at)(0.001, go) then ngx.thread.spawn(go) end
end

-- One queue of a beat. `recovering` is read before the call: a call of this beat may open the window itself,
-- and a worker that has just got the lock must see that as a change.
function Y:row(q, now)
  local v = self.state:get(q)
  local was = self.was[q.id]
  self.was[q.id] = v.recovering
  if was == false and v.recovering then pcall(self.metrics.count, self.metrics, q.name, "recovery_windows_total") end
  self.seen[q.id] = self.seen[q.id] or now
  return { queue = q.name, serving = v.serving, tail = v.tail, sync_age = v.age or (now - self.seen[q.id]),
           recovering = v.recovering, config_conflict = self:conflict(q, now), enforce = q.enforce }
end

-- The holder calls every queue. Another worker calls one that has not answered it yet: it has to look up the name of the Redis host
-- and to connect, and that may take seconds. It also calls one that has answered nobody for 0.5 s: the holder may be such a worker.
function Y:step()
  if self:beat() then return end
  for _, q in ipairs(self.queues()) do
    if (self.flying[q.id] or 0) == 0 and not (self.answered[q.id] and self.locks:get(ANSWER .. q.id)) then self:fly(q) end
  end
end

-- The worker exits. It goes on for 5 s, with the lock or without: new workers may need that long to reach Redis. It does not try to
-- find out whether they can already: such a sign may come from a worker that exits too, or loses the queue, a moment later.
function Y:leave()
  if self.leaving then return end
  self.leaving = true
  local locks, from = self.locks, self.clock()
  while self.clock() - from < LEAVE do
    pcall(self.step, self)
    ngx.sleep(BEAT)
  end
  if locks:get(KEY) == ngx.worker.pid() then locks:delete(KEY) end
end

function Y:tick(premature)
  if premature then return self:leave() end
  if not self.leaving then self:step() end
end

-- -> true when this worker holds the lock, so it called for every queue.
function Y:beat()
  local pid, locks = ngx.worker.pid(), self.locks
  if not self.registered then
    local ok, done = pcall(self.metrics.register, self.metrics)
    self.registered = ok and done and true or false
  end
  if not holds(locks, pid) then self.seen, self.was = {}, {}; return false end
  local now, rows, here = self.clock(), {}, {}
  for _, q in ipairs(self.queues()) do
    here[q.id] = true
    local ok, row = pcall(self.row, self, q, now)
    if ok then rows[#rows + 1] = row end
    self:fly(q)       -- also when the row failed: the queue must not go quiet because of its metrics
  end
  for _, memory in ipairs({ self.seen, self.was }) do
    for id in pairs(memory) do if not here[id] then memory[id] = nil end end
  end
  pcall(self.metrics.push, self.metrics, rows, self.dict:free_space())
  return true
end

return sync
