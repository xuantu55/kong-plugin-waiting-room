---
-- Per-worker release queue.
--
-- The request path only enqueues; one drain loop per worker sends the
-- release EVALs. A failed release is retried on every outcome (rejected such
-- as CLUSTERDOWN/TRYAGAIN, timeout, ambiguous) because the release script is
-- idempotent: ZREM of a unique lease id, `removed` 0/1. Retries back off from
-- 0.25 s doubling to 2 s with jitter, wait out an open circuit breaker without
-- dropping, and stop only at the lease's own local expiry (give_up_at): past
-- it the Redis TTL has freed the slot anyway.
--
-- Every grant has its own lease member (redis_access: `<request_id>#<n>`), so
-- a release that Redis executes late can only remove the lease it was sent
-- for, or nothing once that lease is gone. Nothing here fences a re-admission.
--
-- The drain is one long-lived timer callback that runs while the queue is
-- non-empty: it waits on a semaphore (woken by enqueue) between ticks, so a
-- retry never needs a successor timer. Every wait is at least MIN_WAIT and an
-- entry counts as due within MIN_WAIT of its time: OpenResty's clocks are
-- cached in milliseconds, and a sub-millisecond re-arm runs again in the same
-- nginx timer pass without the clock moving, which spins the worker.
--
-- The queue is bounded; on overflow the oldest entry is dropped and Redis TTL
-- frees its slot. Worker exit makes one last attempt per entry.

local kong = kong
local ngx = ngx
local metrics = require "kong.plugins.waiting-room.metrics"
local redis_circuit = require "kong.plugins.waiting-room.redis_circuit"

local max = math.max
local min = math.min
local random = math.random

local MAX_ENTRIES = 10000
local MAX_SENDS_PER_TICK = 256
local MAX_PARALLEL = 32
local INITIAL_DELAY = 0.25
local MAX_DELAY = 2
-- Shortest wait between drain ticks; also the "due" tolerance. Must stay
-- well above the 1 ms clock resolution.
local MIN_WAIT = 0.01
-- Longest wait, so worker exit is noticed promptly.
local MAX_WAIT = 1

-- Same clock domain as lease_renewal so a renewal expiry can be compared
-- directly with give_up_at.
local monotonic_clock
do
  local loaded, core_time = pcall(require, "resty.core.time")
  if loaded and type(core_time) == "table"
      and type(core_time.monotonic_time) == "function" then
    monotonic_clock = core_time.monotonic_time
  end
end

local semaphore_module
do
  local loaded, module = pcall(require, "ngx.semaphore")
  if loaded and type(module) == "table" then
    semaphore_module = module
  end
end

-- Insertion order, including entries whose send is in flight. Finished
-- entries are flagged and swept after each batch.
local pending = {}
local live = 0
local running = false
local wakeup
local sleeping = false

local function log(level, ...)
  local logger = kong and kong.log and kong.log[level]
  if logger then
    logger(...)
  end
end

local function now()
  if monotonic_clock then
    local ok, value = pcall(monotonic_clock)
    if ok and type(value) == "number" then
      return value
    end
  end
  return ngx.now()
end

local function exiting()
  local worker = ngx.worker
  return worker and worker.exiting and worker.exiting() or false
end

local function labels_of(entry)
  local labels = entry.labels or {}
  return labels.route or "unknown", labels.service or "unknown"
end

local function record(entry, result)
  local route, service = labels_of(entry)
  pcall(metrics.record_release_queue, route, service, result)
end

local function abandon(entry, reason)
  local route, service = labels_of(entry)
  pcall(metrics.record_release_abandoned, route, service, reason)
  log("warn", "waiting-room release abandoned (", reason,
    "); Redis lease TTL frees the slot")
end

local function finish(entry)
  if not entry.finished then
    entry.finished = true
    live = live - 1
  end
end

local function sweep()
  local kept = {}
  for _, entry in ipairs(pending) do
    if not entry.finished then kept[#kept + 1] = entry end
  end
  pending = kept
end

local function backoff(attempt)
  local base = min(MAX_DELAY, INITIAL_DELAY * (2 ^ max(attempt - 1, 0)))
  return base * (0.5 + random())
end

local function send(entry)
  local backend = entry.backend
  return backend:release_slot_only(entry.lease_id, entry.slot_lifetime,
    entry.claim_id)
end

local function complete(entry, result)
  if entry.on_released then
    local ok, err = pcall(entry.on_released, result)
    if not ok then
      log("warn", "waiting-room release completion failed: ", err)
    end
  end
end

-- One attempt. Returns true when the entry is finished.
local function attempt(entry)
  if now() >= entry.give_up_at then
    abandon(entry, "expired")
    return true
  end

  local allowed, ticket = redis_circuit.acquire(entry.route_key, entry.conf,
    entry.labels)
  if not allowed then
    -- Wait for half-open; the breaker elects one probe per node.
    entry.attempt = entry.attempt + 1
    entry.next_at = now() + backoff(entry.attempt)
    record(entry, "circuit_wait")
    return false
  end

  local ok, result = pcall(send, entry)
  if not ok or type(result) ~= "table" then
    result = { released = false, error = ok and "invalid_release_result"
      or tostring(result) }
  end

  if not result.error then
    redis_circuit.record_success(entry.route_key, entry.conf, entry.labels,
      ticket)
    record(entry, result.released and "released" or "not_found")
    complete(entry, result)
    return true
  end

  redis_circuit.record_failure(entry.route_key, entry.conf, entry.labels,
    ticket, result.error_kind)
  if result.permanent then
    abandon(entry, "invalid")
    return true
  end
  local route, service = labels_of(entry)
  pcall(metrics.record_redis_operation_error, route, service,
    "release_queue", result.error)
  record(entry, "retry")
  entry.attempt = entry.attempt + 1
  entry.next_at = now() + backoff(entry.attempt)
  return false
end

-- Run one attempt and settle the entry. An entry that overflow dropped after
-- its batch was selected is not sent.
local function settle(entry)
  if entry.finished then return end
  local ok, done = pcall(attempt, entry)
  if not ok then
    log("err", "waiting-room release attempt failed: ", done)
    entry.attempt = entry.attempt + 1
    entry.next_at = now() + backoff(entry.attempt)
    done = false
  end
  if done then
    finish(entry)
  elseif entry.next_at > entry.give_up_at then
    if entry.give_up_at - now() < MIN_WAIT then
      -- Too close to retry without spinning on the cached clock.
      finish(entry)
      abandon(entry, "expired")
    else
      entry.next_at = entry.give_up_at
    end
  end
end

local function run_batch(batch)
  local spawn = ngx.thread and ngx.thread.spawn
  local wait = ngx.thread and ngx.thread.wait
  if not spawn or not wait or #batch == 1 then
    for _, entry in ipairs(batch) do
      settle(entry)
    end
    return
  end

  local first = 1
  while first <= #batch do
    local last = min(#batch, first + MAX_PARALLEL - 1)
    local threads = {}
    for index = first, last do
      local ok, thread = pcall(spawn, settle, batch[index])
      if ok and thread then
        threads[index] = thread
      else
        settle(batch[index])
      end
    end
    for index = first, last do
      if threads[index] then
        wait(threads[index])
      end
    end
    first = last + 1
  end
end

-- Seconds the drain loop waits before its next pass; never below MIN_WAIT.
local function next_wait(deadline, now_value)
  local delay = deadline - now_value
  if delay < MIN_WAIT then return MIN_WAIT end
  return delay
end

local function drain_once()
  local due_before = now() + MIN_WAIT
  local batch = {}
  for _, entry in ipairs(pending) do
    if #batch >= MAX_SENDS_PER_TICK then break end
    if not entry.finished and entry.next_at < due_before then
      batch[#batch + 1] = entry
    end
  end
  run_batch(batch)
  sweep()
end

local function earliest()
  local value
  for _, entry in ipairs(pending) do
    if not entry.finished and (not value or entry.next_at < value) then
      value = entry.next_at
    end
  end
  return value
end

local function final_attempt()
  -- Worker exit: one last try per entry, then the Redis TTL fence. Each
  -- attempt can yield; a request finishing meanwhile enqueues into the
  -- replacement queue without a timer (the drain still counts as running),
  -- so repeat until no new entry arrived. The caller clears `running`
  -- without yielding after this returns. Detached entries leave `live`
  -- before the first send, so the replacement queue has the whole cap.
  while #pending > 0 do
    local entries = {}
    for _, entry in ipairs(pending) do
      if not entry.finished then
        finish(entry)
        entries[#entries + 1] = entry
      end
    end
    pending = {}
    for _, entry in ipairs(entries) do
      local ok, done = pcall(attempt, entry)
      if not ok or not done then
        abandon(entry, "shutdown")
      end
    end
  end
end

local function wait_for(delay)
  delay = min(MAX_WAIT, max(MIN_WAIT, delay))
  if wakeup then
    sleeping = true
    wakeup:wait(delay)
    sleeping = false
  else
    ngx.sleep(delay)
  end
end

local function drain_loop(premature)
  if premature or exiting() then
    final_attempt()
    running = false
    return
  end
  if not wakeup and semaphore_module then
    wakeup = semaphore_module.new(0)
  end

  while true do
    if exiting() then
      final_attempt()
      break
    end
    local ok, err = pcall(drain_once)
    if not ok then
      log("err", "waiting-room release queue drain failed: ", err)
    end
    local deadline = earliest()
    if not deadline then
      break
    end
    -- Always yield at least MIN_WAIT: with a cached clock, `deadline - now()`
    -- can land just below MIN_WAIT for an entry that drain_once() did not
    -- count as due (float rounding of now() + MIN_WAIT), and a loop that
    -- neither sends nor waits never lets the clock move (worker spin).
    wait_for(next_wait(deadline, now()))
  end
  running = false
end

---
-- Enqueue one release. Never does Redis I/O.
-- entry: backend, route_key, conf, labels, lease_id, claim_id,
-- slot_lifetime, give_up_at (now() domain), on_released(result).
-- Returns true, or nil and an error when the entry was not queued (it is
-- then counted in release_abandoned_total and Redis TTL frees the slot).
local function enqueue(entry)
  if type(entry) ~= "table" or type(entry.backend) ~= "table"
      or type(entry.lease_id) ~= "string" then
    if type(entry) == "table" then abandon(entry, "invalid") end
    return nil, "release_queue_entry_invalid"
  end
  entry.attempt = 0
  entry.next_at = now()
  entry.give_up_at = tonumber(entry.give_up_at) or entry.next_at
  entry.finished = nil

  if not running then
    -- Idle queue: pending is empty, start the drain.
    local ok, err = ngx.timer.at(0, drain_loop)
    if not ok then
      abandon(entry, "timer")
      return nil, err or "release_queue_timer_failed"
    end
    running = true
  end

  if live >= MAX_ENTRIES then
    -- Drop the oldest entry; Redis TTL frees its slot. Every live entry is
    -- in `pending` (final_attempt counts detached entries out of `live`).
    for index, oldest in ipairs(pending) do
      if not oldest.finished then
        finish(oldest)
        abandon(oldest, "overflow")
        table.remove(pending, index)
        break
      end
    end
  end
  pending[#pending + 1] = entry
  live = live + 1

  if sleeping and wakeup then
    sleeping = false
    wakeup:post(1)
  end
  return true
end

local function size()
  return live
end

return {
  enqueue = enqueue,
  size = size,
  now = now,
  MAX_ENTRIES = MAX_ENTRIES,
  _next_wait = next_wait, -- exposed for tests
}
