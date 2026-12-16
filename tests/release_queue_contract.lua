-- Per-worker release queue contract.
-- Run with Kong's pinned LuaJIT image from the plugin directory.

local floor = math.floor

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function assert_true(value, message)
  if not value then error(message or "expected true", 2) end
end

-- One harness per case. The event loop models what Kong 3.9 does:
--   * the Lua clocks (ngx.now, resty.core.time.monotonic_time) are cached
--     with millisecond precision and only move when a callback yields to the
--     event loop;
--   * timer-ng runs at(0) jobs back to back, sends 0 < delay < 0.1 s to the
--     native nginx timer and puts longer delays on its 0.1 s wheel;
--   * a native timer or ngx.sleep of d seconds fires at cached_ms + floor(d *
--     1000): under 1 ms it fires in the same expiry pass without the clock
--     moving.
-- A callback chain that runs 10 000 times without the clock moving is the
-- worker spin seen in a kill-fault failover rig run.
local function new_harness(options)
  options = options or {}
  local clock = { now = 1000 }
  local tasks = {}
  local timers = {}
  local exiting = false

  local function cached()
    return floor(clock.now * 1000 + 1e-6) / 1000
  end

  local function native_wake(delay)
    return (floor(cached() * 1000 + 1e-6) + floor(delay * 1000 + 1e-9)) / 1000
  end

  local function add_task(fn, wake, ...)
    local args = { ... }
    local argc = select("#", ...)
    tasks[#tasks + 1] = {
      co = coroutine.create(function() return fn(unpack(args, 1, argc)) end),
      wake = wake,
      args = {},
    }
  end

  package.loaded["resty.core.time"] = { monotonic_time = cached }
  local semaphore = {}
  semaphore.new = function(count)
    local sema = { count = count or 0 }
    function sema:wait(timeout)
      if self.count > 0 then
        self.count = self.count - 1
        return true
      end
      return coroutine.yield({ sema = self, timeout = timeout })
    end
    function sema:post(n)
      self.count = self.count + (n or 1)
      for _, task in ipairs(tasks) do
        if task.sema == self and self.count > 0 then
          self.count = self.count - 1
          task.sema = nil
          task.wake = clock.now
          task.args = { true }
        end
      end
    end
    return sema
  end
  package.loaded["ngx.semaphore"] = semaphore

  _G.ngx = {
    now = cached,
    worker = { exiting = function() return exiting end },
    sleep = function(delay) coroutine.yield({ sleep = delay }) end,
    timer = {
      at = function(delay, callback, ...)
        if options.timer_fails and options.timer_fails(#timers + 1) then
          return nil, "too many pending timers"
        end
        local wake
        if delay == 0 then
          wake = clock.now
        elseif delay < 0.1 then
          wake = native_wake(delay)
        else
          wake = clock.now + delay
        end
        timers[#timers + 1] = { delay = delay, at = clock.now }
        add_task(callback, wake, exiting, ...)
        return true
      end,
    },
  }
  _G.kong = {
    log = setmetatable({}, {
      __index = function() return function() end end,
    }),
  }

  local recorded = { queue = {}, abandoned = {} }
  package.loaded["kong.plugins.waiting-room.metrics"] = {
    record_release_queue = function(_, _, result)
      recorded.queue[result] = (recorded.queue[result] or 0) + 1
    end,
    record_release_abandoned = function(_, _, reason)
      recorded.abandoned[reason] = (recorded.abandoned[reason] or 0) + 1
    end,
    record_redis_operation_error = function() end,
  }

  local breaker = {
    open_until = options.open_until,
    acquires = 0,
    successes = 0,
    failures = {},
  }
  package.loaded["kong.plugins.waiting-room.redis_circuit"] = {
    acquire = function()
      breaker.acquires = breaker.acquires + 1
      if breaker.open_until and cached() < breaker.open_until then
        return false, nil, "open"
      end
      if breaker.open_until then
        return true, { kind = "probe" }, "half_open_probe"
      end
      return true, { kind = "closed" }, "closed"
    end,
    record_short_circuit = function() end,
    record_success = function(_, _, _, ticket)
      breaker.successes = breaker.successes + 1
      if ticket and ticket.kind == "probe" then breaker.open_until = nil end
    end,
    record_failure = function(_, _, _, _, error_kind)
      breaker.failures[#breaker.failures + 1] = error_kind
    end,
  }

  package.loaded["kong.plugins.waiting-room.release_queue"] = nil
  local queue = assert(loadfile("kong/plugins/waiting-room/release_queue.lua"))()

  local sends = {}
  local behavior = options.behavior
  local backend = { route_key = "route:service" }
  function backend:release_slot_only(lease_id, slot_lifetime, claim_id)
    sends[#sends + 1] = {
      lease_id = lease_id,
      slot_lifetime = slot_lifetime,
      claim_id = claim_id,
      at = cached(),
    }
    if options.send_latency then ngx.sleep(options.send_latency) end
    if behavior then return behavior(#sends, lease_id) end
    return { released = true, inflight = 0, queue_size = 0 }
  end

  local function entry(overrides)
    local value = {
      backend = backend,
      route_key = "route:service",
      conf = { redis_mode = "cluster" },
      labels = { route = "r", service = "s" },
      lease_id = "req-1#1",
      claim_id = "claim-1",
      slot_lifetime = 0.5,
      give_up_at = cached() + 29,
    }
    for key, item in pairs(overrides or {}) do value[key] = item end
    return value
  end

  local function next_task()
    local best, best_index
    for index, task in ipairs(tasks) do
      if not task.sema or task.timeout_wake then
        local wake = task.sema and task.timeout_wake or task.wake
        if not best or wake < best.at then
          best = { task = task, at = wake }
          best_index = index
        end
      end
    end
    if best then table.remove(tasks, best_index) end
    return best and best.task, best and best.at
  end

  -- Run the event loop until no task is runnable or `until_time` passes.
  local resumes = 0
  local function run(until_time)
    local still = 0
    while true do
      local task, wake = next_task()
      if not task then return end
      if until_time and wake > until_time then
        tasks[#tasks + 1] = task
        clock.now = math.max(clock.now, until_time)
        return
      end
      local before = cached()
      if task.sema then
        -- semaphore wait timed out
        task.sema = nil
        task.args = { false, "timeout" }
      end
      task.timeout_wake = nil
      clock.now = math.max(clock.now, wake)
      if cached() == before then
        still = still + 1
        if still > 10000 then
          error("worker spin: 10000 callbacks without the clock moving at "
            .. before .. " (pending=" .. queue.size() .. ")", 2)
        end
      else
        still = 0
      end
      resumes = resumes + 1
      local args = task.args
      task.args = {}
      local ok, yielded = coroutine.resume(task.co, unpack(args))
      if not ok then error(yielded, 0) end
      if coroutine.status(task.co) ~= "dead" then
        if yielded.sleep then
          task.wake = native_wake(yielded.sleep)
        elseif yielded.sema then
          task.sema = yielded.sema
          task.timeout_wake = native_wake(yielded.timeout or 0)
          task.wake = task.timeout_wake
        end
        tasks[#tasks + 1] = task
      end
    end
  end

  return {
    queue = queue,
    clock = clock,
    cached = cached,
    timers = timers,
    sends = sends,
    breaker = breaker,
    recorded = recorded,
    entry = entry,
    run = run,
    set_exiting = function(value) exiting = value end,
    task_count = function() return #tasks end,
  }
end

local function rejected(error_kind)
  return { released = false, error = "CLUSTERDOWN The cluster is down",
    error_kind = error_kind or "shard_unavailable", outcome = "rejected" }
end

-- CLUSTERDOWN six times, then OK: the request path only enqueues, the lease
-- is released on the seventh send, retries back off 0.25 s doubling to 2 s.
do
  local h = new_harness({
    behavior = function(count)
      if count <= 6 then return rejected() end
      return { released = true, inflight = 0, queue_size = 0 }
    end,
  })
  local released_result
  local ok = h.queue.enqueue(h.entry({
    on_released = function(result) released_result = result end,
  }))
  assert_true(ok, "enqueue accepted")
  assert_equal(#h.sends, 0, "request path never sends to Redis")
  assert_equal(#h.timers, 1, "one drain timer scheduled")
  assert_equal(h.timers[1].delay, 0, "idle queue drains on the next tick")

  h.run()
  assert_equal(#h.sends, 7, "six CLUSTERDOWN replies then one success")
  assert_true(released_result and released_result.released,
    "completion callback receives the release result")
  assert_equal(h.recorded.queue.released, 1, "released metric")
  assert_equal(h.recorded.queue.retry, 6, "retry metric per failed send")
  assert_equal(next(h.recorded.abandoned), nil, "nothing abandoned")
  assert_equal(#h.breaker.failures, 6, "each failure feeds the breaker")
  assert_equal(h.breaker.failures[1], "shard_unavailable",
    "breaker receives the typed error kind")
  assert_equal(h.breaker.successes, 1, "success feeds the breaker")
  assert_equal(h.sends[7].lease_id, "req-1#1", "same lease id on every retry")
  assert_equal(h.sends[7].claim_id, "claim-1", "claim fence kept")
  assert_equal(#h.timers, 1, "retries reuse the running drain, no new timers")
  assert_equal(h.task_count(), 0, "drain exits when the queue is empty")

  for index = 2, 7 do
    local gap = h.sends[index].at - h.sends[index - 1].at
    local base = math.min(2, 0.25 * 2 ^ (index - 2))
    -- An entry is due up to 10 ms early (the drain's minimum wait).
    assert_true(gap >= base * 0.5 - 0.011 and gap <= base * 1.5 + 0.012,
      "backoff " .. index .. " within jitter of " .. base .. ": " .. gap)
  end
end

-- Blocker (found in a kill-fault failover rig run): retries due within the same
-- millisecond made the drain re-arm a sub-millisecond native timer forever,
-- so worker 0 (the background coordinator) stopped and every route got 503.
-- With an open breaker and many entries the worker must keep yielding.
do
  local h = new_harness({ open_until = 1004 })
  for index = 1, 300 do
    h.queue.enqueue(h.entry({ lease_id = "open-" .. index }))
  end
  h.run()
  assert_equal(#h.sends, 300, "every entry released once the breaker closes")
  assert_equal(h.recorded.queue.released, 300, "released metric")
  for _, send in ipairs(h.sends) do
    assert_true(send.at >= 1004, "no send while the breaker is open")
  end
end

-- Same with a fast failing transport (no breaker): no spin either.
do
  local h = new_harness({
    behavior = function(count)
      if count <= 400 then return rejected() end
      return { released = true }
    end,
  })
  for index = 1, 50 do
    h.queue.enqueue(h.entry({ lease_id = "fast-" .. index }))
  end
  h.run()
  assert_equal(h.recorded.queue.released, 50, "all released after the outage")
end

-- Ambiguous outcome, then OK: exactly one more send (release is idempotent).
do
  local h = new_harness({
    behavior = function(count)
      if count == 1 then
        return { released = false, error = "timeout",
          error_kind = "shard_unavailable", outcome = "ambiguous" }
      end
      return { released = true, inflight = 1, queue_size = 0 }
    end,
  })
  h.queue.enqueue(h.entry())
  h.run()
  assert_equal(#h.sends, 2, "ambiguous release is replayed exactly once")
  assert_equal(h.recorded.queue.released, 1, "released after replay")
end

-- Finding 7: a standalone route is retried like a Cluster one. Timeout
-- (ambiguous), then a plain error, then OK: every retry reaches the backend's
-- Redis release again, with the same lease id and claim fence.
do
  local standalone = { redis_mode = "standalone", fail_policy = "fail_open" }
  local h = new_harness({
    behavior = function(count)
      if count == 1 then
        return { released = false, error = "timeout",
          error_kind = "timeout", outcome = "ambiguous" }
      end
      if count == 2 then
        return { released = false, error = "connection refused",
          error_kind = "connection", outcome = "rejected" }
      end
      return { released = true, inflight = 0, queue_size = 0 }
    end,
  })
  local released_result
  h.queue.enqueue(h.entry({
    conf = standalone,
    on_released = function(result) released_result = result end,
  }))
  h.run()
  assert_equal(#h.sends, 3, "standalone release is retried until Redis answers")
  assert_equal(h.sends[3].lease_id, "req-1#1", "same lease id on every retry")
  assert_equal(h.sends[3].claim_id, "claim-1", "claim fence kept")
  assert_equal(h.recorded.queue.retry, 2, "retry metric per failed send")
  assert_equal(h.recorded.queue.released, 1, "released after the retries")
  assert_equal(next(h.recorded.abandoned), nil, "standalone release not dropped")
  assert_true(released_result and released_result.released, "completion fired")
  assert_equal(#h.breaker.failures, 2, "failures feed the breaker")
end

-- Review finding 10: model Redis. The first release commits its ZREM but the
-- reply is lost (timeout). The replay finds nothing (removed=0) and stops
-- there. (A re-admission meanwhile uses another lease member:
-- tests/release_identity_contract.lua T2.)
do
  local leases = { amb = true }
  local h
  h = new_harness({
    behavior = function(count, lease_id)
      if count == 1 then
        leases[lease_id] = nil -- committed in Redis
        return { released = false, error = "timeout",
          error_kind = "shard_unavailable", outcome = "ambiguous" }
      end
      local removed = leases[lease_id] and 1 or 0
      leases[lease_id] = nil
      if removed == 1 then return { released = true } end
      return { released = false, num_granted = 0 }
    end,
  })
  h.queue.enqueue(h.entry({ lease_id = "amb" }))
  h.run()
  assert_equal(#h.sends, 2, "one replay after the ambiguous reply")
  assert_equal(h.recorded.queue.not_found, 1, "replay sees removed=0")
  assert_equal(h.recorded.queue.released, nil, "no double count")
  assert_equal(next(h.recorded.abandoned), nil, "not abandoned")
end

-- removed=0 (lease already gone) is terminal: no retry.
do
  local h = new_harness({
    behavior = function() return { released = false, num_granted = 0 } end,
  })
  h.queue.enqueue(h.entry())
  h.run()
  assert_equal(#h.sends, 1, "not-found release is not retried")
  assert_equal(h.recorded.queue.not_found, 1, "not_found metric")
  assert_equal(h.breaker.successes, 1, "a definite reply is a breaker success")
end

-- Breaker open: no send while open, retried after half-open, never dropped.
do
  local h = new_harness({ open_until = 1005 })
  h.queue.enqueue(h.entry())
  h.run()
  assert_equal(#h.sends, 1, "released once the breaker allows a probe")
  assert_true(h.sends[1].at >= 1005, "no send while the breaker is open")
  assert_true(h.breaker.acquires > 1, "waited through the open interval")
  assert_equal(h.recorded.queue.released, 1, "released through the probe")
  assert_equal(next(h.recorded.abandoned), nil, "breaker wait never drops")
end

-- Past give_up_at the slot is freed by Redis TTL: drop with a metric.
do
  local h = new_harness({ behavior = function() return rejected() end })
  local give_up_at = h.cached() + 3
  h.queue.enqueue(h.entry({ give_up_at = give_up_at }))
  h.run()
  assert_true(#h.sends >= 2, "retried until give_up_at")
  for _, send in ipairs(h.sends) do
    assert_true(send.at < give_up_at, "never sends after give_up_at")
  end
  assert_equal(h.recorded.abandoned.expired, 1, "release_abandoned metric")
  assert_equal(h.queue.size(), 0, "abandoned entry leaves the queue")
end

-- An entry already past give_up_at is never sent.
do
  local h = new_harness()
  h.queue.enqueue(h.entry({ give_up_at = h.cached() - 1 }))
  h.run()
  assert_equal(#h.sends, 0, "expired entry is not sent")
  assert_equal(h.recorded.abandoned.expired, 1, "expired entry abandoned")
end

-- A timer is created only when the queue is idle.
do
  local h = new_harness()
  h.queue.enqueue(h.entry({ lease_id = "a" }))
  h.queue.enqueue(h.entry({ lease_id = "b" }))
  assert_equal(#h.timers, 1, "second enqueue reuses the pending drain")
  h.run()
  assert_equal(#h.sends, 2, "both released by one drain")
end

-- A new entry is not held behind a waiting retry, and needs no new timer.
do
  local h = new_harness({
    behavior = function(count)
      if count == 1 then return rejected() end
      return { released = true }
    end,
  })
  h.queue.enqueue(h.entry({ lease_id = "slow" }))
  h.run(h.clock.now + 0.01)
  assert_equal(#h.sends, 1, "first attempt failed")
  local enqueued_at = h.cached()
  h.queue.enqueue(h.entry({ lease_id = "fresh" }))
  assert_equal(#h.timers, 1, "the waiting drain is woken, not re-armed")
  h.run(h.clock.now + 0.05)
  assert_equal(#h.sends, 2, "fresh entry sent before the retry is due")
  assert_equal(h.sends[2].lease_id, "fresh", "fresh entry first")
  assert_true(h.sends[2].at - enqueued_at < 0.02, "sent promptly")
  h.run()
end

-- Overflow drops the oldest entry with a metric.
do
  local h = new_harness()
  local max_entries = h.queue.MAX_ENTRIES
  assert_equal(max_entries, 10000, "bounded queue size")
  for index = 1, max_entries + 1 do
    h.queue.enqueue(h.entry({ lease_id = "r" .. index }))
  end
  assert_equal(h.queue.size(), max_entries, "queue stays bounded")
  assert_equal(h.recorded.abandoned.overflow, 1, "overflow metric")
  h.run()
  assert_equal(h.sends[1].lease_id, "r2", "oldest entry was dropped")
end

-- Review finding 9: entries enqueued while a batch is in flight count
-- against the cap. Overflow drops the oldest entry, here the one in
-- flight: its send completes, it is not retried, and no later entry is
-- dropped in its place.
do
  local h
  local filled = false
  h = new_harness({
    behavior = function(count, lease_id)
      if lease_id == "old" and not filled then
        filled = true
        for index = 1, h.queue.MAX_ENTRIES do
          h.queue.enqueue(h.entry({ lease_id = "new-" .. index }))
        end
        assert_true(h.queue.size() <= h.queue.MAX_ENTRIES,
          "cap holds while a batch is in flight: " .. h.queue.size())
        return rejected()
      end
      return { released = true }
    end,
  })
  h.queue.enqueue(h.entry({ lease_id = "old" }))
  h.run()
  assert_equal(h.recorded.abandoned.overflow, 1, "one entry dropped")
  local old_sends, first_new_sent = 0, false
  for _, send in ipairs(h.sends) do
    if send.lease_id == "old" then old_sends = old_sends + 1 end
    if send.lease_id == "new-1" then first_new_sent = true end
  end
  assert_equal(old_sends, 1, "the dropped in-flight entry is not retried")
  assert_true(first_new_sent, "no queued entry dropped in its place")
  assert_equal(h.recorded.queue.released, h.queue.MAX_ENTRIES,
    "every kept entry released")
end

-- Overflow while a batch is being sent: a dropped entry that the batch
-- selected but has not sent yet is not sent; the cap holds.
do
  local h
  local overflowed = false
  h = new_harness({
    behavior = function()
      if not overflowed then
        overflowed = true
        for index = 1, 40 do
          h.queue.enqueue(h.entry({ lease_id = "over-" .. index }))
        end
      end
      return { released = true }
    end,
  })
  for index = 1, h.queue.MAX_ENTRIES do
    h.queue.enqueue(h.entry({ lease_id = "fill-" .. index }))
  end
  h.run()
  local sent = {}
  for _, send in ipairs(h.sends) do sent[send.lease_id] = true end
  assert_equal(h.recorded.abandoned.overflow, 40, "overflow still bounded")
  for index = 2, 40 do
    assert_true(not sent["fill-" .. index], "dropped entry not sent: " .. index)
  end
  assert_equal(h.queue.size(), 0, "queue drained")
end

-- Review finding 3: an initial timer failure is reported, not hidden; the
-- entry is not stranded in a queue that has no drain.
do
  local h = new_harness({ timer_fails = function() return true end })
  local ok, err = h.queue.enqueue(h.entry())
  assert_equal(ok, nil, "enqueue reports the timer failure")
  assert_true(err ~= nil, "error message")
  assert_equal(h.queue.size(), 0, "no stranded entry")
  assert_equal(h.recorded.abandoned.timer, 1, "release_abandoned{reason=timer}")
end

-- Review finding 3: once the drain runs, later timer failures cannot strand
-- retries (no successor timer is needed) and no superseded timers pile up.
do
  local h = new_harness({
    timer_fails = function(index) return index > 1 end,
    behavior = function(count)
      if count <= 4 then return rejected() end
      return { released = true }
    end,
  })
  h.queue.enqueue(h.entry({ lease_id = "a" }))
  h.run(h.clock.now + 0.01)
  for index = 1, 20 do
    local ok = h.queue.enqueue(h.entry({ lease_id = "more-" .. index }))
    assert_true(ok, "enqueue into a running drain needs no timer")
  end
  h.run()
  assert_equal(#h.timers, 1, "one timer for the whole outage")
  assert_equal(h.recorded.queue.released, 21, "every entry released")
end

-- Review finding 3: worker exit while the drain waits for a retry: each
-- entry gets one last attempt, then counts as shutdown.
do
  local h = new_harness({ behavior = function() return rejected() end })
  h.queue.enqueue(h.entry({ lease_id = "x" }))
  h.queue.enqueue(h.entry({ lease_id = "y" }))
  h.run(h.clock.now + 0.01)
  local before = #h.sends
  h.set_exiting(true)
  h.run(h.clock.now + 5)
  assert_equal(#h.sends, before + 2, "one last attempt per entry")
  assert_equal(h.recorded.abandoned.shutdown, 2, "then abandoned as shutdown")
  assert_equal(h.queue.size(), 0, "queue empty after exit")
  assert_equal(h.task_count(), 0, "drain stopped")
end

-- A premature (never started) drain timer still makes the last attempt.
do
  local h = new_harness()
  h.set_exiting(true)
  h.queue.enqueue(h.entry({ lease_id = "p" }))
  h.run()
  assert_equal(#h.sends, 1, "premature timer makes the last attempt")
  assert_equal(h.recorded.queue.released, 1, "released on the way out")
end

-- Review finding 3 (reload race): final_attempt() detaches the queue and
-- yields on Redis I/O; a request finishing meanwhile enqueues into the
-- replacement queue while the drain still counts as running. That entry
-- must get its last attempt too, not be stranded with no drain.
for _, premature in ipairs({ false, true }) do
  local h
  local late_enqueued = false
  local exiting = false
  h = new_harness({
    send_latency = 0.005,
    behavior = function(_, lease_id)
      if not exiting then return rejected() end
      if lease_id == "exit-1" and not late_enqueued then
        late_enqueued = true
        assert_true(h.queue.enqueue(h.entry({ lease_id = "late" })),
          "late enqueue accepted")
      end
      return { released = true }
    end,
  })
  if premature then
    exiting = true
    h.set_exiting(true)
  end
  h.queue.enqueue(h.entry({ lease_id = "exit-1" }))
  if not premature then
    -- First attempt fails; the drain waits for the retry, then sees exit.
    h.run(h.clock.now + 0.05)
    exiting = true
    h.set_exiting(true)
  end
  h.run(h.clock.now + 5)
  local sent = {}
  for _, send in ipairs(h.sends) do sent[send.lease_id] = true end
  assert_true(late_enqueued, "late enqueue happened during the final attempt")
  assert_true(sent.late, "entry enqueued during the final attempt is sent"
    .. (premature and " (premature)" or ""))
  assert_equal(h.queue.size(), 0, "nothing stranded after exit")
end

-- The drain loop always yields at least MIN_WAIT, even when float rounding
-- puts an entry exactly at now() + MIN_WAIT (not due, delay just below
-- MIN_WAIT): review finding: worker spin at now() = 1024.
do
  local h = new_harness()
  local now_value = 1024
  local deadline = now_value + 0.01
  local wait = h.queue._next_wait(deadline, now_value)
  assert_true(deadline - now_value < 0.01, "precondition: float delay below MIN_WAIT")
  assert_true(wait >= 0.01, "never waits less than MIN_WAIT: " .. wait)
  assert_equal(h.queue._next_wait(now_value - 5, now_value), 0.01, "overdue -> MIN_WAIT")
  assert_equal(h.queue._next_wait(now_value + 0.5, now_value), 0.5, "normal delay kept")
end

io.stdout:write("release_queue_contract: PASS\n")
