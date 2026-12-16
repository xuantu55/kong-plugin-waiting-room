-- Storage integration driver (runs under the `resty` CLI in the Kong image).
--
-- Loads ONLY `kong.plugins.waiting-room.storage_redis_v7` (whatever it loads
-- underneath is its own business: the suite must not depend on the Redis
-- Cluster client) and drives it against a real Redis Cluster (spec.lane
-- "cluster", default) or one standalone Redis (spec.lane "standalone").
--
--   resty ... /it/lua/driver.lua /out/cases/<case>/spec.json
--
-- Output (in spec.out_dir):
--   events.ndjson   one line per storage call (op, queue, times, class, result)
--   asserts.ndjson  one line per in-driver assertion {name, ok, detail}
--   result.json     case facts for the host verifier (windows, metrics)
-- Host coordination: ctl/<n>-<action>.req -> host answers ctl/<n>-<action>.ack

local cjson = require "cjson.safe"
local storage = require "kong.plugins.waiting-room.storage_redis_v7"

local spawn = ngx.thread.spawn
local wait = ngx.thread.wait
local sleep = ngx.sleep
local fmt = string.format

local function read_file(path)
  local fh = assert(io.open(path, "rb"))
  local data = fh:read("*a")
  fh:close()
  return data
end

local spec = assert(cjson.decode(read_file(arg[1])), "bad spec")
local PASSWORD = (read_file(spec.secret_file):gsub("%s+$", ""))
local P = spec.params
local RULES = spec.classes
local OUT = spec.out_dir
local CTL = spec.ctl_dir

local function now()
  ngx.update_time()
  return ngx.now()
end

local T_START = now()

------------------------------------------------------------------------------
-- output
local events_fh = assert(io.open(OUT .. "/events.ndjson", "w"))
events_fh:setvbuf("full")
local asserts_fh = assert(io.open(OUT .. "/asserts.ndjson", "w"))
asserts_fh:setvbuf("line")
local result = { case = spec.case, t_start = T_START, facts = {} }
local failed_asserts = 0

local function log(msg)
  io.stdout:write(fmt("[driver %.3f] %s\n", now() - T_START, msg))
  io.stdout:flush()
end

local function check(name, ok, detail)
  ok = ok and true or false
  if not ok then failed_asserts = failed_asserts + 1 end
  asserts_fh:write(cjson.encode({ name = name, ok = ok,
    detail = detail ~= nil and detail or cjson.null, t = now() }), "\n")
  if not ok then log("ASSERT FAILED " .. name .. " " .. tostring(cjson.encode(detail))) end
  return ok
end

local function fact(name, value)
  result.facts[name] = value
end

------------------------------------------------------------------------------
-- error classes (table comes from rig/integration/lib/errclass.py)
local function classify(err, kind, crashed)
  if crashed then return "crash" end
  if err == nil and kind == nil then return "ok" end
  err = err == nil and "" or tostring(err)
  kind = kind == nil and "" or tostring(kind)
  for _, r in ipairs(RULES) do
    local subject = r.field == "kind" and kind or err
    if subject ~= "" then
      local hit = false
      if r.match == "exact" then hit = subject == r.value
      elseif r.match == "prefix" then hit = subject:sub(1, #r.value) == r.value
      elseif r.match == "tried" then hit = subject:find("^tried %d+ times: ") ~= nil
      elseif r.match == "wr_any" then hit = subject:find("WR_V7_[%u_]+") ~= nil
      elseif r.match == "wr_code" then
        for tok in subject:gmatch("WR_V7_[%u_]+") do
          if tok == r.value then hit = true end
        end
      else error("unknown class rule match " .. tostring(r.match)) end
      if hit then return r.class end
    end
  end
  return "other"
end

------------------------------------------------------------------------------
-- host requests
local req_seq = 0
local function host_wait(action, args)
  req_seq = req_seq + 1
  events_fh:flush()
  local base = fmt("%s/%03d-%s", CTL, req_seq, action)
  local fh = assert(io.open(base .. ".tmp", "w"))
  fh:write(cjson.encode({ action = action, args = args or {}, t = now() }))
  fh:close()
  assert(os.rename(base .. ".tmp", base .. ".req"))
  local deadline = now() + 600
  while now() < deadline do
    local ah = io.open(base .. ".ack", "rb")
    if ah then
      local data = ah:read("*a")
      ah:close()
      local decoded = cjson.decode(data)
      if decoded then
        return true, decoded
      end
    end
    sleep(0.05)
  end
  return false, "host did not answer " .. action
end

local function host(action, args)
  local ok, decoded = host_wait(action, args)
  if not ok then error(decoded) end
  -- one place for every fault/admin action: an error ack fails the case
  if decoded.error then
    check("host_" .. action .. "_succeeded", false, decoded.error)
    error("host action " .. action .. " failed: " .. tostring(decoded.error), 0)
  end
  return decoded
end

------------------------------------------------------------------------------
-- storage objects and calls
local id_seq = 0
local function newid(prefix)
  id_seq = id_seq + 1
  return fmt("%s-%d", prefix or "r", id_seq)
end

local STANDALONE = spec.lane == "standalone"

-- Build nested config.redis (cluster lane = seeds, standalone = host/port).
local function redis_section(list)
  local redis = {
    mode = STANDALONE and "standalone" or "cluster",
    password = PASSWORD,
    timeout = spec.redis_timeout,
  }
  if STANDALONE then
    redis.host = list[1].host
    redis.port = list[1].port
    return redis
  end
  local nodes = {}
  for i, s in ipairs(list) do nodes[i] = { ip = s.host, port = s.port } end
  redis.cluster_nodes = nodes
  return redis
end

local function make_conf(over)
  local c = {
    strategy = "redis",
    wait_mode = "polling",
    fail_policy = "fail_closed",
    redis = redis_section(STANDALONE and { spec.redis } or spec.seeds),
    limit = 2,
    lease_ttl = spec.lease_ttl,
    queue_max_size = 1000,
    queue_timeout = 120,
    polling_idle_timeout = 210,
    fifo_mode = "strict",
    unique_by = "header",
    header_name = "X-Client-ID",
    enable_adaptive_eta = true,
  }
  -- A nested `redis` override is merged key by key into the lane section
  -- (copying the table first would drop the lane's connection defaults).
  for k, v in pairs(over or {}) do
    if k ~= "redis" then c[k] = v end
  end
  if type((over or {}).redis) == "table" then
    for k, v in pairs(over.redis) do c.redis[k] = v end
  end
  return c
end

local function new_adapter(rk, over)
  local ok, a, err = pcall(storage.new, rk, make_conf(over))
  if not ok then return nil, "crash: " .. tostring(a), true end
  return a, err
end

local SUMMARY_FIELDS = {
  "admitted", "enqueued", "already_queued", "rejected", "granted",
  "position", "released", "statuses", "not_found", "expired",
  "stale_generation", "claim_pending", "inflight", "queue_size",
  "queue_score", "removed", "redis_now",
}

local max_call = { d = 0 }
local last_ok = {} -- rk -> START time of the latest successful call
-- Newest Redis time seen in any reply: the default renewal cap is this +
-- 2 * ttl, as lease_renewal caps at the lease's last confirmed Redis time.
local redis_seen

-- Every storage call goes through here: timing, crash capture, class, log.
local function call(op, q, ids, fn, ...)
  local t0 = now()
  local ok, r1, r2, r3 = pcall(fn, ...)
  local t1 = now()
  local res, err, kind, crashed
  if not ok then
    crashed = true
    err = tostring(r1)
    res = {}
  else
    res = r1
    if type(res) == "table" then
      err = res.error
      kind = res.error_kind
      local seen = tonumber(res.redis_now)
      if seen and (not redis_seen or seen > redis_seen) then redis_seen = seen end
    elseif op == "eta" then
      res = { avg = r1, count = r2, age = r3 }
    elseif res == nil then
      err = r2
      res = {}
    end
  end
  local cls = classify(err, kind, crashed)
  local ev = { op = op, rk = q.rk, t0 = t0, t1 = t1, cls = cls,
    err = err ~= nil and tostring(err) or nil, kind = kind }
  for k, v in pairs(ids or {}) do ev[k] = v end
  local r = {}
  for _, f in ipairs(SUMMARY_FIELDS) do
    if res[f] ~= nil then r[f] = res[f] end
  end
  -- queue scores are logged as exact decimal strings (CJSON would print a
  -- number with 14 significant digits)
  local qsv = r.queue_score
  if type(qsv) == "number" then
    r.queue_score = qsv == math.floor(qsv) and fmt("%.0f", qsv) or fmt("%.17g", qsv)
  elseif qsv ~= nil then
    r.queue_score = tostring(qsv)
  end
  if op == "eta" then r.avg = res.avg; r.count = res.count end
  ev.r = r
  events_fh:write(cjson.encode(ev), "\n")
  if cls == "ok" then last_ok[q.rk] = t0 end
  if t1 - t0 > max_call.d then
    max_call = { d = t1 - t0, op = op, rk = q.rk, cls = cls }
  end
  return res, cls, ev
end

local function qs_string(score)
  if score == nil then return nil end
  return fmt("%.0f", tonumber(score))
end

local A = {}
function A.admit(a, q, cid, lid)
  return call("admit", q, { cid = cid, lid = lid },
    a.try_admit_or_enqueue, a, cid, lid, spec.lease_ttl, "header", nil)
end
function A.poll(a, q, cid, lid, qs, claim)
  return call("poll", q, { cid = cid, lid = lid, qs = qs, claim = claim },
    a.polling_check_and_claim, a, cid, lid, spec.lease_ttl, nil, false,
    now() + 600, qs, { claim_id = claim })
end
function A.release(a, q, lid, claim, lifetime)
  return call("release", q, { lid = lid, claim = claim },
    a.release_slot_only, a, lid, lifetime, claim)
end
-- cap: Redis epoch the renewal may not write past (default: newest Redis
-- time seen + 2 * ttl). r.statuses[1]: 1 live after the call, 0 missing.
function A.renew(a, q, lid, claim, ttl, cap)
  ttl = ttl or spec.lease_ttl
  cap = cap or ((redis_seen or now()) + 2 * ttl)
  return call("renew", q, { lid = lid, claim = claim },
    a.renew_leases_capped, a, { lid }, ttl, claim and { claim } or nil,
    { cap })
end
function A.state(a, q)
  return call("state", q, {}, a.get_detailed_state, a)
end
function A.remove(a, q, cid)
  return call("remove", q, { cid = cid }, a.remove_from_queue, a, cid)
end
function A.eta(a, q, max_age, cache_ttl)
  return call("eta", q, {}, a.get_shared_eta_sample, a, max_age, cache_ttl)
end

local function probe(q, clients, leases)
  return host("probe", { rk = q.rk, clients = clients or {}, leases = leases or {} })
end

local function same_list(a, b)
  if #a ~= #b then return false end
  for i = 1, #a do if a[i] ~= b[i] then return false end end
  return true
end

-- Repeat the same call (same ids) until it returns without error.
local function until_ok(max_s, fn, ...)
  local deadline = now() + max_s
  local res, cls, attempts = nil, nil, 0
  repeat
    attempts = attempts + 1
    res, cls = fn(...)
    if cls == "ok" then return res, cls, attempts end
    sleep(0.2)
  until now() > deadline
  return res, cls, attempts
end

------------------------------------------------------------------------------
-- load loops (failover, reshard, flush, ...)
local POLL_INTERVAL = 0.1
local ERR_BACKOFF = 0.1

local function user_flow(ctx, a, q, uid)
  local n = 0
  while not ctx.stop do
    n = n + 1
    local cid = fmt("%s-u%d-f%d", q.short, uid, n)
    local lease, claim
    -- Lease ids as the plugin makes them: one per admission attempt,
    -- <request id>#<n>, all for one "request" (this flow).
    local grant = 0
    local function grant_id()
      grant = grant + 1
      return fmt("%s#%d", cid, grant)
    end
    while not ctx.stop and not lease do
      local lid = grant_id()
      local r, cls = A.admit(a, q, cid, lid)
      if cls ~= "ok" then
        sleep(ERR_BACKOFF)
      elseif r.admitted then
        lease = lid
      elseif r.rejected then
        sleep(0.2)
      elseif r.enqueued or r.already_queued then
        local qs = qs_string(r.queue_score)
        claim = cid .. "-" .. qs
        while not ctx.stop do
          sleep(POLL_INTERVAL)
          local plid = grant_id()
          local p, pcls = A.poll(a, q, cid, plid, qs, claim)
          if pcls ~= "ok" then
            sleep(ERR_BACKOFF)
          elseif p.granted then
            lease = plid
            break
          elseif p.not_found or p.expired or p.stale_generation then
            claim = nil
            break
          end
        end
      else
        sleep(ERR_BACKOFF)
      end
    end
    if lease then
      sleep(0.05 + math.random() * 0.15)
      A.renew(a, q, lease, claim)
      sleep(0.05 + math.random() * 0.15)
      for _ = 1, 5 do
        local _, rcls = A.release(a, q, lease, claim)
        if rcls == "ok" then break end
        sleep(ERR_BACKOFF)
      end
    end
  end
end

local function start_loops(queues, adapters, users)
  local ctx = { stop = false, threads = {}, t0 = now() }
  for qi, q in ipairs(queues) do
    for u = 1, (type(users) == "table" and users[qi] or users) do
      ctx.threads[#ctx.threads + 1] = spawn(user_flow, ctx, adapters[qi], q, u)
    end
  end
  return ctx
end

local function stop_loops(ctx)
  ctx.stop = true
  for _, t in ipairs(ctx.threads) do
    local ok, err = wait(t)
    if not ok then check("loop_thread_no_error", false, tostring(err)) end
  end
  -- the host requires Redis samples of every queue inside this window
  fact("load_window", { ctx.t0, now() })
end

local function count_classes(since, upto, rks)
  -- re-read our own events (flushed): calls that started and ended in the window
  events_fh:flush()
  local counts = {}
  local fh = io.open(OUT .. "/events.ndjson", "rb")
  for line in fh:lines() do
    local ev = cjson.decode(line)
    if ev and ev.t0 >= since and (not upto or ev.t1 <= upto)
        and (not rks or rks[ev.rk]) then
      counts[ev.cls] = (counts[ev.cls] or 0) + 1
    end
  end
  fh:close()
  return counts
end

local function adapters_for(queues, over)
  local out = {}
  for i, q in ipairs(queues) do
    local a, err = new_adapter(q.rk, over)
    assert(a, "storage.new failed: " .. tostring(err))
    out[i] = a
  end
  return out
end

------------------------------------------------------------------------------
-- cases
local Q = spec.queues
for i, q in ipairs(Q) do q.short = fmt("q%d", i) end
local CASES = {}

function CASES.lifecycle()
  local q = Q[1]
  local a = assert(new_adapter(q.rk, { limit = 3 }))
  local leases, qs, claims = {}, {}, {}
  local admitted_now
  for i = 1, 3 do
    local r, cls = A.admit(a, q, "c" .. i, "L" .. i)
    check("admit_c" .. i .. "_granted", cls == "ok" and r.admitted, r)
    leases[i] = "L" .. i
    admitted_now = r.redis_now
  end
  local clients = {}
  for i = 4, 8 do
    local r, cls = A.admit(a, q, "c" .. i, "L" .. i)
    check("admit_c" .. i .. "_queued_position_" .. (i - 3),
      cls == "ok" and r.enqueued and r.position == i - 3, r)
    qs[i] = qs_string(r.queue_score)
    claims[i] = "claim-c" .. i
    clients[#clients + 1] = "c" .. i
  end
  local pr = probe(q, clients, { "L1", "L2", "L3" })
  check("redis_queue_is_fifo_c4_to_c8", same_list(pr.queue or {}, clients), pr)
  check("redis_leases_are_3", pr.live == 3, pr)
  for i = 4, 8 do
    local r, cls = A.poll(a, q, "c" .. i, newid("P"), qs[i], claims[i])
    check("poll_c" .. i .. "_keeps_position", cls == "ok" and not r.granted
      and r.position == i - 3, r)
  end
  local r, cls = A.release(a, q, "L1")
  check("release_L1", cls == "ok" and r.released, r)
  r, cls = A.poll(a, q, "c5", newid("P"), qs[5], claims[5])
  check("fifo_c5_not_before_head", cls == "ok" and not r.granted
    and r.position == 2, r)
  local p4 = newid("P")
  r, cls = A.poll(a, q, "c4", p4, qs[4], claims[4])
  check("fifo_head_c4_granted", cls == "ok" and r.granted, r)
  r, cls = A.poll(a, q, "c5", newid("P"), qs[5], claims[5])
  check("poll_c5_position_lowered_to_1", cls == "ok" and not r.granted
    and r.position == 1, r)
  -- renew extends the lease (the cap allows the full 600 s)
  r, cls = A.renew(a, q, "L2", nil, 600, admitted_now and admitted_now + 1200)
  check("renew_L2_extends", cls == "ok" and r.statuses and r.statuses[1] == 1
    and r.redis_now and admitted_now and r.redis_now >= admitted_now, r)
  -- release twice is harmless
  r, cls = A.release(a, q, "L2")
  check("release_L2_first", cls == "ok" and r.released, r)
  r, cls = A.release(a, q, "L2")
  check("release_L2_twice_harmless", cls == "ok" and not r.released, r)
  -- a late renewal never revives a released lease (ZADD XX): otherwise the
  -- slot stays taken and c5 below is not granted
  r, cls = A.renew(a, q, "L2", nil, 600)
  check("renew_released_L2_not_revived", cls == "ok" and r.statuses
    and r.statuses[1] == 0, r)
  local p5 = newid("P")
  r, cls = A.poll(a, q, "c5", p5, qs[5], claims[5])
  check("poll_c5_granted_after_release", cls == "ok" and r.granted, r)
  -- ETA: a release with a lifetime feeds the shared ETA sample
  r, cls = A.release(a, q, "L3", nil, 2.5)
  check("release_L3_with_lifetime", cls == "ok" and r.released, r)
  local p6 = newid("P")
  r, cls = A.poll(a, q, "c6", p6, qs[6], claims[6])
  check("poll_c6_granted", cls == "ok" and r.granted, r)
  r, cls = A.eta(a, q, 60, 0)
  check("eta_inline_sample", cls == "ok" and type(r.avg) == "number"
    and r.avg > 0 and (r.count or 0) >= 1, r)
  local b = assert(new_adapter(q.rk, { limit = 3 }))
  r, cls = A.eta(b, q, 60, 0)
  check("eta_direct_read_sample", cls == "ok" and type(r.avg) == "number"
    and math.abs(r.avg - 2.5) < 0.01, r)
  r, cls = A.state(a, q)
  check("state_inflight_3_queue_2", cls == "ok" and r.inflight == 3
    and r.queue_size == 2, r)
  -- cleanup
  for _, x in ipairs({ { p4, claims[4] }, { p5, claims[5] }, { p6, claims[6] } }) do
    r, cls = A.release(a, q, x[1], x[2])
    check("release_" .. x[1], cls == "ok" and r.released, r)
  end
  for _, c in ipairs({ "c7", "c8" }) do
    r, cls = A.remove(a, q, c)
    check("remove_" .. c, cls == "ok" and r.removed == 1, r)
  end
  r, cls = A.state(a, q)
  check("state_empty_at_end", cls == "ok" and r.inflight == 0
    and r.queue_size == 0, r)
  pr = probe(q, {}, {})
  check("redis_empty_at_end", pr.live == 0 and pr.total_leases == 0
    and pr.queue_len == 0, pr)

  -- Grant ids: two admissions of one request are
  -- two leases; a late release of grant 1 leaves grant 2; a renewal never
  -- writes past its cap.
  r, cls = A.admit(a, q, "g-client-1", "req-g#1")
  check("grant_1_admitted", cls == "ok" and r.admitted, r)
  r, cls = A.admit(a, q, "g-client-2", "req-g#2")
  check("grant_2_admitted", cls == "ok" and r.admitted, r)
  pr = probe(q, {}, { "req-g#1", "req-g#2" })
  check("grant_ids_are_two_leases", pr.live == 2 and #(pr.leases or {}) == 2, pr)
  r, cls = A.release(a, q, "req-g#1")
  check("grant_1_released", cls == "ok" and r.released, r)
  r, cls = A.release(a, q, "req-g#1")
  check("late_grant_1_release_removes_nothing", cls == "ok" and not r.released, r)
  pr = probe(q, {}, { "req-g#2" })
  check("grant_2_survives_grant_1_release", pr.live == 1
    and (pr.leases or {})[1] == "req-g#2", pr)
  r, cls = A.release(a, q, "req-g#2")
  check("grant_2_released", cls == "ok" and r.released, r)
  -- A 1 s lease renewed for 600 s with a cap 3 s after its admission:
  -- extended, then gone at the cap.
  r, cls = call("admit", q, { cid = "g-client-3", lid = "req-g#3" },
    a.try_admit_or_enqueue, a, "g-client-3", "req-g#3", 1, "header", nil)
  check("grant_3_admitted_1s", cls == "ok" and r.admitted and r.redis_now, r)
  local admitted_at = tonumber(r.redis_now)
  r, cls = A.renew(a, q, "req-g#3", nil, 600, admitted_at and admitted_at + 3)
  check("capped_renew_live", cls == "ok" and r.statuses
    and r.statuses[1] == 1, r)
  sleep(1.5)
  pr = probe(q, {}, { "req-g#3" })
  check("capped_renew_extended", pr.live == 1, pr)
  sleep(2.5)
  pr = probe(q, {}, { "req-g#3" })
  check("capped_renew_expires_at_cap", pr.live == 0, pr)
  r, cls = A.release(a, q, "req-g#3")
  check("grant_3_cleanup", cls == "ok", r)
  pr = probe(q, {}, {})
  check("redis_empty_after_grants", pr.live == 0 and pr.total_leases == 0, pr)
end

function CASES.concurrency()
  local q = Q[1]
  local LIMIT = 5
  local over = { limit = LIMIT, fifo_mode = "relaxed" }
  local a = assert(new_adapter(q.rk, over))
  A.state(a, q) -- warm metadata
  local n = P.CONCURRENCY_THREADS
  local start_at = now() + 0.5
  local threads, results = {}, {}
  for i = 1, n do
    threads[i] = spawn(function()
      sleep(math.max(0, start_at - now()))
      local r, cls = A.admit(a, q, "k" .. i, "K" .. i)
      results[i] = { r = r, cls = cls }
    end)
  end
  for i = 1, n do wait(threads[i]) end
  local admitted, enqueued, errors, positions, seen = {}, {}, 0, {}, {}
  local dup = false
  for i = 1, n do
    local x = results[i]
    if x.cls ~= "ok" then errors = errors + 1
    elseif x.r.admitted then admitted[#admitted + 1] = i
    elseif x.r.enqueued then
      enqueued[#enqueued + 1] = { i = i, pos = x.r.position,
        qs = qs_string(x.r.queue_score) }
      if seen[x.r.position] then dup = true end
      seen[x.r.position] = true
    end
  end
  check("concurrent_admit_no_errors", errors == 0, { errors = errors })
  check("concurrent_admit_exactly_limit_leases", #admitted == LIMIT,
    { admitted = #admitted })
  local contiguous = not dup
  for p = 1, n - LIMIT do if not seen[p] then contiguous = false end end
  check("concurrent_positions_unique_1_to_n", contiguous and #enqueued == n - LIMIT,
    { enqueued = #enqueued, duplicate = dup })
  local pr = probe(q, {}, {})
  check("redis_leases_eq_limit", pr.live == LIMIT, pr)
  check("redis_queue_eq_rest", pr.queue_len == n - LIMIT, pr)
  -- concurrent claims after releasing every lease
  for _, i in ipairs(admitted) do
    local r, cls = A.release(a, q, "K" .. i)
    check("release_K" .. i, cls == "ok" and r.released, r)
  end
  table.sort(enqueued, function(x, y) return x.pos < y.pos end)
  local m = math.min(50, #enqueued)
  local granted, pthreads, pres = {}, {}, {}
  start_at = now() + 0.3
  for j = 1, m do
    pthreads[j] = spawn(function()
      sleep(math.max(0, start_at - now()))
      local e = enqueued[j]
      local lid = "G" .. e.i
      local r, cls = A.poll(a, q, "k" .. e.i, lid, e.qs, "claim-k" .. e.i)
      pres[j] = { r = r, cls = cls, lid = lid, claim = "claim-k" .. e.i }
    end)
  end
  for j = 1, m do wait(pthreads[j]) end
  local perr = 0
  for j = 1, m do
    if pres[j].cls ~= "ok" then perr = perr + 1
    elseif pres[j].r.granted then granted[#granted + 1] = pres[j] end
  end
  check("concurrent_poll_no_errors", perr == 0, { errors = perr })
  check("concurrent_poll_exactly_limit_grants", #granted == LIMIT,
    { granted = #granted })
  pr = probe(q, {}, {})
  check("redis_leases_eq_limit_after_claims", pr.live == LIMIT, pr)
  for _, g in ipairs(granted) do A.release(a, q, g.lid, g.claim) end
  fact("admit_threads", n)
end

function CASES.replay()
  local q = Q[1]
  local a = assert(new_adapter(q.rk, { limit = 1 }))
  local r, cls = A.admit(a, q, "A", "LA")
  check("admit_A_granted", cls == "ok" and r.admitted, r)
  r, cls = A.admit(a, q, "A", "LA")
  check("admit_A_replay_same_answer", cls == "ok" and r.admitted, r)
  local pr = probe(q, { "A" }, { "LA" })
  check("redis_one_lease_after_admit_replay", pr.live == 1
    and same_list(pr.leases, { "LA" }), pr)
  local r1, c1 = A.admit(a, q, "B", "LB")
  check("admit_B_queued", c1 == "ok" and r1.enqueued and r1.position == 1, r1)
  local r2, c2 = A.admit(a, q, "B", "LB")
  check("admit_B_replay_same_answer", c2 == "ok" and r2.enqueued
    and r2.position == 1 and r2.queue_score == r1.queue_score, r2)
  local r3, c3 = A.admit(a, q, "B", "LB2")
  check("admit_B_new_request_already_queued", c3 == "ok" and r3.already_queued
    and r3.position == 1 and r3.queue_score == r1.queue_score, r3)
  pr = probe(q, { "A", "B" }, { "LA", "LB", "LB2" })
  check("redis_one_queue_entry", pr.queue_len == 1
    and same_list(pr.queue, { "B" }), pr)
  check("redis_still_one_lease", pr.live == 1, pr)
  local qs = qs_string(r1.queue_score)
  r, cls = A.poll(a, q, "B", "LP", qs, "claim-B")
  check("poll_B_waits", cls == "ok" and not r.granted and r.position == 1, r)
  r, cls = A.poll(a, q, "B", "LP", qs, "claim-B")
  check("poll_B_replay_waits", cls == "ok" and not r.granted and r.position == 1, r)
  r, cls = A.release(a, q, "LA")
  check("release_LA", cls == "ok" and r.released, r)
  r, cls = A.poll(a, q, "B", "LP", qs, "claim-B")
  check("poll_B_granted", cls == "ok" and r.granted, r)
  r, cls = A.poll(a, q, "B", "LP", qs, "claim-B")
  check("poll_B_replay_granted_same_lease", cls == "ok" and r.granted, r)
  r, cls = A.poll(a, q, "B", "LP2", qs, "claim-B")
  check("poll_B_new_request_no_second_lease", cls == "ok" and not r.granted
    and r.claim_pending == true, r)
  pr = probe(q, { "A", "B" }, { "LA", "LP", "LP2" })
  check("redis_one_lease_after_poll_replay", pr.live == 1
    and same_list(pr.leases, { "LP" }) and pr.queue_len == 0, pr)
  r, cls = A.release(a, q, "LP", "claim-B")
  check("release_LP", cls == "ok" and r.released, r)
  r, cls = A.release(a, q, "LP", "claim-B")
  check("release_LP_again_harmless", cls == "ok" and not r.released, r)
  pr = probe(q, {}, {})
  check("redis_empty_at_end", pr.live == 0 and pr.queue_len == 0, pr)
end

function CASES.multi_shard()
  local LIMIT = 2
  local adapters = adapters_for(Q, { limit = LIMIT })
  local held = {}
  for qi, q in ipairs(Q) do
    held[qi] = {}
    for i = 1, qi + 1 do
      local lid = fmt("M%d-%d", qi, i)
      local r, cls = A.admit(adapters[qi], q, fmt("m%d-%d", qi, i), lid)
      if i <= LIMIT then
        check(fmt("%s_admit_%d_granted", q.short, i), cls == "ok" and r.admitted, r)
        held[qi][#held[qi] + 1] = lid
      else
        check(fmt("%s_admit_%d_queued_pos_%d", q.short, i, i - LIMIT),
          cls == "ok" and r.enqueued and r.position == i - LIMIT, r)
      end
    end
  end
  local function check_all(tag, released_q)
    for qi, q in ipairs(Q) do
      local r, cls = A.state(adapters[qi], q)
      local want_inflight = LIMIT - ((qi == released_q) and 1 or 0)
      check(fmt("%s_%s_state", tag, q.short), cls == "ok"
        and r.inflight == want_inflight and r.queue_size == qi + 1 - LIMIT,
        { got = r, want_inflight = want_inflight, want_queue = qi + 1 - LIMIT })
      local pr = probe(q, {}, {})
      check(fmt("%s_%s_redis", tag, q.short), pr.live == want_inflight
        and pr.queue_len == qi + 1 - LIMIT, pr)
    end
  end
  check_all("before", nil)
  local r, cls = A.release(adapters[1], Q[1], held[1][1])
  check("release_one_on_q1", cls == "ok" and r.released, r)
  check_all("after_q1_release", 1)
  local shards = {}
  for _, q in ipairs(Q) do shards[q.primary] = (shards[q.primary] or 0) + 1 end
  fact("queues_per_primary", shards)
end

-- Item 3.1: tunables are soft; only layout, contract, owner kind and owner
-- digest are identity. The meta is first written the way the previous
-- release creates it: legacy capacity_config_digest, no
-- tuning_digest. LAYOUT gives this queue limit 4, the largest used here, so
-- the sampled inflight <= limit invariant holds at every step.
local SEED_OLD_META = [[
  redis.call("HSET", KEYS[1], "layout_version", "7", "contract", "polling-mvp-1",
    "owner_kind", ARGV[1], "owner_digest", ARGV[2],
    "capacity_config_digest", ARGV[3], "queue_remove_seq", "0", "enqueue_seq", "0")
  return 1
]]
local READ_META = [[
  return redis.call("HMGET", KEYS[1], "capacity_config_digest", "tuning_digest",
    "contract")
]]
local SET_CONTRACT = [[
  return redis.call("HSET", KEYS[1], "contract", ARGV[1])
]]

function CASES.config_digest()
  local q = Q[1]
  local a3 = assert(new_adapter(q.rk, { limit = 3 }))
  local function raw(script, args)
    local res, err = a3.transport:eval(script, { a3.meta_key }, args or {},
      { deadline_ms = 2000 })
    return res, err
  end
  local seeded, seed_err = raw(SEED_OLD_META,
    { a3.owner_kind, a3.owner_digest, a3.capacity_config_digest })
  check("old_release_meta_seeded", seeded == 1, seed_err)
  local legacy = a3.capacity_config_digest

  local r, cls = A.admit(a3, q, "d1", "D1")
  check("limit3_admits_d1", cls == "ok" and r.admitted, r)
  r, cls = A.admit(a3, q, "d2", "D2")
  check("limit3_admits_d2", cls == "ok" and r.admitted, r)
  local meta = raw(READ_META) or {}
  check("old_meta_legacy_digest_untouched", meta[1] == legacy, meta)
  check("old_meta_tuning_digest_adopted", meta[2] == a3.tuning_digest, meta)

  -- Lower limit in place: no admits until inflight drains below it.
  local a2 = assert(new_adapter(q.rk, { limit = 2 }))
  r, cls = A.admit(a2, q, "d3", "D3")
  check("limit2_queues_d3_at_inflight_2", cls == "ok" and r.enqueued
    and r.position == 1, r)
  local qs3 = qs_string(r.queue_score)
  r, cls = A.poll(a2, q, "d3", newid("P"), qs3, "claim-d3")
  check("limit2_d3_waits_while_full", cls == "ok" and not r.granted, r)
  r, cls = A.release(a2, q, "D1")
  check("release_D1", cls == "ok" and r.released, r)
  local p3 = newid("P")
  r, cls = A.poll(a2, q, "d3", p3, qs3, "claim-d3")
  check("limit2_grants_d3_after_drain", cls == "ok" and r.granted, r)

  -- Raise limit in place: admits follow the new limit at once.
  local a4 = assert(new_adapter(q.rk, { limit = 4 }))
  r, cls = A.admit(a4, q, "d4", "D4")
  check("limit4_admits_d4", cls == "ok" and r.admitted, r)
  r, cls = A.admit(a4, q, "d5", "D5")
  check("limit4_admits_d5", cls == "ok" and r.admitted, r)
  r, cls = A.admit(a4, q, "d6", "D6")
  check("limit4_queues_d6_at_inflight_4", cls == "ok" and r.enqueued, r)
  local pr = probe(q, { "d6" }, { "D2", p3, "D4", "D5" })
  check("redis_leases_are_4", pr.live == 4, pr)
  -- The earlier config still works and reads the same state (no 503).
  r, cls = A.state(a3, q)
  check("limit3_config_still_works", cls == "ok" and r.inflight == 4, r)
  meta = raw(READ_META) or {}
  check("legacy_digest_never_rewritten", meta[1] == legacy, meta)
  -- a3's state read does not compare tunables; a4 admitted last.
  check("tuning_digest_is_last_writer", meta[2] == a4.tuning_digest, meta)
  -- a3 still holds its preflight cache entry: its hot admission alone must
  -- store its digest (and count the disagreement), not wait for the TTL.
  r, cls = A.admit(a3, q, "d8", "D8")
  check("limit3_queues_d8_at_inflight_4", cls == "ok" and r.enqueued, r)
  meta = raw(READ_META) or {}
  check("cached_caller_hot_admission_writes_tuning_digest",
    meta[2] == a3.tuning_digest, meta)

  -- A hard identity change still fails closed, on every config, and
  -- recovers when the identity is back.
  raw(SET_CONTRACT, { "polling-mvp-0" })
  r, cls = A.admit(a4, q, "d7", "D7")
  check("identity_conflict_admit", cls == "identity_conflict", r)
  r, cls = A.state(a2, q)
  check("identity_conflict_state", cls == "identity_conflict", r)
  raw(SET_CONTRACT, { "polling-mvp-1" })
  r, cls = A.state(a4, q)
  check("identity_restored_state", cls == "ok" and r.inflight == 4, r)

  A.remove(a4, q, "d6")
  A.remove(a4, q, "d8")
  for _, lid in ipairs({ "D2", p3, "D4", "D5" }) do
    r, cls = A.release(a4, q, lid, lid == p3 and "claim-d3" or nil)
    check("release_" .. lid, cls == "ok" and r.released, r)
  end
  pr = probe(q, {}, {})
  check("redis_empty_at_end", pr.live == 0 and pr.queue_len == 0, pr)
end

function CASES.script_flush()
  local adapters = adapters_for(Q, { limit = 2 })
  local a, q = adapters[1], Q[1]
  local function flush() host("flush", {}) end
  -- between calls: one flush before every storage call
  flush()
  local r, cls = A.admit(a, q, "f1", "F1")
  check("after_flush_admit_granted", cls == "ok" and r.admitted, r)
  flush()
  r, cls = A.admit(a, q, "f2", "F2")
  check("after_flush_admit2_granted", cls == "ok" and r.admitted, r)
  flush()
  r, cls = A.admit(a, q, "f3", "F3")
  check("after_flush_admit3_queued", cls == "ok" and r.enqueued, r)
  local qs = qs_string(r.queue_score)
  flush()
  r, cls = A.poll(a, q, "f3", newid("P"), qs, "claim-f3")
  check("after_flush_poll_waits", cls == "ok" and r.position == 1, r)
  flush()
  r, cls = A.renew(a, q, "F1")
  check("after_flush_renew", cls == "ok" and r.statuses
    and r.statuses[1] == 1, r)
  flush()
  r, cls = A.release(a, q, "F1")
  check("after_flush_release", cls == "ok" and r.released, r)
  flush()
  local pf3 = newid("P")
  r, cls = A.poll(a, q, "f3", pf3, qs, "claim-f3")
  check("after_flush_poll_granted", cls == "ok" and r.granted, r)
  flush()
  r, cls = A.state(a, q)
  check("after_flush_state", cls == "ok" and r.inflight == 2, r)
  flush()
  r, cls = A.release(a, q, "F2")
  check("after_flush_release2", cls == "ok" and r.released, r)
  r, cls = A.release(a, q, pf3, "claim-f3")
  check("after_flush_release3", cls == "ok" and r.released, r)
  -- during a running loop
  local ctx = start_loops(Q, adapters, 3)
  sleep(2)
  local t_storm = now()
  local ack = host("flush_storm", { count = 8, interval_s = 1.0 })
  local t_storm_end = now()
  sleep(2)
  stop_loops(ctx)
  check("storm_flushes_acknowledged", ack.flushes == 8, { flushes = ack.flushes })
  local inside = count_classes(t_storm, t_storm_end)
  local all_after = count_classes(t_storm, nil)
  fact("storm_window", { t_storm, t_storm_end })
  fact("storm_flushes", ack.flushes)
  fact("storm_class_counts", inside)
  local bad = 0
  for k, v in pairs(all_after) do if k ~= "ok" then bad = bad + v end end
  check("calls_keep_succeeding_during_flush_storm", bad == 0 and (inside.ok or 0) > 50,
    { inside_storm = inside, from_storm_to_end = all_after })
end

function CASES.reshard()
  -- Q[1] is moved; Q[2], Q[3] live on the other primaries
  local limits = { 4, 2, 2 }
  local adapters = {}
  for i, q in ipairs(Q) do
    adapters[i] = assert(new_adapter(q.rk, { limit = limits[i] }))
    q.limit = limits[i]
  end
  local a, q = adapters[1], Q[1]
  for _, id in ipairs({ "PK1", "PK2" }) do
    local r, cls = A.admit(a, q, "park-" .. id, id)
    check("parked_" .. id .. "_granted", cls == "ok" and r.admitted, r)
  end
  local ctx = start_loops(Q, adapters, { 4, 3, 3 })
  sleep(P.WARMUP_S)
  local ack = host("reshard", { rk = q.rk, hold_migrating_s = 0.5, hold_ask_s = 3 })
  fact("reshard", ack)
  sleep(P.POST_FAULT_S)
  stop_loops(ctx)
  for _, id in ipairs({ "PK1", "PK2" }) do
    local r, cls = A.renew(a, q, id, nil)
    check("parked_" .. id .. "_renew_after_move", cls == "ok" and r.statuses
      and r.statuses[1] == 1, r)
  end
  local pr = probe(q, {}, { "PK1", "PK2" })
  check("parked_leases_survived_move", pr.node == ack.dst_ip
    and #(pr.leases or {}) == 2, pr)
  for _, id in ipairs({ "PK1", "PK2" }) do
    local r, cls = A.release(a, q, id, nil)
    check("parked_" .. id .. "_release_after_move", cls == "ok" and r.released, r)
  end
end

local function has(list, x)
  for _, v in ipairs(list or {}) do if v == x then return true end end
  return false
end

-- WARM_BEGIN
-- Runs the storage op of an ambiguous step on the throwaway queue (wa, wq).
-- A not-granted / not-found reply is fine: only the class "ok" matters.
local function warm_on(name, attempt, wa, wq, deps)
  local A, until_ok, t = deps.A, deps.until_ok, deps.timeout_s
  local wid = fmt("warm-%s-%d", name, attempt)
  local r, c
  if name == "admit_grant" or name == "admit_queue" then
    r, c = until_ok(t, A.admit, wa, wq, "W", wid)
    if c == "ok" then
      if r.admitted then A.release(wa, wq, wid) end
      if r.enqueued then A.remove(wa, wq, "W") end
    end
  elseif name == "poll_claim" then
    r, c = until_ok(t, A.poll, wa, wq, "B", wid, "1", "warm")
    if c == "ok" and r.granted then A.release(wa, wq, wid) end
  elseif name == "release" then
    r, c = until_ok(t, A.release, wa, wq, wid, "warm")
  else
    error("unknown ambiguous step " .. name, 0)
  end
  return c == "ok", r
end
-- WARM_END

-- One ambiguous-reply variant. For every step: a working storage and a warm
-- primary connection, the block (acknowledged by the host), the write (the
-- caller must get an error), the end of the block, then Redis is read BEFORE
-- any retry to prove the first write executed. A step whose write did not
-- execute is retried up to AMBIG_ATTEMPTS times, then the case fails
-- (not_exercised). Only then the same request is replayed.
local function ambiguous_variant(mode, q)
  local a = assert(new_adapter(q.rk, { limit = 1,
    redis = { timeout = P.AMBIG_REDIS_TIMEOUT_MS } }))
  local block = { rk = q.rk, mode = mode, ms = P.AMBIG_BLOCK_MS }
  local tag = mode .. "_"
  local ALL_CLIENTS = { "A", "B" }
  local ALL_LEASES = { "LA1", "LB1", "LB2", "LP1", "LP2" }
  local durations, resume, attempts_used = {}, {}, {}
  local unblocked_at
  local function abort(name)
    fact(tag .. "aborted_after", name)
    fact(tag .. "redis_state_at_abort", probe(q, ALL_CLIENTS, ALL_LEASES))
    fact(tag .. "unblock_to_first_success_s", resume)
    fact(tag .. "blocked_call_durations_s", durations)
    fact(tag .. "attempts", attempts_used)
    error("ABORT_VARIANT", 0)
  end
  local function resumed(name, ok, detail)
    if not check(tag .. name .. "_service_resumes_within_recover_timeout", ok, detail) then
      abort(name)
    end
  end
  -- Warm the same write script the blocked call will use (admit / poll / release)
  -- on a throwaway queue whose slot lives on the same owner; the measured queue
  -- is never touched. The script cache is process-wide, so the blocked call
  -- finds its script loaded on the owner and in this client.
  local warm_a, warm_q
  local function warm_step(name, attempt)
    if not warm_a then
      local ack = host("warm_queue", { rk = q.rk })
      warm_q = { rk = ack.rk, short = "warm" }
      warm_a = assert(new_adapter(ack.rk, { limit = 1,
        redis = { timeout = P.AMBIG_REDIS_TIMEOUT_MS } }))
    end
    local ok, r = warm_on(name, attempt, warm_a, warm_q,
      { until_ok = until_ok, A = A, timeout_s = P.RECOVER_TIMEOUT_S })
    if not ok then return ok, r end
    -- Also warm the measured queue's metadata cache (keyed per queue owner
    -- digest) with a renew of an unknown id: read-only, no state change.
    local rr, rc = until_ok(P.RECOVER_TIMEOUT_S, A.renew, a, q,
      fmt("warm-%s-%d", name, attempt), nil)
    return rc == "ok", rr
  end
  local function blocked(name, fn, executed)
    local pending_not_exercised = nil
    for attempt = 1, P.AMBIG_ATTEMPTS do
      local ok_warm, wr = warm_step(name, attempt)
      if not ok_warm then
        if attempt == 1 then
          check(tag .. name .. "_storage_ready_before_block", false, wr)
          error("storage not ready before " .. name, 0)
        end
        if pending_not_exercised and executed then
          check(tag .. name .. "_first_write_executed", false, pending_not_exercised)
        end
        resume[name] = { s = cjson.null, attempts = attempt, phase = "retry setup" }
        resumed(name, false, resume[name])
      end
      local ok_blk, blk = host_wait("block",
        { rk = block.rk, mode = block.mode, ms = block.ms, step = tag .. name,
          attempt = attempt })
      if not ok_blk or blk.error then
        fact(fmt("%s%s_block_not_acked_attempt_%d", tag, name, attempt),
          { err = not ok_blk and blk or blk.error })
        if attempt == P.AMBIG_ATTEMPTS then
          check(tag .. name .. "_block_acknowledged", false,
            not ok_blk and blk or blk.error)
          error(name .. ": block never acknowledged", 0)
        end
      else
      local res, c, ev = fn()
      durations[name] = ev.t1 - ev.t0
      -- t_write: when the measured write was sent (VM clock), for the host's SLOWLOG proof
      host("unblock_wait", { rk = block.rk, mode = block.mode, ms = block.ms,
                             t_write = ev.t0 })
      unblocked_at = now()
      local seen = { cls = c, err = ev.err, kind = ev.kind, d = ev.t1 - ev.t0 }
      if c == "ok" then
        check(tag .. name .. "_caller_gets_error", false, seen)
        error("the block did not make " .. name .. " ambiguous", 0)
      end
      -- Redis before any retry
      local pr = probe(q, ALL_CLIENTS, ALL_LEASES)
      if executed == nil or executed(pr) then
        check(tag .. name .. "_caller_gets_error", true, seen)
        if executed then
          check(tag .. name .. "_first_write_executed", true,
            { attempt = attempt, redis = pr })
        end
        attempts_used[name] = attempt
        return res, c, pr
      end
      pending_not_exercised = { attempt = attempt, call = seen, redis = pr }
      fact(fmt("%s%s_not_exercised_attempt_%d", tag, name, attempt),
        { call = seen, redis = pr })
      end
    end
    check(tag .. name .. "_first_write_executed", false,
      { outcome = "not_exercised", attempts = P.AMBIG_ATTEMPTS })
    error(name .. ": the first write never executed", 0)
  end
  -- Same ids until the storage answers again; bounded by RECOVER_TIMEOUT_S.
  local function replay(name, fn, ...)
    local res, c, attempts = until_ok(P.RECOVER_TIMEOUT_S, fn, ...)
    resume[name] = { s = c == "ok" and (now() - unblocked_at) or cjson.null,
      attempts = attempts }
    resumed(name, c == "ok", resume[name])
    return res, c
  end
  -- 1. admit that would grant
  blocked("admit_grant", function() return A.admit(a, q, "A", "LA1") end,
    function(pr) return has(pr.leases, "LA1") end)
  local r, cls = replay("admit_grant", A.admit, a, q, "A", "LA1")
  check(tag .. "admit_replay_granted", cls == "ok" and r.admitted, r)
  local pr = probe(q, ALL_CLIENTS, ALL_LEASES)
  check(tag .. "admit_single_lease", pr.live == 1 and same_list(pr.leases, { "LA1" })
    and pr.unknown_leases == 0, pr)
  -- 2. admit that would queue
  blocked("admit_queue", function() return A.admit(a, q, "B", "LB1") end,
    function(p) return has(p.queue, "B") end)
  r, cls = replay("admit_queue", A.admit, a, q, "B", "LB1")
  check(tag .. "admit_queue_replay_enqueued_pos1", cls == "ok" and r.enqueued
    and r.position == 1, r)
  local qs = qs_string(r.queue_score) or "1"
  r, cls = A.admit(a, q, "B", "LB2")
  check(tag .. "admit_queue_new_request_same_entry", cls == "ok"
    and r.already_queued and r.position == 1 and qs_string(r.queue_score) == qs, r)
  pr = probe(q, ALL_CLIENTS, ALL_LEASES)
  check(tag .. "admit_queue_single_entry", pr.queue_len == 1
    and same_list(pr.queue, { "B" }) and same_list(pr.leases, { "LA1" }), pr)
  -- 3. poll claim
  r, cls = A.release(a, q, "LA1")
  check(tag .. "release_LA1", cls == "ok" and r.released == true, r)
  blocked("poll_claim", function() return A.poll(a, q, "B", "LP1", qs, "claim-B") end,
    function(p) return has(p.leases, "LP1") end)
  r, cls = replay("poll_claim", A.poll, a, q, "B", "LP1", qs, "claim-B")
  check(tag .. "poll_replay_granted", cls == "ok" and r.granted, r)
  r, cls = A.poll(a, q, "B", "LP2", qs, "claim-B")
  check(tag .. "poll_new_request_no_second_lease", cls == "ok" and not r.granted, r)
  pr = probe(q, ALL_CLIENTS, ALL_LEASES)
  check(tag .. "poll_single_lease", pr.live == 1 and same_list(pr.leases, { "LP1" })
    and pr.queue_len == 0, pr)
  -- 4. release (never replayed by the storage; the caller retries). The
  -- retry must answer what Redis shows: lease gone -> nothing to release,
  -- lease still there -> released.
  local _, _, before = blocked("release",
    function() return A.release(a, q, "LP1", "claim-B") end, nil)
  local still_there = has(before.leases, "LP1")
  fact(tag .. "release_first_write_executed", not still_there)
  r, cls = replay("release", A.release, a, q, "LP1", "claim-B")
  check(tag .. "release_retry_matches_redis", cls == "ok" and r.released == still_there,
    { want_released = still_there, got = r })
  pr = probe(q, {}, {})
  check(tag .. "released_state_empty", pr.live == 0 and pr.total_leases == 0
    and pr.queue_len == 0, pr)
  r, cls = until_ok(P.RECOVER_TIMEOUT_S, A.state, a, q)
  check(tag .. "state_inflight_0", cls == "ok" and r.inflight == 0, r)
  fact(tag .. "blocked_call_durations_s", durations)
  fact(tag .. "unblock_to_first_success_s", resume)
  fact(tag .. "attempts", attempts_used)
end

local function run_variant(mode, q)
  local ok, err = pcall(ambiguous_variant, mode, q)
  if not ok and err ~= "ABORT_VARIANT" then error(err, 0) end
end

function CASES.ambiguous_pause() run_variant("pause", Q[1]) end
function CASES.ambiguous_late() run_variant("late", Q[1]) end

function CASES.no_quorum()
  local adapters = adapters_for(Q, { limit = 2 })
  local warm = {}
  for qi, q in ipairs(Q) do
    warm[qi] = "W" .. qi
    local r, cls = A.admit(adapters[qi], q, "w" .. qi, warm[qi])
    check(q.short .. "_warm_admit", cls == "ok" and r.admitted, r)
  end
  local ack = host("quorum_loss", { rk = Q[1].rk })
  local affected = {}
  for _, rk in ipairs(ack.affected or {}) do affected[rk] = true end
  fact("affected", ack.affected)
  check("quorum_loss_affected_nonempty", #(ack.affected or {}) > 0
    and affected[Q[1].rk] == true, ack)
  local n_unavail = 0
  for qi, q in ipairs(Q) do
    local lid = "N" .. qi
    local r, cls = A.admit(adapters[qi], q, "n" .. qi, lid)
    if affected[q.rk] then
      check(q.short .. "_affected_admit_write_unavailable", cls == "write_unavailable", r)
      if cls == "write_unavailable" then n_unavail = n_unavail + 1 end
      r, cls = A.renew(adapters[qi], q, warm[qi])
      check(q.short .. "_affected_renew_write_unavailable", cls == "write_unavailable", r)
      if cls == "write_unavailable" then n_unavail = n_unavail + 1 end
      r, cls = A.release(adapters[qi], q, warm[qi])
      check(q.short .. "_affected_release_write_unavailable", cls == "write_unavailable", r)
      if cls == "write_unavailable" then n_unavail = n_unavail + 1 end
      r, cls = A.state(adapters[qi], q)
      fact(q.short .. "_affected_state_class", cls)
    else
      check(q.short .. "_other_shard_admit_ok", cls == "ok" and r.admitted, r)
      r, cls = A.release(adapters[qi], q, lid)
      check(q.short .. "_other_shard_release_ok", cls == "ok" and r.released, r)
    end
  end
  check("write_unavailable_observed", n_unavail > 0, { count = n_unavail })
  local back = host("quorum_restore", {})
  local t_restored = back.t_restored or now()
  fact("t_restored", t_restored)
  local rec = {}
  for qi, q in ipairs(Q) do
    if affected[q.rk] then
      local t_ok
      local lid
      while now() < t_restored + P.RECOVER_TIMEOUT_S do
        lid = newid("R")
        local r, cls = A.admit(adapters[qi], q, "n" .. qi, lid)
        if cls == "ok" then t_ok = now(); break end
        sleep(0.2)
      end
      rec[q.short] = t_ok and (t_ok - t_restored) or cjson.null
      check(q.short .. "_service_returns_with_replica", t_ok ~= nil, rec[q.short])
      A.release(adapters[qi], q, warm[qi])
      if t_ok then A.release(adapters[qi], q, lid) end
    end
  end
  fact("restore_to_first_success_s", rec)
end

function CASES.unreachable()
  local q = Q[1]
  local variants = {
    { name = "wrong_password", over = { redis = { password = "wrong-" .. newid("pw") .. "-xxxxxxxxxxxx" } } },
    { name = "refused", over = { redis = redis_section({
      { host = spec.driver_ip, port = spec.refused_port },
      { host = spec.driver_ip, port = spec.refused_port + 1 } }) } },
    { name = "blackhole", over = { redis = redis_section({
      { host = spec.blackhole_ips[1], port = 6379 },
      { host = spec.blackhole_ips[2], port = 6379 },
      { host = spec.blackhole_ips[3], port = 6379 } }) } },
  }
  local timings = {}
  for _, v in ipairs(variants) do
    local t0 = now()
    local a, err, crashed = new_adapter(q.rk, v.over)
    check(v.name .. "_new_no_crash", not crashed, err)
    timings[v.name] = {}
    if a then
      local ops = {
        function() return A.admit(a, q, "u1", newid("U")) end,
        function() return A.admit(a, q, "u1", newid("U")) end,
        function() return A.poll(a, q, "u1", newid("U"), "1", "claim-u1") end,
        function() return A.renew(a, q, "U-x", nil) end,
        function() return A.release(a, q, "U-x", nil) end,
        function() return A.state(a, q) end,
      }
      local names = { "admit", "admit_again", "poll", "renew", "release", "state" }
      for i, fn in ipairs(ops) do
        local res, cls, ev = fn()
        local d = ev.t1 - ev.t0
        timings[v.name][names[i]] = d
        check(fmt("%s_%s_error_no_crash", v.name, names[i]),
          cls ~= "ok" and cls ~= "crash", { cls = cls, err = ev.err, d = d })
        -- release/renew of an unknown lease report "nothing done" without
        -- an error only if Redis answered; here Redis is unreachable.
        check(fmt("%s_%s_bounded", v.name, names[i]), d <= P.HANG_GUARD_S,
          { d = d, guard = P.HANG_GUARD_S })
      end
    else
      fact(v.name .. "_new_error", tostring(err))
      check(v.name .. "_new_error_bounded", now() - t0 <= P.HANG_GUARD_S, now() - t0)
    end
  end
  fact("call_durations_s", timings)
end

local function failover(mode)
  local adapters = adapters_for(Q, { limit = 2 })
  for _, q in ipairs(Q) do q.limit = 2 end
  local ctx = start_loops(Q, adapters, 3)
  sleep(P.WARMUP_S)
  local hold = mode == "kill" and P.KILL_HOLD_S or P.PAUSE_HOLD_S
  local ack = host("failover", { mode = mode, rk = Q[1].rk, hold_s = hold })
  fact("failover", ack)
  local injector_errors = {}
  for _, e in ipairs(ack.events or {}) do
    if e.event == "error" then injector_errors[#injector_errors + 1] = e.detail end
  end
  -- Keep the load running for POST_FAULT_S, and long enough to observe the
  -- whole RECOVER_TIMEOUT_S window after the promotion unless every queue
  -- has already succeeded after it.
  local promo
  for _, e in ipairs(ack.events or {}) do
    if e.event == "replica_promoted" or e.event == "replica_promoted_after_restore" then
      promo = promo or e.ts_ms / 1000
    end
  end
  local post_until = now() + P.POST_FAULT_S
  local hard_until = (promo or now()) + P.RECOVER_TIMEOUT_S + 2
  while true do
    local all = promo ~= nil
    for _, q in ipairs(Q) do
      if not (promo and last_ok[q.rk] and last_ok[q.rk] >= promo) then all = false end
    end
    local t = now()
    if t >= post_until and (all or t >= hard_until) then break end
    sleep(0.5)
  end
  stop_loops(ctx)
  check("failover_promotion_reported", promo ~= nil and #injector_errors == 0,
    { promoted_at = promo, injector_errors = injector_errors })
end

function CASES.failover_kill() failover("kill") end
function CASES.failover_pause() failover("pause") end

------------------------------------------------------------------------------
local fn = CASES[spec.case]
local ok, err
if not fn then
  ok, err = false, "unknown case " .. tostring(spec.case)
else
  ok, err = xpcall(fn, debug.traceback)
end
if not ok then
  check("driver_completed", false, tostring(err))
end
result.t_end = now()
result.ok = ok
result.failed_asserts = failed_asserts
result.max_call = max_call
events_fh:close()
asserts_fh:close()
local fh = assert(io.open(OUT .. "/result.json", "w"))
fh:write(cjson.encode(result))
fh:close()
log(fmt("done case=%s ok=%s failed_asserts=%d", spec.case, tostring(ok), failed_asserts))
