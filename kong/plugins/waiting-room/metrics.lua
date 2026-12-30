-- The metrics, in the prometheus of Kong.
-- Counters go straight there: pass_check has no shared dict of its own to keep them in.
local M = {}
M.__index = M

local GAUGES = {
  serving = "The number that is being let in",
  tail = "The last number that was given out",
  waiting = "Guests who wait for their turn",
  sync_age_seconds = "Seconds since this node sent the last command that Redis answered",
  recovering = "1 while the queue recovers from a loss of data in Redis",
  config_conflict = "1 when plugins or nodes disagree about the settings of the queue",
  enforce = "1 when guests really wait, 0 when enforce is off",
}
local COUNTERS = {
  issued_total = "Numbers given out",
  admitted_total = "Passes given out",
  late_total = "Appointments given to guests who came back late",
  expired_total = "Tickets refused because the turn was missed",
  would_wait_total = "Guests let in only because enforce is off",
  recovery_windows_total = "Recoveries after a loss of data in Redis",
  passed_total = "Requests let in with a good pass",
}
-- Both roles refuse a request without a user, so rejected_total also says which one it was.
local COUNTERS_WITH_REASON = {
  rejected_total = { "Requests refused", { "queue", "reason", "role" } },
  would_reject_total = { "Requests let through only because enforce is off", { "queue", "reason" } },
}

function M.new(get_prometheus, version)
  return setmetatable({ get_prometheus = get_prometheus, version = version, metrics = nil, seen = {} }, M)
end

-- "Not ready" is not remembered: prometheus may start later than this plugin.
function M:ready()
  if self.metrics then return self.metrics end
  local ok, prometheus = pcall(self.get_prometheus)
  if not ok or not prometheus then return nil end
  local m = { dict_free_bytes = prometheus:gauge("waiting_room_dict_free_bytes", "Free bytes in the shared dict kong_waiting_room") }
  for name, help in pairs(GAUGES) do m[name] = prometheus:gauge("waiting_room_" .. name, help, { "queue" }) end
  for name, help in pairs(COUNTERS) do m[name] = prometheus:counter("waiting_room_" .. name, help, { "queue" }) end
  for name, about in pairs(COUNTERS_WITH_REASON) do m[name] = prometheus:counter("waiting_room_" .. name, about[1], about[2]) end
  -- In the memory of the worker, as Kong does it with kong_node_info: the dict of prometheus outlives a reload, and would go on telling the old version.
  prometheus:gauge("waiting_room_build_info", "Always 1; the label says which version of the plugin this worker runs", { "version" }, prometheus.LOCAL_STORAGE)
    :set(1, { self.version })
  self.metrics = m
  return m
end

-- Every worker needs this: a scrape may hit a worker that never calls push.
function M:register()
  return self:ready() ~= nil
end

function M:count(queue, name, by, reason, role)
  local m = self:ready()
  if m then m[name]:inc(by or 1, { queue, reason, role }) end
end

function M:push(rows, free_bytes)
  local m = self:ready()
  if not m then return end
  local now = {}
  for _, row in ipairs(rows) do
    local label = { row.queue }
    now[row.queue] = true
    -- Prometheus sees a rise only from a number that was there before: without the 0 the first event of each counter is lost.
    if not self.seen[row.queue] then
      for name in pairs(COUNTERS) do m[name]:inc(0, label) end
    end
    m.serving:set(row.serving, label)
    m.tail:set(row.tail, label)
    m.waiting:set(math.max(0, row.tail - math.floor(row.serving)), label)
    if row.sync_age then m.sync_age_seconds:set(row.sync_age, label) else m.sync_age_seconds:del(label) end
    m.recovering:set(row.recovering and 1 or 0, label)
    m.config_conflict:set(row.config_conflict and 1 or 0, label)
    m.enforce:set(row.enforce and 1 or 0, label)
  end
  for queue in pairs(self.seen) do
    if not now[queue] then
      for name in pairs(GAUGES) do m[name]:del({ queue }) end
    end
  end
  self.seen = now
  m.dict_free_bytes:set(free_bytes)
end

return M
