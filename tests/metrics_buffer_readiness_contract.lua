-- Contract for authoritative per-worker metrics-buffer readiness.

local values = {}
local logs = {}
local pending_sets = 0
local fail_pending_set = false

package.loaded["kong.plugins.waiting-room.metrics"] = nil
package.path = "./?.lua;" .. package.path

_G.ngx = {
  DEBUG = "debug",
  INFO = "info",
  WARN = "warn",
  now = function() return 1 end,
  worker = {
    id = function() return 2 end,
    count = function() return 4 end,
  },
  timer = {
    every = function(_, _) return true end,
  },
  shared = {
    prometheus_metrics = {
      set = function(_, key, value)
        if key == 'waiting_room_metrics_buffer_pending{worker="2"}' then
          pending_sets = pending_sets + 1
          if fail_pending_set then
            return nil, "no memory"
          end
        end
        values[key] = value
        return true
      end,
      incr = function(_, key, value, initial)
        values[key] = (values[key] or initial or 0) + value
        return values[key]
      end,
    },
    waiting_room_store = {},
  },
  log = function(_, message)
    logs[#logs + 1] = message
  end,
}

local metrics = require "kong.plugins.waiting-room.metrics"
assert(metrics.init_worker() == true, "metrics init_worker must succeed")
assert(values.waiting_room_metrics_buffer_expected_workers == 4,
  "expected worker cardinality gauge must be authoritative")
assert(values['waiting_room_metrics_buffer_enabled{worker="2"}'] == 1,
  "current worker readiness gauge must be emitted")
assert(values['waiting_room_metrics_buffer_pending{worker="2"}'] == 0,
  "worker buffer must initialize as empty")

metrics.record_request("route", "service", "redis", "queued", "capacity")
assert(values['waiting_room_metrics_buffer_pending{worker="2"}'] > 0,
  "pending gauge must become nonzero before buffered evidence can be scraped")
local transition_sets = pending_sets
metrics.record_polling_request("route", "service", "queued")
assert(pending_sets == transition_sets,
  "additional buffered keys must not add shared-dict writes in the same cycle")
assert(metrics.flush_buffer() == true, "buffer flush must succeed")
assert(values['waiting_room_metrics_buffer_pending{worker="2"}'] == 0,
  "pending gauge must return to zero only after flush")

metrics.set_background_coordinator_timer_ready(1)
metrics.set_background_coordinator_configured(10000)
metrics.set_background_coordinator_registry_size(10000)
metrics.set_background_coordinator_leader("0", 1)
metrics.record_background_coordinator_event("0", "registered", 3)
metrics.record_background_coordinator_event("0", "readiness_error", 1)
metrics.record_background_coordinator_event("0", "registry_poisoned", 1)
metrics.record_background_coordinator_event("0", "raw-secret-error", 1)
metrics.record_background_coordinator_backend("0", "success", 2)
metrics.record_background_coordinator_backend("0", "raw-error", 1)
metrics.record_background_coordinator_tick("0", 512, 128)
assert(metrics.flush_buffer() == true,
  "coordinator counters flush through the bounded metrics buffer")
assert(values.waiting_room_background_coordinator_timer_ready == 1,
  "coordinator timer readiness is published")
assert(values.waiting_room_background_coordinator_configured == 10000,
  "coordinator configured count is published")
assert(values.waiting_room_background_coordinator_registry_size == 10000,
  "coordinator registry count is published")
assert(values['waiting_room_background_coordinator_leader{worker="0"}'] == 1,
  "coordinator leader is worker-scoped")
assert(values['waiting_room_background_coordinator_events_total{worker="0",event="registered"}'] == 3,
  "coordinator registered event remains bounded")
assert(values['waiting_room_background_coordinator_events_total{worker="0",event="readiness_error"}'] == 1,
  "coordinator readiness error remains bounded")
assert(values['waiting_room_background_coordinator_events_total{worker="0",event="registry_poisoned"}'] == 1,
  "coordinator poison event remains bounded")
assert(values['waiting_room_background_coordinator_events_total{worker="0",event="registry_error"}'] == 1,
  "unknown coordinator event cannot create a raw label")
assert(values['waiting_room_background_coordinator_backend_total{worker="0",result="success"}'] == 2,
  "coordinator backend success is counted")
assert(values['waiting_room_background_coordinator_backend_total{worker="0",result="error"}'] == 1,
  "unknown backend result cannot create a raw label")
assert(values['waiting_room_background_coordinator_tick_visits{worker="0"}'] == 512,
  "coordinator visit budget is observable")
assert(values['waiting_room_background_coordinator_tick_redis_routes{worker="0"}'] == 128,
  "coordinator Redis-route budget is observable")

fail_pending_set = true
metrics.record_request("route-2", "service", "redis", "queued", "capacity")
assert(metrics.buffer_pending() == 0,
  "failed readiness publication must not leave worker-local buffered evidence")
assert(values['waiting_room_metrics_buffer_enabled{worker="2"}'] == 0,
  "failed readiness publication must disable buffering fail-closed")
assert(values['waiting_room_requests_total{route="route-2",service="service",status="queued",mode="capacity"}'] == 1,
  "the triggering counter must fall back to a direct shared-dict write")

io.stdout:write("metrics_buffer_readiness_contract: PASS\n")
