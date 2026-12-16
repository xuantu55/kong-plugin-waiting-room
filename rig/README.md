# Local failover rig

One command runs the waiting-room plugin in real Kong against a real Redis
Cluster under constant-arrival load, injects a failure of the Redis primary
that owns one route's keys, and writes a verdict with recovery times, 503
rates and correctness invariants.

```
rig/run.sh --scenario none|kill|pause|partition [--param value ...]
```

The rig only talks to the plugin over HTTP and to Redis with `redis-cli`, so it
does not care which Redis client library the plugin uses. Run the same command
against two plugin source trees to compare them (see below).

## Prerequisites

- Docker with Compose v2 (`docker compose`). Tested with colima on macOS.
  With colima, bind mounts only work from paths the VM shares (by default
  your home directory, not `/private/tmp`); the rig checks this and stops.
- `python3` (stdlib only) and `bash` (3.2 is enough).
- Images (pulled on first use if missing): `kong:3.9.1`, `redis:7.2`,
  `grafana/k6:0.54.0`, `python:3.12-alpine` (fake backend).
- Nothing else may use the subnet `172.29.213.0/24` (change with
  `--rig-subnet-prefix`). Run one rig at a time per subnet.

## What runs

All containers share one bridge network `wr-rig-<run-id>` with fixed IPv4
addresses; no port is published to the host.

| Service | Address | Role |
|---|---|---|
| `redis-1..N` | `.11 ...` | Redis Cluster, 3 primaries + `REPLICAS_PER_PRIMARY` replicas each, `cluster-announce-ip` = fixed IP, per-run random password |
| `kong` | `.5:8000` | Kong DB-less, `KONG_PLUGINS=bundled,waiting-room`, plugin source bind-mounted read-only from `PLUGIN_DIR` |
| `backend` | `.6:8080` | Fake upstream with a per-route concurrency oracle (`rig/lib/backend.py`) |
| `sampler` | `.7` | Samples live Redis leases per route (`rig/lib/sampler.sh`) |
| `k6` | dynamic | `rig/k6/multi-queue-failover.js`, one flow per iteration |

Kong gets `ROUTES` routes `/rig/q1..qN`, each with its own service (so each
route is its own queue owner `route-id:service-id`) and the same plugin
config in Redis Cluster polling mode (`rigconf.plugin_config`). Route and
service ids are deterministic, so the same route maps to the same Redis slot
on every run.

Sequence: start Redis nodes, `redis-cli --cluster create`, wait for a healthy
topology, start Kong and send one smoke request per route, measure the Docker
VM clock offset, start the lease sampler, select the fault target, start k6.
At `FAULT_AT_S` the injector applies the fault and watches for the promotion;
at `FAULT_AT_S + HOLD_S` it removes the fault and waits for a healthy
topology. After k6 ends the rig collects backend stats and container logs,
tears everything down and runs the verifier.

## Scenarios

The target is the primary that serves the hash slot of route `FAULT_ROUTE`'s
keys (`wr:v7:{tag}:*`, `tag = md5("route:" .. route_id .. ":" .. service_id)`).
Every route whose slot lives on the same primary is "affected"; the others
are "unaffected".

| Scenario | Fault applied | Fault removed |
|---|---|---|
| `none` | nothing (target still selected for grouping) | - |
| `kill` | `docker kill --signal KILL` | `docker start` (rejoins with its `nodes.conf`) |
| `pause` | `docker pause` (process frozen, TCP stays open, like a hung host) | `docker unpause` |
| `partition` | `docker network disconnect` (connections reset, IP released) | `docker network connect --ip <same IP>` |

`partition` is marked experimental. It ran reliably here (the node rejoins
with its old IP and the topology heals), but it removes the container's
interface rather than dropping packets on the path: the node itself sees its
network vanish, and whether peers see silence or errors depends on bridge
ARP/conntrack state. Treat its timings as indicative, and prefer `pause` for a
black-hole (hung primary) fault.

## Parameters

Each is an environment variable; `--foo-bar 3` on the command line sets
`FOO_BAR=3`.

| Name | Default | Meaning |
|---|---|---|
| `SCENARIO` | `none` | `none`, `kill`, `pause`, `partition` |
| `PLUGIN_DIR` | `kong/plugins/waiting-room` of the repo | Plugin source tree mounted into Kong |
| `EXTRA_LUA_DIR` | empty | Extra directory mounted at `/opt/rig-extra-lua` and put first on Kong's Lua path (e.g. a vendored `resty/rediscluster.lua`) |
| `KONG_IMAGE` / `REDIS_IMAGE` / `K6_IMAGE` / `BACKEND_IMAGE` | `kong:3.9.1` / `redis:7.2` / `grafana/k6:0.54.0` / `python:3.12-alpine` | Images |
| `REPLICAS_PER_PRIMARY` | 2 | Replicas per primary (1-4) |
| `NODE_TIMEOUT_MS` | 5000 | `cluster-node-timeout` |
| `MIN_REPLICAS_TO_WRITE` | 0 | `min-replicas-to-write` (with `min-replicas-max-lag 10`) |
| `KONG_WORKERS` | 4 | nginx worker processes |
| `ROUTES` | 6 | Routes (queues) |
| `LIMIT` | 3 | Plugin `limit` per route |
| `QUEUE_MAX_SIZE` | 500 | Plugin `queue_max_size` |
| `BACKEND_LATENCY_MS` | 300 | Fake upstream latency |
| `RATE` | 30 | New flows per second (constant arrival) |
| `DURATION_S` | 90 | Load duration (k6 then waits for open flows, up to 115 s) |
| `FAULT_AT_S` | 25 | Fault applied this many seconds after k6 starts |
| `HOLD_S` | 35 | Fault duration |
| `FAULT_ROUTE` | 1 | Route whose primary is faulted |
| `RECOVERY_BUDGET_S` | 10 | Gate on the worst route's `recovery_after_promotion_s` per group (measured from the earliest possible promotion); 0 disables |
| `MAX_DEADLINE_FLOWS_PCT` | 0 | Max flows (% of all flows) that ended at their own client deadline (`flow_deadline`) before the run fails; 0 = any such flow fails |
| `PLUGIN_CONFIG_OVERRIDES` | empty | JSON object merged into the plugin config, or `@path/to/file.json` (relative to the repo root) |
| `SAMPLE_INTERVAL_MS` | 500 | Lease sampler period |
| `MIN_REQUESTS_PER_ROUTE` | 20 | Each route needs this many requests sent before the fault and after recovery |
| `MIN_LEASE_SAMPLES` | 20 | Each route needs this many valid Redis lease samples |
| `DROPPED_TOLERANCE_PCT` | 0.5 | Max k6 dropped iterations, % of `RATE x DURATION_S` |
| `MAX_CLOCK_DRIFT_MS` | 250 | Max change of the VM-host clock offset during the run |
| `RIG_SUBNET_PREFIX` | `172.29.213` | /24 used for the rig network |
| `RIG_OUT_DIR` | `rig/out` | Where run directories go |

Every numeric parameter must be a finite number: `nan`, `inf` and `-inf` are rejected.

Redis always runs with `cluster-require-full-coverage yes`,
`cluster-replica-validity-factor 10`, `appendonly no`, no RDB saves.

## Plugin configuration

The generated config (`rigconf.plugin_config`) sets only the fields below.
Every other field (Redis timeout, circuit breaker, topology TTL, pools, lease
TTL, polling timeouts, ETA and retry tuning, FIFO mode, ...) keeps the
plugin's schema default, so the baseline measures the plugin as shipped.

| Field | Value | Why the rig sets it |
|---|---|---|
| `strategy`, `redis_mode` | `redis`, `cluster` | The rig tests Redis Cluster |
| `redis_cluster_seeds` | all Redis nodes (`.11` ...) | The schema requires seeds; all nodes so no seed is special |
| `redis_password` | per-run random | Required in cluster mode; never stored |
| `fail_policy`, `wait_mode` | `fail_closed`, `polling` | Required by cluster mode (they are also the defaults); the safe-503 contract and the polling workload depend on them |
| `limit` | `LIMIT` | The over-limit oracles compare against it |
| `queue_max_size` | `QUEUE_MAX_SIZE` (500) | Large enough that the load does not hit "full" by design |
| `unique_by`, `header_name` | `header`, `X-Client-ID` | One client id per k6 flow; the backend detects duplicate grants with it |
| `queue_token_secret` | per-run random | Required in cluster mode; never stored |

`PLUGIN_CONFIG_OVERRIDES` may change anything else. It may not set the
rig-owned fields `limit`, `capacity_group`, `strategy`, `redis_mode`,
`wait_mode`, `unique_by`, `header_name`, `redis_password`,
`queue_token_secret`, `fail_policy`, `queue_max_size`,
and any key whose name contains `secret` or
`password` (case-insensitive; secrets never go into run files): the oracles (per-route limit and lease keys,
duplicate detection, safe-503 contract) or the secret handling depend on them.
Use the `LIMIT` / `QUEUE_MAX_SIZE` parameters instead.

The tuning of the repository's functional test gate (breaker threshold 1 /
open 0.5 s, Redis timeout 500 ms, topology TTL 300 s, lease TTL 20 s, polling
idle timeout 30 s, strict FIFO, three seeds, ...) is kept as an example:

```
rig/run.sh --scenario pause --plugin-config-overrides @rig/examples/aggressive-tuning.json
```

(the seed IPs in that file assume the default `RIG_SUBNET_PREFIX`).

## Output

`rig/out/<run-id>/` (git-ignored):

| File | Content |
|---|---|
| `summary.json` | Verdict and metrics (below) |
| `k6.log` | Raw k6 output: `MQ_FRAME_V1` attempt/flow frames and the k6 end-of-test summary JSON |
| `events.ndjson` | `clock` (before/after), `backend_identity`, and injector events `target_selected`, `fault_applied`, `replica_promoted`, `replica_promoted_after_restore`, `fault_removed`, `topology_healthy`, `error` (see `rig/lib/fault.py`) |
| `backend-stats-final.json` | Backend concurrency oracle snapshot fetched after k6 ended (`"final": true`, backend `taken_at_unix_ms`); the only snapshot the verifier scores. Absent when that fetch failed, which fails the run |
| `backend-stats.json`, `backend-hits.ndjson` | File the backend rewrites on every `/_stats` call (so it also holds the "before" probe; never scored) and one line per upstream hit |
| `lease-samples.tsv` | `unix_ms  route_index-1  live_leases or NA` |
| `logs/*.log` | Kong, backend and Redis container logs |
| `params.json`, `routes.json`, `gen/kong.json` | Effective parameters, route catalog, Kong config (secrets redacted) |
| `rig.log` | Orchestrator log |

The password and token secret exist only during the run; generated files
holding them are deleted at teardown (overrides cannot contain them).

Exit code: 0 PASS, 1 FAIL, 2 setup error, 3 Docker resources left behind
after cleanup, 130 interrupted. Re-run the verifier on an existing run with
`python3 rig/lib/verify.py rig/out/<run-id> [--budget S]`.

### Clocks and timing

k6 and the backend stamp times with the Docker VM clock; the injector runs
on the host. The rig measures VM minus host offset (tightest of 5 `docker
exec` round trips) before the load and again after it; events are written in
VM time using the first offset, and a change of more than
`MAX_CLOCK_DRIFT_MS` fails the run (`clock.drift_ms`).

The fault starts when the docker command is issued (`fault_applied.command_started_ms`);
windows and recovery are measured from there, and the hold counts from the
moment the command returned. Promotion is polled every 0.2 s from one of the
two untouched primaries (it must report itself `master` and not failed); the
new slot owner must also answer `ROLE` = master. Every poll queries ALL
untouched primaries and accepts the promotion as soon as any of them shows the
new owner. The real promotion lies in `[promotion_earliest_s,
promotion_latest_s]`: earliest = start of the poll before the positive
observation, latest = when it was observed (`promotion_s` equals the latest;
`promotion_uncertainty_s` is the width). `recovery_after_promotion_s` and its
budget use the earliest bound (the conservative one).

### Oracles

- Backend (`backend_max_active`): continuous. Every upstream request is
  counted while it is in the handler, so any over-limit moment is caught.
  The backend reports its start time and pid; a restart (counters reset)
  fails the run.
- Redis leases (`lease_max`): sampled. Live leases per route are read every
  `SAMPLE_INTERVAL_MS`, keys one after another, so an excess shorter than the
  gap between two samples can be missed (`lease_max_gap_ms` shows the
  largest gap). Samples fail (`NA`) while a route's primary is unreachable.
  It is a cross-check of the Redis state, not a proof.

### summary.json fields

Top level: `verdict` (`PASS`/`FAIL`), `failures` (reasons for FAIL), `warnings`
(reported, not gated), `scenario`, `params`, `recovery_budget_s`, `clock`
(`offset_before_ms`, `offset_after_ms`, `drift_ms`).

`events` (all `*_s` are seconds after the fault command started):
- `promotion_s` (= `promotion_latest_s`), `promotion_earliest_s`, `promotion_uncertainty_s`: promotion observed while the fault was active, with both bounds.
- `promotion_after_restore_s`: a promotion first seen after the fault was removed (does not count; the run fails with "missing event replica_promoted").
- `fault_apply_duration_s`, `fault_removed_s`, `topology_healthy_s`: fault undone; every node reports `cluster_state:ok`, 3 primaries cover all slots, each has `REPLICAS_PER_PRIMARY` replicas, no fail flags.
- `target`, `affected_routes`, `unaffected_routes`, `errors` (injector errors).

`groups.affected` / `groups.unaffected` (one k6 attempt = one HTTP request):
- `requests`, `flows`, `routes`, `status_counts`, `classification_counts`, `flow_outcomes`.
- `safe_503`, `safe_503_pct`: 503s that match the exact public fail-closed contract (`classifyFailClosed503` in `rig/k6/multi-queue-failover-lib.js`).
- `requests_in_fault_window`, `safe_503_in_fault_window`, `safe_503_in_fault_window_pct`: attempts received after the fault start and sent before `topology_healthy` (or `fault_removed`, or the last attempt).
- `hard_failures` (+ examples): transport errors (status 0) and any 5xx that is not a safe 503.
- `lost_queue_entries`: 410 `queue_token_expired` for a request sent after the fault started: a queued flow lost its queue entry. Reported, not gated.
- `contract_violations` (+ examples): every other response that is not a success, a safe 503 or a lost queue entry (bad 429/200 payload, 410 before the fault, unexpected 4xx).
- `failed_flows` (+ examples): flows whose terminal outcome is not `admitted`, `full` or `flow_deadline` (and not a lost queue entry), e.g. k6's own queue invariants (`queue_invariant_failure`), max polls.
- `flows_deadline_exceeded`, `flows_deadline_exceeded_pct`: flows that kept getting valid queued answers until their own client deadline (k6 outcome `flow_deadline`). Not a hard failure or a contract violation; gated by `MAX_DEADLINE_FLOWS_PCT` on the total. `k6.flows_deadline_exceeded` is the total.
- `flows_without_terminal_frame`: flows with attempts but no flow frame.
- `max_latency_ms`, `max_latency_in_fault_window_ms`: longest single request.
- Recovery (computed per route; a success counts only if its request was SENT after the fault started, but any safe 503 RECEIVED after the fault start counts for `last_safe_503`, whenever it was sent; the group shows the worst route): `last_safe_503_s` (latest over routes), `first_success_after_fault_s` (earliest success of any route), `first_success_after_last_safe_503_s` (latest over routes of the first success after that route's last safe 503, i.e. when every route is healthy again), `recovery_after_promotion_s` (worst route: its first success after its last safe 503 minus `promotion_earliest_s`, floored at 0) and `worst_route`. A success is 200 admitted, a valid 429 queued, or 429 full.
- `admitted_per_s_before_fault`, `admitted_per_s_after_recovery`: admitted (200) responses per second from load start to the fault, and from recovery (the later of `topology_healthy` and the group's last route recovery) to the end of the arrival phase. With `none`, the two halves of the load. A lower rate after recovery means capacity stuck in leaked leases (default `lease_ttl` is 30 s; 300 s before phase 3). Reported, not gated.
- `position_regressions` (+ examples): queue position rose between two consecutive queued polls of one flow, recomputed from attempt frames; `flow_frame_position_regressions` is k6's own count.

`routes[]`: per route `requests`, `requests_before_fault`,
`requests_after_recovery`, the per-route recovery fields above,
`backend_max_active` vs `limit`, `backend_started/completed`,
`duplicate_hits` (upstream hits beyond the first for the same `X-Client-ID`,
i.e. one flow admitted twice), `lease_max`, `lease_samples`,
`lease_samples_na`, `lease_max_gap_ms`.

`k6`: `exit_code`, `summary_found`, frame counts vs k6 counters
(`requests_counter`, `flows_started`, `flows_terminal`),
`scheduled_iterations`, `dropped_iterations`, `dropped_pct`,
`failed_thresholds`, `unexplained_failed_thresholds`, frame parse errors.

### Verdict

FAIL if any of:
- correctness: a hard failure, a contract violation or a failed flow in
  either group; flows that hit their deadline above `MAX_DEADLINE_FLOWS_PCT`
  (message "queued flows exceeded the flow deadline (capacity not restored)"); over-limit (`backend_max_active > limit` or
  `lease_max > limit` on any route); a duplicate upstream hit; a position
  regression;
- load validity: no k6 end-of-test summary; dropped iterations above
  `DROPPED_TOLERANCE_PCT`; a failed k6 threshold that is not explained (see
  below); fewer than `MIN_REQUESTS_PER_ROUTE` requests on any route before the
  fault or after recovery (with `none`: in either half of the load);
- frame integrity: any frame parse error; parsed attempt or flow frames that
  differ from k6's request / flow counters; a flow without terminal frame;
- oracle coverage: no final backend stats (`backend-stats-final.json`
  missing, not marked final, or taken before the last k6 response), backend
  restarted, an upstream hit without `X-Client-ID`, fewer than
  `MIN_LEASE_SAMPLES` valid lease samples on any route; backend and k6
  disagree: per route, the backend's `started` must be at least the number of
  admitted (HTTP 200) responses k6 recorded for that route;
- timing: clock offset not measured before and after, or drift above
  `MAX_CLOCK_DRIFT_MS`;
- events: no `target_selected`; for fault scenarios a missing
  `fault_applied`, `replica_promoted` (under fault), `fault_removed` or
  `topology_healthy`, or an injector `error`;
- recovery: a route that never succeeds after its last safe 503, or a group
  whose worst route has `recovery_after_promotion_s` above
  `RECOVERY_BUDGET_S` (both groups are gated).

k6 thresholds: none of them trips on safe 503s (503 is an expected status
and no threshold counts safe 503s), so there is no exemption for them.
`dropped_iterations` is judged by `DROPPED_TOLERANCE_PCT` instead of its
threshold. `http_req_failed`, `wr_mq_failover_token_rejected_total`,
`wr_mq_failover_incomplete_total` and `wr_mq_failover_correctness_failure_total`
may fail only when their count is no larger than `lost_queue_entries`. Any
other failed threshold fails the run. The three counters a deadline flow also
increments (`wr_mq_failover_flow_deadline_total`,
`wr_mq_failover_incomplete_total`, `wr_mq_failover_correctness_failure_total`)
may fail only when their count is no larger than the deadline flows (plus lost
queue entries for the last two), so deadline flows are reported once, through
`MAX_DEADLINE_FLOWS_PCT`.

k6 exit code: 0 and 99 (thresholds crossed, already analysed from the
summary) are accepted; any other code, or a missing exit-code file, fails the
run.

Known limits:

- The minimum-requests window after the fault (`MIN_REQUESTS_PER_ROUTE` after
  recovery) starts at `topology_healthy`, so a short run (little time between
  topology health and the end of the arrival phase) can fail the load-validity
  gate even when the plugin behaved correctly: lengthen `DURATION_S` or lower
  `HOLD_S`.
- The frame/counter reconciliation compares totals only: a duplicated k6
  frame could offset a missing one and still match k6's counters.

503 percentages, lost queue entries and admitted throughput are reported, not gated.

## Comparing two plugin source trees

Use identical parameters and change only the source:

```
rig/run.sh --scenario pause                                   # current tree
rig/run.sh --scenario pause --plugin-dir /path/to/other/tree \
           --extra-lua-dir /path/to/vendored/lua             # candidate
python3 rig/lib/verify.py --compare rig/out/<run-a> rig/out/<run-b>
```

`--compare` prints the main metrics of both runs side by side. `PLUGIN_DIR` must contain
`handler.lua` (i.e. point it at a tree's `kong/plugins/waiting-room`); it is mounted as `kong/plugins/waiting-room`. A library the
candidate needs (`require "resty.rediscluster"`) goes in `EXTRA_LUA_DIR`.
If its config schema changes, adapt the base config with
`PLUGIN_CONFIG_OVERRIDES` (or `rigconf.plugin_config`). Run each scenario
more than once: failover timing varies by a second or two between runs.

## Cleanup

Every run removes its containers, network and volumes on success, failure and
Ctrl-C (an active fault is undone first). If a run was killed with SIGKILL:

```
rig/cleanup.sh            # removes every wr-rig-* container, network, volume
```

## Tests

```
python3 -m unittest discover rig/tests
```

Offline (no Docker): frame parser on real k6 output, verifier PASS/FAIL cases,
config generation and cluster topology parsing.

## k6 workload

`rig/k6/` holds the constant-arrival, many-owner failover workload
(`multi-queue-failover.js` and its two libraries). All targets carry load. The
frame format is parsed by `rig/lib/frames.py`.

## Storage integration suite (`rig/integration/`)

A second, independent harness: it drives the plugin's storage layer
(`storage_redis_v7.lua`, whatever `_M.new(route_key, conf)` returns) with no
mocks against a real Redis Cluster in Docker. It is the gate for replacing the
Redis Cluster client (roadmap phase 2), so it never loads `redis_cluster.lua`
or any transport module itself: the plugin tree is mounted as
`kong/plugins/waiting-room` and only `storage_redis_v7` is `require`d.

```
rig/integration/run.sh                                  # every case
rig/integration/run.sh --cases lifecycle,replay         # some cases
rig/integration/run.sh --plugin-dir /path/to/other/tree \
                       --extra-lua-dir /path/to/lua     # another plugin copy
```

Output: one `PASS|FAIL|XFAIL|XPASS|ERROR <case>` line per case and
`rig/out/it-<run-id>/summary.json` (per case: verdict, every assertion with
details, timings, error counts by class, error samples). Per-case raw data in
`rig/out/it-<run-id>/cases/<case>/` (`events.ndjson` = every storage call,
`samples.ndjson` = Redis state, `asserts.ndjson`, `driver.log`, `acks.json`).
Exit code 0 only if every case passes (1 FAIL, 2 setup or cleanup error or
an unexpected runner exception, 3 Docker resources left behind, 130
interrupted); `summary.json` always carries the same code. Containers,
network and volumes carrying this run's label `wr-it.project=<project>` are
always removed (nothing is removed by name); the Redis password is generated
per run, kept in `gen/secret` only while the run lasts (deleted with the
generated Redis configs), and never passed on a host or container command
line (`docker exec -e REDISCLI_AUTH` takes it from the caller's environment).

### What runs

Project/container/network prefix `wr-it-<run-id>`, label `wr-it.project`,
subnet `172.29.214.0/24` (the failover rig uses `wr-rig-*` and
`172.29.213.0/24`; both can run at the same time). No port is published.

| Container | Address | Role |
|---|---|---|
| `redis-1..N` | `.11 ...` | 3 primaries + `REPLICAS_PER_PRIMARY` replicas (`rig/lib/rigconf.redis_conf`) |
| `driver` | `.5` | `kong:3.9.1`, idle; each case runs `resty rig/integration/lua/driver.lua <spec>` in it |
| `sampler` | `.7` | `rig/integration/lib/sampler.py`: every `SAMPLE_INTERVAL_MS`, one read-only script per queue on its slot owner returns Redis TIME + leases ZSET + queue ZSET atomically (follows MOVED/ASK itself). The same file is the host's admin tool (`SCRIPT FLUSH`, busy script, `CLUSTER SETSLOT`, `MIGRATE`, probes) |

`lib/itrun.py` (host) starts the cluster, then for each case: waits for a
healthy topology, picks fresh route keys whose slots land on the wanted
primaries, starts the driver and answers its requests (`ctl/*.req` ->
`*.ack`: probe Redis state, flush scripts, block a node, reshard, fail over,
stop replicas). Faults reuse `rig/lib/fault.py` (kill/pause, promotion
detection) and `rig/lib/cluster.py`. A host action that fails answers with
`error`, and the driver fails the case at that point (one rule for flush,
block, reshard, quorum loss, failover and probes).

### Cases and what each proves

| Case | Proves |
|---|---|
| `lifecycle` | first `limit` admits granted, later ones queued at 1..n (Redis queue in the same order); a poll keeps or lowers a position; release lets the queue head in and not the second (strict FIFO); renew extends the lease; release twice is harmless; ETA sample written by a release with a lifetime is read back (inline and direct read); state counters |
| `concurrency` | `CONCURRENCY_THREADS` light threads admit at once on one queue: exactly `limit` leases, unique contiguous positions, Redis agrees; 50 concurrent claims after a full release: exactly `limit` grants |
| `replay` | same admit/poll twice = same answer and no second lease or queue entry; a new request id for a queued client is `already_queued` at the same position; a new poll request on a pending claim is not granted |
| `multi_shard` | 2 queues on every primary keep independent counters (storage and Redis) when one of them changes |
| `config_digest` | tunables are soft: on meta written the way the previous release creates it, change `limit` in place (3 -> 2 -> 4) and admits follow the new limit (lower: no admit until inflight drains, then the queued client is granted; higher: admits at once); every config keeps working, the legacy `capacity_config_digest` is never rewritten and `tuning_digest` is the last writer's, including a caller still inside its preflight cache (its hot admission writes it). A changed `contract` in meta gives `identity_conflict` on every config and recovers when restored; Redis empty at the end |
| `script_flush` | `SCRIPT FLUSH` on every node before each call (admit, poll, renew, release, state) and 8 acknowledged flushes during a running loop on 3 shards: zero failed calls from the storm to the end, more than 50 successful calls inside the storm |
| `reshard` | the slot of a queue holding 2 parked leases moves to another primary while loops run: `MIGRATING`/`IMPORTING`, keys migrated, an `ASK` window, then `SETSLOT NODE` (`MOVED`); the case fails if the nodes do not all agree on the new owner within 30 s; every queue succeeds again (calls started after the move) within `RECOVER_TIMEOUT_S`; parked leases survive and renew/release on the new owner; classes per phase are reported (Redis may answer `TRYAGAIN` to multi-key scripts during the ASK window) |
| `ambiguous_pause` / `ambiguous_late` | a write reaches Redis but its reply comes after the client's timeout (`AMBIG_BLOCK_MS` > `AMBIG_REDIS_TIMEOUT_MS`): `pause` = the slot owner is frozen (`docker pause`; the request waits in the socket buffer and runs on unpause); `late` = `DEBUG SLEEP` on the slot owner (suite Redis nodes run with `enable-debug-command yes`), the request queues behind it; the real block length must exceed the client timeout and stay below 4.5 s, else the step is a setup error. (`CLIENT PAUSE` is not used: Redis drops a paused command when the client disconnects.) For admit (grant), admit (queue), poll claim and release: a write script warms the primary connection, the block is acknowledged, the caller gets an error, and Redis is read after the block and BEFORE any retry: the first write must have executed (release: either outcome, the retry must agree with Redis) (else the step is retried up to `AMBIG_ATTEMPTS` times, then the case fails as not exercised). Then the same request is replayed: the service resumes within `RECOVER_TIMEOUT_S`, the replay answers consistently with Redis, no second lease or queue entry, a new request id gets no second lease; the release retry reports `released` exactly when Redis still showed the lease. A variant stops at the first step whose service does not resume (`summary.json` `aborted` names the step) |
| `no_quorum` | `min-replicas-to-write 1` and the replicas of one primary stopped (the case fails unless the primary reports no replica and at least one queue is affected): admit/renew/release on its queues return exactly the storage's public `redis_write_unavailable`, the other shards keep working, service returns after the replicas start (gated by `RECOVER_TIMEOUT_S`) |
| `unreachable` | wrong password, refused port, blackholed seeds: every call returns an error, never raises, and returns within `HANG_GUARD_S` (hang detector) |
| `failover_kill` / `failover_pause` | loops on 2 queues per primary; the primary owning queue 1 is killed (`KILL_HOLD_S`) or paused (`PAUSE_HOLD_S`, 35 s); a replica must be promoted under the fault, the injector must report a healthy topology and no error; every queue (affected and unaffected, two separate assertions) must succeed again with a call STARTED after the promotion within `RECOVER_TIMEOUT_S` (a poll answering `not_found` counts) |

Checks applied to every case with Redis state (gated):

- Redis side, from every sample: live leases (score >= Redis TIME, the
  inclusive boundary of the storage's `ZCOUNT leases now +inf`) <= limit;
  a client is never both queued and holding a lease; strict-FIFO queues never
  hold a lease granted from the queue while an older entry still waits, and
  (from consecutive samples alone) an entry never leaves the queue while an
  older one stays (explicit removes excepted). Outside the failover cases a
  member the driver never used is a failure. (Live rather than raw `ZCARD`,
  which is reported: expired orphan leases stay in the ZSET until their owner
  removes them.) Redis TIME and scores stay decimal strings end to end.
- Observation: at least `MIN_CASE_SAMPLES` successful samples of every queue
  while the driver runs, `MIN_LOAD_SAMPLES` during load loops, and
  `MIN_POST_PROMOTION_SAMPLES` of every affected queue after a promotion.
- Driver output: the driver finished (exit 0, `result.ok`), every output line
  parses, the failed-assertion count matches, and the case's final assertions
  are present; a failed host action fails the case.
- Positions seen by one waiting caller never increase; an entry enqueued after
  another (non-overlapping calls) has a larger queue score.
- No `crash`, no unknown error string (`other`), no application error
  and no `identity_conflict` (except the one `config_digest` provokes).
- Client view (grants held between grant response and release call <= limit):
  gated except in failover cases, where any excess is reported (replication is
  asynchronous; a lease can be lost).

Reported, never gated: promotion -> first success per shard class
(affected / unaffected), call duration distribution and the longest call,
errors by class during the fault and per reshard phase, unblock -> first
success in `ambiguous`, restore -> first success in `no_quorum`.

### Error classes

`rig/integration/lib/errclass.py` is the only mapping from what the storage
returns (`error`, `error_kind`) to the classes asserted on (`ok`,
`write_unavailable`, `identity_conflict`, `application`, `unavailable`, `crash`,
`other`). It lists today's outcome names and the phase-2 names from
the transport design (`rejected`, `ambiguous`,
`definite`), plus the phase-2 library texts release/renew/state return
without an `error_kind`. Matching is exact or by anchored prefix (no
substring on ordinary words); a write-quorum failure counts only as the
public `redis_write_unavailable`. The Lua driver receives the same table as
JSON. A new error string in another client shows up as `other` and fails the
case: extend the table, do not ignore it.

### Parameters

`--name value` or the environment variable `NAME`:

| Parameter | Default | Meaning |
|---|---|---|
| `PLUGIN_DIR` | `kong/plugins/waiting-room` of the repo | plugin tree to test (needs `storage_redis_v7.lua`) |
| `EXTRA_LUA_DIR` | - | added to the Lua path (e.g. a library the tree needs) |
| `CASES` | `all` | comma list of cases |
| `XFAIL_CASES` | `none` | strict gate by default. Opt-in expected failures for today's client: `--xfail-cases ambiguous_pause,ambiguous_late,failover_kill,failover_pause` reproduces the old-client result (exit 0). An expected failure covers only `after_promotion_unaffected_calls_succeed_within_<N>s` (failover cases) and `<mode>_<step>_service_resumes_within_recover_timeout` (ambiguous cases); any other failure is FAIL; an unexpected pass is XPASS and does not fail the run. Other cases are rejected |
| `AMBIG_ATTEMPTS` | 3 | setups per ambiguous step until the first write executed |
| `MIN_CASE_SAMPLES` / `MIN_LOAD_SAMPLES` / `MIN_POST_PROMOTION_SAMPLES` | 1 / 10 / 5 | successful Redis samples required per queue (see checks) |
| `RECOVER_TIMEOUT_S` | 60 | the only gated timing (failover, reshard, ambiguous, no quorum) |
| `REDIS_TIMEOUT_MS` | 2000 | plugin `redis_timeout` (schema default) |
| `LEASE_TTL_S` | 30 | lease TTL used by every case |
| `KILL_HOLD_S` / `PAUSE_HOLD_S` | 20 / 35 | fault duration |
| `WARMUP_S` / `POST_FAULT_S` | 5 / 10 | load before / after the fault action |
| `AMBIG_REDIS_TIMEOUT_MS` / `AMBIG_BLOCK_MS` | 1000 / 3000 | `redis_timeout` and block length in `ambiguous` |
| `CONCURRENCY_THREADS` | 200 | simultaneous admits |
| `HANG_GUARD_S` | 30 | a call longer than this counts as a hang |
| `REPLICAS_PER_PRIMARY` | 1 | 1 or 2 |
| `NODE_TIMEOUT_MS` | 5000 | `cluster-node-timeout` |
| `SAMPLE_INTERVAL_MS` | 200 | Redis sampling period |
| `RESTY_SHDICTS` | `waiting_room_store 16m,kong_locks 4m,kong 4m` | shared dicts declared for `resty` |
| `IT_SUBNET_PREFIX` | `172.29.214` | /24 used by the suite |
| `CASE_TIMEOUT_S` | 420 | driver killed after this |

A full run takes about 6 minutes. `rig/integration/cleanup.sh wr-it-<run-id>`
removes one run's leftovers after a SIGKILL (only resources labelled
`wr-it.project=wr-it-<run-id>`; it refuses any other name).
Offline tests: `python3 -m unittest discover rig/tests` (`test_it_*.py`).
