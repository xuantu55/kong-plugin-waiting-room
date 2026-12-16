# Vendored: kong-redis-cluster (`resty.rediscluster`)

| | |
|---|---|
| Origin | https://github.com/Kong/resty-redis-cluster, tag `1.8.0` (rock `kong-redis-cluster 1.8.0-0`) |
| Files | `lib/resty/rediscluster.lua` -> `kong/plugins/waiting-room/vendor/resty/rediscluster.lua`, `lib/resty/xmodem.lua` -> `kong/plugins/waiting-room/vendor/resty/xmodem.lua` |
| License | Apache License 2.0, copied unchanged to `kong/plugins/waiting-room/vendor/LICENSE` |
| Module names | `kong.plugins.waiting-room.vendor.resty.rediscluster`, `kong.plugins.waiting-room.vendor.resty.xmodem` |

## Why vendored

Kong Enterprise bundles an unpatched `resty.rediscluster` under the same module
name, and the plugin needs the patches below. Loading the patched copy
under the plugin's own namespace means the plugin never picks up another copy
by accident and installs stay one rock. Once the patches are merged upstream,
replace this directory by a rockspec dependency with a minimum version
(transport design decision D2).

## Changes against upstream 1.8.0

The public repository starts from a single commit that already contains the patched file, so this list is the
record of what differs from upstream `1.8.0`. `rediscluster.lua` carries a modification notice in its header
pointing here.

0. Require rewrite only: `require "resty.xmodem"` ->
   `require "kong.plugins.waiting-room.vendor.resty.xmodem"`. `resty.redis`,
   `resty.lock`, `resty.openssl.digest`, `resty.string` and `table.new` are
   bundled with Kong 3.9 OSS and stay as they are.
1. Multi-key same-slot `eval`/`evalsha` (`_do_eval_cmd`). Upstream rejects
   any `numkeys > 1` ("Cannot execute eval with more than one keys for redis
   cluster"); every waiting-room V7 script declares 7 keys under one hash tag.
   The patch collects the declared keys, rejects a call with fewer keys than
   `numkeys`, and checks them with the library's own `keys_share_one_slot()`
   (hash tag + CRC16). Keys in one slot go on unchanged (routed by the first
   key); keys in several slots return "Cannot execute eval with keys in
   different slots for redis cluster" and nothing is sent. Pipelines are not
   touched. About 12 lines; to be proposed upstream.
2. `NOSCRIPT` returned without a slot refresh (`handle_command_with_retry`).
   Upstream treats every error reply other than `MOVED`/`ASK`/`CLUSTERDOWN` as
   a possible node failure and refreshes the whole slot map inside the failing
   call (3 admin commands). A `NOSCRIPT` reply proves the node is up and owns
   the slot; only its script cache is empty, which happens on every new
   primary after a failover. The patch returns the error at once and puts the
   healthy connection back in the pool, so the caller's `EVAL` fallback does
   not cost one refresh per script and worker after each failover (design
   decision D3; the api7 fork has the same early return). To be proposed
   upstream together with change 1.
3. Slot-fetch walk continues past a failed check (`try_hosts_slots`).
   Upstream ends the whole walk at the first node that accepts TCP but fails
   AUTH, the cluster-state check or the version check. A frozen node (accepts
   TCP, never answers) as the first seed then fails every `new()` of a cold
   worker and every refresh, and with a single seed nothing can route around
   it. The patch records the error, closes that connection and tries the
   next node; the total walk budget (`max_connection_timeout`) is now also
   checked after such a failure, not only after a connect failure. Errors of
   all nodes are still returned together when no node answers. About 20
   lines; tested in `tests/vendor_rediscluster_contract.lua`.
4. Refresh lock wait and single-flight refresh (`refresh_slots`). Upstream
   waits up to a hardcoded 5 s for the per-worker refresh lock, and every
   failing call runs its own CLUSTER SLOTS walk once it holds the lock. After
   a failover many requests of one worker fail together, so they queue behind
   each other's walks (measured: 11 s worst latency on the kill rig run).
   (i) the lock wait is `config.refresh_lock_timeout` (seconds, default 5 =
   upstream behaviour); (ii) after getting the lock, a call reuses the last
   refresh result only if a fetch completed after this call began waiting
   for the lock: each cluster name has a fetch sequence number, the call
   records `seq_at_wait` before waiting and reuses only if `seq > seq_at_wait`.
   A failed result is reused too, so request waiters share one failed walk
   instead of serializing walks in an outage; a caller with
   `config.refresh_reuse_failed == false` (the transport's background refresh
   view) declines a failed result and runs its own, wider walk.
   About 15 lines; tested in `tests/vendor_rediscluster_contract.lua`.
5. Per-worker slot maps with a shared change hint (rewritten; `refresh_slots`,
   `run_walk`, `install`, `sync_before_route`).
   Upstream keeps the slot map per worker and refreshes it on `MOVED` or a
   connection error, so after a failover an idle worker's first command still
   goes to the paused old primary and waits a full read timeout (pause rig runs
   recovered in 12-17 s). Earlier revisions shared one map (a record with a
   generation, a publish lock, `prev_sig`) between the workers; three review
   rounds found a race in every version, each needing two workers to agree on a
   (map, generation) pair. This revision has no such pair:
   - Each worker owns its map, one table built completely and stored with one
     assignment (`slots`, `serv_list`, `masters`, `with_host`, `host_ip`,
     `sig`, `epoch`). A command, a pipeline, `scan_all` and `flushall` read the
     reference once and use that map to their end; an install replaces the
     reference only.
   - The lock dict holds one counter per cluster,
     `rediscluster:slot_hint:<name>`, changed only with `incr`. It means
     "someone saw a change, fetch on your next use" and carries no content.
     Before each routing attempt (a command, a pipeline, `scan_all`, an
     all-master command such as `flushall`) a worker compares it with the value
     it has acted on (one `dict:get`); a difference starts a `hint` walk before
     the command is sent. A worker announces (incr) only when it was up to date and
     found the change by its own evidence, so there is no storm. A lost,
     doubled, reordered, flushed or failed counter costs one extra walk or one
     missed hint; the worker's own evidence covers a missed one. The record
     keys of earlier versions are never read; a changed install deletes them
     so a rollback cannot adopt a stale record. Without the dict a worker
     simply has no hint.
   - A walk starts on evidence: first init, `MOVED` (no walk when the map
     already sends the slot there; the answering node and the MOVED target are
     asked first, for a pipeline's MOVED too; the target may be an IPv6 address,
     bare or in brackets, or have an empty host, which means the answering
     node's), a second or unparsable `ASK`, a connect failure or socket
     error (also in AUTH, READONLY, ASKING setup), a cluster-level error reply
     (`CLUSTERDOWN`, `MASTERDOWN`, `LOADING`, `READONLY`, `TRYAGAIN`: the reply
     starts with the code, or is the Redis 6 `ERR Error running script ...
     -CODE ...` wrapper), no node or slot in the map, a changed hint, and the
     transport's background timer. Any other error reply (`WR_V7_*`,
     `WRONGTYPE`, `NOSCRIPT`, `BUSY`, syntax errors, AUTH rejections) never
     walks and the connection goes back to the pool. A pipeline's replies use
     the same classifier, and a pipeline's MOVED, refused by the limiter, is
     followed to its target like a single command's.
   - Single-flight per worker and cluster (patch 4's sequence rule), one lock
     for init and refresh, keyed by worker id and pid, with an `exptime` of
     the walk budget plus 1 s so a killed walker frees it.
   - Limiter: walk starts are at least 250 ms apart for every reason; a walk
     that installs no different map (a `hint` walk is never a miss) is a miss and
     delays the next walk by min(1 s, 100 ms * 2^(misses-1)) * random(0.5..1);
     during that delay only `MOVED` and the background view may walk. A MOVED
     refused by the limiter is followed straight to its target.
   - Hard deadline: the walk's client gets a socket proxy (the technique of
     `share_budget` in `redis_transport.lua`) that, before every connect, TLS
     handshake, send and receive, sets the timeouts to `min(configured, time
     left)` and refuses with "walk deadline" under 1 ms. OpenResty re-arms the
     read timeout after every partial read, so a sized receive is made of
     `receiveany` calls with the deadline checked between them. The AUTH
     reconfigure hook runs only while the node's deadline allows, and its retry
     is not sent after an overrun. Each node gets at most
     a third of the budget (`max_connection_timeout`, default 10 s); a reply
     read after the deadline is dropped, never installed. `INFO server` runs
     only when the worker has no map; a refresh is AUTH (new connection),
     CLUSTER INFO, CLUSTER SLOTS.
   - Install rules against the worker's own map and epoch
     (`cluster_current_epoch` of the CLUSTER INFO the walk reads): no map or
     higher epoch with another signature installs; the same signature keeps
     the tables (and raises the epoch); the same epoch with another signature
     installs on evidence (MOVED, ASK, a connection error, a cluster-level
     error, a missing slot); after a `hint` or background walk the worker's map
     is kept and the walk counts as confirmed (the hint is seen, no miss, no
     second opinion): a real failover raises the epoch, and a wrong map
     produces evidence. The walk goes on past such a reply, so a later node
     showing the worker's own map at a higher epoch still raises the epoch. A
     lower epoch is never installed while any node of the walk reports an epoch
     at least as high (a candidate rejected by the MOVED check, and the epoch
     of a CLUSTER INFO with `cluster_state:fail`, count), except for a rebuilt
     cluster: evidence, no node at the current epoch, and either every node of
     the list tried, all reporting a lower one, or two evidence walks in a row
     that end without a usable candidate on the same lower-epoch signature
     (retired addresses that drop silently can spend the whole budget before
     the list ends; the worker remembers that signature, and any install or
     any node at an epoch at least the current one clears it, and so does
     every evidence walk that does not end on it, a walk without a candidate
     included; the memory also names the installed map it was written against
     and is ignored and cleared once another map is installed; a hint or
     background walk neither reads nor writes it). A background walk that
     keeps the map after a same-epoch disagreement is confirmed, not a miss.
     Known limit, not fixed: the keyless all-master paths (`scan_all`,
     `flushall`, `flushdb`) get no MOVED evidence, so after a same-epoch master
     IP change they can stay on the old address until a keyed command or a
     higher epoch corrects the map; the plugin uses none of them. Before it installs, a walk
     reads the installed map again: it never installs a lower epoch than the
     installed one (another walk of the worker may have finished while it
     waited, e.g. after its lock was lost) and keeps the map when the
     signature is the same. A candidate that does not map the `MOVED` slot to the MOVED
     target is skipped; an empty reply or a range without a master is invalid.
     The signature covers every range with all its nodes, host, port and the
     announced IP.
   Walk order: after MOVED the answering node and the target, then the last
   good node, the masters and the other nodes of the map, then the seeds; a
   cold worker has the seeds only; nodes that failed within 5 s go last. The
   transport's background refresh keeps its caller and its wider budget. The
   walk no longer reads CLUSTER NODES. A command or pipeline retry forced to
   a queued MOVED target (the limiter refused the walk) routes by the map
   instead when its own hint check installed a new one since the group was
   routed. Tested in
   `tests/vendor_rediscluster_contract.lua` (N1-N39, N31b, S5-S12).
   Known limits (documented, not fixed): a RESP line read (`*l`) that trickles
   can overrun the node's slice by one read timeout; a user AUTH reconfigure
   hook that yields cannot be interrupted (the library checks the clock before
   and after it, not during).
