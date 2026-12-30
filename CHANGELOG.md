# Changelog

All notable changes to the waiting-room plugin are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/) and the project uses
[Semantic Versioning](https://semver.org/).

## [2.0.0-rc.10] - 2026-12-31

- Fixed: `kong_waiting_room_build_info` was missing where another plugin than the
  `prometheus` of Kong serves the metrics, from its own copy of that library. It
  is now kept where all other metrics of this plugin are. After a `kong reload`
  the version before is still there for up to 30 seconds.

## [2.0.0-rc.9] - 2026-12-30

- New metric `kong_waiting_room_build_info{version="..."}`: the version that each
  node has loaded, with its `-rc.N`. The Admin API of Kong leaves that part out,
  and after an update the files on the disk are newer than what runs, until Kong
  reloads. The Grafana dashboard counts the nodes by version.

## [2.0.0-rc.8] - 2026-12-30

- Fixed: the backend could see the pass of a guest. Kong reads
  `X_Waiting_Room_Pass`, or any name with `_` in place of a `-`, as
  `X-Waiting-Room-Pass`, but it does not remove such a name when it removes the
  usual one. The plugin removes all 8 names now. Which passes are good has not
  changed.
- The README said that after a rise of `admit_rate` up to about 20% more people
  than the new rate can come in during 10 s. It says now where they come from,
  and what we measured.
- Tested: about 1000 requests with damaged, unsigned and wrongly signed passes
  and tickets, with `enforce` on and off. No answer was a 500. With it on, only
  a pass signed for this guest and this queue got through; with it off, nobody
  was refused.

## [2.0.0-rc.7] - 2026-12-30

- Security: with `identity.source: header`, a guest could pose as another user.
  Kong reads `X_User_Id` as `X-User-Id`. Seen on Kong 3.5.0 even when a proxy or
  a plugin had set the right header, and on 3.9.5 when it had removed it. So one
  guest could take many numbers. Only the exact name counts now, and a request
  that has the header twice, or more than 1000 headers, has no identity. The
  other sources were not affected.
- Fixed: when root starts Kong with a `KONG_PREFIX` that belongs to root, no
  queue ever opened: guests got 503 `unavailable`, or a pass with `enforce:
  false`. The workers run as another user and could not make their lock files
  there. The log said `cannot open the lock file`. The master process makes
  these files now.

## [2.0.0-rc.6] - 2026-12-30

- Fixed: on a node with many workers and many busy queues, a few guests got 503
  `unavailable`, and a few numbers were given to nobody. All queues of a node
  shared one lock file. There are 32 more now, `waiting-room.lock.0` to `.31` in
  the prefix of Kong. With 32 workers and 100 busy queues, 84 of about 57,000
  requests failed in a test, and 0 to 4 do now.
- A node that is that busy may answer later than before: with an answer of Redis
  in hand it waits for its lock until 1.7 s after the call was made. Before, it
  gave up after 0.2 s, and the guest got 503.

## [2.0.0-rc.5] - 2026-12-30

- Fixed: a request that was under way while Kong loaded a configuration in which
  the plugin has another id got 503 `unavailable`.
- Fixed: a node with more than 64 queues opened new connections to Redis all the
  time. With 200 queues it ran out of ports after about a minute, and calls
  failed with `cannot assign requested address`. Not with Redis Cluster.
- `tools/grafana/waiting-room.json`: a dashboard for Grafana.
- Tested: 100 queues on one node. The README says what a queue costs.
- Tested: another version of the plugin while people wait, and the way back. The
  README says how to go from one 2.x to the next.
- Tested: other settings while people wait. The README says for each setting
  what that means for them, and that loading the configuration again and again
  does nothing to them.

## [2.0.0-rc.4] - 2026-12-30

- Works with Kong 3.5.0 to 3.8.0 as well. LuaRocks installs `lua-resty-jwt` for
  a Kong older than 3.8. A Kong older than 3.5 gets a line in the log that says
  why its queues do not open.
- Tested with a database and in hybrid mode. A control plane no longer warns
  that the shared dict is missing: it serves no queue and needs none.
- Tested with Valkey 8 and 9.
- Tested with TLS to Redis, Sentinel and Cluster. The README now says that the
  name in the certificate is checked only when `redis.server_name` is set, and
  how Kong gets to trust a CA of your own.
- The README names all the commands that an ACL user of Redis needs. Those for
  Sentinel and Cluster were missing; without them no queue opens.
- The README has a Dockerfile for an image with the plugin. The way it told
  before, `--tree` with `--deps-mode=all`, replaced LuaRocks' list of what Kong
  has, so a later `luarocks install` in that image could install it again.

## [2.0.0-rc.3] - 2026-12-30

- `tools/fake-server/client.js`: a sample client for the browser, with an
  example page.
- The README of the plugin has an example for Kubernetes.
- `tools/alerts/waiting-room.rules.yml`: alert rules for Prometheus.
- New metrics: `kong_waiting_room_passed_total`, requests let in with a good
  pass, and `kong_waiting_room_enforce`, `0` when `enforce` is off. The
  counters without a `reason` are there with 0 before their first event.
- In `kong_waiting_room_rejected_total` a second `POST` of the same user at the
  same moment now has the reason `busy`. Its answer is still `unavailable`.
- `kong_waiting_room_rejected_total` has a new label `role`: `queue_endpoint` or
  `pass_check`, the one that refused.
- The log says what a call to Redis was waiting for when its time ran out. When
  the DNS does not answer, it now names the connection, not only a timeout.

## [2.0.0-rc.2] - 2026-12-29

- The worker that keeps a node in step with Redis no longer holds on to memory:
  it grew by about 1 MB for each queue in 6 minutes and then gave it back.

## [2.0.0-rc.1] - 2026-12-29

A new plugin under the same name. The configuration, the client API and the
keys in Redis have nothing in common with 1.0.0-rc.1, and nothing is migrated.
It lets people in at a rate; 1.0.0-rc.1 limited how many requests run at once,
which is now the task of
[kong-plugin-backend-guard](https://github.com/xuantu55/kong-plugin-backend-guard).

- A queue in front of an API: guests take a number, ask for their turn, and get
  a signed pass that the API route checks without Redis.
- One queue across all Kong nodes, through Redis (standalone, Sentinel or Redis
  Cluster).

## [1.0.0-rc.1] - 2026-12-16

The old design. Do not use it: when many people in a row take a place and
leave, the queue can stand still for minutes, until their places expire. It
gets no more fixes. Its files and its changelog are at the tag.

[2.0.0-rc.10]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.10
[2.0.0-rc.9]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.9
[2.0.0-rc.8]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.8
[2.0.0-rc.7]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.7
[2.0.0-rc.6]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.6
[2.0.0-rc.5]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.5
[2.0.0-rc.4]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.4
[2.0.0-rc.3]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.3
[2.0.0-rc.2]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.2
[2.0.0-rc.1]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.1
[1.0.0-rc.1]: https://github.com/xuantu55/kong-plugin-waiting-room/tree/v1.0.0-rc.1
