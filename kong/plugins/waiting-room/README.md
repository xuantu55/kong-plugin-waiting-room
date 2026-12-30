# waiting-room

Kong plugin that lets signed-in users wait in a numbered queue before they reach an API. People are let in at the rate you set (`admit_rate`), in the order they came, across all Kong nodes that share one Redis. Tested on Kong OSS 3.9.1 and 3.9.5, Redis 6.2, 7.2, and 8, and Valkey 8 and 9. Licensed under Apache-2.0.

## What it does / what it does not do

- `queue_endpoint`: a user takes a number (`POST`), asks for the turn (`GET`), and gets a signed pass when the number is called. When nobody waits, the `POST` answers with the pass. The plugin answers itself; the upstream of this route is never called.
- `pass_check`: checks the pass on protected API routes. It does not use Redis.
- PRIORITY 900: runs after `jwt`, `oauth2`, `key-auth`, `basic-auth`, `acl`, `rate-limiting`; before `backend-guard` (880).
- It limits how fast people enter, not how many requests run at once. It does not replace [backend-guard](https://github.com/xuantu55/kong-plugin-backend-guard), which caps the requests in flight; the two work together.
- Kong must know who the user is: an authentication plugin runs before this one.
- A pass can be used until it expires, by that user only. After that the user queues again.
- When the queue holds `max_queue` people, newcomers get 503 `queue_full`.

## Install

The plugin needs Kong 3.5 or later. An older Kong does not call the function that hands a plugin its configuration: the plugin logs an error when a worker starts, and no queue opens. A valid request to a `queue_endpoint` then gets 503 `unavailable`, or a pass with `enforce: false`.

1. Install from a checkout:

   ```bash
   luarocks make kong-plugin-waiting-room-2.0.0rc10-1.rockspec
   ```

   This also installs `kong-redis-cluster` 1.8.0 from luarocks.org, for which LuaRocks needs `curl` or `wget`, and `lua-resty-jwt` 0.2.3 when Kong is older than 3.8, the first version that has it. Use LuaRocks 3.12 or later. If you copy the files instead, copy `kong/plugins/waiting-room/`; it holds all the Lua code of the plugin. A Kong older than 3.8 then still needs `lua-resty-jwt`.

   To build an image, let LuaRocks run in `kong:3.9.5`, which has 3.12, and copy the result into your version of Kong, here 3.9.1:

   ```dockerfile
   FROM kong:3.9.5 AS rocks
   USER root
   RUN apt-get update && apt-get install -y curl
   COPY --from=kong:3.9.1 /usr/local/lib/luarocks/rocks-5.1/ /rocks/lib/luarocks/rocks-5.1/
   COPY . /src
   RUN cd /src && luarocks make --tree /rocks *.rockspec

   FROM kong:3.9.1
   COPY --from=rocks /rocks/ /usr/local/
   ```

   The first `COPY` gives LuaRocks the list of what your Kong has. Without it, the tree also gets another version of `lua-resty-openssl`, which then replaces the one of Kong, and the list that the image ends up with names no library of Kong.

2. Enable the plugin:

   ```bash
   export KONG_PLUGINS=bundled,waiting-room
   export KONG_NGINX_HTTP_LUA_SHARED_DICT="kong_waiting_room 32m"
   ```

   If `KONG_NGINX_HTTP_LUA_SHARED_DICT` already has entries, append:

   ```text
   a 50m; lua_shared_dict kong_waiting_room 32m
   ```

   The plugin works with a declarative config, with a database, and in hybrid mode. In hybrid mode, install and enable it on the control plane and on every data plane. Only the data planes need the shared dict, Redis, and the environment variables that a config names as `{vault://env/...}`.

3. Only Redis Cluster mode uses `kong-redis-cluster`. After a copy install, standalone and Sentinel mode work without it.

Without the shared dict, on any node but a control plane: each worker logs a warning when it starts, and every `queue_endpoint` answers 503 `unavailable` (a pass with `enforce: false`). `pass_check` still verifies passes.

Shared dict size: a waiting user takes two 128-byte pieces, 256 bytes, on each node that gave the user a number. `32m` holds about 130,000 users. When it is full the queue goes on, but one user may get more than one number.

## Examples

A queue in front of one API. Users sign in with a JWT; the `jwt` plugin checks it. Set the signing key in the environment, for example `WR_KEY_2026_12`, with at least 32 random bytes; every node needs the same one. The consumer `app` stands for the issuer of your tokens: put its `iss` in `key` and its secret in `secret` (for RS256: `algorithm: RS256` and `rsa_public_key`).

```yaml
_format_version: "3.0"
consumers:
  - username: app
    jwt_secrets:
      - { key: app, secret: replace-with-the-secret-of-your-issuer }
services:
  - name: queue
    url: http://127.0.0.1:1   # never called: the plugin answers
    routes:
      - name: queue
        paths: ["/queue"]
    plugins:
      - name: jwt
      - name: waiting-room
        config:
          role: queue_endpoint
          queue: loan
          identity: { source: jwt_claim, name: sub }
          signing_keys:
            - { id: "2026-12", secret: "{vault://env/wr-key-2026-12}" }
          admit_rate: 50
          redis: { mode: standalone, host: redis.internal }
  - name: api
    url: http://api.example.com
    routes:
      - name: api
        paths: ["/api"]
    plugins:
      - name: jwt
      - name: waiting-room
        config:
          role: pass_check
          queue: loan
          identity: { source: jwt_claim, name: sub }
          signing_keys:
            - { id: "2026-12", secret: "{vault://env/wr-key-2026-12}" }
```

For Redis Sentinel, use this `redis` part:

```yaml
redis:
  mode: sentinel
  sentinel_master: mymaster
  sentinel_nodes:
    - { host: sentinel-1.example.com, port: 26379 }
    - { host: sentinel-2.example.com, port: 26379 }
    - { host: sentinel-3.example.com, port: 26379 }
  password: "{vault://env/redis-password}"
```

For Redis Cluster:

```yaml
redis:
  mode: cluster
  cluster_nodes:
    - { host: redis-1.example.com, port: 6379 }
    - { host: redis-2.example.com, port: 6379 }
    - { host: redis-3.example.com, port: 6379 }
  password: "{vault://env/redis-password}"
```

### Kubernetes

The same queue for the Kong Ingress Controller, with the secrets in a `Secret` (tried with controller 3.5 and Kong 3.9). `jwt` is your own `KongPlugin` for the sign-in.

```yaml
apiVersion: v1
kind: Secret
metadata: { name: waiting-room, namespace: shop }
stringData:      # each value is JSON, so the inner quotes belong to it
  signing-key: '"replace-with-at-least-32-random-bytes"'
  redis-password: '"replace-with-the-password-of-redis"'
---
apiVersion: configuration.konghq.com/v1
kind: KongPlugin
metadata: { name: waiting-room-queue, namespace: shop }
plugin: waiting-room
config:
  role: queue_endpoint
  queue: loan
  identity: { source: jwt_claim, name: sub }
  signing_keys: [{ id: "2026-12" }]
  admit_rate: 50
  redis: { mode: standalone, host: redis.shop.svc.cluster.local }
configPatches:
  - { path: /signing_keys/0/secret, valueFrom: { secretKeyRef: { name: waiting-room, key: signing-key } } }
  - { path: /redis/password, valueFrom: { secretKeyRef: { name: waiting-room, key: redis-password } } }
---
apiVersion: configuration.konghq.com/v1
kind: KongPlugin
metadata: { name: waiting-room-check, namespace: shop }
plugin: waiting-room
config:
  role: pass_check
  queue: loan
  identity: { source: jwt_claim, name: sub }
  signing_keys: [{ id: "2026-12" }]
configPatches:
  - { path: /signing_keys/0/secret, valueFrom: { secretKeyRef: { name: waiting-room, key: signing-key } } }
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: queue
  namespace: shop
  annotations: { konghq.com/plugins: "jwt,waiting-room-queue" }
spec:
  parentRefs: [{ name: kong }]
  rules:
    - matches: [{ path: { type: PathPrefix, value: /queue } }]
      backendRefs: [{ name: api, port: 80 }]      # never called, but a route needs one
```

Then add `waiting-room-check` to `konghq.com/plugins` of the route of your API.

- The plugin has to be in the Kong image, or in a ConfigMap that is mounted as `kong/plugins/waiting-room`: `kubectl create configmap kong-plugin-waiting-room --from-file=kong/plugins/waiting-room`. The shared dict of [Install](#install) is needed in both cases. With the Helm chart `kong/kong` these are `plugins.configMaps: [{ name: kong-plugin-waiting-room, pluginName: waiting-room }]` and `env.nginx_http_lua_shared_dict: kong_waiting_room 32m`.
- `Secret`, `KongPlugin` and route have to be in one namespace.
- The pods do not take a new config at the same moment. After you turn blocking on, call the API without a pass until you have seen only 403 for a while, before you count on it.

## Identity

Both roles must use the same `queue` name and the same `identity` settings.

| `identity.source` | Value comes from |
|-------------------|------------------|
| `consumer` | The id of the Kong consumer. An anonymous consumer does not count. Each user needs a consumer of their own |
| `credential` | The id of the credential. Each user needs one of their own |
| `jwt_claim` | The claim `identity.name` of the token that the `jwt` plugin checked, together with the consumer. Use it when all users share one consumer |
| `header` | The request header `identity.name` |

Rules:

- Every issuer of tokens needs its own consumer. Two issuers must not share one consumer if both can produce the same claim value.
- A claim must be a string that is not empty, or an integer up to 2^53 - 1. Larger integers are refused, because two users could become one: use strings.
- With `header`, the plugin cannot know who set the header. The layer in front of Kong must remove the header that a client sends, then set a trusted value. Only the exact name counts: `X_User_Id` is not `X-User-Id`. A request that has the header twice, or more than 1000 headers, has no identity.

Without identity, `queue_endpoint` returns 401 `identity_missing` (even when `enforce: false`). `pass_check` with `enforce: false` allows the request and counts `would_reject_total`.

## Rollout

1. Set `enforce: false` in both roles. `queue_endpoint` gives out real numbers but answers each with a pass at once, and `pass_check` lets every request through. Only a request without identity still gets 401 from `queue_endpoint`, because a pass needs a user.
2. Look at the metrics. `would_wait_total` counts the users who would have waited, `would_reject_total` the API calls that would have been refused, by reason. `pass_missing` there means a client that does not use the queue yet.
3. Set `enforce: true` in `queue_endpoint` first. Wait at least `pass_ttl`. Then set it in `pass_check`. The other order sends everybody back to the queue at once: passes signed during the dry run are refused once `pass_check` enforces.

`admit_rate: 0` pauses the queue: users can still take a number, and nobody new is let in. Passes that are out stay good.

## Configuration

The plugin cannot be set on a consumer. Protocols: `http` and `https`.

Instances with the same `queue`, `redis` and `redis.key_prefix` are one queue. Give them the same settings: while `admit_rate` differs, the rate lies between the two values. `config_conflict` is 1 while `admit_rate`, `claim_window`, `max_queue` or `ticket_ttl` differ, and on a node where two plugins with the same `queue` have it in different places in Redis. It does not see other differences.

| Field | Default | Role | Rules |
|-------|---------|------|-------|
| `role` | | both | Required. `queue_endpoint` or `pass_check`. |
| `queue` | | both | Required. 1–64 chars, `[A-Za-z0-9_.-]`. Same name on both roles. |
| `identity.source` | | both | Required. `consumer`, `credential`, `jwt_claim`, or `header`. |
| `identity.name` | | both | Required when source is `jwt_claim` or `header`. |
| `signing_keys` | | both | Required array, at least one entry. |
| `signing_keys[].id` | | both | Required string. Unique per list. |
| `signing_keys[].secret` | | both | Required. At least 32 bytes, or `{vault://...}`. Encrypted, referenceable. |
| `enforce` | `true` | both | `false`: dry run (see [Rollout](#rollout)). |
| `admit_rate` | | queue_endpoint | Required. 0–10000 guests per second. `0` pauses admission. |
| `max_queue` | `100000` | queue_endpoint | Integer > 0. The most people who may wait at one time. |
| `claim_window` | `120` | queue_endpoint | 30–600 seconds. How long a turn stays open. Who asks more than 10 s late gets an appointment. |
| `ticket_ttl` | `14400` | queue_endpoint | 600–86400 seconds. How long a user may be away, not how long the wait may be. |
| `pass_ttl` | `600` | queue_endpoint | 30–86400 seconds. Must be at least `claim_window + 10`. |
| `redis` | | queue_endpoint | Required. Must not be set on `pass_check`. |
| `redis.mode` | | queue_endpoint | Required. `standalone`, `cluster`, or `sentinel`. |
| `redis.host` | | queue_endpoint | Required for `standalone`. Forbidden for `cluster` and `sentinel`. |
| `redis.port` | `6379` | queue_endpoint | Port for `standalone`. |
| `redis.database` | `0` | queue_endpoint | Must be 0 for `cluster`. |
| `redis.cluster_nodes` | | queue_endpoint | Required for `cluster`: `{ host, port }` entries. Forbidden otherwise. |
| `redis.cluster_nodes[].host` | | queue_endpoint | Required host for each cluster node. |
| `redis.cluster_nodes[].port` | | queue_endpoint | Required port for each cluster node. |
| `redis.sentinel_master` | | queue_endpoint | Required for `sentinel`. |
| `redis.sentinel_nodes` | | queue_endpoint | Required for `sentinel`: at least one `{ host, port }`. |
| `redis.sentinel_nodes[].host` | | queue_endpoint | Required host for each sentinel. |
| `redis.sentinel_nodes[].port` | `26379` | queue_endpoint | Sentinel port. |
| `redis.sentinel_username` | | queue_endpoint | Optional. Sentinel ACL. Encrypted, referenceable. |
| `redis.sentinel_password` | | queue_endpoint | Optional. Encrypted, referenceable. |
| `redis.username` | | queue_endpoint | Optional Redis ACL user. Encrypted, referenceable. |
| `redis.password` | | queue_endpoint | Optional. Encrypted, referenceable. |
| `redis.ssl` | `false` | queue_endpoint | TLS to Redis, and in mode `sentinel` also to the Sentinels. |
| `redis.ssl_verify` | `true` | queue_endpoint | Accept only a certificate from a CA that Kong trusts. The name in it is checked only when `redis.server_name` is set. |
| `redis.server_name` | | queue_endpoint | With `redis.ssl_verify`, the name that the certificate must have. Also sent as SNI. Set it whenever `redis.ssl` is on. |
| `redis.timeout` | `500` | queue_endpoint | 50–1000 ms, for each step such as connecting. A whole call may take 1.5 s. |
| `redis.key_prefix` | `waiting-room` | queue_endpoint | 1–64 characters `[A-Za-z0-9_.:-]`. Use different prefixes when two separate Kong clusters share one Redis. |

## Choosing the numbers

- `admit_rate`: turns per second. The turns of no-shows (people who leave the queue) are not given to others: with 40% no-shows, about 60% of `admit_rate` really enters. Raise it by looking at the load of the backend, not only at the metrics.
- `pass_ttl`: longer than the time a user needs to finish the flow after admission, and at least `claim_window + 10` seconds.
- `ticket_ttl`: how long a user may be away without polling. It does not limit the wait: a user who keeps asking gets a new ticket in time.
- `max_queue`: divide it by `admit_rate` for the longest wait in seconds. The default at 50 per second is about 33 minutes.

## Changing the settings

You can change the settings while people wait. Give every node the same ones. After a change of `admit_rate`, `claim_window`, `max_queue` or `ticket_ttl`, `config_conflict` is 1 until 30 s after the last node has it. It does not tell when nodes differ in the other settings. A change of something else in Kong does nothing to the people in the queue, even when the whole configuration is loaded again every second.

| Setting | What it means for people who wait |
|---------|-----------------------------------|
| `admit_rate` | They keep their place, and the queue goes at the new rate at once. People with a long wait ask only every 7 to 8.5 s, so after a rise those called in the last 8.5 s can come in together, once: in our test, from 5 to 20 a second, 220 to 245 people in 10 s instead of 200. |
| `max_queue` | They keep their place, even when more people wait than the new value allows. New guests get `queue_full` until there is room. |
| `claim_window` | Shorter: a turn that has been open for longer than the new time is lost (`ticket_expired`). While nodes differ, the shorter time holds. Longer: a turn that is still open stays open for the new time, a lost one does not come back. Appointments stay as they are. |
| `ticket_ttl`, `pass_ttl` | Nothing. The new value is for tickets and passes given from now on. |
| `enforce` | See [Rollout](#rollout). |
| `signing_keys` | See [Changing a signing key](#changing-a-signing-key). |
| Address, login or timeout of the same Redis | They keep their place. After a change of the address, a node may answer 503 `unavailable` for a moment. |
| `redis.key_prefix`, `redis.database`, or another Redis | This is another queue. They get `ticket_expired` and must take a new number, in the order in which they ask. Before that, everybody gets 503 `unavailable` for about 8 s, unless other nodes use the queue in the new place already. Passes stay good. |
| `queue` | This is another queue too, and tickets and passes from before are refused at once (`ticket_invalid`, `pass_invalid`). They must take a new number; for about 8 s they get 503 `unavailable` when they ask for one, unless the queue with that name is in use already. |
| `identity` | A user who has another identity afterwards is another user: tickets and passes from before are refused. |

## Changing a signing key

- The first key in the list signs new tickets and passes. All keys verify.
- To rotate: add the new key last, wait until every node has it, move it first, wait until every node has that too. Then wait `max(ticket_ttl, pass_ttl, 2 * claim_window)` seconds and two minutes more, and remove the old key. `2 * claim_window` is for a late user, whose ticket lives until the appointment; the two minutes cover rounding and the clocks of the nodes, which may differ by up to 5 s. Longer does no harm.
- In an emergency, removing a key cancels every ticket and pass signed with it at once.

## Client contract

Take a number: `POST` to the queue path, with the same auth as your API. No body. Safe to repeat. The answer is a ticket, or a pass when nobody waits.

Poll: `GET` on the queue path with header `X-Waiting-Room-Ticket: <ticket>`.

Call a protected API: send `X-Waiting-Room-Pass: <pass>`.

Sample clients that follow all the rules below: [client.js](https://github.com/xuantu55/kong-plugin-waiting-room/blob/main/tools/fake-server/client.js) for the browser, with an [example page](https://github.com/xuantu55/kong-plugin-waiting-room/blob/main/tools/fake-server/page.html), and [client.py](https://github.com/xuantu55/kong-plugin-waiting-room/blob/main/tools/fake-server/client.py).

All answers of the plugin are JSON, `Cache-Control: no-store`, with `schema_version: 1` and `source: "waiting-room"`.

Waiting (200):

```json
{"schema_version":1,"source":"waiting-room","status":"waiting",
 "ticket":"eyJ...","position":1240,"eta_seconds":25,"retry":{"after_seconds":7.8}}
```

Admitted (200):

```json
{"schema_version":1,"source":"waiting-room","status":"admitted",
 "pass":"eyJ...","pass_expires_in":600}
```

Error:

```json
{"schema_version":1,"source":"waiting-room","status":"error",
 "reason":"ticket_expired","message":"...","retry":{"after_seconds":1.4}}
```

| HTTP | `reason` | Where | App action |
|------|----------|-------|------------|
| 401 | `identity_missing` | queue or API (`pass_check` only when `enforce: true`) | Sign in again |
| 400 | `ticket_invalid` | queue | Drop ticket, `POST` once more |
| 410 | `ticket_expired` | queue | Drop ticket, `POST` again; tell the user that they must queue again |
| 405 | `method_not_allowed` | queue | Bug: only `POST` and `GET` |
| 503 | `queue_full` | queue | Queue is full; `POST` again after `after_seconds` |
| 503 | `unavailable` | queue | Keep ticket if any; retry after `after_seconds`. Also for the second of two `POST`s that one user sends at the same moment, for example from two tabs |
| 403 | `pass_missing`, `pass_expired`, `pass_invalid` | API | Drop pass, wait `after_seconds`, then `POST` for a new number |

App rules:

1. If the body includes `ticket`, replace the stored ticket. If it includes `pass`, store the pass and drop the ticket.
2. Wait for `after_seconds` before polling again. Polling early does not help. If a user is more than 10 s late for an open turn, they get a new appointment; missing that by more than 10 s or staying away longer than `claim_window` loses the turn.
3. Persist ticket and pass across app restarts; on open, poll with the old ticket.
4. `eta_seconds` may be `null` when unknown: show a generic waiting state, not a number.
5. `after_seconds` is present while waiting and on errors, including when the queue is paused. It is omitted when admitted.
6. `position` 0 while `status` is still `waiting` means a late guest with a fixed appointment time; `after_seconds` can be almost 2 × `claim_window`. Do not count down in the app instead of asking.
7. 429 from `backend-guard` is not a queue error. If `source` is `"backend-guard"`, retry the same request with the same pass after `after_seconds`. Do not `POST` for a new number. 503 `guard_unavailable` from `backend-guard` is the same: the request never reached the backend.
8. 429 without `source` (for example `rate-limiting` before the queue): keep ticket and pass; retry after `Retry-After`, or wait 5 s plus random 0–2 s if the header is missing.
9. `Retry-After` is `after_seconds` rounded up for clients that ignore the body.
10. For a web app on another origin, configure CORS to allow `X-Waiting-Room-Ticket` and `X-Waiting-Room-Pass`, and expose `Retry-After` via `Access-Control-Expose-Headers`.
11. Tickets and passes bind to the user. On logout or account switch, delete both.
12. In a browser, let all tabs share the ticket and the pass. Tabs that ask at the same moment can get a ticket each: keep them all, ask with one of them, and drop only the one that an answer has ended. Start each wait when an answer comes, not from another timer. Chrome runs timers that were started by timers only once a minute in a tab that is hidden for 5 minutes, and a turn is late after 10 s.

## Redis

- Set `maxmemory-policy noeviction` so queue data is not evicted.
- With replicas, set `min-replicas-to-write 1`. Then a primary that is cut off from its replicas stops taking writes, and two primaries do not give out the same numbers.
- An ACL user needs the keys `~waiting-room:*` (your `key_prefix`) and these commands:
  - every mode: `+eval +evalsha +info +time +expire +@hash`
  - a `database` other than 0: `+select`
  - mode `sentinel`: `+role`, and for the user of the Sentinels `+sentinel|get-master-addr-by-name`
  - mode `cluster`: `+cluster|info +cluster|nodes +cluster|slots`, and `+asking` for the time in which a slot moves to another node

  Without `INFO` the script stops with an error: it reads the `run_id` of the server to see that the primary changed.
- With TLS (`ssl: true`), leave `ssl_verify` on and set `server_name` to a name that is in the certificate of every Redis node, and of every Sentinel. Without `server_name`, any certificate from a CA that Kong trusts is accepted; without `ssl_verify`, any certificate at all. For a CA of your own, set `KONG_LUA_SSL_TRUSTED_CERTIFICATE=system,/path/to/ca.crt` on the Kong nodes.
- At least one Kong node must reach Redis at intervals of less than 5 s, or the queue nearly stands still.

## Metrics

They need Kong's `prometheus` plugin. When its shared dict `prometheus_metrics` is full (5 MB by default), a metric that is not in it yet stays away until there is room, as for every other plugin. No user id is in a metric or a log line. Exported names are `kong_waiting_room_*` with label `queue` unless noted.

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `kong_waiting_room_serving` | gauge | `queue` | The last number that is let in, rounded down |
| `kong_waiting_room_tail` | gauge | `queue` | Last number given out |
| `kong_waiting_room_waiting` | gauge | `queue` | Numbers whose turn has not come, also of people who left |
| `kong_waiting_room_sync_age_seconds` | gauge | `queue` | Seconds since the last Redis command on this node got a reply |
| `kong_waiting_room_recovering` | gauge | `queue` | `1` while Redis data is recovering |
| `kong_waiting_room_config_conflict` | gauge | `queue` | `1` when nodes or plugin instances disagree on `admit_rate`, `claim_window`, `max_queue` or `ticket_ttl`, or when a node has this queue in two places in Redis |
| `kong_waiting_room_enforce` | gauge | `queue` | `1` when guests really wait, `0` when `enforce` is off in every `queue_endpoint` of the queue |
| `kong_waiting_room_issued_total` | counter | `queue` | Numbers given out |
| `kong_waiting_room_admitted_total` | counter | `queue` | Passes given out (not people: a guest who asks again while the turn is open counts twice) |
| `kong_waiting_room_passed_total` | counter | `queue` | Requests that `pass_check` let in with a good pass |
| `kong_waiting_room_late_total` | counter | `queue` | Late appointments issued |
| `kong_waiting_room_expired_total` | counter | `queue` | Tickets refused because the turn was missed |
| `kong_waiting_room_would_wait_total` | counter | `queue` | Guests admitted only because `enforce` is off |
| `kong_waiting_room_recovery_windows_total` | counter | `queue` | Redis recovery windows opened |
| `kong_waiting_room_rejected_total` | counter | `queue`, `reason`, `role` | Requests refused, by the `reason` of the answer and by the `role` that refused: `queue_endpoint` or `pass_check`. Only the second of two `POST`s that one user sends at the same moment has its own, `busy`: that is no failure |
| `kong_waiting_room_would_reject_total` | counter | `queue`, `reason` | Requests allowed only because `enforce` is off |
| `kong_waiting_room_dict_free_bytes` | gauge | (none) | Free bytes in `kong_waiting_room` |
| `kong_waiting_room_build_info` | gauge | `version` | Always `1`. The version that the node has loaded, with its `-rc.N`: the Admin API of Kong leaves that out, and the files on the disk may already be newer. After a `kong reload` the version before is still there for up to 30 seconds |

[`tools/alerts/waiting-room.rules.yml`](https://github.com/xuantu55/kong-plugin-waiting-room/blob/main/tools/alerts/waiting-room.rules.yml) has alert rules for Prometheus: a queue that stands still or is full, a node without Redis, new guests or passes that are refused, an API that lets nobody in, settings that differ, and recoveries that come too often. There is none for the free bytes: they also fall when old tickets wait to be cleaned up.

[`tools/grafana/waiting-room.json`](https://github.com/xuantu55/kong-plugin-waiting-room/blob/main/tools/grafana/waiting-room.json) is a dashboard for Grafana, tested with 11.6 and 12.3: how many people wait and for how long, how fast they come in, who is refused and why, what a dry run would have done, and how many nodes run each version. Import it and choose your Prometheus.

## When something fails

Normal Redis recovery takes about 7.5 s when nodes call Redis often. It lasts longer if every node calls Redis slower than once every 0.5 s.

| Situation | Guest with a pass | Guest waiting | New guest | Over `admit_rate` |
|-----------|-------------------|---------------|-----------|-------------------|
| Redis down | Unaffected | Still answered; `serving` frozen; `eta_seconds` null except tickets with an appointment (`nb`) | 503 `unavailable` | None |
| Redis back, data intact | Unaffected | Queue moves again after ~7.5 s | 503 ~7.5 s longer | None if nodes reconnect within 5 s; with 15 s skew between nodes, short peaks around 116% |
| Failover loses the last seconds of writes | Unaffected | Keeps their number | Extra 503 ~7.5 s | Same as row above |
| Failover as above, and the node that just took a number dies with the primary | Unaffected | Keeps their number | Two guests may get the same number | Bursts up to the number of duplicates |
| Redis wiped, Kong nodes still up | Unaffected | Keeps number; 503 while recovering, not 410 | 503 ~7.5 s | Same as Redis back; late lane busier for one `claim_window` |
| Redis wiped and every Kong node restarts | Unaffected | Must take a new number | New numbers | None |
| Two Redis primaries both accept writes | Unaffected | Queue continues | Two guests may get the same number | Up to 2× `admit_rate` |
| Redis reply lost | Unaffected | Unaffected | The guests of that call get 503 and `POST` again | None; queue slows, numbers are not reused |
| Worker dies or reload | Unaffected | Continues | Those in the call that was cut `POST` again | None |
| New Kong node while Redis is down | Unaffected | That node answers 503; client retries another node | 503 on that node | None |
| Shared dict full | Unaffected | Continues | Still gets a number; one user may get more than one | None |
| The clock of the new primary is 20 s ahead | Unaffected | Turns close up to 20 s earlier | Unaffected | None |
| `admit_rate` differs across nodes during rollout | Unaffected | Continues | Unaffected | The rate lies between the old and the new one, with short peaks (from 50 to 100 per second: up to 106) |
| Resume after pause (`0` to positive `admit_rate`) | Unaffected | Guests whose turn had come get in the next time they ask | Unaffected | A short peak (from 0 to 50 per second: 57 to 66) |

## Upgrading

Do not use 1.0.0-rc.1: its queue can stand still for minutes when many people in a row take a place and leave. Nothing from 1.x carries over: different configuration, HTTP contract, and Redis key layout. Treat 2.x as a new queue (new `queue` name or new `redis.key_prefix`, and new signing keys).

From one 2.x to the next the queue stays open: change the nodes one at a time, or change the files and run `kong reload`. Old and new nodes share the queue and accept each other's tickets and passes, so people who wait keep their place, and you can go back the same way. Tested from 2.0.0-rc.1 and from the last release, there and back. A setting that a new version adds is unknown to an old node: use it when every node runs the new version, and take it out before you go back.

## Known limits

The percentages come from a simulation of the queue, at 50 guests per second.

- Order: numbers taken within the same 0.1 s may swap places.
- One user, more than one number: a node knows only the numbers it gave out. A user who sends `POST` to several nodes can hold one number on each. It also happens when the shared dict is full, or when a user does not ask the node that gave the number for `ticket_ttl`. Each number costs a turn.
- One number, more than one pass: a user can ask again while the turn is open, and can use later appointments of the same ticket, usually three at most. Only that user can use them, but they may stay longer than `pass_ttl`.
- Two people, the same number: possible when the node that just gave out numbers dies together with the Redis primary, when two primaries take writes, or when Redis fails over from A to B and back to A within 1.5 s (7.5 s if the queue was still recovering from an earlier failure) and no call reached B. Sentinel and Cluster need much longer for two failovers with their default settings: they first wait 30 s and 15 s for a server that does not answer. Both people get in on the same turn. Neither can use the ticket of the other.
- Clock: a clock of Redis that jumps forward during a recovery shortens it, by up to 0.5 s each time. Several jumps in one recovery can lead to the same number twice.
- Late guests: their appointments are spread by chance. If people come back when they like, up to about 325% of `admit_rate` may enter in one window of 10 s; if they agree on a moment, about 700%. This is not a hard ceiling. Put `backend-guard` behind the queue if the backend needs one.
- Many queues: each queue costs each node about 5 calls to Redis a second, also when it is empty, and up to 10 more for each worker while people join. A worker keeps one or two connections open for each queue, more while Redis is slow: 32 workers with 100 busy queues had 3200. Redis allows 10,000 connections unless `maxclients` says otherwise. For one node with 200 queues, 20 of them with people who wait, tests saw 1000 calls a second and about a tenth of one CPU core, and each queue kept its rate.
- Slow calls: at least one node must call Redis at intervals of less than 5 s, or the queue nearly stands still. Above 1.5 s it is already very slow.
- Names of Redis hosts: Kong asks the DNS for an SRV record first, then for an address. That time counts in the 1.5 s of a call. Kong asks for the address only after the DNS has said that there is no SRV record. When that takes long, the first connection of each worker comes late; when that answer never comes, no new connection to Redis comes up, and the node acts as if Redis was gone. The log then says `no reply within 1.5 s, while connecting to ...`, `while finding the nodes of the cluster ...` or `while waiting for the cluster (or connecting to one of its nodes)`. Use an IP address, or `KONG_DNS_ORDER=LAST,A,CNAME` when nothing in your Kong needs SRV records.
- After a short pause of Redis or of the nodes, those whose turn came meanwhile get in at once, up to 1.5 s worth of guests. A window of 10 s can then be up to about 15% over `admit_rate`; with Redis silent for 1.2 s, tests saw 110%.
- A Kong node that reloads or stops keeps its old workers for up to 5 s, so that the queue does not pause meanwhile. Guests who `POST` to it at the last moment can get 503 `unavailable`; they ask again after `after_seconds`.
- A worker stopped with `SIGSTOP` in the middle of a dict operation blocks the other workers of the node until it goes on or is killed.
- `pass_check` does not ask Redis, so one pass cannot be cancelled. Removing the signing key cancels all of them.
