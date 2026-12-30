# waiting-room

A plugin for Kong OSS that lets users wait their turn before they reach an API. A user takes a number,
asks from time to time, and gets a signed pass when the number is called. People are let in at the rate
you set, in the order they came, on one Kong node or across a cluster (through Redis).

It limits how fast people enter, not how many requests run at once. For that, put
[backend-guard](https://github.com/xuantu55/kong-plugin-backend-guard) behind it.
[The plugin's documentation](kong/plugins/waiting-room/README.md) describes what it does, every
configuration field, the client contract, the metrics and the known limits.

This is a release candidate. It needs Kong 3.5 or later. Every test runs with Kong OSS 3.9.1 and 3.9.5; the
install and the main flows also with 3.5.0, 3.6.1, 3.7.1 and 3.8.0. The tests of the Redis scripts and calls run
with Redis 6.2, 7.2 and 8, and with Valkey 8 and 9; all others with Redis 7.2.

**Do not use 1.0.0-rc.1.** It was another design. When many people in a row take a place and leave, its queue
can stand still for minutes. It gets no more fixes, and nothing carries over from it to 2.x.

## Install

Use LuaRocks 3.12 or later (`luarocks --version`). On LuaJIT, 3.11.1 and older can run bytecode that a
server sends in place of a rockspec; see the
[LuaRocks incident report](https://luarocks.org/security-incident-september-2026). The `kong:3.9.1`
image has 3.11.1, the `kong:3.9.5` image has 3.12.2.

On a machine or image that has Kong, as a user that may write to its LuaRocks tree (`root` in the Kong
images), from a checkout of this repository:

```sh
luarocks make kong-plugin-waiting-room-2.0.0rc10-1.rockspec
```

This also installs `kong-redis-cluster` 1.8.0 from luarocks.org, and `lua-resty-jwt` 0.2.3 when Kong is
older than 3.8, the first version that has it. The official Kong images have neither
`curl` nor `wget`, which LuaRocks needs to download: install one of them first.

To build an image, see the Dockerfile in [Install](kong/plugins/waiting-room/README.md#install): it keeps the
libraries of Kong, and LuaRocks' list of them, as they are.

Then enable the plugin and give it its shared dictionary:

```sh
export KONG_PLUGINS=bundled,waiting-room
export KONG_NGINX_HTTP_LUA_SHARED_DICT="kong_waiting_room 32m"
```

See [Install](kong/plugins/waiting-room/README.md#install) for the size of the dictionary.

## Tests

They need Docker and Python 3, and use the images `kong:3.9.1` and `redis:7.2`. Set `KONG_IMAGE`, for
example to `kong:3.9.5`, to test another Kong. The case with backend-guard needs a checkout of that
plugin, version 0.1.2, in the folder that `WR_GUARD` names.

```sh
sh spec/waiting-room/run-unit.sh
sh spec/waiting-room/run-workers.sh
sh spec/waiting-room/run-redis.sh 7.2 standalone
mkdir -p ~/.cache
python3 spec/waiting-room/test_readme.py
WR_GUARD=../kong-plugin-backend-guard python3 spec/waiting-room/e2e/smoke.py
```

`spec/waiting-room/e2e/claims.py`, `faults.py` and `small_w.py` test one claim of the documentation each,
in a real Kong: a slow Redis, a failover, a full dictionary, a change of key, and so on. They take long;
name the cases to run.

`spec/waiting-room/vendor` holds an unchanged copy of
[kong-redis-cluster](https://github.com/Kong/resty-redis-cluster) for the tests, with its license.
It is not part of the installed plugin.

## Changes and security

See the [changelog](CHANGELOG.md). Report a vulnerability as the [security policy](SECURITY.md) says, not in
a public issue.

## License

[Apache-2.0](LICENSE). Copyright 2026 xuantu55. See [NOTICE](NOTICE).
