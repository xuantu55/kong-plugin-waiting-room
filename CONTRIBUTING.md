# Contributing

Thanks for helping. Bug reports, fixes, tests and documentation are welcome.
Report security problems privately, see [SECURITY.md](SECURITY.md).

## License

The project is licensed under the Apache License 2.0 ([LICENSE](LICENSE)).
Contributions are accepted under the same license (inbound = outbound): by
opening a pull request you agree that your contribution is licensed under
Apache-2.0. There is no DCO sign-off and no CLA.

## Workflow

1. Open an issue first for anything larger than a small fix.
2. **Write the failing test first** (red), then the change that makes it pass.
   A fix without a test that fails before it is unlikely to be merged.
3. Run every check below that your change can affect. CI runs them all.
4. Keep a pull request to one topic. Update `README.md`, `FULL_FLOW.md` and
   `CHANGELOG.md` when behavior or configuration changes.

## Running the tests

All commands run from the repository root. The Lua checks run inside the
`kong:3.9.1` image (LuaJIT, no other dependencies); Docker is required.

**Lua contract tests** (`tests/*.lua`, mocked Redis, no network). Each file
prints its result and exits non-zero on failure:

```bash
sh tools/ci/lua-tests.sh
```

It prints one `ok`/`FAIL` line per file and exits non-zero if any file fails. To see one test's output:
`docker run --rm --entrypoint luajit -v "$PWD:/work:ro" -w /work kong:3.9.1 tests/queue_token_security_contract.lua`.

**Schema load in real Kong** (`kong_config_parse`): every fixture in
`tests/fixtures/kong_redis_*.yml` must load, except the ones named `*conflict*`,
which must be rejected by the schema:

```bash
docker run --rm --entrypoint sh -v "$PWD:/work:ro" -w /work kong:3.9.1 \
  /work/tests/support/kong_config_parse.sh tests/fixtures/kong_redis_*.yml
```

**Runtime load in real Kong** (`kong_runtime_load`): starts Kong DB-less with a
fixture and fails on any schema or plugin-iterator error in the error log:

```bash
docker run --rm --entrypoint sh -v "$PWD:/work:ro" -w /work kong:3.9.1 \
  /work/tests/support/kong_runtime_load.sh tests/fixtures/kong_redis_flat_cluster.yml
```

**Rockspec install** (`rockspec_install`): lints and builds the rockspec with
LuaRocks into a scratch tree and checks that every Lua module under
`kong/plugins/waiting-room/` was installed unchanged:

```bash
docker run --rm --entrypoint sh -v "$PWD:/work:ro" -w /work kong:3.9.1 \
  /work/tests/support/rockspec_install.sh
```

**Rig unit tests** (offline, Python 3 standard library only):

```bash
python3 -m unittest discover rig/tests
```

**Rig integration suite** (`rig/integration/`, needs Docker with Compose v2):
drives the storage layer against a real Redis Cluster or a standalone Redis.

```bash
rig/integration/run.sh                           # every case, Redis Cluster
rig/integration/run.sh --lane standalone         # standalone Redis lane
rig/integration/run.sh --cases lifecycle,replay  # some cases
```

It prints one `PASS|FAIL` line per case and exits 0 only if every case
passes. The full failover rig (`rig/run.sh`) and the options of both are
described in [rig/README.md](rig/README.md).

## Code style

- Lua: match the surrounding code (2-space indent, local functions, comments
  that explain why). `luacheck` runs in CI when a `.luacheckrc` is present.
- Do not edit `kong/plugins/waiting-room/vendor/` casually: it is a patched copy
  of kong-redis-cluster. Changes there need a test in
  `tests/vendor_rediscluster_contract.lua` and an entry in
  `kong/plugins/waiting-room/vendor/README.md`.
