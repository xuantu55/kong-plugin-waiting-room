#!/bin/sh
# Real Kong checks: config parse on every fixture (conflict fixtures must be rejected), runtime load on the
# non-conflict fixtures only (Kong refuses to start on a conflict = expected), and the rockspec install check.
# Fails when no fixture is found or there is no non-conflict fixture.
. "$(dirname "$0")/lib.sh"
run() { docker run --rm --entrypoint sh -v "$ROOT:/work:ro" -w /work "$KONG_IMAGE" "$@"; }
all=$(ls tests/fixtures/kong_redis_*.yml 2>/dev/null)
ok=$(echo "$all" | grep -v conflict)
[ -n "$all" ] || { echo "kong-checks: FAIL no fixtures match tests/fixtures/kong_redis_*.yml"; exit 1; }
[ -n "$ok" ] || { echo "kong-checks: FAIL no non-conflict fixture (runtime load would test nothing)"; exit 1; }
status=0
# shellcheck disable=SC2086
run /work/tests/support/kong_config_parse.sh $all || status=1
# shellcheck disable=SC2086
run /work/tests/support/kong_runtime_load.sh $ok || status=1
run /work/tests/support/rockspec_install.sh || status=1
[ $status -eq 0 ] && echo "kong-checks: all passed"
exit $status
