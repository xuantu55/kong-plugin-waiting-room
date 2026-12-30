#!/bin/sh
# usage: [KONG_IMAGE=kong:3.9.5] run-unit.sh [name ...]   runs unit/<name>_spec.lua (default: all) with real shared dicts, no Kong running
# Red when a case fails, and when a file ends without the summary line of t.lua or without a case.
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
kong=${KONG_IMAGE:-kong:3.9.1}
[ $# -gt 0 ] || set -- $(cd "$root/spec/waiting-room/unit" && ls | sed -n 's|_spec\.lua$||p')
[ $# -gt 0 ] || { echo "no unit test found" >&2; exit 1; }
. "$root/spec/waiting-room/summary.sh"
rc=0
for name in "$@"; do
  echo "== $name"
  out=$(in_kong "$root" ${WR_RUN_PENDING:+-e WR_RUN_PENDING=1} "$kong" sh -c 'tar -xf - -C /w && exec "$@"' sh resty \
    --shdict 'kong_waiting_room 10m' --shdict 'kong_locks 1m' --shdict 'prometheus_metrics 1m' --shdict 'small 32k' --shdict 'tiny 12k' \
    -I /w -I /w/spec/waiting-room "/w/spec/waiting-room/unit/${name}_spec.lua" 2>&1) || { rc=1; echo "exit code is not 0: $name"; }
  printf '%s\n' "$out"
  clean_summary "$out" || { rc=1; echo "FAIL $name: not exactly one clean summary line with a case"; }
done
exit $rc
