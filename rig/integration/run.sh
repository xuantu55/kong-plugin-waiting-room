#!/usr/bin/env bash
# Storage integration suite: drives storage_redis_v7.lua (no mocks) against a
# real Redis Cluster (lane cluster, default) or a single standalone Redis (lane
# standalone) in Docker. See rig/README.md ("Storage integration suite").
#
#   rig/integration/run.sh [--lane cluster|standalone] [--cases lifecycle,replay,...] [--NAME value ...]
#
# Lane: --lane (or env LANE) selects the topology under test. cluster = 3
# primaries + replicas, every case (default). standalone = ONE Redis (no cluster
# mode, no replicas), only the cases listed under "Standalone lane cases" below
# (also its default); any other case is rejected for that lane.
# Every parameter is an environment variable; --foo-bar VALUE sets
# FOO_BAR=VALUE (e.g. --plugin-dir ../other-tree --recover-timeout-s 60).
# Prints one PASS/FAIL line per case and writes rig/out/it-<run-id>/summary.json.
# Exit code 0 only if every case passes (1 FAIL, 2 setup error, 3 Docker
# resources left behind, 130 interrupted). Portable to macOS bash 3.2.
set -euo pipefail

IT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
  sed -n '2,16p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
  echo
  echo "Parameters (defaults): $(python3 -c '
import sys; sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[2]); import itconf
print(", ".join("%s=%s" % (k, v[0]) for k, v in itconf.PARAMS.items()))
print("Cases (cluster lane): " + ", ".join(itconf.CASES))
print("Standalone lane cases: " + ", ".join(itconf.STANDALONE_CASES))' "$IT_DIR/lib" "$IT_DIR/../lib")"
}

while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --*=*) name="${1%%=*}"; value="${1#*=}"; shift ;;
    --*)
      [ $# -ge 2 ] || { echo "it: $1 needs a value" >&2; exit 2; }
      name="$1"; value="$2"; shift 2 ;;
    *) echo "it: unexpected argument $1" >&2; usage >&2; exit 2 ;;
  esac
  var="$(printf '%s' "${name#--}" | tr 'a-z-' 'A-Z_')"
  case "$var" in
    *[!A-Z0-9_]*|'') echo "it: bad flag $name" >&2; exit 2 ;;
  esac
  export "$var=$value"
done

command -v docker >/dev/null || { echo "it: docker not found" >&2; exit 2; }
command -v python3 >/dev/null || { echo "it: python3 not found" >&2; exit 2; }
docker compose version >/dev/null 2>&1 || { echo "it: docker compose v2 required" >&2; exit 2; }

IT_RUN_ID="$(date -u +%Y%m%dt%H%M%S)-$(od -An -N2 -tx1 /dev/urandom | tr -d ' \n')"
export IT_RUN_ID
IT_PROJECT="wr-it-$IT_RUN_ID"

child=""
backstop() {
  local rc=$?
  if [ -n "$child" ] && kill -0 "$child" 2>/dev/null; then
    kill -TERM "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  fi
  # Normally a no-op: the orchestrator already removed its project.
  if ! "$IT_DIR/cleanup.sh" "$IT_PROJECT"; then
    echo "it: cleanup failed for $IT_PROJECT; run rig/integration/cleanup.sh $IT_PROJECT" >&2
    if [ "$rc" -eq 0 ] || [ "$rc" -eq 1 ]; then rc=3; fi
  fi
  exit $rc
}
forward() { [ -n "$child" ] && kill -"$1" "$child" 2>/dev/null || true; }
trap backstop EXIT
trap 'forward INT' INT
trap 'forward TERM' TERM

python3 "$IT_DIR/lib/itrun.py" &
child=$!
set +e
wait "$child"
rc=$?
while kill -0 "$child" 2>/dev/null; do wait "$child"; rc=$?; done
set -e
child=""
exit $rc
