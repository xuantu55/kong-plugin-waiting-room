#!/usr/bin/env bash
# Local failover rig for the waiting-room plugin. See rig/README.md.
#
#   rig/run.sh --scenario none|kill|pause|partition [--NAME value ...]
#
# Every parameter is an environment variable; a flag --foo-bar VALUE sets
# FOO_BAR=VALUE (e.g. --hold-s 35 --replicas-per-primary 1). Exit code 0 only
# on a PASS verdict (1 FAIL, 2 setup error, 3 Docker resources left behind,
# 130 interrupted).
# Portable to macOS bash 3.2 (no associative arrays, no mapfile).
set -euo pipefail

RIG_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
  sed -n '2,9p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
  echo
  # The path goes in as an argument, never into the Python source text.
  echo "Parameters (defaults): $(python3 -c '
import sys; sys.path.insert(0, sys.argv[1]); import rigconf
print(", ".join("%s=%s" % (k, v[0]) for k, v in rigconf.PARAMS.items()))' "$RIG_DIR/lib")"
}

while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --*=*)
      name="${1%%=*}"; value="${1#*=}"; shift ;;
    --*)
      [ $# -ge 2 ] || { echo "rig: $1 needs a value" >&2; exit 2; }
      name="$1"; value="$2"; shift 2 ;;
    *) echo "rig: unexpected argument $1" >&2; usage >&2; exit 2 ;;
  esac
  var="$(printf '%s' "${name#--}" | tr 'a-z-' 'A-Z_')"
  case "$var" in
    *[!A-Z0-9_]*|'') echo "rig: bad flag $name" >&2; exit 2 ;;
  esac
  export "$var=$value"
done

command -v docker >/dev/null || { echo "rig: docker not found" >&2; exit 2; }
command -v python3 >/dev/null || { echo "rig: python3 not found" >&2; exit 2; }
docker compose version >/dev/null 2>&1 || { echo "rig: docker compose v2 required" >&2; exit 2; }

# Run id / compose project are chosen here so the backstop below knows what
# to remove even if the orchestrator is killed hard.
RIG_RUN_ID="$(date -u +%Y%m%dt%H%M%S)-${SCENARIO:-none}-$(od -An -N2 -tx1 /dev/urandom | tr -d ' \n')"
export RIG_RUN_ID
RIG_PROJECT="wr-rig-$RIG_RUN_ID"

child=""
backstop() {
  local rc=$?
  if [ -n "$child" ] && kill -0 "$child" 2>/dev/null; then
    kill -TERM "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  fi
  # Normally a no-op (the orchestrator already cleaned up). Its errors and
  # any leftovers are shown, and turn a clean exit into exit code 3.
  if ! "$RIG_DIR/cleanup.sh" "$RIG_PROJECT"; then
    echo "rig: backstop cleanup failed for $RIG_PROJECT; run rig/cleanup.sh" >&2
    if [ "$rc" -eq 0 ] || [ "$rc" -eq 1 ]; then rc=3; fi
  fi
  exit $rc
}
forward() {
  # Ask the orchestrator to stop; it restores the fault and cleans up.
  [ -n "$child" ] && kill -"$1" "$child" 2>/dev/null || true
}
trap backstop EXIT
trap 'forward INT' INT
trap 'forward TERM' TERM

python3 "$RIG_DIR/lib/orchestrate.py" &
child=$!
set +e
wait "$child"
rc=$?
# A trapped signal interrupts `wait`; keep waiting for the orchestrator.
while kill -0 "$child" 2>/dev/null; do wait "$child"; rc=$?; done
set -e
child=""
exit $rc
