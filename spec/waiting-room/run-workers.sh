#!/bin/sh
# usage: [KONG_IMAGE=kong:3.9.5] run-workers.sh [name ...]   runs script/node_trace.py and workers/<name>.py (default: all)
# The full run of T6: WR_CHAINS=1000 (default 200) for node_trace; WR_ROUNDS (default 200000) for state_hammer.
# Each file runs on this machine and starts its own containers, three at most, with the label wr=$WR_ID; they are removed at the end.
# Every test ends with the line "<n> cases, <n> failed, <n> pending"; no such line, or no case, is red.
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd); dir=$root/spec/waiting-room; id=wrw$(od -An -N6 -tx1 /dev/urandom | tr -d " \n")
[ $# -gt 0 ] || set -- node_trace $(cd "$dir/workers" && ls | sed -n 's|\.py$||p')
# The containers get a new copy for each run: Docker on a Mac may show the old text of a file that it has seen before.
files=$(mktemp -d "$root/.wr-files.XXXXXX")
trap 'docker rm -f $(docker ps -aq --filter "label=wr=$id") >/dev/null 2>&1 || :; rm -rf "$files"' EXIT
trap 'exit 1' INT TERM
mkdir -p "$files/spec/waiting-room"; cp -R "$root/kong" "$files"; cp -R "$dir/script" "$dir/workers" "$files/spec/waiting-room"
. "$dir/summary.sh"
rc=0
for name in "$@"; do
  echo "== $name"
  file=$dir/workers/$name.py; [ "$name" != node_trace ] || file=$dir/script/node_trace.py
  set +e; out=$(WR_ID=$id WR_FILES=$files KONG_IMAGE=${KONG_IMAGE:-kong:3.9.1} python3 "$file" 2>&1); code=$?; set -e
  printf '%s\n' "$out"
  [ $code -eq 0 ] || { rc=1; echo "exit code is $code: $name"; }
  clean_summary "$out" || { rc=1; echo "FAIL $name: not exactly one clean summary line with a case"; }
done
exit $rc
