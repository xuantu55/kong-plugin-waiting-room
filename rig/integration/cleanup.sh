#!/usr/bin/env bash
# Remove the Docker containers, network and volumes of ONE integration-suite
# run. Only resources carrying this run's ownership label
# (wr-it.project=<project>, set on every container, network and volume the
# suite creates) are touched: never a name match, never another project.
# Paused containers are unpaused first. Exit 0 only if a listing afterwards
# shows nothing left.
#   rig/integration/cleanup.sh wr-it-<run-id>
set -u
project="${1:-}"
if ! printf '%s' "$project" | grep -Eq '^wr-it-[A-Za-z0-9][A-Za-z0-9-]*$'; then
  echo "cleanup: argument must be a wr-it-<run-id> project name" >&2
  exit 2
fi
label="wr-it.project=$project"

list() {
  case "$1" in
    container) docker ps -aq --filter "label=$label" ;;
    network) docker network ls -q --filter "label=$label" ;;
    volume) docker volume ls -q --filter "label=$label" ;;
  esac
}

rc=0
ids="$(list container)" || { echo "cleanup: cannot list containers" >&2; exit 1; }
for c in $ids; do
  docker unpause "$c" >/dev/null 2>&1 || true
  docker rm -f -v "$c" >/dev/null || rc=1
done
ids="$(list network)" || { echo "cleanup: cannot list networks" >&2; exit 1; }
for n in $ids; do docker network rm "$n" >/dev/null || rc=1; done
ids="$(list volume)" || { echo "cleanup: cannot list volumes" >&2; exit 1; }
for v in $ids; do docker volume rm -f "$v" >/dev/null || rc=1; done

left=""
for kind in container network volume; do
  if ! ids="$(list "$kind")"; then
    echo "cleanup: cannot list ${kind}s; state unknown" >&2
    rc=1
    continue
  fi
  [ -n "$ids" ] && left="$left $kind:$(echo $ids)"
done
if [ -n "$left" ]; then
  echo "cleanup: still present (label $label):$left" >&2
  rc=1
fi
exit $rc
