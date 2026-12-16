#!/usr/bin/env bash
# Remove every Docker container, network and volume whose name starts with
# PREFIX (default "wr-rig-"). Paused containers are unpaused first.
# Exit 0 only if a successful listing afterwards shows nothing left.
#   rig/cleanup.sh [PREFIX]
set -u
prefix="${1:-wr-rig-}"
case "$prefix" in wr-rig-*) ;; *) echo "cleanup: prefix must start with wr-rig-" >&2; exit 2 ;; esac

# list KIND -> names on stdout; non-zero if the docker listing itself failed
list() {
  local out
  case "$1" in
    container) out="$(docker ps -a --format '{{.Names}}')" || return 1 ;;
    network) out="$(docker network ls --format '{{.Name}}')" || return 1 ;;
    volume) out="$(docker volume ls --format '{{.Name}}')" || return 1 ;;
  esac
  printf '%s\n' "$out" | grep "^$prefix" || true
}

rc=0
for c in $(list container); do
  docker unpause "$c" >/dev/null 2>&1 || true
  docker rm -f -v "$c" >/dev/null || rc=1
done
for n in $(list network); do docker network rm "$n" >/dev/null || rc=1; done
for v in $(list volume); do docker volume rm -f "$v" >/dev/null || rc=1; done

left=""
for kind in container network volume; do
  if ! names="$(list "$kind")"; then
    echo "cleanup: cannot list ${kind}s; state unknown" >&2
    rc=1
    continue
  fi
  [ -n "$names" ] && left="$left $kind:$(echo $names)"
done
if [ -n "$left" ]; then
  echo "cleanup: still present:$left" >&2
  rc=1
fi
exit $rc
