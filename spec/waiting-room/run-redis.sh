#!/bin/sh
# usage: [KONG_IMAGE=kong:3.9.5] run-redis.sh 6.2|7.2|8|valkey8|valkey9 standalone|sentinel|cluster [file ...]
# Runs script/<file> against real Redis in Docker; everything is removed at the end.
# Without a file: every file in script/ whose head has a line "kinds: ..." that names this kind.
#
# Hosts a test finds, all on port 6379:
#   standalone  plain; replica (of plain); locked (password test-only)
#   sentinel    h1 (primary), h2, h3 (password test-only); s1, s2, s3 on port 26379 (password sentinel-only), master name "main"
#   cluster     c1, c2, c3, all primaries
# *_spec.lua runs in the Kong image and gets the kind as its argument.
# *.py runs on this machine and gets WR_KIND, WR_ID (container names are $WR_ID-<host>) and WR_PORTS ("plain=32768 replica=32769 ...").
# Every test ends with the line "<n> cases, <n> failed, <n> pending"; no such line, or no case, is red.
set -eu
[ $# -ge 2 ] || { sed -n '2,4p' "$0" >&2; exit 2; }
root=$(cd "$(dirname "$0")/../.." && pwd); dir=$root/spec/waiting-room; id=wrt$(od -An -N6 -tx1 /dev/urandom | tr -d " \n")
kong=${KONG_IMAGE:-kong:3.9.1}; version=$1; kind=$2; shift 2
case $version in 6.2|7.2|8) image=redis:$version ;; valkey[89]) image=valkey/valkey:${version#valkey} ;; *) echo "unknown Redis version: $version" >&2; exit 2 ;; esac
case $kind in standalone|sentinel|cluster) ;; *) echo "unknown kind: $kind" >&2; exit 2 ;; esac
[ $# -gt 0 ] || set -- $(cd "$dir/script" && grep -lE "^(--|#) kinds:.*\<$kind\>" -- *_spec.lua *.py 2>/dev/null || :)
[ $# -gt 0 ] || { echo "no test for $kind" >&2; exit 1; }

docker network create $id >/dev/null # before the trap: a run removes only what is its own
trap 'docker rm -f $(docker ps -aq --filter "label=wr=$id") >/dev/null 2>&1 || :; docker network rm $id >/dev/null 2>&1 || :' EXIT
trap 'exit 1' INT TERM
hosts=
r() { n=$1; shift; hosts="$hosts $n"; docker run -d --label wr=$id --network $id --name "$id-$n" --network-alias "$n" -p "127.0.0.1::$port" "$image" "$@" >/dev/null; }
until_ok() { what=$1; shift; try=0; until "$@" >/dev/null 2>&1; do try=$((try + 1)); [ $try -lt 150 ] || { echo "not ready: $what" >&2; exit 1; }; sleep 0.2; done; }
cli() { h=$1; shift; docker exec "$id-$h" redis-cli "$@"; }
says() { want=$1; shift; "$@" 2>/dev/null | tr -d '\r' | tr '\n' ' ' | grep -q "$want"; }
ip() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id-$1"; }
port=6379
case $kind in
  standalone)
    r plain redis-server --save ''; r locked redis-server --save '' --requirepass test-only
    r replica redis-server --save '' --replicaof plain 6379
    until_ok plain says PONG cli plain ping
    until_ok locked says PONG cli locked -a test-only --no-auth-warning ping
    until_ok replica says master_link_status:up cli replica info replication
    until_ok plain says state=online cli plain info replication ;;
  cluster)
    # Redis 8 wants TLS between the nodes, or this: only port 6379 is published, and only on 127.0.0.1.
    bus=; [ $version != 8 ] || bus='--cluster-bus-port-protected-mode no'
    for i in 1 2 3; do r c$i redis-server --save '' --cluster-enabled yes $bus; done
    ips=; for i in 1 2 3; do until_ok c$i says PONG cli c$i ping; ips="$ips $(ip c$i):6379"; done
    cli c1 --cluster create $ips --cluster-yes >/dev/null
    for i in 1 2 3; do until_ok c$i says cluster_state:ok cli c$i cluster info; done ;;
  sentinel)
    auth='--requirepass test-only --masterauth test-only'
    r h1 redis-server --save '' $auth; until_ok h1 says PONG cli h1 -a test-only --no-auth-warning ping; h1=$(ip h1)
    for i in 2 3; do r h$i redis-server --save '' $auth --replicaof "$h1" 6379; done
    for i in 2 3; do until_ok h$i says master_link_status:up cli h$i -a test-only --no-auth-warning info replication; done
    until_ok h1 says 'state=online.*state=online' cli h1 -a test-only --no-auth-warning info replication
    port=26379
    for i in 1 2 3; do r s$i sh -c "printf '%s\\n' 'port 26379' 'requirepass sentinel-only' 'sentinel monitor main $h1 6379 2' \
      'sentinel auth-pass main test-only' 'sentinel down-after-milliseconds main 1000' 'sentinel failover-timeout main 5000' > /tmp/s.conf; exec redis-sentinel /tmp/s.conf"; done
    for i in 1 2 3; do until_ok s$i says 'num-slaves 2 num-other-sentinels 2' cli s$i -p 26379 -a sentinel-only --no-auth-warning sentinel master main; done ;;
esac
ports=; for h in $hosts; do ports="$ports $h=$(docker port "$id-$h" | sed -n '1s/.*://p')"; done

. "$root/spec/waiting-room/summary.sh"
rc=0
for file in "$@"; do
  echo "== $file ($version $kind)"
  case $file in
    *_spec.lua) set +e; out=$(in_kong "$root" --label wr=$id --network $id ${WR_RUN_PENDING:+-e WR_RUN_PENDING=1} "$kong" sh -c 'tar -xf - -C /w && exec "$@"' sh resty \
      --shdict 'kong_waiting_room 10m' --shdict 'kong_locks 1m' \
      -I /w -I /w/spec/waiting-room -I /w/spec/waiting-room/vendor "/w/spec/waiting-room/script/$file" "$kind" 2>&1); code=$?; set -e ;;
    *.py) set +e; out=$(WR_KIND=$kind WR_ID=$id WR_PORTS=${ports# } python3 "$dir/script/$file" 2>&1); code=$?; set -e ;;
    *) echo "not a test: $file" >&2; rc=1; continue ;;
  esac
  printf '%s\n' "$out"
  [ $code -eq 0 ] || { rc=1; echo "exit code is $code: $file"; }
  clean_summary "$out" || { rc=1; echo "FAIL $file: not exactly one clean summary line with a case"; }
done
exit $rc
