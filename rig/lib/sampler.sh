#!/usr/bin/env bash
# Redis lease sampler. Runs inside the Redis image on the rig network.
# Every INTERVAL_MS, for each leases key, counts live leases
# (ZCOUNT key <redis TIME> +inf, evaluated atomically on the slot owner) and
# appends "<unix_ms>\t<key_index>\t<count|NA>" to OUT. Any reachable node is
# used as entry point; redis-cli -c follows MOVED to the current primary.
# Auth comes from REDISCLI_AUTH.
set -u
read -r -a nodes <<< "${NODES:?}"
read -r -a keys <<< "${KEYS:?}"
interval_ms="${INTERVAL_MS:-500}"
out="${OUT:?}"
script='local t=redis.call("TIME") return redis.call("ZCOUNT", KEYS[1], tonumber(t[1]) + tonumber(t[2]) / 1000000, "+inf")'
sleep_s="$(awk -v ms="$interval_ms" 'BEGIN { printf "%.3f", ms / 1000 }')"
entry=0
while true; do
  for idx in "${!keys[@]}"; do
    value="NA"
    for attempt in 0 1 2; do
      node="${nodes[$(( (entry + attempt) % ${#nodes[@]} ))]}"
      result="$(timeout 1 redis-cli -c -h "$node" -p 6379 --no-raw EVAL "$script" 1 "${keys[$idx]}" 2>/dev/null)"
      if [[ "$result" =~ ^\(integer\)\ ([0-9]+)$ ]]; then
        value="${BASH_REMATCH[1]}"
        entry=$(( (entry + attempt) % ${#nodes[@]} ))
        break
      fi
    done
    printf '%s\t%s\t%s\n' "$(date +%s%3N)" "$idx" "$value" >> "$out"
  done
  sleep "$sleep_s"
done
