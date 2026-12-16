#!/usr/bin/env bash
set -Eeuo pipefail

if [ "${ALLOW_HISTORICAL_LOCAL_K6:-false}" != "true" ]; then
  printf '%s\n' \
    'this legacy smoke invokes local k6 during setup and is disabled by default' \
    'use the rig (rig/README.md) for load and fault runs' >&2
  exit 64
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
SATURATION_RUNNER="$ROOT_DIR/demo/bench/orchestrators/local-saturation-baseline.sh"

RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
RUN_LABEL="${RUN_LABEL:-v4010-candidate-fail-closed}"
OUT_DIR="${OUT_DIR:-$ROOT_DIR/.benchmark-runs/wr-local-fault-${RUN_LABEL}-${RUN_ID}}"
SETUP_DIR="$OUT_DIR/setup"
COMPOSE_RENDERED="$SETUP_DIR/provenance/compose.rendered.yml"
PLUGIN_SOURCE_DIR="${PLUGIN_SOURCE_DIR:-$ROOT_DIR}"
PLUGIN_GIT_REF="${PLUGIN_GIT_REF:-}"
FAULT_REQUESTS="${FAULT_REQUESTS:-12}"
FAULT_REQUEST_TIMEOUT="${FAULT_REQUEST_TIMEOUT:-5}"
RECOVERY_DEADLINE="${RECOVERY_DEADLINE:-15}"
RECOVERY_CONSECUTIVE_200="${RECOVERY_CONSECUTIVE_200:-4}"
RECOVERY_POLL_INTERVAL="${RECOVERY_POLL_INTERVAL:-0.5}"
KEEP_STACK="${KEEP_STACK:-false}"
ALLOW_CONCURRENT_LOCAL_BENCHMARK="${ALLOW_CONCURRENT_LOCAL_BENCHMARK:-false}"
DOCKER_BIN="${DOCKER_BIN:-$(command -v docker || true)}"
JQ_BIN="${JQ_BIN:-$(command -v jq || true)}"
TARGET_URL="http://lb:8000/example/"

FAILURES=()

mkdir -p "$OUT_DIR/provenance"

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*" | tee -a "$OUT_DIR/run.log"
}

need_executable() {
  local name="$1"
  local path="$2"
  if [ -z "$path" ] || [ ! -x "$path" ]; then
    printf 'missing required executable: %s\n' "$name" >&2
    exit 2
  fi
}

compose() {
  "$DOCKER_BIN" compose -f "$COMPOSE_RENDERED" "$@"
}

cleanup() {
  local rc=$?
  if [ -f "$COMPOSE_RENDERED" ]; then
    compose logs --no-color kong kong-2 kong-3 kong-4 redis \
      >"$OUT_DIR/stack.log" 2>&1 || true
    compose ps --all >"$OUT_DIR/provenance/compose-ps-final.txt" 2>&1 || true
    if [ "$KEEP_STACK" != "true" ]; then
      compose down --remove-orphans --volumes >"$OUT_DIR/compose-down.log" 2>&1 || true
    fi
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

active_local_projects() {
  "$DOCKER_BIN" ps \
    --filter label=com.docker.compose.project \
    --format '{{.Label "com.docker.compose.project"}}' \
    | awk '/^wrlocal-/ {print}' \
    | LC_ALL=C sort -u
}

record_failure() {
  FAILURES+=("$1")
  log "FAIL: $1"
}

request_once() {
  local output_file="$1"
  local temp_file="${output_file}.tmp"

  if ! compose exec -T backend python - "$TARGET_URL" "$FAULT_REQUEST_TIMEOUT" \
    >"$temp_file" 2>"${output_file}.stderr" <<'PY'
import json
import sys
import time
import urllib.error
import urllib.request

url = sys.argv[1]
timeout = float(sys.argv[2])
started = time.time()
status = 0
body = ""
error = ""

try:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        status = int(response.status)
        body = response.read(512).decode("utf-8", "replace")
except urllib.error.HTTPError as exc:
    status = int(exc.code)
    body = exc.read(512).decode("utf-8", "replace")
except Exception as exc:  # transport failures must be visible to the gate
    error = f"{type(exc).__name__}: {exc}"

print(json.dumps({
    "timestamp": time.time(),
    "elapsed_ms": round((time.time() - started) * 1000, 3),
    "status": status,
    "error": error,
    "body": body,
}, separators=(",", ":")))
PY
  then
    # shellcheck disable=SC2016
    "$JQ_BIN" -cn \
      --arg error "compose exec request failed" \
      '{timestamp: now, elapsed_ms: 0, status: 0, error: $error, body: ""}' \
      >"$temp_file"
  fi

  mv "$temp_file" "$output_file"
}

backend_stats() {
  local output_file="$1"
  if ! compose exec -T backend python -c \
    "import urllib.request; print(urllib.request.urlopen('http://localhost:9999/_stats', timeout=3).read().decode())" \
    >"$output_file" 2>"${output_file}.stderr"; then
    printf '{"error":"backend stats unavailable","total_started":-1}\n' >"$output_file"
  fi
}

json_status() {
  "$JQ_BIN" -r '.status // 0' "$1" 2>/dev/null || printf '0\n'
}

backend_started() {
  "$JQ_BIN" -r '.total_started // -1' "$1" 2>/dev/null || printf '%s\n' '-1'
}

write_verdict() {
  local healthy_status="$1"
  local fault_503="$2"
  local backend_before="$3"
  local backend_after_fault="$4"
  local recovery_ok="$5"
  local recovery_elapsed="$6"
  local verdict="PASS"
  if [ "${#FAILURES[@]}" -gt 0 ]; then
    verdict="FAIL"
  fi

  printf '%s\n' "${FAILURES[@]:-}" | "$JQ_BIN" -R -s \
    'split("\n") | map(select(length > 0))' >"$OUT_DIR/failures.json"

  # shellcheck disable=SC2016
  "$JQ_BIN" -n \
    --arg verdict "$verdict" \
    --argjson healthy_status "$healthy_status" \
    --argjson fault_requests "$FAULT_REQUESTS" \
    --argjson fault_503 "$fault_503" \
    --argjson backend_before "$backend_before" \
    --argjson backend_after_fault "$backend_after_fault" \
    --argjson recovery_ok "$recovery_ok" \
    --argjson recovery_elapsed "$recovery_elapsed" \
    --slurpfile failures "$OUT_DIR/failures.json" \
    '{
      verdict: $verdict,
      healthy_status: $healthy_status,
      fault: {
        requests: $fault_requests,
        status_503: $fault_503,
        backend_total_started_before: $backend_before,
        backend_total_started_after: $backend_after_fault
      },
      recovery: {
        success: $recovery_ok,
        elapsed_seconds: $recovery_elapsed
      },
      failures: ($failures[0] // [])
    }' >"$OUT_DIR/verdict.json"

  {
    echo "# Local fail-closed fault smoke"
    echo
    echo "- Verdict: \`$verdict\`"
    echo "- Healthy status: \`$healthy_status\`"
    echo "- Redis-down 503 responses: \`$fault_503/$FAULT_REQUESTS\`"
    echo "- Backend total_started during fault: \`$backend_before -> $backend_after_fault\`"
    echo "- Recovery: \`$recovery_ok\` in \`${recovery_elapsed}s\`"
    echo "- Artifact: \`$OUT_DIR\`"
  } >"$OUT_DIR/SUMMARY.md"
}

main() {
  need_executable docker "$DOCKER_BIN"
  need_executable jq "$JQ_BIN"
  "$DOCKER_BIN" info >/dev/null

  if [ "$ALLOW_CONCURRENT_LOCAL_BENCHMARK" != "true" ]; then
    local active
    active="$(active_local_projects)"
    if [ -n "$active" ]; then
      printf 'refusing to run beside an active local benchmark stack:\n%s\n' "$active" >&2
      printf 'wait for it to finish, or set ALLOW_CONCURRENT_LOCAL_BENCHMARK=true explicitly\n' >&2
      exit 75
    fi
  fi

  if ! [[ "$FAULT_REQUESTS" =~ ^[1-9][0-9]*$ ]]; then
    printf 'FAULT_REQUESTS must be a positive integer\n' >&2
    exit 2
  fi
  if ! [[ "$RECOVERY_CONSECUTIVE_200" =~ ^[1-9][0-9]*$ ]]; then
    printf 'RECOVERY_CONSECUTIVE_200 must be a positive integer\n' >&2
    exit 2
  fi
  if ! [[ "$RECOVERY_DEADLINE" =~ ^[1-9][0-9]*$ ]]; then
    printf 'RECOVERY_DEADLINE must be a positive integer number of seconds\n' >&2
    exit 2
  fi

  log "create source-isolated stack via local saturation runner"
  # A 1 RPS x 1 second constant-arrival setup is too short to prove readiness:
  # k6 can start an iteration just as the window closes and interrupt it during
  # graceful-stop without issuing an HTTP request. Use the already-proven short
  # saturation smoke so setup failure remains meaningful rather than a timing
  # lottery.
  PLUGIN_SOURCE_DIR="$PLUGIN_SOURCE_DIR" \
  PLUGIN_GIT_REF="$PLUGIN_GIT_REF" \
  RUN_LABEL="${RUN_LABEL}-setup" \
  RATE_STEPS="10" \
  DURATION="3s" \
  GRACEFUL_STOP="5s" \
  WARMUP_RATE="10" \
  WARMUP_DURATION="3s" \
  PRE_ALLOCATED_VUS="10" \
  MAX_VUS="20" \
  QUEUE_TOKEN_PACING_ENABLED="false" \
  REQUIRE_ALL_RATES_PASS="true" \
  KEEP_STACK="true" \
  OUT_DIR="$SETUP_DIR" \
    "$SATURATION_RUNNER" >"$OUT_DIR/setup.log" 2>&1
  if [ ! -s "$COMPOSE_RENDERED" ]; then
    printf 'setup did not produce rendered Compose provenance\n' >&2
    exit 2
  fi

  {
    echo "run_id=$RUN_ID"
    echo "run_label=$RUN_LABEL"
    echo "plugin_source_dir=$PLUGIN_SOURCE_DIR"
    echo "plugin_git_ref=$PLUGIN_GIT_REF"
    echo "fault_requests=$FAULT_REQUESTS"
    echo "fault_request_timeout=$FAULT_REQUEST_TIMEOUT"
    echo "recovery_deadline=$RECOVERY_DEADLINE"
    echo "recovery_consecutive_200=$RECOVERY_CONSECUTIVE_200"
    echo "recovery_poll_interval=$RECOVERY_POLL_INTERVAL"
    echo "target_url=$TARGET_URL"
  } >"$OUT_DIR/provenance/fault.env"
  "$DOCKER_BIN" version >"$OUT_DIR/provenance/docker-version.txt"
  "$DOCKER_BIN" compose version >"$OUT_DIR/provenance/docker-compose-version.txt"
  shasum -a 256 \
    "$0" \
    "$SATURATION_RUNNER" \
    "$ROOT_DIR/demo/docker-compose.benchmark.yml" \
    "$ROOT_DIR/demo/bench/local/kong-saturation.yml" \
    >"$OUT_DIR/provenance/fault-harness.sha256"
  compose ps >"$OUT_DIR/provenance/compose-ps-before.txt"

  log "healthy probe"
  request_once "$OUT_DIR/healthy.json"
  local healthy_status
  healthy_status="$(json_status "$OUT_DIR/healthy.json")"
  if [ "$healthy_status" -ne 200 ]; then
    record_failure "healthy request returned $healthy_status instead of 200"
  fi

  backend_stats "$OUT_DIR/backend-before-fault.json"
  local backend_before
  backend_before="$(backend_started "$OUT_DIR/backend-before-fault.json")"

  log "stop Redis and verify fail_closed"
  if ! compose stop -t 1 redis >"$OUT_DIR/redis-stop.log" 2>&1; then
    record_failure "failed to stop Redis"
  fi
  compose ps --all redis >"$OUT_DIR/redis-down-ps.txt" 2>&1 || true

  : >"$OUT_DIR/fault-requests.jsonl"
  local i
  for ((i = 1; i <= FAULT_REQUESTS; i++)); do
    request_once "$OUT_DIR/fault-request-${i}.json"
    cat "$OUT_DIR/fault-request-${i}.json" >>"$OUT_DIR/fault-requests.jsonl"
  done

  backend_stats "$OUT_DIR/backend-after-fault.json"
  local backend_after_fault fault_503
  backend_after_fault="$(backend_started "$OUT_DIR/backend-after-fault.json")"
  fault_503="$($JQ_BIN -s '[.[] | select(.status == 503)] | length' \
    "$OUT_DIR"/fault-request-*.json)"
  if [ "$fault_503" -ne "$FAULT_REQUESTS" ]; then
    record_failure "Redis-down requests returned 503 for $fault_503/$FAULT_REQUESTS"
  fi
  if [ "$backend_before" -lt 0 ] || [ "$backend_after_fault" -lt 0 ] \
    || [ "$backend_before" -ne "$backend_after_fault" ]; then
    record_failure "backend total_started changed during Redis outage: $backend_before -> $backend_after_fault"
  fi

  log "start Redis and wait for bounded recovery"
  if ! compose up -d --wait --wait-timeout 60 redis >"$OUT_DIR/redis-start.log" 2>&1; then
    record_failure "failed to restart healthy Redis"
  fi
  compose ps redis >"$OUT_DIR/redis-recovered-ps.txt" 2>&1 || true

  : >"$OUT_DIR/recovery-requests.jsonl"
  local recovery_start now deadline attempt consecutive recovery_ok recovery_elapsed status
  recovery_start="$(date +%s)"
  deadline=$(( recovery_start + RECOVERY_DEADLINE ))
  attempt=0
  consecutive=0
  recovery_ok=false
  recovery_elapsed="$RECOVERY_DEADLINE"

  while true; do
    now="$(date +%s)"
    if [ "$now" -gt "$deadline" ]; then
      break
    fi
    attempt=$(( attempt + 1 ))
    request_once "$OUT_DIR/recovery-request-${attempt}.json"
    cat "$OUT_DIR/recovery-request-${attempt}.json" >>"$OUT_DIR/recovery-requests.jsonl"
    now="$(date +%s)"
    status="$(json_status "$OUT_DIR/recovery-request-${attempt}.json")"
    if [ "$now" -le "$deadline" ] && [ "$status" -eq 200 ]; then
      consecutive=$(( consecutive + 1 ))
    else
      consecutive=0
    fi
    if [ "$consecutive" -ge "$RECOVERY_CONSECUTIVE_200" ]; then
      recovery_ok=true
      recovery_elapsed=$(( now - recovery_start ))
      break
    fi
    if [ "$now" -gt "$deadline" ]; then
      break
    fi
    sleep "$RECOVERY_POLL_INTERVAL"
  done

  if [ "$recovery_ok" != "true" ]; then
    record_failure "did not observe $RECOVERY_CONSECUTIVE_200 consecutive 200 responses within ${RECOVERY_DEADLINE}s"
  fi
  backend_stats "$OUT_DIR/backend-after-recovery.json"

  local recovery_json=false
  if [ "$recovery_ok" = "true" ]; then
    recovery_json=true
  fi
  write_verdict "$healthy_status" "$fault_503" "$backend_before" \
    "$backend_after_fault" "$recovery_json" "$recovery_elapsed"

  if [ "${#FAILURES[@]}" -gt 0 ]; then
    log "fault smoke failed; see $OUT_DIR/verdict.json"
    return 1
  fi
  log "fault smoke passed; see $OUT_DIR/verdict.json"
}

main "$@"
