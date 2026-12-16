#!/usr/bin/env bash
set -Eeuo pipefail

if [ "${ALLOW_HISTORICAL_LOCAL_K6:-false}" != "true" ]; then
  printf '%s\n' \
    'local k6 is disabled by default; use the rig (rig/README.md) for load runs' \
    'this runner is a legacy pre-1.0 tool and requires ALLOW_HISTORICAL_LOCAL_K6=true to reproduce an old run' >&2
  exit 64
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
DEMO_DIR="$ROOT_DIR/demo"
COMPOSE_FILE="$DEMO_DIR/docker-compose.benchmark.yml"
K6_SCRIPT="throughput-check.js"

PLUGIN_SOURCE_DIR="${PLUGIN_SOURCE_DIR:-$ROOT_DIR}"
PLUGIN_GIT_REF="${PLUGIN_GIT_REF:-}"
RUN_LABEL="${RUN_LABEL:-local}"
RATE_STEPS="${RATE_STEPS:-20 50 100 150 200 250}"
DURATION="${DURATION:-30s}"
GRACEFUL_STOP="${GRACEFUL_STOP:-30s}"
BACKEND_SLEEP_MIN="${BACKEND_SLEEP_MIN:-0.05}"
BACKEND_SLEEP_MAX="${BACKEND_SLEEP_MAX:-$BACKEND_SLEEP_MIN}"
URL_PATH="${URL_PATH:-/example/}"
EXPECTED_BACKEND_LIMIT="${EXPECTED_BACKEND_LIMIT:-10}"
POLL_INTERVAL="${POLL_INTERVAL:-0.2}"
RESPECT_RETRY_AFTER="${RESPECT_RETRY_AFTER:-true}"
MAX_RETRIES="${MAX_RETRIES:-600}"
PRE_ALLOCATED_VUS="${PRE_ALLOCATED_VUS:-1500}"
MAX_VUS="${MAX_VUS:-2000}"
WARMUP_RATE="${WARMUP_RATE:-10}"
WARMUP_DURATION="${WARMUP_DURATION:-3s}"
MIN_ADMITTED_RATIO="${MIN_ADMITTED_RATIO:-0.95}"
MAX_ERROR_RATE="${MAX_ERROR_RATE:-0.01}"
RESTART_BETWEEN_RATES="${RESTART_BETWEEN_RATES:-true}"
REQUIRE_ALL_RATES_PASS="${REQUIRE_ALL_RATES_PASS:-false}"
KEEP_STACK="${KEEP_STACK:-false}"
K6_IMAGE="${K6_IMAGE:-grafana/k6:0.54.0}"
QUEUE_TOKEN_PACING_ENABLED="${QUEUE_TOKEN_PACING_ENABLED:-false}"
CLAIM_WINDOW="${CLAIM_WINDOW:-0}"
RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
OUT_DIR="${OUT_DIR:-$ROOT_DIR/.benchmark-runs/wr-local-saturation-${RUN_LABEL}-${RUN_ID}}"

DOCKER_BIN="${DOCKER_BIN:-$(command -v docker || true)}"
JQ_BIN="${JQ_BIN:-$(command -v jq || true)}"
GIT_BIN="${GIT_BIN:-$(command -v git || true)}"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/wr-local-saturation.XXXXXX")"
SOURCE_SNAPSHOT="$TMP_DIR/plugin-source"
SAFE_LABEL="$(printf '%s' "$RUN_LABEL" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9]/-/g; s/--*/-/g; s/^-//; s/-$//')"
PROJECT_NAME="wrlocal-${SAFE_LABEL:-run}-$$"
STACK_STARTED=false
STATS_PID=""
RESULTS_TSV="$OUT_DIR/results.tsv"

mkdir -p "$OUT_DIR/provenance" "$SOURCE_SNAPSHOT"

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*" | tee -a "$OUT_DIR/run.log"
}

compose() {
  KONG_BENCH_IMAGE="$KONG_BENCH_IMAGE" \
  K6_IMAGE="$K6_IMAGE" \
  KONG_CONFIG_FILE="$KONG_CONFIG_FILE" \
  BACKEND_SLEEP_MIN="$BACKEND_SLEEP_MIN" \
  BACKEND_SLEEP_MAX="$BACKEND_SLEEP_MAX" \
    "$DOCKER_BIN" compose --project-name "$PROJECT_NAME" -f "$COMPOSE_FILE" "$@"
}

render_kong_config() {
  KONG_CONFIG_FILE="$OUT_DIR/provenance/kong-saturation.rendered.yml"
  sed \
    -e "s/queue_token_pacing_enabled: .*/queue_token_pacing_enabled: $QUEUE_TOKEN_PACING_ENABLED/" \
    -e "s/claim_window: .*/claim_window: $CLAIM_WINDOW/" \
    "$DEMO_DIR/bench/local/kong-saturation.yml" >"$KONG_CONFIG_FILE"
  export KONG_CONFIG_FILE
  shasum -a 256 "$KONG_CONFIG_FILE" >"$OUT_DIR/provenance/kong-config.sha256"
}

stop_stats() {
  if [ -n "$STATS_PID" ]; then
    kill "$STATS_PID" >/dev/null 2>&1 || true
    wait "$STATS_PID" >/dev/null 2>&1 || true
    STATS_PID=""
  fi
}

cleanup() {
  local rc=$?
  stop_stats
  if [ "$STACK_STARTED" = "true" ] && [ "$KEEP_STACK" != "true" ]; then
    compose down --remove-orphans --volumes >"$OUT_DIR/compose-down.log" 2>&1 || true
  fi
  rm -rf "$TMP_DIR"
  exit "$rc"
}
trap cleanup EXIT INT TERM

need_executable() {
  local name="$1"
  local path="$2"
  if [ -z "$path" ] || [ ! -x "$path" ]; then
    echo "missing required executable: $name" >&2
    exit 2
  fi
}

normalize_arch() {
  case "$1" in
    aarch64) echo arm64 ;;
    x86_64) echo amd64 ;;
    *) echo "$1" ;;
  esac
}

duration_seconds() {
  local value="$1"
  awk -v value="$value" 'BEGIN {
    if (value ~ /ms$/) { sub(/ms$/, "", value); print value / 1000; exit }
    if (value ~ /s$/)  { sub(/s$/,  "", value); print value; exit }
    if (value ~ /m$/)  { sub(/m$/,  "", value); print value * 60; exit }
    if (value ~ /h$/)  { sub(/h$/,  "", value); print value * 3600; exit }
    print value
  }'
}

snapshot_source() {
  local source_commit source_mode
  if [ -n "$PLUGIN_GIT_REF" ]; then
    source_mode="git-archive"
    source_commit="$($GIT_BIN -C "$ROOT_DIR" rev-parse "$PLUGIN_GIT_REF^{commit}")"
    log "snapshot plugin ref=$PLUGIN_GIT_REF commit=$source_commit"
    "$GIT_BIN" -C "$ROOT_DIR" archive "$source_commit" | tar -x -C "$SOURCE_SNAPSHOT"
    printf '%s\n' "$PLUGIN_GIT_REF" >"$OUT_DIR/provenance/source-ref.txt"
  else
    source_mode="directory-snapshot"
    if [ ! -d "$PLUGIN_SOURCE_DIR" ]; then
      echo "PLUGIN_SOURCE_DIR does not exist: $PLUGIN_SOURCE_DIR" >&2
      exit 2
    fi
    log "snapshot plugin directory=$PLUGIN_SOURCE_DIR"
    if [ -d "$PLUGIN_SOURCE_DIR/kong/plugins/waiting-room" ]; then
      mkdir -p "$SOURCE_SNAPSHOT/kong/plugins"
      cp -R "$PLUGIN_SOURCE_DIR/kong/plugins/waiting-room" "$SOURCE_SNAPSHOT/kong/plugins/"
    fi
    source_commit="$($GIT_BIN -C "$PLUGIN_SOURCE_DIR" rev-parse HEAD 2>/dev/null || echo non-git)"
    "$GIT_BIN" -C "$PLUGIN_SOURCE_DIR" status --short -- 'kong/plugins/waiting-room' \
      >"$OUT_DIR/provenance/source-git-status.txt" 2>/dev/null || true
  fi

  if [ ! -f "$SOURCE_SNAPSHOT/kong/plugins/waiting-room/handler.lua" ]; then
    echo "no kong/plugins/waiting-room/handler.lua in source snapshot" >&2
    exit 2
  fi

  (
    cd "$SOURCE_SNAPSHOT"
    find ./kong/plugins/waiting-room -type f -name '*.lua' -print \
      | LC_ALL=C sort \
      | while IFS= read -r file; do shasum -a 256 "$file"; done
  ) >"$OUT_DIR/provenance/source-files.sha256"
  SOURCE_TREE_SHA="$(shasum -a 256 "$OUT_DIR/provenance/source-files.sha256" | awk '{print $1}')"
  SOURCE_COMMIT="$source_commit"
  {
    echo "source_mode=$source_mode"
    echo "source_commit=$SOURCE_COMMIT"
    echo "source_tree_sha256=$SOURCE_TREE_SHA"
    echo "source_label=$RUN_LABEL"
  } >"$OUT_DIR/provenance/source.env"
}

ensure_native_k6() {
  local server_arch image_arch platform
  server_arch="$(normalize_arch "$($DOCKER_BIN info --format '{{.Architecture}}')")"
  platform="linux/$server_arch"

  if ! "$DOCKER_BIN" image inspect "$K6_IMAGE" >/dev/null 2>&1; then
    log "pull native k6 image=$K6_IMAGE platform=$platform"
    "$DOCKER_BIN" pull --platform "$platform" "$K6_IMAGE" | tee "$OUT_DIR/k6-pull.log"
  fi

  image_arch="$(normalize_arch "$($DOCKER_BIN image inspect "$K6_IMAGE" --format '{{.Architecture}}')")"
  if [ "$image_arch" != "$server_arch" ]; then
    log "cached k6 architecture=$image_arch differs from Docker=$server_arch; repulling native image"
    "$DOCKER_BIN" pull --platform "$platform" "$K6_IMAGE" | tee "$OUT_DIR/k6-pull.log"
    image_arch="$(normalize_arch "$($DOCKER_BIN image inspect "$K6_IMAGE" --format '{{.Architecture}}')")"
  fi
  if [ "$image_arch" != "$server_arch" ]; then
    echo "k6 image architecture mismatch: image=$image_arch Docker=$server_arch" >&2
    exit 2
  fi
  printf 'docker_arch=%s\nk6_arch=%s\nk6_image=%s\n' "$server_arch" "$image_arch" "$K6_IMAGE" \
    >"$OUT_DIR/provenance/load-generator.env"
}

build_plugin_image() {
  local short_commit
  short_commit="$(printf '%s' "$SOURCE_COMMIT" | cut -c1-12 | tr -cd '[:alnum:]')"
  KONG_BENCH_IMAGE="wr-local-bench:${short_commit:-snapshot}-${SOURCE_TREE_SHA:0:12}"
  export KONG_BENCH_IMAGE K6_IMAGE BACKEND_SLEEP_MIN BACKEND_SLEEP_MAX
  log "build plugin image=$KONG_BENCH_IMAGE"
  "$DOCKER_BIN" build \
    --label "org.opencontainers.image.revision=$SOURCE_COMMIT" \
    --label "io.kong.waiting-room.source-sha256=$SOURCE_TREE_SHA" \
    --tag "$KONG_BENCH_IMAGE" \
    --file "$DEMO_DIR/Dockerfile" \
    "$SOURCE_SNAPSHOT" 2>&1 | tee "$OUT_DIR/docker-build.log"
}

validate_kong_config() {
  "$DOCKER_BIN" run --rm \
    --volume "$KONG_CONFIG_FILE:/tmp/kong.yml:ro" \
    --env KONG_DATABASE=off \
    --env KONG_PLUGINS=bundled,waiting-room \
    "$KONG_BENCH_IMAGE" kong config parse /tmp/kong.yml \
    >"$OUT_DIR/provenance/kong-config-parse.txt" 2>&1
}

capture_provenance() {
  "$DOCKER_BIN" version >"$OUT_DIR/provenance/docker-version.txt"
  "$DOCKER_BIN" info >"$OUT_DIR/provenance/docker-info.txt"
  "$DOCKER_BIN" compose version >"$OUT_DIR/provenance/docker-compose-version.txt"
  uname -a >"$OUT_DIR/provenance/uname.txt"
  shasum -a 256 \
    "$DEMO_DIR/Dockerfile" \
    "$COMPOSE_FILE" \
    "$DEMO_DIR/bench/local/kong-saturation.yml" \
    "$KONG_CONFIG_FILE" \
    "$DEMO_DIR/bench/local/nginx.conf" \
    "$DEMO_DIR/bench/k6/$K6_SCRIPT" \
    >"$OUT_DIR/provenance/harness-files.sha256"
  compose config >"$OUT_DIR/provenance/compose.rendered.yml"
  "$DOCKER_BIN" image inspect "$KONG_BENCH_IMAGE" "$K6_IMAGE" \
    >"$OUT_DIR/provenance/core-images.json"
  {
    echo "run_id=$RUN_ID"
    echo "run_label=$RUN_LABEL"
    echo "project_name=$PROJECT_NAME"
    echo "rates=$RATE_STEPS"
    echo "duration=$DURATION"
    echo "graceful_stop=$GRACEFUL_STOP"
    echo "backend_sleep_min=$BACKEND_SLEEP_MIN"
    echo "backend_sleep_max=$BACKEND_SLEEP_MAX"
    echo "url_path=$URL_PATH"
    echo "expected_backend_limit=$EXPECTED_BACKEND_LIMIT"
    echo "poll_interval=$POLL_INTERVAL"
    echo "respect_retry_after=$RESPECT_RETRY_AFTER"
    echo "queue_token_pacing_enabled=$QUEUE_TOKEN_PACING_ENABLED"
    echo "claim_window=$CLAIM_WINDOW"
    echo "pre_allocated_vus=$PRE_ALLOCATED_VUS"
    echo "max_vus=$MAX_VUS"
  } >"$OUT_DIR/provenance/run.env"
}

redis_snapshot() {
  local out="$1"
  {
    compose exec -T redis redis-cli INFO stats
    compose exec -T redis redis-cli INFO commandstats
    compose exec -T redis redis-cli INFO clients
    compose exec -T redis redis-cli INFO memory
    compose exec -T redis redis-cli DBSIZE
    compose exec -T redis redis-cli SLOWLOG LEN
  } >"$out" 2>&1
}

backend_stats() {
  compose exec -T backend python -c \
    "import urllib.request; print(urllib.request.urlopen('http://localhost:9999/_stats').read().decode())"
}

reset_runtime_state() {
  compose exec -T redis redis-cli FLUSHALL >/dev/null
  compose exec -T redis redis-cli CONFIG RESETSTAT >/dev/null
  compose exec -T backend python -c \
    "import urllib.request; urllib.request.urlopen('http://localhost:9999/_reset_stats').read()" >/dev/null
}

run_k6() {
  local rate="$1"
  local duration="$2"
  local case_dir="$3"
  local summary_name="$4"
  compose run --rm --no-deps -T \
    --volume "$case_dir:/out" \
    --env K6_NO_COLOR=true \
    --env BASE_URL=http://lb:8000 \
    --env URL_PATH="$URL_PATH" \
    --env EXECUTOR=constant-arrival-rate \
    --env RATE="$rate" \
    --env TIME_UNIT=1s \
    --env DURATION="$duration" \
    --env GRACEFUL_STOP="$GRACEFUL_STOP" \
    --env PRE_ALLOCATED_VUS="$PRE_ALLOCATED_VUS" \
    --env MAX_VUS="$MAX_VUS" \
    --env POLL_INTERVAL="$POLL_INTERVAL" \
    --env RESPECT_RETRY_AFTER="$RESPECT_RETRY_AFTER" \
    --env MAX_RETRIES="$MAX_RETRIES" \
    --env MAX_RETRIES_EXHAUSTED_IS_ERROR=true \
    --env THINK_TIME=0 \
    k6 run --summary-export "/out/$summary_name" "/bench/k6/$K6_SCRIPT"
}

warm_and_reset() {
  local warm_dir="$OUT_DIR/warmup"
  local warm_summary="$warm_dir/summary-${WARMUP_RATE}.json"
  local warm_admitted
  mkdir -p "$warm_dir"
  log "warmup rate=$WARMUP_RATE duration=$WARMUP_DURATION"
  if ! run_k6 "$WARMUP_RATE" "$WARMUP_DURATION" "$warm_dir" "summary-${WARMUP_RATE}.json" \
    >"$warm_dir/k6-${WARMUP_RATE}.log" 2>&1; then
    tail -80 "$warm_dir/k6-${WARMUP_RATE}.log" >&2 || true
    echo "warmup k6 failed" >&2
    return 1
  fi
  warm_admitted="$(json_metric "$warm_summary" admitted count)"
  if awk -v admitted="$warm_admitted" 'BEGIN {exit(admitted > 0 ? 0 : 1)}'; then
    log "warmup admitted=$warm_admitted"
  else
    tail -80 "$warm_dir/k6-${WARMUP_RATE}.log" >&2 || true
    echo "warmup produced no admitted flow; refusing to benchmark" >&2
    return 1
  fi
  sleep 1
  reset_runtime_state
}

start_stats() {
  local out="$1"
  (
    while true; do
      local ids
      ids="$($DOCKER_BIN ps \
        --filter "label=com.docker.compose.project=$PROJECT_NAME" \
        --format '{{.ID}}' | tr '\n' ' ')"
      date -u '+timestamp=%Y-%m-%dT%H:%M:%SZ'
      if [ -n "$ids" ]; then
        # shellcheck disable=SC2086 # Intentional word splitting of container IDs.
        "$DOCKER_BIN" stats --no-stream \
          --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}\t{{.BlockIO}}\t{{.PIDs}}' \
          $ids 2>&1 || true
      fi
      sleep 1
    done
  ) >"$out" &
  STATS_PID=$!
}

json_metric() {
  local summary="$1"
  local metric="$2"
  local value="$3"
  # shellcheck disable=SC2016 # jq program, not a shell interpolation.
  "$JQ_BIN" -er --arg metric "$metric" --arg value "$value" '
    (.metrics[$metric].values[$value] // .metrics[$metric][$value]) as $sample
    | select(($sample | type) == "number")
    | $sample
  ' "$summary"
}

optional_k6_counter() {
  local summary="$1"
  local metric="$2"
  # shellcheck disable=SC2016 # jq program, not a shell interpolation.
  if "$JQ_BIN" -e --arg metric "$metric" '.metrics | has($metric)' "$summary" >/dev/null; then
    json_metric "$summary" "$metric" count
  else
    # k6 omits built-in counters that never emitted a sample. For the built-in
    # dropped_iterations counter only, absence has the defined meaning zero.
    echo 0
  fi
}

is_integer() {
  [[ "$1" =~ ^[0-9]+$ ]]
}

append_integrity_reason() {
  local current="$1"
  local reason="$2"
  if [ -z "$current" ]; then
    printf '%s' "$reason"
  else
    printf '%s,%s' "$current" "$reason"
  fi
}

info_value() {
  local file="$1"
  local key="$2"
  awk -F: -v key="$key" '$1 == key { gsub(/\r/, "", $2); print $2; exit }' "$file"
}

run_rate_case() {
  local rate="$1"
  local case_dir="$OUT_DIR/rate-$rate"
  local summary="$case_dir/summary.json"
  local before="$case_dir/redis-before.txt"
  local after="$case_dir/redis-after.txt"
  local rc flows_started admitted admitted_in_window admitted_rps expected ratio in_window_ratio
  local http_rate errors dropped unexpected expired exhausted p95 iteration_p95 iterations admission_elapsed_max drain_seconds
  local backend_max redis_before redis_after redis_delta gate integrity reasons

  mkdir -p "$case_dir"
  if [ "$RESTART_BETWEEN_RATES" = "true" ]; then
    log "restart Kong before rate=$rate"
    compose restart kong kong-2 kong-3 kong-4 >/dev/null
    compose up -d --wait --wait-timeout 120 kong kong-2 kong-3 kong-4 lb >/dev/null
    warm_and_reset
  else
    reset_runtime_state
  fi

  redis_snapshot "$before"
  backend_stats >"$case_dir/backend-before.json"
  start_stats "$case_dir/docker-stats.tsv"
  log "rate case start rate=$rate/s duration=$DURATION"
  set +e
  run_k6 "$rate" "$DURATION" "$case_dir" summary.json 2>&1 | tee "$case_dir/k6.log"
  rc=${PIPESTATUS[0]}
  set -e
  stop_stats
  echo "$rc" >"$case_dir/k6.rc"
  redis_snapshot "$after"
  backend_stats >"$case_dir/backend-after.json"
  compose logs --no-color --since 10m kong kong-2 kong-3 kong-4 >"$case_dir/kong.log" 2>&1 || true

  if [ ! -s "$summary" ]; then
    log "rate case missing summary rate=$rate rc=$rc"
    printf '%s' "$rate" >>"$RESULTS_TSV"
    for _ in $(seq 2 18); do printf '\tNA' >>"$RESULTS_TSV"; done
    printf '\tINVALID:summary_missing\tINVALID\n' >>"$RESULTS_TSV"
    return
  fi

  reasons=""
  if ! "$JQ_BIN" -e 'type == "object" and (.metrics | type == "object")' "$summary" >/dev/null 2>&1; then
    reasons="$(append_integrity_reason "$reasons" summary_invalid_json)"
  fi

  flows_started="$(json_metric "$summary" flows_started count 2>/dev/null || true)"
  admitted="$(json_metric "$summary" admitted count 2>/dev/null || true)"
  admitted_in_window="$(json_metric "$summary" admitted_in_window count 2>/dev/null || true)"
  admitted_rps="$(json_metric "$summary" admitted rate 2>/dev/null || true)"
  expected="$(awk -v r="$rate" -v d="$(duration_seconds "$DURATION")" 'BEGIN { printf "%.0f", r * d }')"
  http_rate="$(json_metric "$summary" http_reqs rate 2>/dev/null || true)"
  errors="$(json_metric "$summary" errors value 2>/dev/null || true)"
  dropped="$(optional_k6_counter "$summary" dropped_iterations 2>/dev/null || true)"
  unexpected="$(json_metric "$summary" unexpected_errors count 2>/dev/null || true)"
  expired="$(json_metric "$summary" token_expired count 2>/dev/null || true)"
  exhausted="$(json_metric "$summary" max_retries_exhausted count 2>/dev/null || true)"
  p95="$(json_metric "$summary" http_req_duration 'p(95)' 2>/dev/null || true)"
  iteration_p95="$(json_metric "$summary" iteration_duration 'p(95)' 2>/dev/null || true)"
  iterations="$(json_metric "$summary" iterations count 2>/dev/null || true)"
  admission_elapsed_max="$(json_metric "$summary" admission_elapsed_seconds max 2>/dev/null || true)"

  local metric_name metric_value
  while IFS='=' read -r metric_name metric_value; do
    if [ -z "$metric_value" ]; then
      reasons="$(append_integrity_reason "$reasons" "metric_${metric_name}_missing")"
    fi
  done <<EOF
flows_started=$flows_started
admitted_count=$admitted
admitted_in_window=$admitted_in_window
admitted_rate=$admitted_rps
http_reqs_rate=$http_rate
errors_value=$errors
dropped_count=$dropped
unexpected_count=$unexpected
expired_count=$expired
exhausted_count=$exhausted
http_p95=$p95
flow_p95=$iteration_p95
iterations_count=$iterations
admission_elapsed_max=$admission_elapsed_max
EOF

  if "$JQ_BIN" -e 'type == "object" and ((.max_active | type) == "number")' \
    "$case_dir/backend-after.json" >/dev/null 2>&1; then
    backend_max="$($JQ_BIN -r '.max_active' "$case_dir/backend-after.json")"
  else
    backend_max=""
    reasons="$(append_integrity_reason "$reasons" backend_stats_invalid)"
  fi
  redis_before="$(info_value "$before" total_commands_processed)"
  redis_after="$(info_value "$after" total_commands_processed)"
  redis_delta=""
  if ! is_integer "$redis_before"; then
    reasons="$(append_integrity_reason "$reasons" redis_before_invalid)"
  elif ! is_integer "$redis_after"; then
    reasons="$(append_integrity_reason "$reasons" redis_after_invalid)"
  elif [ "$redis_after" -le "$redis_before" ]; then
    reasons="$(append_integrity_reason "$reasons" redis_not_monotonic)"
  else
    redis_delta=$(( redis_after - redis_before ))
    if [ "$redis_delta" -le 0 ]; then
      reasons="$(append_integrity_reason "$reasons" redis_delta_not_positive)"
    fi
  fi

  for provenance_file in \
    "$OUT_DIR/provenance/source.env" \
    "$OUT_DIR/provenance/source-files.sha256" \
    "$OUT_DIR/provenance/kong-config.sha256" \
    "$OUT_DIR/provenance/core-images.json"; do
    if [ ! -s "$provenance_file" ]; then
      reasons="$(append_integrity_reason "$reasons" "provenance_$(basename "$provenance_file")_missing")"
    fi
  done

  if [ -n "$admitted" ]; then
    ratio="$(awk -v a="$admitted" -v e="$expected" 'BEGIN { if (e <= 0) print 0; else printf "%.4f", a / e }')"
  else
    ratio=""
  fi
  if [ -n "$admitted_in_window" ]; then
    in_window_ratio="$(awk -v a="$admitted_in_window" -v e="$expected" 'BEGIN { if (e <= 0) print 0; else printf "%.4f", a / e }')"
  else
    in_window_ratio=""
  fi
  if [ -n "$admission_elapsed_max" ]; then
    drain_seconds="$(awk -v last="$admission_elapsed_max" -v window="$(duration_seconds "$DURATION")" \
      'BEGIN {drain=last-window; if (drain < 0) drain=0; printf "%.4f", drain}')"
  else
    drain_seconds=""
  fi

  if [ -z "$reasons" ]; then
    integrity="VALID"
  else
    integrity="INVALID:$reasons"
  fi

  if [ "$integrity" != "VALID" ]; then
    gate="INVALID"
  else
    gate="$(awk \
      -v rc="$rc" -v admitted="$admitted" -v flows_started="$flows_started" \
      -v admitted_in_window="$admitted_in_window" -v expected="$expected" -v min_ratio="$MIN_ADMITTED_RATIO" \
      -v errors="$errors" -v max_errors="$MAX_ERROR_RATE" -v dropped="$dropped" \
      -v unexpected="$unexpected" -v expired="$expired" -v exhausted="$exhausted" \
      -v backend_max="$backend_max" -v expected_backend_limit="$EXPECTED_BACKEND_LIMIT" \
      'BEGIN {
        backend_ok = (expected_backend_limit <= 0 || backend_max <= expected_backend_limit)
        ok = (rc == 0 && dropped == 0 && admitted == flows_started &&
              admitted_in_window >= expected * min_ratio && errors <= max_errors &&
              unexpected == 0 && expired == 0 && exhausted == 0 && backend_ok)
        print ok ? "PASS" : "FAIL"
      }')"
  fi

  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$rate" "$flows_started" "$admitted" "$expected" "$ratio" "$admitted_in_window" "$in_window_ratio" \
    "$admitted_rps" "$http_rate" "$p95" "$iteration_p95" "$drain_seconds" "$errors" "$dropped" \
    "$unexpected" "$expired" "$backend_max" "$redis_delta" "$integrity" "$gate" \
    >>"$RESULTS_TSV"
  log "rate case end rate=$rate rc=$rc gate=$gate in_window_ratio=$in_window_ratio drain_s=$drain_seconds http_rps=$http_rate backend_max=$backend_max"
}

write_report() {
  local highest_pass
  highest_pass="$(awk -F '\t' 'NR > 1 && $20 == "PASS" {value=$1} END {print value+0}' "$RESULTS_TSV")"
  {
    echo "# Local Waiting-Room Saturation Result"
    echo
    echo "- Label: \`$RUN_LABEL\`"
    echo "- Source commit: \`$SOURCE_COMMIT\`"
    echo "- Source tree SHA-256: \`$SOURCE_TREE_SHA\`"
    echo "- Docker project: \`$PROJECT_NAME\`"
    echo "- k6 image: \`$K6_IMAGE\` (native architecture verified)"
    echo "- Backend sleep: \`${BACKEND_SLEEP_MIN}..${BACKEND_SLEEP_MAX}s\`"
    echo "- URL path: \`$URL_PATH\`"
    echo "- Expected backend limit: \`$EXPECTED_BACKEND_LIMIT\` (0 disables the invariant)"
    echo "- Queue-token pacing: \`$QUEUE_TOKEN_PACING_ENABLED\`"
    echo "- Claim window: \`$CLAIM_WINDOW\`"
    echo "- Duration per rate: \`$DURATION\`"
    echo "- Highest passing scheduled flow rate: \`${highest_pass}/s\`"
    echo
    echo "A rate passes only when k6 drops no iterations, every started flow is admitted,"
    echo "at least ${MIN_ADMITTED_RATIO} of scheduled flows are admitted during the load window,"
    echo "error/token/unexpected counts pass, and the configured backend invariant holds."
    echo
    echo "| scheduled/s | started | admitted | expected | total ratio | admitted in window | window ratio | admitted/s | HTTP/s | HTTP p95 ms | flow p95 ms | drain s | error | dropped | unexpected | expired | backend max | Redis commands | integrity | gate |"
    echo "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|"
    awk -F '\t' 'NR > 1 { printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20 }' "$RESULTS_TSV"
    echo
    echo "Full provenance and raw outputs are under \`$OUT_DIR\`."
  } >"$OUT_DIR/SUMMARY.md"
}

main() {
  need_executable docker "$DOCKER_BIN"
  need_executable jq "$JQ_BIN"
  need_executable git "$GIT_BIN"
  "$DOCKER_BIN" info >/dev/null
  snapshot_source
  ensure_native_k6
  build_plugin_image
  render_kong_config
  validate_kong_config
  capture_provenance

  printf 'rate\tflows_started\tadmitted\texpected\ttotal_ratio\tadmitted_in_window\tin_window_ratio\tadmitted_rps\thttp_rps\thttp_p95_ms\tflow_p95_ms\tdrain_seconds\terror_rate\tdropped\tunexpected\texpired\tbackend_max\tredis_commands\tintegrity\tgate\n' \
    >"$RESULTS_TSV"

  log "start isolated local stack project=$PROJECT_NAME"
  STACK_STARTED=true
  compose up -d --wait --wait-timeout 180 backend redis kong kong-2 kong-3 kong-4 lb \
    2>&1 | tee "$OUT_DIR/compose-up.log"
  compose ps >"$OUT_DIR/provenance/compose-ps.txt"
  compose images >"$OUT_DIR/provenance/compose-images.txt"
  warm_and_reset

  local rate
  for rate in $RATE_STEPS; do
    run_rate_case "$rate"
  done
  write_report
  log "finished summary=$OUT_DIR/SUMMARY.md"

  if [ "$REQUIRE_ALL_RATES_PASS" = "true" ] && awk -F '\t' \
    'NR > 1 && $20 != "PASS" {found=1} END {exit(found ? 0 : 1)}' "$RESULTS_TSV"; then
    return 1
  fi
}

main "$@"
