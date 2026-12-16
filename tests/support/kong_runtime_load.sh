#!/bin/sh
# Start real Kong 3.9.1 (DB-less) with a fixture; each worker builds its plugins iterator at start (runtime
# re-validation of the stored config, incl. deprecated-field back-fill, that `kong config parse` skips) and logs
# schema errors there. The image has no HTTP client, so no request is sent. Usage (from the repo root):
#   docker run --rm --entrypoint sh -v "$PWD:/work:ro" -w /work kong:3.9.1 /work/tests/support/kong_runtime_load.sh tests/fixtures/kong_redis_flat_cluster.yml
# Pass = the worker logged positive evidence that it loaded the declarative config and ran the plugin's
# init_worker (after the plugins iterator was built), and the error log has no schema/iterator error.
# No evidence within the timeout, a missing fixture or no fixture at all = FAIL.
# Exit status: 0 when every fixture passes, 1 otherwise.
[ $# -gt 0 ] || { echo "FAIL no fixture given"; exit 1; }
mkdir -p /tmp/p/kong/plugins && cp -r /work/kong/plugins/waiting-room /tmp/p/kong/plugins/ || exit 2
status=0
log=/tmp/kp/logs/error.log
for f in "$@"; do
  [ -f "/work/$f" ] || { echo "FAIL $f (fixture not found)"; status=1; continue; }
  export KONG_LUA_PACKAGE_PATH="/tmp/p/?.lua;;" KONG_PLUGINS=bundled,waiting-room \
    KONG_DATABASE=off KONG_DECLARATIVE_CONFIG="/work/$f" KONG_PREFIX=/tmp/kp KONG_NGINX_WORKER_PROCESSES=1 \
    KONG_PROXY_LISTEN=127.0.0.1:8000 KONG_ADMIN_LISTEN=off KONG_STATUS_LISTEN=off KONG_LOG_LEVEL=info
  rm -rf /tmp/kp
  if ! kong start >/tmp/start 2>&1; then echo "FAIL $f (kong start)"; tail -3 /tmp/start; status=1; continue; fi
  # Wait for the evidence (or an error), at most 30 s.
  n=0
  while [ $n -lt 30 ]; do
    if grep -q 'declarative config loaded from' "$log" 2>/dev/null \
       && grep -q 'waiting-room metrics counter/histogram buffer enabled' "$log" 2>/dev/null; then break; fi
    grep -q 'plugins_iterator\|unknown field\|required field missing\|init_by_lua error' "$log" 2>/dev/null && break
    sleep 1; n=$((n+1))
  done
  sleep 2
  if [ ! -r "$log" ]; then echo "FAIL $f (no error log)"; status=1; kong stop >/dev/null 2>&1; continue; fi
  if grep -q 'plugins_iterator\|unknown field\|required field missing\|init_by_lua error' "$log"; then
    echo "FAIL $f"; grep -m3 'plugins_iterator\|unknown field\|required field missing\|init_by_lua' "$log" | cut -c1-220; status=1
  elif ! grep -q 'declarative config loaded from' "$log" \
       || ! grep -q 'waiting-room metrics counter/histogram buffer enabled' "$log"; then
    echo "FAIL $f (no evidence within 30 s that a worker loaded the config and ran the plugin init_worker)"; status=1
  else
    echo "OK   $f"
  fi
  kong stop >/dev/null 2>&1
done
exit $status
