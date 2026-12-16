#!/bin/sh
# Real Kong 3.9.1 declarative load of the plugin schema. Usage (from the repo root):
#   docker run --rm --entrypoint sh -v "$PWD:/work:ro" -w /work kong:3.9.1 /work/tests/support/kong_config_parse.sh tests/fixtures/kong_redis_*.yml
# Every fixture must load (rc=0) except names containing "conflict", which must be rejected by the plugin schema.
# Kong 3.9.1 surfaces that rejection as "attempt to index local 'input'" (kong/db/schema validate, reached after the
# plugin's own deprecation warnings), so a conflict fixture passes only when the output shows that and the plugin
# was loaded; a missing fixture or any other startup error is a FAIL. No fixture at all is a FAIL too.
# Exit status: 0 when every fixture behaves as expected, 1 otherwise.
[ $# -gt 0 ] || { echo "FAIL no fixture given"; exit 1; }
mkdir -p /tmp/p/kong/plugins && cp -r /work/kong/plugins/waiting-room /tmp/p/kong/plugins/ || exit 2
status=0
for f in "$@"; do
  [ -f "/work/$f" ] || { echo "FAIL $f (fixture not found)"; status=1; continue; }
  KONG_LUA_PACKAGE_PATH="/tmp/p/?.lua;;" KONG_PLUGINS=bundled,waiting-room KONG_DATABASE=off kong config parse "/work/$f" >/tmp/out 2>&1
  rc=$?
  case "$f" in
    *conflict*)
      want=rejected
      if [ $rc -ne 0 ] && grep -q "attempt to index local 'input'" /tmp/out && grep -q 'waiting-room: config\.' /tmp/out
      then got=rejected; else got="not-the-expected-schema-rejection"; fi ;;
    *) want=loaded; [ $rc -eq 0 ] && got=loaded || got=rejected ;;
  esac
  if [ "$want" = "$got" ]; then echo "OK   $f ($got)"; else echo "FAIL $f (want $want, got $got)"; grep -m2 -i 'error\|attempt' /tmp/out | cut -c1-200; status=1; fi
done
exit $status
