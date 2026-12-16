#!/bin/sh
# Run every tests/*.lua under luajit in the Kong image; fail on any failure and print a count.
# Usage: tools/ci/lua-tests.sh   (env: KONG_IMAGE, default kong:3.9.1)
. "$(dirname "$0")/lib.sh"
docker run --rm --entrypoint sh -v "$ROOT:/work:ro" -w /work "$KONG_IMAGE" -c '
pass=0; fail=0
for t in tests/*.lua; do
  if luajit "$t" >/tmp/out 2>&1; then pass=$((pass+1)); echo "ok   $t"
  else fail=$((fail+1)); echo "FAIL $t"; tail -15 /tmp/out; fi
done
echo "lua-tests: $pass passed, $fail failed (of $((pass+fail)))"
[ "$fail" -eq 0 ] && [ "$pass" -gt 0 ]
'
