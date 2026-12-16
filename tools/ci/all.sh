#!/bin/sh
# Run every CI check in order; stop at the first failure. Env: KONG_IMAGE (default kong:3.9.1).
here="$(cd "$(dirname "$0")" && pwd)"
for s in lua-tests kong-checks rig-unit luacheck public-check; do
  echo "=== $s"
  sh "$here/$s.sh" || { echo "all: $s FAILED"; exit 1; }
done
echo "all: every check passed"
