# Shared settings for tools/ci/*.sh (sourced, POSIX sh).
# Run from anywhere; every script cd's to the repo root.
KONG_IMAGE="${KONG_IMAGE:-kong:3.9.1}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT" || exit 2
