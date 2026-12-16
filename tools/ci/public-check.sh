#!/bin/sh
# Denylist + completeness + link check over the public file set (see public_check.py).
# Usage: tools/ci/public-check.sh [dir]   (dir = an exported public tree; default: this repo, allowlisted files)
here="$(cd "$(dirname "$0")" && pwd)"
exec python3 "$here/public_check.py" "${1:-$(cd "$here/../.." && pwd)}"
