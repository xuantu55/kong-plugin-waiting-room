#!/bin/sh
# luacheck over the public Lua (config: .luacheckrc) in the official luacheck image, pinned by tag.
# The Kong image has no downloader, so luarocks cannot install luacheck there. A luacheck on PATH (or LUACHECK_LOCAL=1) is used first; CI installs it from apt (lua-check).
. "$(dirname "$0")/lib.sh"
LUACHECK_IMAGE="${LUACHECK_IMAGE:-ghcr.io/lunarmodules/luacheck:v1.2.0}"
PATHS="kong tests rig/integration/lua"
if [ "${LUACHECK_LOCAL:-0}" = 1 ] || command -v luacheck >/dev/null 2>&1; then
  # shellcheck disable=SC2086
  exec luacheck $PATHS --config .luacheckrc --no-color
fi
# shellcheck disable=SC2086
docker run --rm -v "$ROOT:/work:ro" -w /work "$LUACHECK_IMAGE" $PATHS --config .luacheckrc --no-color
