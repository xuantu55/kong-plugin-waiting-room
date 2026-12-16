#!/bin/sh
# Install the plugin from its rockspec with LuaRocks into a scratch tree and check that every
# module file of kong/plugins/waiting-room/ landed (LICENSE/README are not Lua modules and are skipped).
# Usage (from the repo root):
#   docker run --rm --entrypoint sh -v "$PWD:/work:ro" -w /work kong:3.9.1 /work/tests/support/rockspec_install.sh
# Exit status: 0 when lint, make and the file comparison all pass.
set -e
rm -rf /tmp/src /tmp/tree
mkdir -p /tmp/src /tmp/tree
cp -r /work/kong /work/*.rockspec /work/LICENSE /work/NOTICE /tmp/src/
cd /tmp/src
for r in *.rockspec; do
  luarocks lint "$r" || { echo "FAIL lint $r"; exit 1; }
  luarocks make --tree /tmp/tree "$r" >/tmp/make.log 2>&1 || { echo "FAIL make $r"; tail -20 /tmp/make.log; exit 1; }
done
dest=/tmp/tree/share/lua/5.1/kong/plugins/waiting-room
status=0
for f in $(cd /work && find kong/plugins/waiting-room -name '*.lua' | sort); do
  rel=${f#kong/plugins/waiting-room/}
  if [ ! -f "$dest/$rel" ]; then echo "MISSING $rel"; status=1
  elif ! cmp -s "/work/$f" "$dest/$rel"; then echo "DIFFERS $rel"; status=1; fi
done
n=$(cd "$dest" && find . -name '*.lua' | wc -l)
want=$(cd /work && find kong/plugins/waiting-room -name '*.lua' | wc -l)
[ "$n" -eq "$want" ] || { echo "COUNT installed=$n tracked=$want"; status=1; }
# The installed rock must carry the project NOTICE and the vendored Apache-2.0 LICENSE (same bytes).
check_licence() {  # $1 = source file in the repo, $2 = installed path suffix
  found=
  for h in $(find /tmp/tree -type f -path "*/$2"); do
    cmp -s "/work/$1" "$h" && found=$h
  done
  if [ -n "$found" ]; then echo "OK   installed rock contains $1 at $found"
  else echo "MISSING in installed rock: $1"; status=1; fi
}
check_licence NOTICE NOTICE
check_licence kong/plugins/waiting-room/vendor/LICENSE vendor/LICENSE
[ $status -eq 0 ] && echo "OK   rockspec install: $n module files under share/lua/5.1/kong/plugins/waiting-room/"
exit $status
