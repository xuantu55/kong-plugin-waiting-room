#!/bin/sh
# usage: release-check.sh TAG   a tag vX.Y.Z or vX.Y.Z-rc.N must be the one of the only rockspec, and have a dated entry in CHANGELOG.md
# The rockspec is read by Lua, as LuaRocks does: in its text, a later line could replace what an earlier one says. Needs docker.
set -eu
tag=$1
cd "$(dirname "$0")/.."
image=${ROCKS_IMAGE:-kong@sha256:f39e2df1b00f104c8c430f423e6753b669a901da7bb420803524dafdf6594683}      # kong:3.9.5, as in luarocks-pack.sh
printf '%s\n' "$tag" | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$' || { echo "$tag is not vX.Y.Z or vX.Y.Z-rc.N"; exit 1; }
version=${tag#v}
rock=$(printf %s "$version" | sed 's/-rc\./rc/')-1
set -- kong-plugin-waiting-room-*.rockspec
[ "$#" = 1 ] && [ "$1" = "kong-plugin-waiting-room-$rock.rockspec" ] || { echo "$tag wants only kong-plugin-waiting-room-$rock.rockspec, there is: $*"; exit 1; }
says=$(docker run --rm -i --network none "$image" /usr/local/openresty/luajit/bin/luajit -e '
  local spec, said = {}, {}
  setfenv(assert(loadstring(io.read("*a"))), spec)()
  for k, v in pairs(spec.source) do said[#said + 1] = "source." .. tostring(k) .. "=" .. tostring(v) end
  table.sort(said)
  print(spec.package, spec.version, unpack(said))' < "$1") || { echo "$1 cannot be read"; exit 1; }
want=$(printf '%s\t%s\t%s\t%s' kong-plugin-waiting-room "$rock" "source.tag=$tag" "source.url=git+https://github.com/xuantu55/kong-plugin-waiting-room.git")
[ "$says" = "$want" ] || { echo "$1 says: $says"; echo "wanted: $want"; exit 1; }
log=CHANGELOG.md
[ -f tools/waiting-room-public/root/CHANGELOG.md ] && log=tools/waiting-room-public/root/CHANGELOG.md
grep -F "## [$version] - " "$log" | grep -qE ' - [0-9]{4}-[0-9]{2}-[0-9]{2}$' || { echo "$log has no dated entry for $version"; exit 1; }
echo "ok: $tag, $1"
