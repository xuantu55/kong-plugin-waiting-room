#!/bin/bash
# usage: luarocks-pack.sh OUT   packs the only rockspec of this checkout into OUT and compares the code in it with HEAD.
# LuaRocks clones the tag that the rockspec names: this shows that it got the commit that was tested. No key is needed here.
set -euo pipefail
cd "$(dirname "$0")/.."
image=${ROCKS_IMAGE:-kong@sha256:f39e2df1b00f104c8c430f423e6753b669a901da7bb420803524dafdf6594683}      # kong:3.9.5, with LuaRocks 3.12.2
out=$1
mkdir "$out" "$out/rock" "$out/head"
cp kong-plugin-waiting-room-*.rockspec "$out"
docker run --rm -i -u root "$image" bash -c '
  set -e; exec 3>&1 >&2
  apt-get update -qq; apt-get install -y -qq curl git zip unzip >/dev/null
  mkdir /up; cd /up; cat > "$0"; luarocks pack "$0"; cat ./*.src.rock >&3
' "$(basename "$out"/*.rockspec)" < "$(ls "$out"/*.rockspec)" > "$out/$(basename "$out"/*.rockspec .rockspec).src.rock"
unzip -q "$out"/*.src.rock -d "$out/rock"
git archive HEAD | tar -x -C "$out/head"
rm "$out/head/.gitignore"      # LuaRocks leaves this one out
cmp "$out"/*.rockspec "$out"/rock/*.rockspec
diff -r "$out/head" "$out/rock/kong-plugin-waiting-room"
echo "ok: $(ls "$out"/*.src.rock) holds the code of $(git rev-parse HEAD)"
