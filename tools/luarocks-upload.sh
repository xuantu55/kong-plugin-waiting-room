#!/bin/bash
# usage: luarocks-upload.sh ROCKSPEC SRC_ROCK   puts both on LuaRocks; the key is in LUAROCKS_API_KEY.
# Not with `luarocks upload`: 3.12.2 does not check the certificate of the server and takes the key as an argument. curl checks it, and
# reads the address, which holds the key, from its standard input. A run that was cut off can be started again,
# but a rock never joins another rockspec than its own.
set -euo pipefail
rockspec=$1 rock=$2
server=${LUAROCKS_SERVER:-https://luarocks.org}
case ${LUAROCKS_API_KEY:-} in "") echo "LUAROCKS_API_KEY is not set"; exit 1 ;; *[!A-Za-z0-9]*) echo "LUAROCKS_API_KEY has other characters than letters and digits"; exit 1 ;; esac

call() {      # path, then arguments of curl. The answer goes to stdout.
  local path=$1 answer; shift
  answer=$(printf 'url = "%s/api/1/%s/%s"\n' "$server" "$LUAROCKS_API_KEY" "$path" | curl -q -sS --proto =https --max-time 120 -K - "$@") || { echo "no answer to ${path%%\?*}" >&2; return 1; }
  jq -e 'type == "object" and (.errors | not)' >/dev/null <<< "$answer" || { echo "${path%%\?*}: $(jq -c '.errors // "no JSON object"' <<< "$answer" 2>/dev/null || echo 'no JSON')" >&2; return 1; }
  printf %s "$answer"
}

file=$(basename "$rockspec" .rockspec)
[ "$(basename "$rock")" = "$file.src.rock" ] || { echo "$rock is not the rock of $rockspec"; exit 1; }
package=${file%-*-*} version=${file#"${file%-*-*}-"}
there=$(call "check_rockspec?package=$package&version=$version")
id=$(jq -r '.version.id // empty' <<< "$there")
if [ -z "$id" ]; then
  sent=$(call upload --form "rockspec_file=@$rockspec")
  id=$(jq -er '.version.id' <<< "$sent")
  echo "sent $file.rockspec"
else
  curl -q -sSf --proto =https --max-time 120 "$server/manifests/xuantu55/$file.rockspec" | cmp - "$rockspec" || { echo "$file.rockspec is there already, and it is not this one"; exit 1; }
  echo "$file.rockspec is there already"
fi
case $id in *[!0-9]*) echo "a version id that is no number"; exit 1 ;; esac
call "upload_rock/$id" --form "rock_file=@$rock" >/dev/null
echo "sent $file.src.rock"
