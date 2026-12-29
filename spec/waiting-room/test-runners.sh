#!/bin/sh
# The runners must be red when they should be: a runner that is always green hides everything else.
# The files are written next to this script: Docker on a Mac may not see the system temp directory.
set -eu
here=$(cd "$(dirname "$0")" && pwd); w=$(mktemp -d "$here/.runners.XXXXXX"); trap 'rm -rf "$w"' EXIT
mkdir -p "$w/spec/waiting-room/unit" "$w/spec/waiting-room/script"; d=$w/spec/waiting-room
cp "$here/summary.sh" "$here/t.lua" "$here/run-unit.sh" "$here/run-redis.sh" "$d"; echo T9.9 > "$d/pending.txt"
rc=0
check() { want=$1; what=$2; shift 2; if out=$("$@" 2>&1); then got=green; else got=red; fi
  if [ $got = "$want" ]; then echo "ok   $what is $want"; else rc=1; echo "FAIL $what: $got, want $want"; printf '%s\n' "$out"; fi; }
unit() { check "$1" "unit: $2" sh "$d/run-unit.sh" "$3"; }
check red "unit: no file" sh "$d/run-unit.sh"
echo 'local T = require "t"; T.it("a", function() T.eq(1, 1) end); T.done()' > "$d/unit/good_spec.lua"
echo 'local T = require "t"; T.it("a", function() T.eq(1, "1") end); T.done()' > "$d/unit/bad_spec.lua"
echo 'local T = require "t"; T.done()' > "$d/unit/none_spec.lua"
echo 'local T = require "t"; T.it("a", function() T.eq(1, 2) end)' > "$d/unit/nosum_spec.lua"
echo 'this is not Lua' > "$d/unit/broken_spec.lua"
echo 'local T = require "t"; T.it("T9.9 later", function() error("x") end); T.done()' > "$d/unit/later_spec.lua"
echo 'local T = require "t"; T.it("T9.91 now", function() error("x") end); T.done()' > "$d/unit/near_spec.lua"
echo 'print("0 cases, 0 failed, 0 pending")' > "$d/unit/zero_spec.lua"
echo 'local T = require "t"; T.it("a", function() T.eq({ a = 1700000000000000 }, { a = 1700000000000001 }) end); T.done()' > "$d/unit/digits_spec.lua"
echo 'local T = require "t"; T.it("a", function() T.eq({ a = 1 }, { a = 1, b = 2 }) end); T.done()' > "$d/unit/less_spec.lua"
echo 'local T = require "t"; T.it("a", function() T.eq({ a = 1, b = 2 }, { a = 1 }) end); T.done()' > "$d/unit/more_spec.lua"
echo 'local T = require "t"; T.it("a", function() T.eq({ 1, { x = "y" } }, { 1, { x = "y" } }) end); T.done()' > "$d/unit/deep_spec.lua"
unit red "a summary without a case" zero; unit red "two numbers that differ in the 16th digit" digits
unit red "a missing key" less; unit red "a key too many" more; unit green "equal nested tables" deep
unit green "a good case" good; unit red "a failing case" bad; unit red "no case" none; unit red "no summary" nosum
unit red "a file that does not load" broken; unit red "a missing file" absent
unit green "a pending case" later; unit red "an id that only starts like a pending one" near
check red "unit: a pending case that is run anyway" env WR_RUN_PENDING=1 sh "$d/run-unit.sh" later
check red "unit: one bad file among good ones" sh "$d/run-unit.sh" good bad good
mkdir "$w/half"; printf '%s\n' '#!/bin/sh' "$(command -v tar) \"\$@\"" 'exit 1' > "$w/half/tar"; chmod +x "$w/half/tar"
check red "unit: a tar of the files that fails, though what it wrote is readable" env PATH="$w/half:$PATH" sh "$d/run-unit.sh" good
check red "redis: no file" sh "$d/run-redis.sh" 7.2 standalone
check red "redis: unknown version" sh "$d/run-redis.sh" 5 standalone x_spec.lua
check red "redis: unknown kind" sh "$d/run-redis.sh" 7.2 single x_spec.lua
printf '%s\n' '-- kinds: standalone' 'local T = require "t"; T.it("a", function() T.eq(arg[1], "standalone") end); T.done()' > "$d/script/good_spec.lua"
check green "redis: a good case, found by its kind" sh "$d/run-redis.sh" 7.2 standalone
printf '%s\n' '# kinds: standalone' 'import os; assert dict(p.split("=") for p in os.environ["WR_PORTS"].split())["plain"]; print("1 cases, 0 failed, 0 pending")' > "$d/script/good.py"
check green "redis: a Python test" sh "$d/run-redis.sh" 7.2 standalone good.py
echo 'print("1 cases, 1 failed, 0 pending")' > "$d/script/bad.py"
check red "redis: a failing Python test that exits with 0" sh "$d/run-redis.sh" 7.2 standalone bad.py
echo 'print("0 cases, 0 failed, 0 pending")' > "$d/script/zero.py"
check red "redis: a Python test without a case" sh "$d/run-redis.sh" 7.2 standalone zero.py
# The name is taken: the run must stop and must not remove anything, because it is not its own.
# Every form of the summary line, once: what the runners take and what they do not.
. "$here/summary.sh"
line() { want=$1; if clean_summary "$2"; then got=green; else got=red; fi
  if [ $got = "$want" ]; then echo "ok   summary: '$2' is $want"; else rc=1; echo "FAIL summary: '$2' is $got, want $want"; fi; }
for s in '1 cases, 0 failed, 0 pending' '20 cases, 0 failed, 3 pending' '0 cases, 0 failed, 1 pending'; do line green "$s"; done
for s in '' '0 cases, 0 failed, 0 pending' '00 cases, 0 failed, 0 pending' '0 cases, 0 failed, 00 pending' '01 cases, 0 failed, 0 pending' \
  '1 cases, 1 failed, 0 pending' '1 cases, 10 failed, 0 pending' '1 cases, 00 failed, 0 pending' '-1 cases, 0 failed, 0 pending' ' 1 cases, 0 failed, 0 pending' \
  '1 cases, 0 failed, 0 pending.' "1 cases, 0 failed, 0 pending
1 cases, 1 failed, 0 pending" "1 cases, 0 failed, 0 pending
1 cases, 0 failed, 0 pending"; do line red "$s"; done
mkdir "$w/bin"; printf '%s\n' '#!/bin/sh' 'echo "$*" >> "$DOCKER_LOG"' 'exit 1' > "$w/bin/docker"; chmod +x "$w/bin/docker"
check red "redis: a network that cannot be created" env DOCKER_LOG="$w/log" PATH="$w/bin:$PATH" sh "$d/run-redis.sh" 7.2 standalone good.py
if [ "$(grep -c 'network create' "$w/log")" = 1 ] && ! grep -qE '(^| )rm ' "$w/log"; then echo "ok   redis: a run without its own network removes nothing"
else rc=1; echo "FAIL redis: a run without its own network removes something"; cat "$w/log"; fi
exit $rc
