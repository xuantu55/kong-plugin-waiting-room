"""K1: 500 clients that hang up while Redis takes 1 s, over HTTP/1.1 and over HTTP/2, ten rounds of each.

The guests of a lot wait on a semaphore. A guest who is gone must still get the number that Redis gave out, and leave nothing behind.
usage: run-workers.sh abort      WR_ROUNDS_ABORT: rounds, default 10
"""
import functools
import hashlib
import os
import pathlib
import random
import re
import statistics
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "e2e"))
from claims import PROMETHEUS, open_queue     # noqa: E402
from crowd import Person, state, total     # noqa: E402
from rig import INSTALLED, KONG, Rig, claims, eq, main, sh, until     # noqa: E402

LEAK = 25      # KB a round. A worker gets about 125 of the 500 guests of a round, so this is 200 bytes left behind by each
SYNC = 3.4     # KB a second: what the worker that syncs gains by itself, without any guest, until it falls back by 1 MB (3.3 measured)
GUESTS, ROUNDS, LONGEST = 500, int(os.environ.get("WR_ROUNDS_ABORT", "10")), 1     # LONGEST: seconds until the last one hangs up

# What one worker holds, by a plugin of Kong that may run any code here. The lots are private to the handler, so it looks inside.
INSIDE = """
return function()
  local after = tonumber(kong.request.get_header("x-after"))
  if after then      -- the numbers above this one, by user, as the node keeps them
    local ffi, held = require "ffi", {}
    local n = ffi.new("double[1]")
    for _, k in ipairs(ngx.shared.kong_waiting_room:get_keys(0)) do
      local v = k:sub(1, 1) == "n" and ngx.shared.kong_waiting_room:get(k)
      if v then
        ffi.copy(n, v:sub(23, 30), 8)
        if n[0] > after then held[(k:gsub(".", function(x) return ("%02x"):format(x:byte()) end))] = tonumber(n[0]) end
      end
    end
    return kong.response.exit(200, held)
  end
  local d, marks = ngx.shared.kong_waiting_room, 0
  for _, k in ipairs(d:get_keys(0)) do if k:sub(1, 1) == "m" and d:get(k) then marks = marks + 1 end end
  local access, engine = require("kong.plugins.waiting-room.handler").access, nil
  for i = 1, 20 do
    local name, value = debug.getupvalue(access, i)
    if name == "E" then engine = value end
  end
  local waiting, armed = 0, 0
  for _, lot in pairs(engine.batch.lots) do
    waiting = waiting + #lot.waiting
    if lot.armed then armed = armed + 1 end
  end
  -- Without the code that LuaJIT has compiled so far: it grows with time, also in a Kong without this plugin, until LuaJIT drops it all.
  jit.flush()
  collectgarbage(); collectgarbage()
  return kong.response.exit(200, { pid = ngx.worker.pid(), syncs = ngx.shared.kong_locks:get("waiting-room:sync") == ngx.worker.pid(), marks = marks, waiting = waiting, armed = armed, lua_kb = collectgarbage("count"),
    timers = ngx.timer.pending_count() + ngx.timer.running_count() })
end
"""


# The guests are in the network of Docker: on a Mac, connections from outside go through a relay that cuts some of 500 at once.
# Each line of the file: seconds until the guest hangs up, what to send, and what to send at the end ("-": nothing).
CLIENTS = """
local function bytes(hex) return (hex:gsub("..", function(x) return string.char(tonumber(x, 16)) end)) end
local threads, bad = {}, 0
for line in io.lines(arg[1]) do
  local wait, first, last = line:match("(%S+) (%S+) (%S+)")
  threads[#threads + 1] = ngx.thread.spawn(function()
    local s = ngx.socket.tcp(); s:settimeouts(10000, 10000, 10000)
    local ok, err = s:connect(arg[2], 8000)
    if ok then ok, err = s:send(bytes(first)) end
    if not ok then bad = bad + 1; print(err) return end
    ngx.sleep(tonumber(wait))
    if last ~= "-" then s:send(bytes(last)); ngx.sleep(0.2) end
    s:close()
  end)
end
for _, th in ipairs(threads) do ngx.thread.wait(th) end
print(#threads - bad, " sent")
"""


def http1(headers, reset):
    return ("POST /queue HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n%s\r\n" % "".join("%s: %s\r\n" % h for h in headers.items())).encode(), b""


def frame(kind, flags, stream, data):
    return struct.pack(">I", len(data))[1:] + bytes([kind, flags]) + struct.pack(">I", stream) + data


def text(s):
    """HPACK: a string as it is, with its length in 7 bits and more."""
    raw, n = s.encode(), len(s)
    if n < 127:
        return bytes([n]) + raw
    out, n = [127], n - 127
    while n > 127:
        out.append(n % 128 + 128)
        n //= 128
    return bytes(out + [n]) + raw


def http2(headers, reset):
    """One request over HTTP/2 without TLS. reset: hang up with RST_STREAM, and leave the connection open a little."""
    fields = {":method": "POST", ":scheme": "http", ":path": "/queue", ":authority": "x", **{k.lower(): v for k, v in headers.items()}}
    block = b"".join(b"\x00" + text(k) + text(v) for k, v in fields.items())
    return (b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + frame(4, 0, 0, b"") + frame(1, 5, 1, block),      # END_STREAM, END_HEADERS
            frame(3, 0, 1, struct.pack(">I", 8)) if reset else b"")                               # CANCEL


OWNER = "6f1c3a52-0d5e-4c55-9a53-2f0f6d1f7c11"      # the consumer of all guests


def sub_of(user):
    """What a ticket must carry for this user: worked out here, not read from any ticket. The formula is in identity.lua."""
    parts = ("loan", "jwt_claim", OWNER, "s", user)
    return hashlib.sha256("".join("%d:%s" % (len(x), x) for x in parts).encode()).hexdigest()[:32]


def lasting_marks(rig):
    """In the copy that this Kong runs, a mark lasts 10 minutes and not 4 seconds: one that is left behind can not be gone before the look inside.
    -> what Kong needs to find the copy"""
    users = rig.dir / "src/kong/plugins/waiting-room/users.lua"
    if INSTALLED:       # the plugin is a rock in the image; this one file goes before it
        users.parent.mkdir(parents=True)
        source = sh("docker", "run", "--rm", KONG, "cat", "/usr/local/share/lua/5.1/kong/plugins/waiting-room/users.lua") + "\n"
    else:
        source = users.read_text()
    eq(source.count("local MARK_TTL = 4\n"), 1, "the time of a mark in users.lua")
    users.write_text(source.replace("local MARK_TTL = 4\n", "local MARK_TTL = 600\n"))
    return {"KONG_LUA_PACKAGE_PATH": "/w/?.lua;;"} if INSTALLED else {}


def abort(version):
    with Rig() as rig:
        config = rig.config(rig.slow(), queue={"admit_rate": 0}, everywhere=[PROMETHEUS])
        config["consumers"][0]["id"] = OWNER
        env = lasting_marks(rig)
        config["services"].append({"name": "inside", "url": "http://127.0.0.1:1", "routes": [{"name": "inside", "paths": ["/inside"]}],
                                   "plugins": [{"name": "pre-function", "config": {"access": [INSIDE]}}]})
        rig.kong("k1", config, workers=4, env={**env, "KONG_UNTRUSTED_LUA": "on", "KONG_PROXY_LISTEN": "0.0.0.0:8000 http2 reuseport backlog=16384"})
        open_queue(rig, ["k1"])
        rig.delay(1)
        time.sleep(1.5)
        (rig.dir / "clients.lua").write_text(CLIENTS)
        rig.run("clients", KONG, "sleep", "infinity")
        memory, looks, dice = [], [], random.Random(7)

        def inside():
            """-> {pid: what that worker holds}"""
            seen = {}

            def ask():
                r = rig.ask("k1", "GET", "/inside")
                eq(r.status, 200, "the look inside: %s" % r.raw[:300])
                seen[r.body["pid"]] = r.body
                return len(seen) == 4
            until("an answer of each worker", ask, 20, 0.01)
            return seen

        def seen():
            """-> the POSTs that Kong got, and the numbers it gave out"""
            return len(re.findall(r'\] "POST /queue HTTP', rig.logs("k1"))), total(rig, "issued_total")

        # A round counts when Kong got the calls of all 500. Another one is run for each that does not, three at most.
        syncs, full, turn = set(), 0, -1
        while full < ROUNDS:
            turn += 1
            eq(turn < ROUNDS + 3, True, "rounds in which Kong got all calls: %d of %d" % (full, turn))
            people = [Person(rig, "r%d-%d" % (turn, i), ["k1"]) for i in range(GUESTS)]
            posts, before = seen()

            build = http1 if version == 1 else http2
            lines = []
            for i, p in enumerate(people):
                request, end = build(p.login(), i % 2 == 0)
                lines.append("%.3f %s %s\n" % (dice.uniform(0.05, LONGEST), request.hex(), end.hex() or "-"))
            (rig.dir / ("guests%d" % turn)).write_text("".join(lines))
            eq(rig.exec("clients", "resty", "-c", "2048", "/rig/clients.lua", "/rig/guests%d" % turn, rig.ip("k1")), "%d sent" % GUESTS, "requests")
            # A guest who hangs up at once may be gone before Kong has read anything, on a busy machine. Kong logs each request that it
            # got: just as many numbers must be out.
            until("a number for each POST in the log", lambda: seen()[0] - posts == seen()[1] - before >= GUESTS * 0.9, 20, 0.2)
            held = inside()
            eq({k: {x[k] for x in held.values()} for k in ("marks", "waiting", "armed")}, {"marks": {0}, "waiting": {0}, "armed": {0}}, "left behind in round %d" % turn)
            time.sleep(2)       # longer than a lot takes: nothing comes later
            got = seen()[0] - posts
            eq((seen()[1] - before, got <= GUESTS), (got, True), "numbers for the %d POSTs that Kong got in round %d" % (got, turn))
            full += got == GUESTS
            memory.append({pid: x["lua_kb"] for pid, x in held.items()})
            looks.append(time.time())
            syncs |= {pid for pid, x in held.items() if x["syncs"]}
            r = rig.ask("k1", "GET", "/inside", {"x-after": str(before)})
            eq((r.status, len(r.body)), (200, got), "numbers in the node before anybody asks again")
            with ThreadPoolExecutor(50) as pool:
                eq(set(pool.map(lambda p: p.send("POST", "/queue").status, people)), {200}, "the same guests again")
            # Each guest has the number that the node kept for that user when the call was cut; who had never reached Kong has a new one.
            # Together they have all numbers of the round.
            kept = {k[-32:]: n for k, n in r.body.items()}
            eq([p.name for p in people if claims(p.last)["sub"] != sub_of(p.name)][:5], [], "guests with the ticket of another in round %d" % turn)
            mine = [(p.name, {x.n for x in p.numbers}, kept.get(sub_of(p.name))) for p in people]
            eq([x for x in mine if x[2] is not None and x[1] != {x[2]}][:5], [], "guests with another number than before in round %d" % turn)
            eq(sorted(n for p in people for n in {x.n for x in p.numbers}), list(range(before + 1, before + GUESTS + 1)), "the numbers of round %d" % turn)
            eq(sum(n is not None for _, _, n in mine), got, "guests of round %d who had a number before" % turn)
            # Kong adds up the counters of its workers once a second.
            until("the metrics", lambda: total(rig, "issued_total") - before >= GUESTS, 5)
            eq((total(rig, "issued_total") - before, int(state(rig)["tail"]) - before), (GUESTS, GUESTS), "a second number for somebody in round %d" % turn)
        # The first rounds fill caches and pools of connections. A leak would go on with every round, in each worker that has guests.
        # The worker that syncs is told apart in the note: its memory goes up by about 1 MB and falls back, again and again, also with
        # no guest at all (measured for 21 minutes). So a slow machine, on which a round takes long, gives that worker more: SYNC.
        # The middle one of the steps from round to round: a worker of Kong may jump by 1 MB once, a leak grows in every round.
        grown = {pid: statistics.median(y[pid] - x[pid] for x, y in zip(memory[1:], memory[2:])) for pid in memory[-1]} if ROUNDS >= 6 else {}
        others = [kb for pid, kb in grown.items() if pid not in syncs]
        long = statistics.median(y - x for x, y in zip(looks[1:], looks[2:])) if ROUNDS >= 6 else 0
        note = "HTTP/%s: %d rounds of %d: each guest has the number of the call that was cut (%d more rounds, in which some were gone before Kong read their call), no mark, no lot left; Lua memory of the four workers together by round, MB: %s; middle step of a round in the workers that do not sync: %s KB, in the one that syncs: %s; middle length of a round: %.1f s" % (
            {1: "1.1", 2: "2"}[version], ROUNDS, GUESTS, turn + 1 - ROUNDS, " ".join("%.2f" % (sum(m.values()) / 1024) for m in memory),
            ", ".join("%.0f" % kb for kb in others), ", ".join("%.0f" % grown[pid] for pid in syncs if pid in grown), long)
        if ROUNDS >= 6:
            eq(len(others) >= 2, True, "workers that never synced: %d" % len(others))
            eq(max(others) < LEAK, True, note)
            eq(all(kb < LEAK + SYNC * long for kb in grown.values()), True, note)
        return note


CASES = {"http1": functools.partial(abort, 1), "http2": functools.partial(abort, 2)}

if __name__ == "__main__":
    main(CASES, together=1)
