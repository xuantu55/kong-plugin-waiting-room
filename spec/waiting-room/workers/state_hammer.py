"""T6.3, T6.4, T6.6: state.lua in eight real nginx workers that race, are stopped (SIGSTOP) and are killed (kill -9).

usage: run-workers.sh state_hammer        WR_ROUNDS=<steps of T6.3> (default 200000, at least 20000, or some kinds of reply may not come up)
Three containers at the same time, one per scenario. state_hammer.conf runs the pieces of Lua below in the worker they are sent to.
Times are microseconds of CLOCK_MONOTONIC taken by the workers, so a slow machine does not change what is right.
"""
import concurrent.futures
import json
import os
import subprocess
import sys
import threading
import time
import traceback
import types

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(ROOT, "sim/waiting-room"))
import model  # noqa: E402

WORKERS = 8
SEC = 1_000_000
ROUNDS = max(20_000, int(os.environ.get("WR_ROUNDS") or 200_000))
FIELDS = ("serving", "tail", "late", "expired", "sent", "heard", "since", "answered")


def parse(s):
    """The string of one queue, as state.lua lays it out."""
    assert isinstance(s, str) and len(s) == 152, "not a string of 152 characters: %r" % (s,)
    return dict(gen=s[:22], known=int(s[22]), recovering=int(s[23]), **{f: int(s[24 + 16 * i:40 + 16 * i]) for i, f in enumerate(FIELDS)})


class Box:
    """One container with eight workers, and one shell in it for everything that is sent."""

    def __init__(self, name):
        self.name = os.environ["WR_ID"] + "-" + name
        subprocess.run(["docker", "run", "-d", "--rm", "--label", "wr=" + os.environ["WR_ID"], "--name", self.name, "-v", os.environ["WR_FILES"] + ":/w:ro",
                        os.environ["KONG_IMAGE"], "sh", "-c", "mkdir -p /tmp/h/logs /tmp/h/c && exec /usr/local/openresty/nginx/sbin/nginx "
                        "-p /tmp/h/ -c /w/spec/waiting-room/workers/state_hammer.conf"], check=True, stdout=subprocess.DEVNULL)
        self.shell = subprocess.Popen(["docker", "exec", "-i", self.name, "sh"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.STDOUT, text=True)
        self.lock, self.n, self.pids = threading.Lock(), {}, {}
        for _ in range(200):
            self.pids = self.up()
            if len(self.pids) == WORKERS:
                return
            time.sleep(0.05)
        raise RuntimeError("the workers did not start:\n" + self.log())

    def sh(self, script):
        with self.lock:
            self.shell.stdin.write(script + "\necho; echo =END=\n")
            self.shell.stdin.flush()
            out = []
            for line in self.shell.stdout:
                if line == "=END=\n":
                    return "".join(out)[:-1]
                out.append(line)
        raise RuntimeError("the container is gone:\n" + self.log())

    def up(self):
        """worker id -> pid, of the newest process with that id"""
        out = self.sh("cd /tmp/h/c 2>/dev/null && for f in $(ls -tr | grep 'up$'); do echo \"$(cat $f) ${f%.up}\"; done")
        return {int(a): int(b) for a, b in (line.split() for line in out.split("\n") if line)}

    def log(self):
        return subprocess.run(["docker", "logs", self.name], capture_output=True, text=True).stderr[-3000:]

    def send(self, worker, lua):
        pid = self.pids[worker]
        n = self.n[pid] = self.n.get(pid, 0) + 1
        self.sh("cat > /tmp/h/c/x <<'=LUA='\n%s\n=LUA=\nmv /tmp/h/c/x /tmp/h/c/%d.%d.lua" % (lua, pid, n))
        return "%d.%d" % (pid, n)

    def file(self, name, timeout):
        end = time.time() + timeout
        while time.time() < end:
            got = self.sh("cat /tmp/h/c/%s 2>/dev/null" % name)
            if got:
                return got
            time.sleep(0.01)
        raise RuntimeError("no %s after %s s:\n%s" % (name, timeout, self.log()))

    def result(self, ticket, timeout=10):
        r = json.loads(self.file(ticket + ".out", timeout))
        if not r["ok"]:
            raise RuntimeError("in the worker: " + str(r["r"]))
        return r.get("r")

    def run(self, worker, lua, timeout=10):
        return self.result(self.send(worker, lua), timeout)

    def every(self, lua, workers=range(WORKERS), timeout=10):
        return dict(zip(workers, [self.result(t, timeout) for t in [self.send(w, lua) for w in workers]]))

    def stopped(self, worker):
        """Waits until the worker has stopped itself, checks that it has, and returns the time."""
        at = int(self.file("%d.stopped" % self.pids[worker], 10))
        for _ in range(100):
            if self.sh("sed 's/.*) //' /proc/%d/stat" % self.pids[worker]).startswith("T"):
                return at
            time.sleep(0.01)
        raise RuntimeError("the worker did not stop")

    def signal(self, worker, name):
        self.sh("kill -%s %d" % (name, self.pids[worker]))


class Checks:
    def __init__(self):
        self.done = []

    def case(self, name, problems):
        problems = [str(p) for p in problems]
        self.done.append((name, problems))


# -- T6.3 -------------------------------------------------------------------
# Two light threads in each worker, each with an S of its own. A line is numbered while the lock is held, right after the write.
# Every other worker takes the lock as 2.0.0-rc.5 did, one file for all queues: a `kong reload` to or from such a version mixes both.
RACE = """
local C, fd = require("ffi").C, nil
local function old_lock(path, fn, limit)
  fd = fd or C.wr_state_open(path, 64 + 524288, 420); assert(fd >= 0)
  while C.wr_state_flock(fd, 2 + 4) ~= 0 do
    if H.now() >= limit then return false, "busy" end
    ngx.sleep(0.002)
  end
  if H.now() > limit then C.wr_state_flock(fd, 8); return false, "busy" end
  local ok, a, b = pcall(fn); C.wr_state_flock(fd, 8); assert(ok, a); return true, a, b
end
local rounds, count, dir = %d, H.count, ngx.config.prefix() .. "c/"
local function gen(i) return ("%%021d"):format(i) .. "A" end
math.randomseed(ngx.worker.pid())
local function one(id)
  local m, cur, mine = H.memory(3), nil, 0
  count:incr("ready", 1, 0); while count:get("ready") < %d do ngx.sleep(0.001) end      -- all start together
  local clock = function() local t = H.now(); cur.t = t; return t end
  local old = ngx.worker.id() %% 2 == 1
  local lock = { run = function(_, fn, limit, queue, time)
    local function step()
      local r = fn(); cur.ord = count:incr("ord", 1, 0); cur.raw = m.dict:get(m.key); count:incr(old and "old" or "new", 1, 0); mine = mine + 1; return r
    end
    if old then return old_lock(m.lock.path, step, limit) end
    return m.lock:run(step, limit, queue, time)
  end }
  local spy = setmetatable({}, { __index = function(_, call) return function(_, k, ...) m.key = k; return m.dict[call](m.dict, k, ...) end end })
  local S = require("kong.plugins.waiting-room.state").new({ dict = spy, lock = lock, clock = clock })
  local f = assert(io.open(dir .. "race." .. ngx.worker.id() .. "." .. id, "w")); local out, calls, refused, i = {}, {}, 0, 0
  while mine < 10 or (count:get("ord") or 0) < rounds do
    i = i + 1; cur = {}
    if #calls == 0 or #calls < 5 and math.random() < 0.5 then
      local c = S:begin(m.q)
      if c then
        assert(cur.ord, "begin did not use the lock")
        out[#out + 1] = table.concat({ cur.ord, "B", c.no, c.made, cur.raw }, " ")
        -- What the script would say now: mostly the same queue, sometimes a recovery, seldom another queue.
        local g, dice = count:get("gen") or 1, math.random(); if dice < 0.004 then g = count:incr("gen", 1, 1) end
        local serving = count:incr("serving", 1, 0)
        calls[#calls + 1] = { c, { gen(g), dice > 0.001 and 1 or 0, serving, serving + math.random(0, 300), math.max(0, serving - math.random(20, 40)),
          math.max(0, serving - math.random(50, 90)), math.random() < 0.05 and 1 or 0, 0, 0, 0 } }
      else assert(not cur.ord, "begin failed with the lock in its hands"); refused = refused + 1 end
    else
      local c = table.remove(calls, math.random(#calls)); local used = S:apply(m.q, c[1], c[2])
      if cur.ord then out[#out + 1] = table.concat({ cur.ord, "A", c[1].no, cur.t or H.now(), cur.raw, c[1].made, c[1].gen or "-", used and 1 or 0, table.concat(c[2], " ") }, " ")
      else assert(used == false, "apply without the lock"); refused = refused + 1 end
    end
    if #out >= 500 then f:write(table.concat(out, "\\n"), "\\n"); out = {} end
    if i %% 10 == 0 then ngx.sleep(0) end
  end
  if #out > 0 then f:write(table.concat(out, "\\n"), "\\n") end
  f:close(); return refused
end
local a, b = ngx.thread.spawn(one, 1), ngx.thread.spawn(one, 2)
local ok1, r1 = ngx.thread.wait(a); local ok2, r2 = ngx.thread.wait(b); assert(ok1, r1); assert(ok2, r2); return r1 + r2
"""


def one_node():
    """A node of the model that is told what happens: the rules, without a simulation around them."""
    sim = types.SimpleNamespace(now=0, p=model.Params(), rng=None, at=lambda *a: None)
    sim.rng = types.SimpleNamespace(random=lambda: 0)
    node = model.Node(sim, "one")
    node.answered = 0
    return node


def race(box, checks):
    refused = box.every(RACE % (ROUNDS, 2 * WORKERS), timeout=300)
    steps = sorted((line.split(" ") for line in box.sh("cat /tmp/h/c/race.*").split("\n") if line), key=lambda f: int(f[0]))
    order, numbers, back, serial, kinds = [], [], [], [], {"used": 0, "dropped": 0, "changed": 0}
    if [int(f[0]) for f in steps] != list(range(1, len(steps) + 1)):
        order.append("the lines are not numbered 1, 2, 3 ...")
    if len(steps) < ROUNDS:
        order.append("%d steps, want %d" % (len(steps), ROUNDS))
    node, made, before = one_node(), 0, None
    for f in steps:
        at, no, s = int(f[3]), int(f[2]), parse(f[4])
        if f[1] == "B":
            node.sent += 1
            if no != node.sent:
                numbers.append("step %s: call number %d, want %d" % (f[0], no, node.sent))
            if at < made:
                numbers.append("step %s: made at %d, after one at %d" % (f[0], at, made))
            made = max(made, at)
        else:
            rep = dict(zip(("gen", "known", "serving", "tail", "late", "expired", "recovering"), [f[8]] + [int(x) for x in f[9:15]]))
            rep["known"], rep["recovering"] = bool(rep["known"]), bool(rep["recovering"])
            had, answer = node.gen, []
            if at - int(f[5]) > 1.7 * SEC:
                answer.append(None)
            else:
                node.apply(None if f[6] == "-" else f[6], rep, answer.append, no, int(f[5]))
            used = answer[0] is not None
            kinds["used" if used else "dropped"] += 1
            kinds["changed"] += had is not None and node.gen != had
            if used != (f[7] == "1"):
                serial.append("step %s: apply said %s" % (f[0], f[7]))
        want = dict(known=int(node.known), recovering=int(node.recovering), **{k: getattr(node, k) for k in FIELDS})
        got = {k: v for k, v in s.items() if k != "gen"}
        if got != want or node.gen is not None and s["gen"] != node.gen:
            serial.append("step %s: got %s, want %s" % (f[0], s, dict(want, gen=node.gen)))
        if before and (s["answered"] < before["answered"] or s["gen"] == before["gen"] and s["serving"] < before["serving"]):
            back.append("step %s: %s after %s" % (f[0], s, before))
        before = s
    note = "%d steps, %s, %d waits for the lock given up" % (len(steps), ", ".join("%d replies %s" % (n, k) for k, n in kinds.items()), sum(refused.values()))
    checks.case("T6.3 every step is counted once (%s)" % note, order)
    kept = {k: int(box.run(0, "return H.count:get('%s') or 0" % k)) for k in ("old", "new")}
    checks.case("T42 workers that lock as 2.0.0-rc.5 did worked among ours (%d steps, ours %d)" % (kept["old"], kept["new"]), [kept] if min(kept.values()) < 10 * WORKERS else [])
    checks.case("T6.3 no call number twice, and the times follow the numbers", numbers)
    checks.case("T6.3 serving and answered never go back", back)
    checks.case("T6.3 the same as one step after another, by the rules of the model", serial)
    checks.case("T6.3 the replies were of every kind", [k for k, n in kinds.items() if not n])


# -- T6.4 -------------------------------------------------------------------
READY = "for name = 1, 4 do H[name] = H.memory(name) end"
WARM = "local m = H[%d]; for i = 1, 3 do assert(m.S:apply(m.q, m.S:begin(m.q), H.reply(100 + i))) end; m.old = m.S:begin(m.q); return m.string()"
# Stops right before the write of begin, or of apply.
HOLD = {
    "begin": "local m = H[%d]; m.armed = true; local c = m.S:begin(m.q); return { no = c.no, ok = true }",
    "apply": "local m = H[%d]; local c = m.S:begin(m.q); m.armed = true; return { no = c.no, ok = m.S:apply(m.q, c, H.reply(200, 1)) }",
}
STEP = "local m = H[%d]; local c, err = m.S:begin(m.q); if not c then return { err = err } end; return { no = c.no, ok = m.S:apply(m.q, c, H.reply(300)) }"
# What the other workers do for 4 s while one is stopped with the lock. Their replies are 1.5 s old, so that they wait 0.2 s for it.
OTHERS = """
local m, r = H[%d], { begun = 0, applied = 0, wrong = 0, tries = 0, reads = 0 }; local was, stop = m.string(), H.now() + 4000000
local c = { no = 4, made = 0, gen = ("A"):rep(22) }
while H.now() < stop do
  if m.S:begin(m.q) then r.begun = r.begun + 1 end
  c.made = H.now() - 1500000; if m.S:apply(m.q, c, H.reply(999)) then r.applied = r.applied + 1 end
  r.tries = r.tries + 1
  for _ = 1, 20 do
    local g = m.S:get(m.q); r.reads = r.reads + 1
    if g.serving ~= tonumber(was:sub(25, 40)) or g.gen ~= ("A"):rep(22) or m.string() ~= was then r.wrong = r.wrong + 1 end
  end
end
return r
"""


def not_back(old, new):
    return ["%s went from %d to %d" % (k, old[k], new[k]) for k in FIELDS if new[k] < old[k]]


def held(box, checks):
    box.every(READY)
    for worker, op in enumerate(HOLD):                                     # kill -9, worker 0 and then worker 1
        name, bad = worker + 1, []
        box.run(7, WARM % name)
        box.send(worker, HOLD[op] % name)
        box.stopped(worker)
        was = box.run(6, "return H[%d].string()" % name)
        if "err" not in box.run(5, STEP % name):
            bad.append("another worker wrote while the lock was held")
        box.signal(worker, "9")
        got = box.run(6, STEP % name)
        now = box.run(5, "return H[%d].string()" % name)
        if got != {"no": parse(was)["sent"] + 1, "ok": True}:
            bad.append("the first step after the kill: %s, was %s" % (got, parse(was)))
        bad += not_back(parse(was), parse(now))
        old = box.pids[worker]
        for _ in range(200):
            box.pids[worker] = box.up()[worker]
            if box.pids[worker] != old:
                break
            time.sleep(0.02)
        box.run(worker, READY)
        got = box.run(worker, STEP % name)
        if got != {"no": parse(was)["sent"] + 2, "ok": True}:
            bad.append("the worker that nginx started instead: %s" % got)
        checks.case("T6.4 a worker killed in %s, just before the write: the next worker writes at once" % op, bad)

    was, at = {}, {}
    for worker, op in enumerate(HOLD):                                     # SIGSTOP for 5 s, both at the same time
        box.run(7, WARM % (worker + 3))
    holding = [box.send(worker, HOLD[op] % (worker + 3)) for worker, op in enumerate(HOLD)]
    for worker in (0, 1):
        at[worker] = box.stopped(worker)
        was[worker] = parse(box.run(7, "return H[%d].string()" % (worker + 3)))
    busy = {w: box.send(w, OTHERS % (3 + w % 2)) for w in range(2, WORKERS)}
    seen = {w: box.result(t) for w, t in busy.items()}
    time.sleep(max(0, 5 - (box.run(7, "return H.now()") - max(at.values())) / SEC))
    for worker, op in enumerate(HOLD):
        bad, name = [], worker + 3
        last = parse(box.run(7, "return H[%d].string()" % name))
        if last != was[worker]:
            bad.append("the memory changed while the lock was held: %s, was %s" % (last, was[worker]))
        for w, r in seen.items():
            if 3 + w % 2 == name and (r["begun"] or r["applied"] or r["wrong"] or r["tries"] < 3 or r["reads"] < 60):
                bad.append("worker %d meanwhile: %s" % (w, r))
        box.signal(worker, "CONT")
        got = box.result(holding[worker])
        after = parse(box.run(7, "return H[%d].string()" % name))
        sent = last["sent"] + (op == "begin")
        if got != {"no": sent, "ok": True} or after["sent"] != sent:
            bad.append("the stopped worker: %s, then %s" % (got, after))
        if op == "apply" and (after["since"], after["heard"], after["serving"]) != (sent, sent, 200):
            bad.append("its reply is not there: %s" % after)
        for i, w in enumerate((2, 7, worker)):
            r = box.run(w, STEP % name)
            if r != {"no": sent + 1 + i, "ok": True}:
                bad.append("worker %d afterwards: %s, want number %d" % (w, r, sent + 1 + i))
        end = parse(box.run(7, "return H[%d].string()" % name))
        checks.case("T6.4 a worker stopped for 5 s in %s: nobody writes, everybody reads, nothing goes back" % op,
                    bad + not_back(last, after) + not_back(after, end))


# -- T6.6 -------------------------------------------------------------------
# Every worker: looks each 10 ms; with H.sync also a call each 0.25 s, answered after 10 ms while H.answers.
WATCH = """
local m = H.memory(1); H.m, H.done, H.sync, H.answers = m, false, %s, true
local looks, calls = {}, {}
local ticks = ngx.thread.spawn(function()
  while not H.done do
    local next_tick = H.now() + 250000
    if H.sync then
      local t = H.now(); local c = m.S:begin(m.q); calls[#calls + 1] = { t, H.now() - t, c and c.made or 0 }
      if c then
        local n = H.count:incr("redis", 1, 0)                                          -- the call has reached Redis
        if H.answers then ngx.sleep(0.01); m.S:apply(m.q, c, H.reply(n)) end
      end
    end
    ngx.sleep(math.max(0, next_tick - H.now()) / 1000000)
  end
end)
if not H.sync then ngx.sleep(0.4) end
while not H.done do
  local a1, t1 = m.answered(), H.now(); local g = m.S:get(m.q); local t2, a2 = H.now(), m.answered()
  looks[#looks + 1] = { t1, t2, g.redis_ok and 1 or 0, a1, a2 }; ngx.sleep(0.01)
end
ngx.thread.wait(ticks); return { looks = looks, calls = calls }
"""
MEMORY = "return { H.m.string(), H.count:get('redis') or 0, H.now() }"


def wrong_looks(worker, looks):
    """redis_ok against the time of the newest answered call, for every look during which that time stood still."""
    bad = []
    for t1, t2, ok, a1, a2 in looks:
        if a1 == a2 and (ok and (not a1 or t1 - a1 > 2 * SEC) or not ok and a1 and t2 - a1 <= 2 * SEC):
            bad.append("worker %d: redis_ok is %d, %.6f s after the call" % (worker, ok, (t1 - a1) / SEC))
    return bad


def between(looks, start, stop):
    return [bool(ok) for t1, t2, ok, _, _ in looks if start <= t1 and t2 <= stop]


def frozen_holder(box, checks):
    """(a) Worker 0 is stopped with the lock in its hands; Redis is well."""
    tickets = [box.send(w, WATCH % "true") for w in range(WORKERS)]
    time.sleep(1.2)
    box.send(0, "H.m.armed = true")
    stop = box.stopped(0)
    text, redis, _ = box.run(1, MEMORY)
    answered = parse(text)["answered"]
    time.sleep(3)
    text2, redis2, cont = box.run(1, MEMORY)
    box.signal(0, "CONT")
    time.sleep(1)
    box.every("H.done = true")
    logs = [box.result(t) for t in tickets]
    held_, slow, state = [], [], []
    if text2 != text:
        held_.append("the memory changed: %s, was %s" % (parse(text2), parse(text)))
    if redis2 != redis:
        held_.append("%d calls reached Redis" % (redis2 - redis))
    for w, log in enumerate(logs):
        state += wrong_looks(w, log["looks"])
        after = between(log["looks"], cont + 0.5 * SEC, cont + 9 * SEC)
        if len(after) < 5 or not all(after):
            state.append("worker %d after SIGCONT: %s" % (w, after))
        if w == 0:
            continue
        there, gone = between(log["looks"], stop, answered + 1.9 * SEC), between(log["looks"], answered + 2.1 * SEC, cont)
        if len(there) < 20 or not all(there) or len(gone) < 20 or any(gone):
            state.append("worker %d: %d of %d looks good until 1.9 s, %d of %d from 2.1 s" % (w, sum(there), len(there), sum(gone), len(gone)))
        tries = [c for c in log["calls"] if stop < c[0] and c[0] + c[1] < cont]
        held_ += ["worker %d made a call at %d, %d after the stop" % (w, c[2], c[2] - stop) for c in log["calls"] if stop < c[2] < cont]
        if len(tries) < 5:
            slow.append("worker %d: only %d ticks" % (w, len(tries)))
        slow += ["worker %d: begin took %.3f s" % (w, c[1] / SEC) for c in tries if c[1] > 0.3 * SEC]
    checks.case("T6.6a a worker stopped with the lock: no call reaches Redis, nothing is written", held_)
    checks.case("T6.6a the ticks of the others go on, and begin gives up within 0.3 s", slow)
    checks.case("T6.6a redis_ok holds until 2 s after the newest answered call, then drops, and comes back, in every worker", state)


# Has its reply, stops before it asks for the lock.
LATE = """
local m = H.m; local c = m.S:begin(m.q); local r = H.reply(5000); H.stop()
local before = m.string(); local used = m.S:apply(m.q, c, r); return { used = used, before = before, after = m.string() }
"""


def frozen_reply(box, checks):
    """(b) Worker 0 is stopped with a reply in its hands, then Redis goes silent. It goes on 5 s later."""
    box.sh("rm -f /tmp/h/c/*.stopped")
    tickets = [box.send(w, WATCH % ("true" if w == 1 else "false")) for w in range(WORKERS)]
    time.sleep(1.2)
    box.run(1, "H.answers = false")
    time.sleep(0.05)
    late = box.send(0, LATE)
    stop = box.stopped(0)
    time.sleep(4.3)
    box.run(1, "H.sync = false")                                             # so that nothing else writes
    time.sleep(max(0, 5 - (box.run(2, "return H.now()") - stop) / SEC))
    cont = box.run(2, "return H.now()")
    box.signal(0, "CONT")
    got = box.result(late)
    time.sleep(0.3)
    box.every("H.done = true")
    logs = [box.result(t) for t in tickets]
    bad, state = [], []
    if got["used"] is not False:
        bad.append("apply returned %s: the number in the reply would be given out" % got["used"])
    if got["before"] != got["after"]:
        bad.append("the memory changed: %s, was %s" % (parse(got["after"]), parse(got["before"])))
    if parse(got["before"])["sent"] < 10:
        bad.append("the ticks did not go on: %s" % parse(got["before"]))
    for w, log in enumerate(logs):
        state += wrong_looks(w, log["looks"])
        after = between(log["looks"], cont, cont + 9 * SEC)
        if len(after) < 5 or any(after):
            state.append("worker %d after SIGCONT: %s" % (w, after))
    checks.case("T6.6b a reply that lands 5 s after its call is dropped whole", bad)
    checks.case("T6.6b Redis still counts as lost in every worker", state)


def scenario(name, parts):
    checks = Checks()
    try:
        box = Box(name)
        for part in parts:
            part(box, checks)
    except Exception:                                                        # one case, so that the rest is still reported
        checks.case("%s ran to its end" % name, [traceback.format_exc()])
    return checks.done


def main():
    plan = [("T6.3", [race]), ("T6.4", [held]), ("T6.6", [frozen_holder, frozen_reply])]
    with concurrent.futures.ThreadPoolExecutor(len(plan)) as pool:
        done = [c for part in pool.map(lambda p: scenario(*p), plan) for c in part]
    bad = 0
    for name, problems in done:
        bad += bool(problems)
        print("%s %s" % ("FAIL" if problems else "ok  ", name))
        for p in problems[:4]:
            print("     " + p[:1500])
        if len(problems) > 4:
            print("     and %d more" % (len(problems) - 4))
    print("%d cases, %d failed, 0 pending" % (len(done), bad))
    sys.exit(bad > 0)


if __name__ == "__main__":
    main()
