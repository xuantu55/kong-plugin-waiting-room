"""Runner robustness of rig/integration/lib/itrun.py (findings 15, 18).

No Docker: ItRun and the case loop are replaced by fakes; only main()'s
exit-code and summary logic runs.
"""
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, os.path.join(HERE, "..", "integration", "lib"))

import itconf  # noqa: E402
import itrun  # noqa: E402

LUA = shutil.which("luajit") or shutil.which("lua")


class FakeRun:
    cleanup_raises = False

    def __init__(self, params):
        self.run_id = "t"
        self.project = "wr-it-t"
        self.run_dir = tempfile.mkdtemp()
        self.stop = None
        self.logs = []

    def log(self, msg):
        self.logs.append(msg)

    def cleanup(self):
        if FakeRun.cleanup_raises:
            raise OSError("docker gone")
        return []


class Main(unittest.TestCase):
    def setUp(self):
        self.saved = (itrun.ItRun, itrun.run_cases, itconf.load_params,
                      signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM))
        itrun.ItRun = FakeRun
        itconf.load_params = lambda repo_root="": itconf.load_params_orig({}, repo_root="/r")
        FakeRun.cleanup_raises = False
        self.runs = []
        orig_init = FakeRun.__init__

        def init(run, params):
            orig_init(run, params)
            self.runs.append(run)
        FakeRun.__init__ = init
        self.orig_init = orig_init

    def tearDown(self):
        (itrun.ItRun, itrun.run_cases, itconf.load_params, sigint, sigterm) = self.saved
        FakeRun.__init__ = self.orig_init
        signal.signal(signal.SIGINT, sigint)
        signal.signal(signal.SIGTERM, sigterm)

    def summary(self):
        with open(os.path.join(self.runs[0].run_dir, "summary.json")) as fh:
            return json.load(fh)

    def test_unexpected_exception_never_reports_zero(self):
        def boom(run, params, results):
            results.append({"case": "lifecycle", "verdict": "PASS", "failed": [],
                            "report": {}})
            raise ValueError("bug in the runner")
        itrun.run_cases = boom
        rc = itrun.main()
        self.assertEqual(rc, 2)
        s = self.summary()
        self.assertEqual(s["exit_code"], 2)
        self.assertIn("bug in the runner", s["error"])

    def test_cleanup_failure_after_success(self):
        itrun.run_cases = lambda run, params, results: 0
        FakeRun.cleanup_raises = True
        rc = itrun.main()
        self.assertEqual(rc, 2)
        self.assertEqual(self.summary()["exit_code"], 2)

    def test_success(self):
        itrun.run_cases = lambda run, params, results: 0
        self.assertEqual(itrun.main(), 0)
        self.assertEqual(self.summary()["exit_code"], 0)


itconf.load_params_orig = itconf.load_params

class FakeClock:
    def __init__(self):
        self.t = 0.0

    def mono(self):
        return self.t

    def sleep(self, s):
        self.t += s


class BlockedPoll(unittest.TestCase):
    def poll(self, probe, clk, timeout_s=1.0):
        return itrun.poll_event_loop_blocked(probe, timeout_s=timeout_s, interval_s=0.1,
                                             monotonic=clk.mono, sleep=clk.sleep)

    def test_blocked_after_pongs_is_acked(self):
        clk = FakeClock()
        seq = iter(["pong", "pong", "blocked"])
        calls = []

        def probe(left):
            calls.append(left)
            clk.t += 0.05
            return next(seq)
        self.assertTrue(self.poll(probe, clk))
        self.assertEqual(len(calls), 3)

    def test_pong_forever_is_not_acked_within_deadline(self):
        clk = FakeClock()

        def probe(_left):
            clk.t += 0.05
            return "pong"
        self.assertFalse(self.poll(probe, clk, timeout_s=0.5))
        self.assertLessEqual(clk.t, 0.5 + 0.1)

    def test_errors_are_not_proof(self):
        clk = FakeClock()

        def probe(_left):
            clk.t += 0.05
            return "error"
        self.assertFalse(self.poll(probe, clk, timeout_s=0.5))

    def test_slow_probe_gets_only_the_time_left(self):
        clk = FakeClock()
        budgets = []

        def probe(left):
            budgets.append(left)
            clk.t += left  # a probe that always uses everything it is given
            return "pong"
        self.assertFalse(self.poll(probe, clk, timeout_s=1.0))
        self.assertEqual(len(budgets), 1)
        self.assertAlmostEqual(budgets[0], 1.0)
        self.assertLessEqual(clk.t, 1.0 + 1e-9)

    def test_classify_ping(self):
        self.assertEqual(itrun.classify_ping({"ok": True, "r": "PONG"}), "pong")
        self.assertEqual(itrun.classify_ping({"ok": False, "err": "timed out"}), "blocked")
        self.assertEqual(itrun.classify_ping({"ok": False, "err": "BUSY Redis is busy"}),
                         "blocked")
        self.assertEqual(itrun.classify_ping({"ok": False, "err": "Connection refused"}),
                         "error")

    def test_new_block_waits_for_previous_busy_thread(self):
        run = itrun.ItRun.__new__(itrun.ItRun)
        run.owner_ip = lambda rk: ("10.0.0.1", "id")
        joined = []

        class Stuck:
            def join(self, t):
                joined.append(t)

            def is_alive(self):
                return True
        run.busy_thread = Stuck()
        with self.assertRaises(RuntimeError):
            run.act_block("c", {"rk": "r", "mode": "late", "ms": 3000})
        self.assertEqual(joined, [itrun.LATE_BLOCK_JOIN_S])

    def test_ping_probe_bounds_its_subprocess_and_survives_failure(self):
        run = itrun.ItRun.__new__(itrun.ItRun)
        seen = []

        def admin(ops, timeout=60):
            seen.append((ops[0]["timeout"], timeout))
            return [{"ok": False, "err": "timed out"}]
        run.admin = admin
        self.assertEqual(run.ping_probe("h", 0.2), "blocked")
        self.assertEqual(seen, [(0.2, 0.2)])
        run.admin = lambda ops, timeout=60: (_ for _ in ()).throw(RuntimeError("x"))
        self.assertEqual(run.ping_probe("h", 5.0), "error")


class AmbiguousWarmDriver(unittest.TestCase):
    """Regression: ambiguous steps warm the same script they will block (not renew)."""

    DRIVER = os.path.join(HERE, "..", "integration", "lua", "driver.lua")

    def run_warm(self, step, replies):
        """Run the driver's warm_on in Lua with recording fakes. The chunk sees
        only the fakes: touching the measured queue/adapter (q, a, qs) would
        raise. Returns the recorded calls: [op, adapter, queue_rk]."""
        text = open(self.DRIVER).read()
        m = re.search(r"^-- WARM_BEGIN\n(.*?)^-- WARM_END", text, re.S | re.M)
        self.assertIsNotNone(m, "warm_on markers")
        script = """
local env = setmetatable({}, {__index = function(_, k)
  if k == "error" or k == "string" then return _G[k] end
  error("warm path touched global " .. k)
end})
env.fmt = string.format
local calls = {}
local replies = @REPLIES@
local function rec(op)
  return function(a, q, ...)
    calls[#calls + 1] = op .. "|" .. a .. "|" .. q.rk
    return replies[op] or {}, "ok"
  end
end
local A = {admit = rec("admit"), poll = rec("poll"), release = rec("release"),
  remove = rec("remove"), renew = rec("renew")}
local function until_ok(_, fn, ...) return fn(...), "ok", 1 end
local chunk = assert(load([==[@CHUNK@
return warm_on]==], "warm", "t", env))
local warm_on = chunk()
local ok = warm_on("@STEP@", 1, "WARM_ADAPTER", {rk = "WARM_RK"},
  {A = A, until_ok = until_ok, timeout_s = 5})
print(tostring(ok))
for _, c in ipairs(calls) do print(c) end
""".replace("@REPLIES@", replies).replace("@CHUNK@", m.group(1)).replace("@STEP@", step)
        with tempfile.NamedTemporaryFile("w", suffix=".lua", delete=False) as fh:
            fh.write(script)
        try:
            out = subprocess.run([LUA, fh.name], capture_output=True, text=True,
                                 timeout=30)
        finally:
            os.unlink(fh.name)
        self.assertEqual(out.returncode, 0, out.stderr)
        lines = out.stdout.split("\n")
        self.assertEqual(lines[0], "true")
        return [c.split("|") for c in lines[1:] if c]

    @unittest.skipIf(LUA is None, "no Lua interpreter")
    def test_warm_uses_matching_op_on_throwaway_queue_only(self):
        want = {"admit_grant": "admit", "admit_queue": "admit",
                "poll_claim": "poll", "release": "release"}
        for step, op in want.items():
            calls = self.run_warm(step, "{}")
            self.assertEqual(calls, [[op, "WARM_ADAPTER", "WARM_RK"]], step)

    @unittest.skipIf(LUA is None, "no Lua interpreter")
    def test_warm_undoes_side_effects_on_throwaway_queue(self):
        calls = self.run_warm("admit_grant", "{admit = {admitted = true}}")
        self.assertEqual([c[0] for c in calls], ["admit", "release"])
        calls = self.run_warm("admit_queue", "{admit = {enqueued = true}}")
        self.assertEqual([c[0] for c in calls], ["admit", "remove"])
        calls = self.run_warm("poll_claim", "{poll = {granted = true}}")
        self.assertEqual([c[0] for c in calls], ["poll", "release"])
        for c in calls:
            self.assertEqual(c[1:], ["WARM_ADAPTER", "WARM_RK"])

    def test_driver_asks_host_for_throwaway_queue(self):
        text = open(self.DRIVER).read()
        self.assertIn('host("warm_queue", { rk = q.rk })', text)

    def test_pick_warm_route_key_same_owner_other_slot(self):
        def owner_of(slot):
            return "n%d" % (slot % 3)
        measured = itconf.route_slot("rk-measured")
        rk = itconf.pick_warm_route_key("w", owner_of, "n%d" % (measured % 3), measured)
        self.assertNotEqual(itconf.route_slot(rk), measured)
        self.assertEqual(owner_of(itconf.route_slot(rk)), "n%d" % (measured % 3))


class LateBlockDebugSleep(unittest.TestCase):
    def test_debug_sleep_args_seconds(self):
        self.assertEqual(itrun.debug_sleep_args(3000), ["DEBUG", "SLEEP", "3.000"])
        self.assertEqual(itrun.debug_sleep_args(1500), ["DEBUG", "SLEEP", "1.500"])

    def test_driver_sends_the_write_time_with_unblock_wait(self):
        with open(os.path.join(os.path.dirname(__file__), "..", "integration", "lua",
                               "driver.lua")) as fh:
            text = fh.read()
        self.assertIn('host("unblock_wait", { rk = block.rk, mode = block.mode, ms = block.ms,\n'
                      '                             t_write = ev.t0 })', text)

    def test_no_lua_busy_loop_left(self):
        self.assertFalse(hasattr(itrun, "BUSY_SCRIPT"))

    def test_block_length_guard(self):
        f = itrun.late_block_length_problem
        self.assertIsNone(f(3.2, 1.0))
        self.assertIn(">= 4.50", f(5.2, 1.0))      # the frozen-TIME symptom
        self.assertIn("<= client timeout", f(0.9, 1.0))
        self.assertIn("<= client timeout", f(1.0, 1.0))
        self.assertEqual(f(None, 1.0), "block length unknown")
        self.assertIn(">= 4.50", f(4.5, 1.0))
        self.assertIsNone(f(4.49, 1.0))

    def test_block_must_leave_node_timeout_margin(self):
        with self.assertRaises(SystemExit) as cm:
            itconf.load_params({"AMBIG_BLOCK_MS": "3000", "NODE_TIMEOUT_MS": "4000"},
                               repo_root="/r")
        self.assertIn("below NODE_TIMEOUT_MS", str(cm.exception))
        itconf.load_params({"AMBIG_BLOCK_MS": "3000", "NODE_TIMEOUT_MS": "5000"},
                           repo_root="/r")


OWNER = "10.0.0.1"
CONTAINER = "wr-it-t-redis1"


class FakeTime:
    """time/monotonic that only the stubbed DEBUG SLEEP advances; sleep records."""

    def __init__(self):
        self.now = 1000.0
        self.mono = 50.0
        self.slept = []

    def time(self):
        return self.now

    def monotonic(self):
        return self.mono

    def sleep(self, s):
        self.slept.append(s)


class BlockRun:
    """An ItRun with every outside world call stubbed."""

    # Redis stamps a SLOWLOG entry when the command ENDS: a 3.2 s sleep started at
    # 1000.3 (just after the block ack) is logged with 1003 (end 1003.5, whole second)
    PRIOR = [[7, 990, 3000000, ["DEBUG", "SLEEP", "3.000"], "1.2.3.4:5", ""]]
    NEW = [8, 1003, 3200000, ["DEBUG", "SLEEP", "3.000"], "1.2.3.4:5", ""]
    T_WRITE = 1000.4

    def __init__(self, test, debug_elapsed=3.2, debug_result=None, pong=True,
                 slowlog=None, blocked=True, pings=None, prior=None):
        self.test = test
        self.ft = FakeTime()
        self.pclock = FakeClock()   # the poll's clock; every PING takes 0.05 s
        self.calls = []       # ("PING"|"DEBUG"|"SLOWLOG"|"sh", args) in call order
        self.ops = []         # every admin op, whole
        # scripted PING replies, the last one repeats: pre-check PONG, then the
        # poll sees the PING time out (blocked) unless told otherwise
        self.pings = list(pings) if pings is not None else (
            (["pong", "timeout"] if blocked else ["pong"]) if pong else ["timeout"])
        self.prior = prior if prior is not None else self.PRIOR
        self.debug_elapsed = debug_elapsed
        self.debug_result = debug_result if debug_result is not None else [{"ok": True, "r": "OK"}]
        self.slowlog = slowlog if slowlog is not None else [self.NEW] + self.PRIOR
        run = itrun.ItRun.__new__(itrun.ItRun)
        run.p = {"AMBIG_REDIS_TIMEOUT_MS": 1000}
        run.offset_ms = 0.0
        run.case_cleanups = []
        run.busy_thread = None
        run.block = None
        run.logs = []
        run.log = run.logs.append
        run.owner_ip = lambda rk: (OWNER, "id1")
        run.container_for_ip = lambda ip: CONTAINER if ip == OWNER else None
        run.sh = self.sh
        run.admin = self.admin
        self.run = run

    def sh(self, args, timeout=120, check=True, **kw):
        self.calls.append(("sh", list(args)))

    def admin(self, ops, timeout=60):
        op = ops[0]
        assert op["host"] == OWNER, op
        name = op["args"][0]
        self.ops.append(op)
        self.calls.append((name, list(op["args"])))
        if name == "PING":
            self.pclock.t += 0.05
            kind = self.pings.pop(0) if len(self.pings) > 1 else self.pings[0]
            return [{"ok": True, "r": "PONG"} if kind == "pong" else
                    {"ok": False, "err": "timed out"}]
        if name == "DEBUG":
            self.ft.mono += self.debug_elapsed
            return self.debug_result
        if name == "SLOWLOG":
            return [{"ok": True, "r": self.prior if op["args"][2] == 1 else self.slowlog}]
        raise AssertionError("unexpected admin command %r" % (op["args"],))

    def patched(self):
        # the real poll, on its own fake clock, calling the real ping_probe
        def poll(probe, **kw):
            return real_poll(probe, timeout_s=kw.get("timeout_s", itrun.LATE_BLOCK_POLL_S),
                             interval_s=0.1, monotonic=self.pclock.mono,
                             sleep=self.pclock.sleep)
        real_poll = itrun.poll_event_loop_blocked
        return _Both(mock.patch.object(itrun, "time", self.ft),
                     mock.patch.object(itrun, "poll_event_loop_blocked", poll))

    def ops_of(self, name):
        return [o for o in self.ops if o["args"][0] == name]

    def names(self):
        return [c[0] for c in self.calls]


class _Both:
    def __init__(self, *ms):
        self.ms = ms

    def __enter__(self):
        for m in self.ms:
            m.__enter__()

    def __exit__(self, *a):
        for m in reversed(self.ms):
            m.__exit__(*a)


class SlowlogProof(unittest.TestCase):
    """Entries are stamped with the whole second at which the command ENDED. The
    default is a 3.2 s sleep that ran 1000.3 .. 1003.5, so it is logged with 1003;
    the measured write was sent at 1000.4; the entry before the block had id 7."""

    def entry(self, eid=8, end_s=1003, dur_us=3200000, args=("DEBUG", "SLEEP", "3.000")):
        return [eid, end_s, dur_us, list(args), "c", ""]

    def proves(self, entries, after_id=7, t_write=1000.4, timeout=1.0, tol=1.0):
        return itrun.slowlog_proves_block(entries, after_id, t_write, timeout, tol)

    def test_proof_accepted_when_the_sleep_ended_after_the_ack(self):
        # the old `start <= ack_t` check rejected exactly this: end 1003 > ack 1000.3
        self.assertTrue(self.proves([self.entry()]))
        self.assertTrue(self.proves([self.entry(args=(b"debug", b"sleep", b"3"))]))

    def test_window_bounds_with_tolerance(self):
        self.assertTrue(self.proves([self.entry()], t_write=1003.9))     # end_s + 1 s
        self.assertFalse(self.proves([self.entry()], t_write=1004.1))    # sent after the sleep
        self.assertTrue(self.proves([self.entry()], t_write=999.0))      # end_s - dur - 1 s
        self.assertFalse(self.proves([self.entry()], t_write=998.7))     # sent before the sleep
        self.assertTrue(self.proves([self.entry()], t_write=998.0, tol=2.2))   # clock offset

    def test_old_attempt_entry_does_not_prove_a_new_attempt(self):
        self.assertFalse(self.proves([self.entry(eid=7)]))
        self.assertFalse(self.proves([self.entry(eid=3)]))
        self.assertTrue(self.proves([self.entry(eid=7), self.entry(eid=9)]))
        self.assertTrue(self.proves([self.entry(eid=0)], after_id=-1))   # empty log before

    def test_entry_not_covering_the_client_timeout_is_rejected(self):
        self.assertFalse(self.proves([self.entry(dur_us=900000)]))

    def test_other_command_or_empty_log_is_rejected(self):
        self.assertFalse(self.proves([self.entry(args=("EVALSHA", "x", "0"))]))
        self.assertFalse(self.proves([]))
        self.assertFalse(self.proves(None))
        self.assertFalse(self.proves(["junk", [1]]))

    def test_unknown_baseline_or_write_time_is_rejected(self):
        self.assertFalse(self.proves([self.entry()], after_id=None))
        self.assertFalse(self.proves([self.entry()], t_write=None))

    def test_one_good_entry_among_others_is_enough(self):
        self.assertTrue(self.proves([self.entry(eid=9, end_s=1030), self.entry()]))

    def test_last_id(self):
        self.assertEqual(itrun.slowlog_last_id([[7, 990, 1, [], "", ""]]), 7)
        self.assertEqual(itrun.slowlog_last_id([]), -1)
        self.assertIsNone(itrun.slowlog_last_id(None))
        self.assertIsNone(itrun.slowlog_last_id(["junk"]))

    def test_error_ack_carries_the_owner(self):
        e = itrun.BlockError("late block not acked", OWNER)
        self.assertEqual(itrun.error_ack(e), {"error": "late block not acked", "owner": OWNER})
        self.assertEqual(itrun.error_ack(RuntimeError("x")), {"error": "x", "owner": None})


class ActBlock(unittest.TestCase):
    ARGS = {"rk": "r", "mode": "late", "ms": 3000}

    def test_late_happy_path(self):
        b = BlockRun(self)
        with b.patched():
            ack = b.run.act_block("c", self.ARGS)
            b.run.block["thread"].join(5)
        self.assertEqual(ack, {"owner": OWNER, "t": 1000.0})
        # a PONG on the owner, then the newest SLOWLOG id, then DEBUG SLEEP; the
        # PING timeout the real poll sees afterwards is the (fast) proof
        self.assertEqual(b.ops[0], {"op": "cmd", "host": OWNER, "args": ["PING"],
                                    "timeout": 0.3})
        self.assertEqual(b.ops[1], {"op": "cmd", "host": OWNER,
                                    "args": ["SLOWLOG", "GET", 1], "timeout": 5.0})
        self.assertEqual(b.ops_of("DEBUG"), [{"op": "cmd", "host": OWNER,
                                              "args": ["DEBUG", "SLEEP", "3.000"],
                                              "timeout": 13.0}])
        self.assertEqual(len(b.ops_of("PING")), 2)
        self.assertEqual(b.run.block["slowlog_id0"], 7)
        self.assertEqual(b.run.block["blocked_proof"], "ping_timeout")
        self.assertEqual(b.run.block["ack_t"], ack["t"])
        self.assertIs(b.run.busy_thread, b.run.block["thread"])

    def test_empty_slowlog_before_the_block_is_baseline_minus_one(self):
        b = BlockRun(self, prior=[])
        with b.patched():
            b.run.act_block("c", self.ARGS)
            b.run.block["thread"].join(5)
        self.assertEqual(b.run.block["slowlog_id0"], -1)

    def test_unusable_slowlog_baseline_aborts_before_debug_sleep(self):
        b = BlockRun(self, prior="ERR")
        with b.patched(), self.assertRaises(itrun.BlockError) as cm:
            b.run.act_block("c", self.ARGS)
        self.assertEqual(cm.exception.owner, OWNER)
        self.assertEqual(b.ops_of("DEBUG"), [])

    def test_poll_callback_sees_pongs_then_a_timeout(self):
        # PING replies: pre-check pong; poll: pong, pong, timeout -> acked
        b = BlockRun(self, pings=["pong", "pong", "pong", "timeout"])
        with b.patched():
            b.run.act_block("c", self.ARGS)
            b.run.block["thread"].join(5)
        self.assertEqual(len(b.ops_of("PING")), 4)
        self.assertEqual(b.run.block["blocked_proof"], "ping_timeout")

    def test_no_pong_before_the_block_aborts_before_debug_sleep(self):
        b = BlockRun(self, pong=False)
        with b.patched(), self.assertRaises(itrun.BlockError) as cm:
            b.run.act_block("c", self.ARGS)
        self.assertEqual(cm.exception.owner, OWNER)
        self.assertNotIn("DEBUG", b.names())
        self.assertNotIn("SLOWLOG", b.names())

    def test_ping_never_blocks_is_an_error_with_owner(self):
        # every PING answers: the real poll runs to its deadline and gives up
        b = BlockRun(self, blocked=False)
        with b.patched(), self.assertRaises(itrun.BlockError) as cm:
            b.run.act_block("c", self.ARGS)
        self.assertIn("never stopped answering PING", str(cm.exception))
        self.assertEqual(cm.exception.owner, OWNER)
        self.assertNotIn("blocked_proof", b.run.block)
        self.assertGreater(len(b.ops_of("PING")), 5)
        b.run.block["thread"].join(5)

    def test_previous_thread_alive_is_an_error_and_nothing_is_sent(self):
        b = BlockRun(self)

        class Stuck:
            def join(self, t):
                pass

            def is_alive(self):
                return True
        b.run.busy_thread = Stuck()
        with b.patched(), self.assertRaises(RuntimeError) as cm:
            b.run.act_block("c", self.ARGS)
        self.assertIn("previous late block still running", str(cm.exception))
        self.assertEqual(b.calls, [])

    def test_unknown_mode(self):
        b = BlockRun(self)
        with b.patched(), self.assertRaises(RuntimeError):
            b.run.act_block("c", dict(self.ARGS, mode="nope"))

    def test_pause_path_pauses_and_registers_the_unpause_cleanup(self):
        b = BlockRun(self)
        with b.patched():
            ack = b.run.act_block("c", dict(self.ARGS, mode="pause"))
        # docker pause ok, then the node stops answering PING
        self.assertEqual(ack, {"owner": OWNER, "t": 1000.0, "container": CONTAINER,
                               "blocked_proof": "pause_ping_timeout"})
        self.assertEqual(b.calls[0], ("sh", ["docker", "pause", CONTAINER]))
        self.assertEqual(b.names()[1:], ["PING"] * (len(b.calls) - 1))
        self.assertEqual(b.run.block["container"], CONTAINER)
        self.assertEqual(len(b.run.case_cleanups), 1)
        b.run.case_cleanups[0]()
        self.assertEqual(b.calls[-1], ("sh", ["docker", "unpause", CONTAINER]))

    def test_paused_node_that_still_answers_is_an_error_with_owner_and_is_unpaused(self):
        b = BlockRun(self, pings=["pong"])
        with b.patched(), self.assertRaises(itrun.BlockError) as cm:
            b.run.act_block("c", dict(self.ARGS, mode="pause"))
        self.assertEqual(cm.exception.owner, OWNER)
        self.assertEqual(b.calls[-1], ("sh", ["docker", "unpause", CONTAINER]))

    def test_docker_pause_failure_is_an_ownerless_error(self):
        b = BlockRun(self)

        def boom(args, **kw):
            raise RuntimeError("docker pause failed")
        b.run.sh = boom
        with b.patched(), self.assertRaises(RuntimeError) as cm:
            b.run.act_block("c", dict(self.ARGS, mode="pause"))
        self.assertEqual(itrun.error_ack(cm.exception),
                         {"error": "docker pause failed", "owner": None})

    def test_pause_without_container_is_an_error(self):
        b = BlockRun(self)
        b.run.container_for_ip = lambda ip: None
        with b.patched(), self.assertRaises(RuntimeError):
            b.run.act_block("c", dict(self.ARGS, mode="pause"))
        self.assertEqual(b.calls, [])


class ActUnblockWait(unittest.TestCase):
    ARGS = {"rk": "r", "mode": "late", "ms": 3000}

    def blocked_run(self, **kw):
        b = BlockRun(self, **kw)
        with b.patched():
            b.run.act_block("c", self.ARGS)
        return b

    def unblock(self, b, t_write=BlockRun.T_WRITE):
        with b.patched():
            return b.run.act_unblock_wait("c", {"t_write": t_write})

    def test_without_a_block(self):
        b = BlockRun(self)
        with self.assertRaises(RuntimeError):
            b.run.act_unblock_wait("c", {})

    def test_late_happy_path_proves_the_block_with_slowlog(self):
        b = self.blocked_run()
        ack = self.unblock(b)
        self.assertEqual(ack["blocked_proof"], "slowlog")
        self.assertEqual(ack["busy_result"], [{"ok": True, "r": "OK"}])
        self.assertIsNone(b.run.block)
        self.assertIsNone(b.run.busy_thread)
        self.assertEqual(b.ops[-1], {"op": "cmd", "host": OWNER,
                                     "args": ["SLOWLOG", "GET", 1024], "timeout": 5.0})
        self.assertEqual(len(b.ops_of("SLOWLOG")), 2)   # baseline + proof
        self.assertTrue(b.ft.slept)   # waited for the block to end

    def test_slowlog_completion_stamp_after_the_ack_is_accepted(self):
        # the entry's second (1003) is later than the block ack (1000.3)
        b = self.blocked_run()
        self.assertEqual(self.unblock(b)["blocked_proof"], "slowlog")

    def test_write_sent_outside_the_logged_sleep_fails(self):
        for t_write in (1010.0, 990.0, None):
            b = self.blocked_run()
            with self.assertRaises(RuntimeError, msg=t_write) as cm:
                self.unblock(b, t_write=t_write)
            self.assertIn("late block not proven", str(cm.exception))

    def test_clock_offset_widens_the_window(self):
        b = self.blocked_run()
        b.run.offset_ms = 2500.0
        self.assertEqual(self.unblock(b, t_write=1006.0)["blocked_proof"], "slowlog")

    def test_an_old_attempt_entry_does_not_prove_the_new_attempt(self):
        # same shape as a valid entry, but it is the one that was already in the
        # log (id 7) when this attempt started: this attempt logged nothing
        old = [7, 1003, 3200000, ["DEBUG", "SLEEP", "3.000"], "", ""]
        b = self.blocked_run(slowlog=[old])
        with self.assertRaises(RuntimeError) as cm:
            self.unblock(b)
        self.assertIn("late block not proven", str(cm.exception))

    def test_missing_slowlog_entry_fails(self):
        b = self.blocked_run(slowlog=[[9, 1003, 3200000, ["PING"], "", ""]])
        with self.assertRaises(RuntimeError):
            self.unblock(b)

    def test_debug_sleep_not_ok_fails(self):
        b = self.blocked_run(debug_result=[{"ok": False, "err": "ERR DEBUG disabled"}])
        with self.assertRaises(RuntimeError) as cm:
            self.unblock(b)
        self.assertIn("DEBUG SLEEP did not run", str(cm.exception))

    def test_block_too_long_fails(self):
        b = self.blocked_run(debug_elapsed=5.0)
        with self.assertRaises(RuntimeError) as cm:
            self.unblock(b)
        self.assertIn("late block invalid", str(cm.exception))
        self.assertIn(">= 4.50", str(cm.exception))

    def test_block_too_short_fails(self):
        b = self.blocked_run(debug_elapsed=0.8)
        with self.assertRaises(RuntimeError) as cm:
            self.unblock(b)
        self.assertIn("<= client timeout", str(cm.exception))

    def test_pause_path_unpauses_the_container(self):
        b = BlockRun(self)
        with b.patched():
            b.run.act_block("c", dict(self.ARGS, mode="pause"))
            ack = b.run.act_unblock_wait("c", {})
        self.assertEqual([c for c in b.calls if c[0] == "sh"],
                         [("sh", ["docker", "pause", CONTAINER]),
                          ("sh", ["docker", "unpause", CONTAINER])])
        self.assertEqual(b.ops_of("SLOWLOG"), [])
        self.assertIsNone(ack["busy_result"])
        self.assertNotIn("blocked_proof", ack)
        self.assertIsNone(b.run.block)


if __name__ == "__main__":
    unittest.main()
