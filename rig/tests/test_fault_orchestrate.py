import json
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "lib"))

import cluster  # noqa: E402
import fault  # noqa: E402
import orchestrate  # noqa: E402


def nodes_text(owner_of_slot_0, myself):
    """CLUSTER NODES as seen by one observer: a1 is the faulted primary (slots
    0-5460), a2 and a3 are the observers, b1 its replica."""
    rows = {
        "a1": ("172.29.213.11", "master,fail" if owner_of_slot_0 != "a1" else "master",
               "0-5460" if owner_of_slot_0 == "a1" else ""),
        "a2": ("172.29.213.12", "master", "5461-10922"),
        "a3": ("172.29.213.13", "master", "10923-16383"),
        "b1": ("172.29.213.14", "master" if owner_of_slot_0 == "b1" else "slave a1",
               "0-5460" if owner_of_slot_0 == "b1" else ""),
    }
    lines = []
    for nid, (ip, flags, slots) in rows.items():
        f = flags.split(" ")[0]
        master = flags.split(" ")[1] if " " in flags else "-"
        if nid == myself:
            f = "myself," + f
        lines.append("%s %s:6379@16379 %s %s 0 0 1 connected %s" % (nid, ip, f, master, slots))
    return "\n".join(lines) + "\n"


class PromotionDetection(unittest.TestCase):
    def setUp(self):
        self.orig = cluster.redis_cli

    def tearDown(self):
        cluster.redis_cli = self.orig

    def injector(self):
        inj = fault.Injector({"SCENARIO": "pause", "REPLICAS_PER_PRIMARY": 1}, "p", "pw", [],
                             os.devnull, 0, 0, lambda m: None)
        inj.nodes = [("redis-1", "172.29.213.11"), ("redis-2", "172.29.213.12"),
                     ("redis-3", "172.29.213.13"), ("redis-4", "172.29.213.14")]
        inj.target = {"id": "a1", "ip": "172.29.213.11", "container": "p-redis-1",
                      "slot": 100}
        inj.observers = [("p-redis-2", "172.29.213.12"), ("p-redis-3", "172.29.213.13")]
        return inj

    def test_any_observer_showing_the_new_owner_is_enough(self):
        # The first observer still sees the old owner; only the second one has
        # the promotion. The old code only ever looked at the first.
        def fake(container, password, args, timeout=3.0):
            if args[:2] == ["CLUSTER", "NODES"]:
                if container == "p-redis-2":
                    return nodes_text("a1", "a2")
                return nodes_text("b1", "a3")
            if args == ["ROLE"]:
                return "master\n0\n"
            return None
        cluster.redis_cli = fake
        owner, seen_from = self.injector().promoted_owner()
        self.assertEqual(owner["id"], "b1")
        self.assertEqual(seen_from, "172.29.213.13")

    def test_new_owner_must_answer_role_master(self):
        def fake(container, password, args, timeout=3.0):
            if args[:2] == ["CLUSTER", "NODES"]:
                return nodes_text("b1", "a2" if container == "p-redis-2" else "a3")
            return "slave\n"
        cluster.redis_cli = fake
        self.assertEqual(self.injector().promoted_owner(), (None, None))

    def test_no_promotion_anywhere(self):
        cluster.redis_cli = lambda c, pw, args, timeout=3.0: (
            nodes_text("a1", "a2" if c == "p-redis-2" else "a3")
            if args[:2] == ["CLUSTER", "NODES"] else None)
        self.assertEqual(self.injector().promoted_owner(), (None, None))


class FinalStats(unittest.TestCase):
    class Stub:
        log = staticmethod(lambda m: None)

        def __init__(self, run_dir, status, body):
            self.run_dir, self.reply = run_dir, (status, body)

        def http_from_backend(self, url, headers=None, timeout=10):
            return self.reply

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wr-rig-test-")
        self.path = os.path.join(self.tmp, "backend-stats-final.json")

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_success_writes_marked_final_file(self):
        body = json.dumps({"taken_at_unix_ms": 5, "routes": {}})
        stub = self.Stub(self.tmp, 200, body)
        self.assertTrue(orchestrate.Run.fetch_final_stats(stub))
        with open(self.path) as fh:
            data = json.load(fh)
        self.assertTrue(data["final"])
        self.assertEqual(data["taken_at_unix_ms"], 5)

    def test_fetch_exception_is_logged_not_raised(self):
        import subprocess
        for exc in (subprocess.TimeoutExpired("docker", 10), orchestrate.SetupError("x")):
            stub = self.Stub(self.tmp, 0, "")
            stub.http_from_backend = lambda *a, **k: (_ for _ in ()).throw(exc)
            self.assertFalse(orchestrate.Run.fetch_final_stats(stub))
            self.assertFalse(os.path.exists(self.path))

    def test_failure_leaves_no_final_file_even_if_one_existed(self):
        with open(self.path, "w") as fh:
            fh.write("{}")
        for reply in ((0, "boom"), (500, "{}"), (200, "not json")):
            stub = self.Stub(self.tmp, *reply)
            self.assertFalse(orchestrate.Run.fetch_final_stats(stub))
            self.assertFalse(os.path.exists(self.path))


if __name__ == "__main__":
    unittest.main()
