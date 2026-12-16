"""Offline tests for the standalone lane of the integration suite
(lane selection, case list, compose model, redis.conf, driver spec, queue
placement). No Docker."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, os.path.join(HERE, "..", "integration", "lib"))

import itconf  # noqa: E402
import itrun  # noqa: E402
import rigconf  # noqa: E402
import sampler  # noqa: E402

SIX = ["lifecycle", "concurrency", "replay", "config_digest", "script_flush", "unreachable"]
IT_DIR = os.path.join(HERE, "..", "integration")


def standalone(extra=None):
    env = {"LANE": "standalone", "PLUGIN_DIR": "/src/plugin"}
    env.update(extra or {})
    return itconf.load_params(env, repo_root="/r")


class LaneParams(unittest.TestCase):
    def test_default_lane_is_cluster_and_unchanged(self):
        p = itconf.load_params({}, repo_root="/r")
        self.assertEqual(p["LANE"], "cluster")
        self.assertEqual(itconf.selected_cases(p), list(itconf.CASES))
        self.assertEqual(len(itconf.nodes(p)), 6)
        self.assertEqual(itconf.nodes(p), rigconf.redis_nodes(itconf.rig_params(p)))

    def test_standalone_default_case_list_is_the_six(self):
        p = standalone()
        self.assertEqual(itconf.selected_cases(p), SIX)
        self.assertEqual(list(itconf.STANDALONE_CASES), SIX)

    def test_standalone_cases_are_subset_of_catalog(self):
        self.assertTrue(set(itconf.STANDALONE_CASES) <= set(itconf.CASES))

    def test_unknown_lane_rejected(self):
        with self.assertRaises(SystemExit) as cm:
            itconf.load_params({"LANE": "sentinel"}, repo_root="/r")
        self.assertIn("LANE", str(cm.exception))

    def test_standalone_rejects_other_cases_with_clear_error(self):
        for case in ("multi_shard", "reshard", "ambiguous_pause", "ambiguous_late",
                     "no_quorum", "failover_kill", "failover_pause"):
            with self.assertRaises(SystemExit, msg=case) as cm:
                standalone({"CASES": "lifecycle,%s" % case})
            msg = str(cm.exception)
            self.assertIn(case, msg)
            self.assertIn("standalone lane", msg)

    def test_standalone_accepts_explicit_subset(self):
        p = standalone({"CASES": "replay, lifecycle"})
        self.assertEqual(itconf.selected_cases(p), ["replay", "lifecycle"])

    def test_cluster_lane_still_accepts_every_case(self):
        p = itconf.load_params({"LANE": "cluster", "CASES": "reshard,failover_kill"},
                               repo_root="/r")
        self.assertEqual(itconf.selected_cases(p), ["reshard", "failover_kill"])

    def test_standalone_has_no_expected_failures(self):
        with self.assertRaises(SystemExit):
            standalone({"XFAIL_CASES": "failover_kill"})


class StandaloneRedis(unittest.TestCase):
    def test_single_node(self):
        p = standalone()
        self.assertEqual(itconf.nodes(p), [("redis-1", "172.29.214.11")])

    def test_conf_has_no_cluster_or_replication(self):
        conf = itconf.standalone_redis_conf("s3cret", slowlog_slower_than_us=1000000)
        lines = conf.splitlines()
        self.assertIn("requirepass s3cret", lines)
        self.assertIn("port 6379", lines)
        self.assertIn("slowlog-log-slower-than 1000000", lines)
        for word in ("cluster", "replicaof", "slaveof", "masterauth", "min-replicas"):
            self.assertNotIn(word, conf)

    def test_cluster_conf_still_cluster_enabled(self):
        p = itconf.load_params({}, repo_root="/r")
        conf = rigconf.redis_conf(itconf.rig_params(p), "172.29.214.11", "pw")
        self.assertIn("cluster-enabled yes", conf)


class StandaloneCompose(unittest.TestCase):
    def setUp(self):
        self.p = standalone()
        self.c = itconf.compose(self.p, "wr-it-x", "/run", "/it")

    def test_one_redis_service(self):
        self.assertEqual(sorted(self.c["services"]), ["driver", "redis-1", "sampler"])
        self.assertEqual(sorted(self.c["volumes"]), ["redis-1-data"])
        svc = self.c["services"]["redis-1"]
        self.assertEqual(svc["image"], "redis:7.2")
        self.assertEqual(svc["networks"]["it"]["ipv4_address"], "172.29.214.11")
        self.assertIn("/run/gen/redis-1.conf:/it/redis.conf:ro", svc["volumes"])

    def test_sampler_targets_only_the_node_and_knows_the_lane(self):
        env = self.c["services"]["sampler"]["environment"]
        self.assertEqual(env["NODES"], "172.29.214.11")
        self.assertEqual(env["LANE"], "standalone")

    def test_cluster_compose_unchanged(self):
        c = itconf.compose(itconf.load_params({"PLUGIN_DIR": "/src/plugin"}, repo_root="/r"),
                           "wr-it-x", "/run", "/it")
        redis = sorted(n for n in c["services"] if n.startswith("redis-"))
        self.assertEqual(redis, ["redis-%d" % i for i in range(1, 7)])
        self.assertNotIn("LANE", c["services"]["sampler"]["environment"])

    def test_no_password_in_model(self):
        self.assertNotIn("requirepass", str(self.c))


class StandaloneSpec(unittest.TestCase):
    def test_spec_has_single_endpoint_and_no_seeds(self):
        p = standalone()
        spec = itconf.case_spec(p, "lifecycle", "rid", [], "/out/x", {"classes": []})
        self.assertEqual(spec["lane"], "standalone")
        self.assertEqual(spec["seeds"], [])
        self.assertEqual(spec["redis"], {"host": "172.29.214.11", "port": 6379})
        self.assertEqual(spec["refused_port"], itconf.REFUSED_PORT)
        self.assertEqual(len(spec["blackhole_ips"]), 3)
        self.assertEqual(spec["lease_ttl"], p["LEASE_TTL_S"])

    def test_cluster_spec_keeps_seeds(self):
        p = itconf.load_params({}, repo_root="/r")
        spec = itconf.case_spec(p, "lifecycle", "rid", [], "/out/x", {})
        self.assertEqual(spec["lane"], "cluster")
        self.assertEqual(len(spec["seeds"]), 6)
        self.assertNotIn("redis", spec)

    def test_driver_has_standalone_conf(self):
        with open(os.path.join(IT_DIR, "lua", "driver.lua")) as fh:
            text = fh.read()
        for needle in ('spec.lane == "standalone"', '"standalone"', "redis.host", "redis.port",
                       "redis_section", "cluster_nodes"):
            self.assertIn(needle, text)

    def test_run_sh_documents_lane(self):
        with open(os.path.join(IT_DIR, "run.sh")) as fh:
            text = fh.read()
        self.assertIn("--lane cluster|standalone", text)
        self.assertIn("STANDALONE_CASES", text)
        self.assertIn("sed -n '2,16p'", text)
        # the help range must end at the last header comment line
        lines = text.splitlines()
        self.assertTrue(lines[15].startswith("# resources left behind"))
        self.assertEqual(lines[16], "set -euo pipefail")


class StandalonePlacement(unittest.TestCase):
    def make_run(self):
        run = itrun.ItRun.__new__(itrun.ItRun)
        run.standalone = True
        run.nodes = [("redis-1", "172.29.214.11")]
        run.run_id = "rid"
        return run

    def test_every_case_layout_places_all_queues_on_the_node(self):
        run = self.make_run()
        for case in SIX:
            qs = run.place_queues(case)
            self.assertEqual(len(qs), len(itrun.LAYOUT[case][0]), case)
            self.assertEqual({q["primary_ip"] for q in qs}, {"172.29.214.11"})
            self.assertEqual(len({q["rk"] for q in qs}), len(qs))
            self.assertEqual([q["limit"] for q in qs], itrun.LAYOUT[case][1])
            for q in qs:
                self.assertEqual(q["leases"], itconf.queue_keys(q["rk"])["leases"])

    def test_layout_covers_the_six(self):
        for case in SIX:
            self.assertIn(case, itrun.LAYOUT)


class StandaloneSampler(unittest.TestCase):
    def test_refresh_does_not_ask_for_cluster_slots(self):
        s = sampler.Sampler(["h"], "pw", standalone=True)

        def boom(host):
            raise AssertionError("no connection expected")
        s.conn = boom
        s.refresh()
        self.assertEqual(s.slot_map, {})

    def test_env_selects_standalone(self):
        saved = os.environ.get("LANE")
        os.environ["LANE"] = "standalone"
        try:
            self.assertTrue(sampler.Sampler(["h"], "pw").standalone)
        finally:
            if saved is None:
                del os.environ["LANE"]
            else:
                os.environ["LANE"] = saved
        self.assertFalse(sampler.Sampler(["h"], "pw").standalone)


if __name__ == "__main__":
    unittest.main()
