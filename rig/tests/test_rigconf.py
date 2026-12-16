import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "lib"))

import cluster  # noqa: E402
import rigconf  # noqa: E402


def params(**over):
    env = {k: str(v) for k, v in over.items()}
    return rigconf.load_params(env, repo_root="/repo")


class Conf(unittest.TestCase):
    def test_key_slot_matches_redis(self):
        # Reference values from the Redis Cluster specification / CLUSTER KEYSLOT.
        self.assertEqual(rigconf.key_slot("foo"), 12182)
        self.assertEqual(rigconf.key_slot("{user1000}.following"),
                         rigconf.key_slot("{user1000}.followers"))
        self.assertEqual(rigconf.key_slot("123456789"), 0x31C3 % 16384)

    def test_routes_are_deterministic_and_tagged(self):
        a, b = rigconf.routes(params()), rigconf.routes(params())
        self.assertEqual(a, b)
        r = a[0]
        self.assertEqual(r["owner"], r["route_id"] + ":" + r["service_id"])
        self.assertEqual(r["leases_key"], "wr:v7:{%s}:leases" % r["owner_tag"])
        self.assertEqual(r["slot"], rigconf.key_slot(r["leases_key"]))

    def test_topology_size(self):
        self.assertEqual(len(rigconf.redis_nodes(params())), 9)
        self.assertEqual(len(rigconf.redis_nodes(params(REPLICAS_PER_PRIMARY=1))), 6)

    def test_redis_conf(self):
        p = params(NODE_TIMEOUT_MS=15000, MIN_REPLICAS_TO_WRITE=1)
        conf = rigconf.redis_conf(p, "172.29.213.11", "pw")
        self.assertIn("cluster-node-timeout 15000", conf)
        self.assertIn("min-replicas-to-write 1", conf)
        self.assertIn("cluster-announce-ip 172.29.213.11", conf)
        self.assertNotIn("enable-debug-command", conf)

    def test_redis_conf_debug_command_opt_in(self):
        conf = rigconf.redis_conf(params(), "172.29.214.11", "pw", debug_command=True,
                                  slowlog_slower_than_us=1000000)
        self.assertIn("enable-debug-command yes\n", conf)
        self.assertIn("slowlog-log-slower-than 1000000\n", conf)
        self.assertIn("slowlog-max-len 1024\n", conf)
        self.assertNotIn("slowlog", rigconf.redis_conf(
            params(), "172.29.214.11", "pw", debug_command=True))
        self.assertNotIn("slowlog", rigconf.redis_conf(
            params(), "172.29.214.11", "pw", slowlog_slower_than_us=1000000))
        plain = rigconf.redis_conf(params(), "172.29.214.11", "pw")
        self.assertNotIn("slowlog", plain)
        self.assertTrue(conf.endswith("\n"))

    def test_compose_is_private_and_prefixed(self):
        p = params()
        c = rigconf.compose(p, "wr-rig-x", "/run", "/rig", "pw")
        self.assertEqual(c["name"], "wr-rig-x")
        self.assertEqual(c["networks"]["rig"]["name"], "wr-rig-x")
        for name, svc in c["services"].items():
            self.assertNotIn("ports", svc, name)
            if "container_name" in svc:
                self.assertTrue(svc["container_name"].startswith("wr-rig-x-"))
        kong = c["services"]["kong"]
        self.assertIn("/repo/kong/plugins/waiting-room:/usr/local/share/lua/5.1/kong/plugins/waiting-room:ro",
                      kong["volumes"])
        self.assertNotIn("KONG_LUA_PACKAGE_PATH", kong["environment"])
        p2 = params(EXTRA_LUA_DIR="/vendor")
        kong2 = rigconf.compose(p2, "wr-rig-x", "/run", "/rig", "pw")["services"]["kong"]
        self.assertIn("/vendor:/opt/rig-extra-lua:ro", kong2["volumes"])
        self.assertTrue(kong2["environment"]["KONG_LUA_PACKAGE_PATH"].endswith(";;"))

    def test_default_config_is_minimal(self):
        conf = rigconf.plugin_config(params(LIMIT=4), "pw", "secret")
        self.assertEqual(set(conf), {
            "strategy", "redis_mode", "redis_cluster_seeds", "redis_password",
            "fail_policy", "wait_mode", "limit", "queue_max_size", "unique_by",
            "header_name", "queue_token_secret"})
        self.assertEqual(conf["limit"], 4)
        # every Redis node is a seed, not only the initial primaries
        self.assertEqual([s["host"] for s in conf["redis_cluster_seeds"]],
                         [n_ip for _, n_ip in rigconf.redis_nodes(params())])

    def test_plugin_overrides_merge(self):
        p = params(PLUGIN_CONFIG_OVERRIDES=json.dumps({"redis_timeout": 250}))
        conf = rigconf.plugin_config(p, "pw", "secret")
        self.assertEqual(conf["redis_timeout"], 250)
        self.assertEqual(conf["redis_mode"], "cluster")

    def test_rig_owned_overrides_rejected(self):
        for field in ("limit", "capacity_group", "strategy", "redis_mode", "wait_mode",
                      "unique_by", "header_name", "redis_password", "queue_token_secret"):
            with self.assertRaises(SystemExit) as cm:
                params(PLUGIN_CONFIG_OVERRIDES=json.dumps({field: "x"}))
            self.assertIn(field, str(cm.exception))

    def test_aggressive_tuning_example_loads(self):
        repo = os.path.dirname(os.path.dirname(HERE))
        p = rigconf.load_params(
            {"PLUGIN_CONFIG_OVERRIDES": "@rig/examples/aggressive-tuning.json"},
            repo_root=repo)
        conf = rigconf.plugin_config(p, "pw", "secret")
        self.assertEqual(conf["redis_circuit_breaker_error_threshold"], 1)
        self.assertEqual(conf["redis_timeout"], 500)
        self.assertEqual(len(conf["redis_cluster_seeds"]), 3)

    def test_invalid_params_rejected(self):
        for bad in ({"SCENARIO": "explode"}, {"REPLICAS_PER_PRIMARY": "0"},
                    {"PLUGIN_CONFIG_OVERRIDES": "[1]"}, {"ROUTES": "1"},
                    {"SCENARIO": "kill", "FAULT_AT_S": "500"}, {"LIMIT": "x"}):
            with self.assertRaises(SystemExit):
                rigconf.load_params(bad, repo_root="/repo")

    def test_non_finite_numbers_rejected(self):
        for name in ("RECOVERY_BUDGET_S", "MAX_CLOCK_DRIFT_MS", "DROPPED_TOLERANCE_PCT",
                     "MAX_DEADLINE_FLOWS_PCT"):
            for bad in ("nan", "inf", "-inf"):
                with self.assertRaises(SystemExit, msg=name + "=" + bad):
                    rigconf.load_params({name: bad}, repo_root="/repo")

    def test_validate_rejects_non_finite_values(self):
        p = params()
        p["RECOVERY_BUDGET_S"] = float("nan")
        with self.assertRaises(SystemExit):
            rigconf.validate(p)

    def test_deadline_pct_range(self):
        self.assertEqual(params()["MAX_DEADLINE_FLOWS_PCT"], 0.0)
        self.assertEqual(params(MAX_DEADLINE_FLOWS_PCT=5)["MAX_DEADLINE_FLOWS_PCT"], 5.0)
        with self.assertRaises(SystemExit):
            params(MAX_DEADLINE_FLOWS_PCT=101)

    def test_secret_like_override_keys_rejected(self):
        for key in ("redis_extra_password", "my_Secret_token", "PASSWORD2", "queue_secret_v2"):
            with self.assertRaises(SystemExit, msg=key) as cm:
                params(PLUGIN_CONFIG_OVERRIDES=json.dumps({key: "x"}))
            self.assertIn(key, str(cm.exception))


class ClusterParsing(unittest.TestCase):
    NODES = """\
a1 172.29.213.11:6379@16379 myself,master - 0 0 1 connected 0-5460
a2 172.29.213.12:6379@16379 master - 0 0 2 connected 5461-10922
a3 172.29.213.13:6379@16379 master - 0 0 3 connected 10923-16383
b1 172.29.213.14:6379@16379 slave a1 0 0 1 connected
b2 172.29.213.15:6379@16379 slave a2 0 0 2 connected
b3 172.29.213.16:6379@16379 slave a3 0 0 3 connected
"""

    def test_healthy(self):
        view = cluster.parse_cluster_nodes(self.NODES)
        self.assertEqual(cluster.topology_problems(view, 3, 1), [])
        self.assertEqual(cluster.slot_owner(view, 12000)["id"], "a3")

    def test_failed_primary(self):
        text = self.NODES.replace("a3 172.29.213.13:6379@16379 master",
                                  "a3 172.29.213.13:6379@16379 master,fail")
        problems = cluster.topology_problems(cluster.parse_cluster_nodes(text), 3, 1)
        self.assertTrue(any("fail" in p for p in problems))

    def test_missing_replica(self):
        text = "\n".join(self.NODES.splitlines()[:-1])
        problems = cluster.topology_problems(cluster.parse_cluster_nodes(text), 3, 1)
        self.assertIn("known nodes 5 != 6", problems)


if __name__ == "__main__":
    unittest.main()
