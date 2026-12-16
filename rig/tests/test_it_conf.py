"""Offline tests for the integration suite's parameters, key derivation,
error classes and compose model (rig/integration/lib)."""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, os.path.join(HERE, "..", "integration", "lib"))

import errclass  # noqa: E402
import itconf  # noqa: E402
import rigconf  # noqa: E402

RK = "it-route-ü-1"


class KeyDerivation(unittest.TestCase):
    # Vector produced by redis_v7_keys.lua under resty in kong:3.9.1.
    def test_matches_lua_module(self):
        tag = "c87aa9432d82d6f4e3611fb0dcb8c8f0"
        self.assertEqual(itconf.owner_tag(RK), tag)
        self.assertEqual(itconf.queue_keys(RK)["leases"], "wr:v7:{%s}:leases" % tag)
        self.assertEqual(itconf.member(RK, "lease", "L-42"),
                         "l:%s:7468880186353cce4dac49882d98941a" % tag)
        self.assertEqual(itconf.member(RK, "queue", "client-7"),
                         "q:%s:af1103aff4e105522c3db36e28ff0411" % tag)
        self.assertEqual(itconf.member(RK, "claim", "c-1"),
                         "c:%s:6dd974580cfaf036ed32f91c830d09eb" % tag)

    def test_all_keys_share_one_slot(self):
        slots = {rigconf.key_slot(k) for k in itconf.queue_keys(RK).values()}
        self.assertEqual(slots, {itconf.route_slot(RK)})

    def test_pick_route_keys_places_on_wanted_owner(self):
        owner = lambda slot: "a" if slot < 8192 else "b"  # noqa: E731
        rks = itconf.pick_route_keys("p", owner, ["a", "b", "a", "b"])
        self.assertEqual([owner(itconf.route_slot(r)) for r in rks], ["a", "b", "a", "b"])
        self.assertEqual(len({itconf.route_slot(r) for r in rks}), 4)
        self.assertEqual(rks, itconf.pick_route_keys("p", owner, ["a", "b", "a", "b"]))


class Params(unittest.TestCase):
    def test_defaults(self):
        p = itconf.load_params({}, repo_root="/repo")
        self.assertEqual(p["PLUGIN_DIR"], "/repo/kong/plugins/waiting-room")
        self.assertEqual(p["IT_SUBNET_PREFIX"], "172.29.214")
        self.assertEqual(itconf.selected_cases(p), list(itconf.CASES))

    def test_rejects_rig_subnet_and_unknown_case(self):
        with self.assertRaises(SystemExit):
            itconf.load_params({"IT_SUBNET_PREFIX": "172.29.213"}, repo_root="/r")
        with self.assertRaises(SystemExit):
            itconf.load_params({"CASES": "lifecycle,nope"}, repo_root="/r")
        with self.assertRaises(SystemExit):
            itconf.load_params({"AMBIG_BLOCK_MS": "500"}, repo_root="/r")

    def test_case_selection(self):
        p = itconf.load_params({"CASES": "replay, lifecycle",
                                "XFAIL_CASES": "failover_kill"}, repo_root="/r")
        self.assertEqual(itconf.selected_cases(p), ["replay", "lifecycle"])
        self.assertEqual(itconf.xfail_cases(p), {"failover_kill"})

    def test_strict_by_default(self):
        # finding 2: no expected failure unless asked for
        p = itconf.load_params({}, repo_root="/r")
        self.assertEqual(itconf.xfail_cases(p), set())
        p = itconf.load_params({"XFAIL_CASES": itconf.OLD_CLIENT_XFAIL}, repo_root="/r")
        self.assertEqual(itconf.xfail_cases(p), {"ambiguous_pause", "ambiguous_late",
                                                 "failover_kill", "failover_pause"})

    def test_xfail_only_for_documented_cases(self):
        with self.assertRaises(SystemExit):
            itconf.load_params({"XFAIL_CASES": "replay"}, repo_root="/r")

    def test_empty_selection_is_an_error(self):
        # finding 14
        for value in (",", " ", " , "):
            with self.assertRaises(SystemExit, msg=repr(value)):
                itconf.load_params({"CASES": value}, repo_root="/r")


class Compose(unittest.TestCase):
    def setUp(self):
        self.p = itconf.load_params({"PLUGIN_DIR": "/src/plugin"}, repo_root="/r")
        self.c = itconf.compose(self.p, "wr-it-x", "/run", "/it")

    def test_names_subnet_and_labels(self):
        self.assertEqual(self.c["name"], "wr-it-x")
        net = self.c["networks"]["it"]
        self.assertEqual(net["name"], "wr-it-x")
        self.assertEqual(net["ipam"]["config"][0]["subnet"], "172.29.214.0/24")
        for svc in self.c["services"].values():
            self.assertTrue(svc["container_name"].startswith("wr-it-x-"))
            self.assertEqual(svc["labels"]["wr-it.project"], "wr-it-x")

    def test_plugin_mounted_as_package_not_transport(self):
        vols = self.c["services"]["driver"]["volumes"]
        self.assertIn("/src/plugin:%s:ro" % itconf.PLUGIN_MOUNT, vols)

    def test_no_password_in_model(self):
        text = json.dumps(self.c)
        self.assertNotIn("requirepass", text)
        self.assertNotIn("REDISCLI_AUTH", text)

    def test_resty_args(self):
        args = itconf.resty_args(self.p, "/out/x/spec.json")
        self.assertEqual(args[0], "resty")
        self.assertIn("waiting_room_store 16m", args)
        self.assertEqual(args[-2:], ["/it/lua/driver.lua", "/out/x/spec.json"])


class ErrorClasses(unittest.TestCase):
    def test_ok_and_crash(self):
        self.assertEqual(errclass.classify(), "ok")
        self.assertEqual(errclass.classify("boom", crashed=True), "crash")

    def test_fixed_results_win(self):
        self.assertEqual(errclass.classify("redis_write_unavailable", "shard_write_unavailable"),
                         "write_unavailable")
        self.assertEqual(errclass.classify("ERR WR_V7_IDENTITY_CONFLICT", "route_application"),
                         "identity_conflict")
        # Item 3.1: the storage no longer raises META_MISMATCH; a stray one is
        # an ordinary application error, never an excused class.
        self.assertEqual(errclass.classify("ERR WR_V7_META_MISMATCH", "route_application"),
                         "application")
        self.assertNotIn("meta_mismatch", errclass.CLASSES)

    def test_old_and_new_outcome_names(self):
        for kind in ("shard_unavailable", "topology_repair_pending", "transport_unavailable",
                     "rejected", "ambiguous", "recovery_probe_pending",
                     "contextual_anchor_ambiguous"):
            self.assertEqual(errclass.classify("x", kind), "unavailable", kind)
        self.assertEqual(errclass.classify("x", "definite"), "application")

    def test_write_unavailable_only_as_public_result(self):
        # finding 13: a write-quorum kind or raw NOREPLICAS is not the public result
        self.assertEqual(errclass.classify("x", "write_quorum_unavailable"), "other")
        self.assertEqual(errclass.classify("x", "shard_write_unavailable"), "other")
        self.assertEqual(errclass.classify("NOREPLICAS Not enough good replicas to write."),
                         "other")
        self.assertEqual(errclass.classify("redis_write_unavailable"), "write_unavailable")

    def test_no_broad_substrings(self):
        # finding 13: ordinary words inside unknown text must not classify
        for err in ("bad slot argument", "auth plugin misconfigured", "connect() returned nil",
                    "unexpected topology field", "lease closed by mistake", "xtimeout",
                    "Redis Cluster EVAL keys do not share one hash slot",
                    "attempt to index a nil value (MOVED)"):
            self.assertEqual(errclass.classify(err), "other", err)

    def test_phase2_library_texts(self):
        for err in ("Cannot executing command, cluster status is failed!",
                    "failed to fetch slots: connection refused;connection refused",
                    "tried 3 times: connection refused", "tried 1 times: timeout",
                    "closed", "timeout", "failed to acquire the lock",
                    "READONLY You can't write against a read only replica.",
                    "CLUSTERDOWN The cluster is down", "LOADING Redis is loading",
                    "TRYAGAIN Multiple keys request during rehashing of slot",
                    "MASTERDOWN Link with MASTER is down", "MOVED 123 1.2.3.4:6379",
                    "ASK 123 1.2.3.4:6379", "ERR invalid password"):
            self.assertEqual(errclass.classify(err), "unavailable", err)
        self.assertEqual(errclass.classify("Cannot execute eval: x"), "application")
        self.assertEqual(errclass.classify("tried x times: timeout"), "other")

    def test_strings_without_kind(self):
        cases = {
            "Redis Cluster operation deadline exceeded": "unavailable",
            "Redis operation deadline exceeded": "unavailable",
            "timeout": "unavailable",
            "Redis Cluster topology forced refresh cooldown active": "unavailable",
            "ERR user_script:1: WR_V7_SEQUENCE_MISMATCH": "application",
            "token_queue_score must be a canonical decimal integer string": "other",
        }
        for err, cls in cases.items():
            self.assertEqual(errclass.classify(err), cls, err)

    def test_driver_params_are_passed(self):
        import re
        driver = open(os.path.join(os.path.dirname(__file__), "..", "integration", "lua",
                                   "driver.lua")).read()
        used = set(re.findall(r"\bP\.([A-Z_]+)", driver))
        p = itconf.load_params({}, repo_root="/r")
        spec = itconf.case_spec(p, "lifecycle", "x", [], "/out/x", {"classes": []})
        self.assertEqual(used - set(spec["params"]), set())

    def test_driver_implements_every_match_kind(self):
        driver = open(os.path.join(os.path.dirname(__file__), "..", "integration", "lua",
                                   "driver.lua")).read()
        for match in {r[1] for r in errclass.RULES}:
            self.assertIn('r.match == "%s"' % match, driver, match)

    def test_rules_json_round_trip(self):
        rules = json.loads(errclass.rules_json())
        self.assertEqual(len(rules), len(errclass.RULES))
        self.assertTrue(all(r["class"] in errclass.CLASSES for r in rules))


if __name__ == "__main__":
    unittest.main()
