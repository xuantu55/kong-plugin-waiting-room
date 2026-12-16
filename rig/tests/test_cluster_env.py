"""The Redis password never appears in host process arguments (finding 17)."""
import os
import subprocess
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lib"))
import cluster  # noqa: E402


class RedisCliPassword(unittest.TestCase):
    def test_password_in_env_not_argv(self):
        seen = {}

        def fake_run(cmd, **kw):
            seen["cmd"], seen["env"] = cmd, kw.get("env")
            return subprocess.CompletedProcess(cmd, 0, "PONG\n", "")
        orig = subprocess.run
        subprocess.run = fake_run
        try:
            out = cluster.redis_cli("wr-it-x-redis-1", "s3cret-pw", ["PING"])
        finally:
            subprocess.run = orig
        self.assertEqual(out, "PONG\n")
        self.assertFalse(any("s3cret-pw" in a for a in seen["cmd"]), seen["cmd"])
        self.assertIn("REDISCLI_AUTH", seen["cmd"])
        self.assertEqual(seen["env"]["REDISCLI_AUTH"], "s3cret-pw")


if __name__ == "__main__":
    unittest.main()
