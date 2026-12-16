"""The driver's Lua classify() gives the same class as errclass.classify()
for the same table (needs `luajit` or `lua` on PATH, else skipped)."""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "integration", "lib"))

import errclass  # noqa: E402

DRIVER = os.path.join(HERE, "..", "integration", "lua", "driver.lua")
LUA = shutil.which("luajit") or shutil.which("lua")

SAMPLES = [
    (None, None), ("redis_write_unavailable", "shard_write_unavailable"),
    ("x", "write_quorum_unavailable"), ("NOREPLICAS Not enough good replicas", None),
    ("ERR user_script:49: WR_V7_META_MISMATCH script", "route_application"),
    ("ERR user_script:49: WR_V7_IDENTITY_CONFLICT script", "route_application"),
    ("ERR WR_V7_SEQUENCE_MISMATCH", None), ("x", "rejected"), ("x", "definite"),
    ("timeout", None), ("closed", None), ("xtimeout", None),
    ("connection reset by peer", None), ("connection reset", None),
    ("tried 3 times: connection refused", None), ("tried x times: timeout", None),
    ("tried 3 times: connection reset by peer", None),
    ("Redis connect failed: connection refused", None),
    ("connection refused", None),
    ("Cannot executing command, cluster status is failed!", None),
    ("failed to fetch slots: timeout;timeout", None), ("Cannot execute eval: x", None),
    ("Redis Cluster topology unavailable: Redis Cluster connect failed: timeout", None),
    ("Redis Cluster topology forced refresh cooldown active", None),
    ("TRYAGAIN Multiple keys request during rehashing of slot", None),
    ("bad slot argument", None), ("auth plugin misconfigured", None),
    ("token_queue_score must be a canonical decimal integer string", None),
]


RESET_SAMPLES = [("connection reset by peer", None), ("connection reset", None),
                 ("tried 3 times: connection reset by peer", None)]


def lua_classify_source():
    text = open(DRIVER).read()
    m = re.search(r"^local function classify\(err, kind, crashed\)\n.*?^end\n", text,
                  re.S | re.M)
    return m.group(0)


@unittest.skipIf(LUA is None, "no Lua interpreter")
class Parity(unittest.TestCase):
    def test_same_class(self):
        rules = json.loads(errclass.rules_json())

        def lua_str(v):
            return "nil" if v is None else json.dumps(v)
        lines = ["local RULES = {"]
        for r in rules:
            lines.append("{field=%s, match=%s, value=%s, class=%s}," % tuple(
                lua_str(r[k]) for k in ("field", "match", "value", "class")))
        lines.append("}")
        lines.append(lua_classify_source())
        for err, kind in SAMPLES:
            lines.append("print(classify(%s, %s, false))" % (lua_str(err), lua_str(kind)))
        with tempfile.NamedTemporaryFile("w", suffix=".lua", delete=False) as fh:
            fh.write("\n".join(lines))
        try:
            out = subprocess.run([LUA, fh.name], capture_output=True, text=True,
                                 timeout=30)
        finally:
            os.unlink(fh.name)
        self.assertEqual(out.returncode, 0, out.stderr)
        got = out.stdout.split()
        want = [errclass.classify(e, k) for e, k in SAMPLES]
        self.assertEqual(list(zip(SAMPLES, got)), list(zip(SAMPLES, want)))
        for sample in RESET_SAMPLES:
            self.assertEqual(got[SAMPLES.index(sample)], "unavailable", sample)


class ResetClass(unittest.TestCase):
    def test_connection_reset_is_unavailable_literally(self):
        for sample in RESET_SAMPLES:
            self.assertEqual(errclass.classify(*sample), "unavailable", sample)


if __name__ == "__main__":
    unittest.main()
