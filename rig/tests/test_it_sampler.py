"""Offline tests for the integration sampler (rig/integration/lib/sampler.py)."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "integration", "lib"))

import sampler  # noqa: E402


class FakeConn:
    def __init__(self, reply):
        self.reply = reply

    def calls(self, cmds):
        return [self.reply] * len(cmds)


class ExactSample(unittest.TestCase):
    def test_time_and_scores_stay_strings(self):
        # finding 10: no float between Redis and the verifier
        reply = ["1796860256", "52", ["l:a", "1796860286.8524120331"],
                 ["q:b", "1796860855817573", "q:c", "9007199254740993"]]
        s = sampler.Sampler(["10.0.0.1"], "pw")
        s.conn = lambda host: FakeConn(reply)
        row = s.sample({"slot": 1, "leases": "k1", "queue": "k2"})
        self.assertTrue(row["ok"])
        self.assertEqual(row["t"], "1796860256.000052")
        self.assertEqual(row["l"], [["l:a", "1796860286.8524120331"]])
        self.assertEqual(row["q"], [["q:b", "1796860855817573"], ["q:c", "9007199254740993"]])


if __name__ == "__main__":
    unittest.main()
