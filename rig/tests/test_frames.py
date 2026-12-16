import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "lib"))
sys.path.insert(0, HERE)

import fixture_builder as fb  # noqa: E402
import frames  # noqa: E402


class RealK6Output(unittest.TestCase):
    """fixtures/k6-sample.log is verbatim k6 0.54 output from a rig run."""

    def setUp(self):
        self.parsed = frames.parse_file(os.path.join(HERE, "fixtures", "k6-sample.log"))

    def test_parses_logfmt_wrapped_frames(self):
        self.assertEqual(self.parsed["errors"], [])
        self.assertEqual(len(self.parsed["attempts"]), 22)
        self.assertEqual(len(self.parsed["flows"]), 18)

    def test_attempt_fields_and_nesting(self):
        a = self.parsed["attempts"][0]
        self.assertEqual(set(a), set(frames.ATTEMPT_FIELDS))
        self.assertIn(a["classification"], ("admitted", "queued"))
        self.assertGreaterEqual(a["received_at_unix_ms"], a["sent_at_unix_ms"])
        admitted = [x for x in self.parsed["attempts"] if x["classification"] == "admitted"]
        self.assertTrue(admitted)
        self.assertEqual(admitted[0]["admission_contract"]["success"], True)

    def test_flow_nested_correctness(self):
        f = self.parsed["flows"][0]
        self.assertEqual(set(f["correctness"]), set(frames.NESTED["F"]["correctness"]))
        self.assertEqual(f["position_regressions"], 0)

    def test_accounting(self):
        acc = self.parsed["accounting"]
        self.assertEqual(acc["started"], acc["terminal"])


class MultiPart(unittest.TestCase):
    def row(self):
        return fb.attempt("flow-x", 1, "/rig/q1", 10, 20, 429, "queued", 4)

    def test_interleaved_parts_reassemble(self):
        a = frames.encode_frame("A", self.row(), chunk_chars=50)
        b = frames.encode_frame("F", fb.flow("flow-y", "/rig/q2"), chunk_chars=50)
        self.assertGreater(len(a), 3)
        mixed = []
        for i in range(max(len(a), len(b))):
            mixed += a[i:i + 1] + b[i:i + 1]
        res = frames.parse_lines(reversed(mixed))  # order of parts must not matter
        self.assertEqual(res["errors"], [])
        self.assertEqual(res["attempts"][0]["position"], 4)
        self.assertEqual(res["flows"][0]["flow_id"], "flow-y")

    def test_digest_mismatch_is_an_error(self):
        line = frames.encode_frame("A", self.row())[0]
        bad = line.replace(" 1/1 ", " 1/1 ").rsplit(" ", 2)
        # flip one character of the payload chunk
        chunk = bad[1]
        bad[1] = ("A" if chunk[0] != "A" else "B") + chunk[1:]
        res = frames.parse_lines([" ".join(bad)])
        self.assertEqual(res["attempts"], [])
        self.assertEqual(len(res["errors"]), 1)

    def test_incomplete_frame_is_an_error(self):
        lines = frames.encode_frame("A", self.row(), chunk_chars=50)
        res = frames.parse_lines(lines[:-1])
        self.assertEqual(res["attempts"], [])
        self.assertIn("incomplete", res["errors"][0])

    def test_duplicate_part_is_an_error(self):
        lines = frames.encode_frame("A", self.row(), chunk_chars=50)
        res = frames.parse_lines([lines[0]] + lines)
        self.assertEqual(len(res["attempts"]), 1)
        self.assertIn("duplicate", res["errors"][0])


if __name__ == "__main__":
    unittest.main()
