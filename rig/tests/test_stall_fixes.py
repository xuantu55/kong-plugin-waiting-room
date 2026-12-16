import os
import re
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
RIG = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(RIG, "lib"))

import rigconf  # noqa: E402


class KongListen(unittest.TestCase):
    def test_proxy_listen_uses_reuseport(self):
        p = rigconf.load_params({}, repo_root="/repo")
        c = rigconf.compose(p, "wr-rig-x", "/run", "/rig", "pw")
        listen = c["services"]["kong"]["environment"]["KONG_PROXY_LISTEN"]
        self.assertEqual(listen, "0.0.0.0:8000 reuseport")


class K6Retry(unittest.TestCase):
    """Static checks of the k6 script (k6 itself is not run by the unit tests)."""

    def setUp(self):
        with open(os.path.join(RIG, "k6", "multi-queue-failover.js")) as fh:
            self.src = fh.read()

    def test_one_retry_of_a_poll_with_the_same_token(self):
        self.assertEqual(self.src.count("sendPoll()"), 2)       # first send + one retry
        m = re.search(r"let response = sendPoll\(\);(.*?)const status = ", self.src, re.S)
        self.assertIsNotNone(m)
        block = m.group(1)
        self.assertIn("=== 0", block)                            # only on a transport error
        self.assertIn("sentTokenPresent", block)                 # only a poll, same headers
        self.assertNotIn("while", block)                         # not a loop: one retry
        self.assertIn("transportRetry.add(1, tags)", block)      # counted

    def test_the_failed_try_gets_its_own_frame_and_request_count(self):
        # k6 counts the failed try in requests and http_req_failed, so it needs
        # an attempt frame of its own, sent at the first send time, before the
        # retry's attempt number and send time are taken.
        m = re.search(r"let response = sendPoll\(\);(.*?)response = sendPoll\(\);",
                      self.src, re.S)
        block = m.group(1)
        self.assertIn("recordStatus(0, tags);", block)
        frame = block.index("appendTimeline(state, sentAtMs, 0, {")
        self.assertIn("classification: 'transport_retried'", block[frame:])
        self.assertLess(frame, block.index("state.attempts += 1;"))
        self.assertLess(frame, block.index("sentAtMs = Date.now();"))

    def test_retries_are_reported_as_info_in_the_accounting(self):
        self.assertIn("wr_mq_failover_transport_retry_total", self.src)
        self.assertIn("transport_retries: metricCount(", self.src)
        # info only: no threshold on the retry counter
        self.assertNotRegex(self.src, r"wr_mq_failover_transport_retry_total'\s*\]\s*:")
        thresholds = re.search(r"thresholds: \{(.*?)\n  \},", self.src, re.S).group(1)
        self.assertNotIn("transport_retry", thresholds)


if __name__ == "__main__":
    unittest.main()
