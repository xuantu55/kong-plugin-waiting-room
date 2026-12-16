"""Backend in-flight accounting around the response write.

Kong releases the lease once it has the response and may admit the next request at once,
while the old backend thread is still inside the write: that produced a false 1 ms
over-limit (seen in a Kubernetes kill run, /rig/q5 max_active 4 > 3). A request whose
write began within WRITE_GRACE_S is not counted against a new one; a longer stall is.
"""
import http.client
import os
import sys
import threading
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "lib"))
os.environ.setdefault("BACKEND_LATENCY_MS", "0")
import backend  # noqa: E402


class EffectiveActiveTest(unittest.TestCase):
    def setUp(self):
        self._grace, self._lat = backend.WRITE_GRACE_S, backend.LATENCY_S
        backend.WRITE_GRACE_S, backend.LATENCY_S = 0.05, 0.3

    def tearDown(self):
        backend.WRITE_GRACE_S, backend.LATENCY_S = self._grace, self._lat

    def test_written_but_not_cleaned_up_is_not_counted_at_admission(self):
        st = {"active": 4, "writing": {}, "written": 1}
        self.assertEqual(backend.effective_active(st, 100.0), 3)

    def test_fast_backend_gets_no_grace(self):
        backend.LATENCY_S = 0.01
        self.assertEqual(backend.effective_active(self.st(4, [99.99]), 100.0), 4)
        self.assertEqual(backend.peak_overlap(backend.served_interval(0.0, 1.0, 1.001), [(1.0008, 1.3)]), 2)

    def test_write_done_then_descheduled_is_not_a_stall(self):
        # A wrote in 1 ms (done at 1.001) and sits before cleanup; B ends 80 ms later.
        a = backend.served_interval(0.0, 1.0, 1.001)
        self.assertEqual(backend.peak_overlap((1.0008, 1.08), [a]), 1)

    def st(self, active, writing):
        return {"active": active, "writing": dict(enumerate(writing))}

    def test_recent_write_is_not_counted(self):
        self.assertEqual(backend.effective_active(self.st(4, [99.99]), 100.0), 3)

    def test_stalled_write_still_counts(self):
        g = backend.WRITE_GRACE_S
        self.assertEqual(backend.effective_active(self.st(4, [100.0 - g - 0.01]), 100.0), 4)

    def test_quick_write_does_not_overlap_the_next_admission(self):
        a = backend.served_interval(0.0, 1.0, 1.001)       # write took 1 ms
        c = (1.0008, 1.3)                                    # admitted after Kong got A
        self.assertEqual(backend.peak_overlap(c, [a]), 1)
        self.assertEqual(backend.peak_overlap(a, [c]), 1)

    def test_stalled_write_overlaps_the_next_admission(self):
        a = backend.served_interval(0.0, 1.0, 1.3)          # write stalled 300 ms
        b = (1.02, 1.12)
        self.assertEqual(backend.peak_overlap(a, [b]), 2)

    def test_no_write_counts_everything(self):
        self.assertEqual(backend.effective_active(self.st(4, []), 100.0), 4)


class BackendRequestTest(unittest.TestCase):
    def test_request_marks_its_write_and_clears_it(self):
        seen = []
        orig = backend.Handler._json

        def spy(handler, status, payload):
            if status == 200 and isinstance(payload, dict) and payload.get("success"):
                st = backend.route_state(backend.route_of(handler.path))
                seen.append((st["active"], len(st["writing"])))
            return orig(handler, status, payload)

        backend.Handler._json = spy
        srv = backend.Server(("127.0.0.1", 0), backend.Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            c = http.client.HTTPConnection("127.0.0.1", srv.server_address[1], timeout=5)
            c.request("GET", "/rig/q9", headers={"X-Client-ID": "c1"})
            self.assertEqual(c.getresponse().status, 200)
        finally:
            srv.shutdown()
            backend.Handler._json = orig
        st = backend.route_state("/rig/q9")
        self.assertEqual(seen, [(1, 1)])          # still active, but marked as writing
        self.assertEqual((st["active"], st["writing"], st["written"], st["max_active"]), (0, {}, 0, 1))


class StalledWriteTest(unittest.TestCase):
    """A stalls 300 ms in its write; B starts 20 ms into the stall and is served meanwhile."""

    def setUp(self):
        self._grace, self._lat = backend.WRITE_GRACE_S, backend.LATENCY_S
        backend.WRITE_GRACE_S, backend.LATENCY_S = 0.05, 0.2

    def tearDown(self):
        backend.WRITE_GRACE_S, backend.LATENCY_S = self._grace, self._lat

    def test_overlap_during_a_stalled_write_is_reported(self):
        import time
        route = "/rig/stall"
        a_writing = threading.Event()
        orig = backend.Handler._json

        def spy(handler, status, payload):
            if handler.headers.get("X-Client-ID") == "a" and status == 200:
                a_writing.set()
                time.sleep(0.3)
            return orig(handler, status, payload)

        backend.Handler._json = spy
        srv = backend.Server(("127.0.0.1", 0), backend.Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        port = srv.server_address[1]

        def get(cid):
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c.request("GET", route, headers={"X-Client-ID": cid})
            c.getresponse().read()

        try:
            ta = threading.Thread(target=get, args=("a",))
            ta.start()
            self.assertTrue(a_writing.wait(2))
            time.sleep(0.02)
            get("b")
            ta.join(3)
        finally:
            srv.shutdown()
            backend.Handler._json = orig
        self.assertEqual(backend.route_state(route)["max_active"], 2)


if __name__ == "__main__":
    unittest.main()
