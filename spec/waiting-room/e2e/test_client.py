"""T12.7: the sample client against a scripted server, one case for each rule of the client contract in the README of the plugin.

The client is tools/fake-server/client.py, the one that app teams read. usage: test_client.py
"""
import base64
import json
import pathlib
import random
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[3] / "tools/fake-server"))
import client  # noqa: E402

TICKET, PASS = "X-Waiting-Room-Ticket", "X-Waiting-Room-Pass"


def waiting(after=2.5, ticket=None, position=9, eta=4):
    body = {"status": "waiting", "position": position, "eta_seconds": eta, "retry": {"after_seconds": after}}
    return 200, dict(body, ticket=ticket) if ticket else body, "waiting-room"


def admitted(name="p1"):
    return 200, {"status": "admitted", "pass": name, "pass_expires_in": 600}, "waiting-room"


def error(status, reason, after=1.2, source="waiting-room"):
    return status, {"status": "error", "reason": reason, "retry": {"after_seconds": after}}, source


def bare(status, header=None):
    """An answer of another plugin: no source, and a body that must not be believed."""
    return status, {"message": "no", "retry": {"after_seconds": 0.1}}, None, header


OK = 200, {"from": "backend"}, None


def jwt(user, serial, iss="app"):
    part = base64.urlsafe_b64encode(json.dumps({"iss": iss, "sub": user, "jti": serial}).encode()).decode().rstrip("=")
    return "e30.%s.sig" % part


class Rules(unittest.TestCase):
    def setUp(self):
        case = self
        self.script, self.seen, self.slept, self.events = [], [], [], []

        class Server(BaseHTTPRequestHandler):
            def answer(self):
                size = int(self.headers.get("Content-Length") or 0)
                case.seen.append((self.command, self.path, self.headers.get(TICKET), self.headers.get(PASS),
                                  self.rfile.read(size), self.headers.get("Authorization")))
                status, body, source, header = (tuple(case.script.pop(0)) + (None,))[:4] if case.script else (599, {}, None, None)
                if isinstance(body, dict):
                    body = json.dumps(dict(body, schema_version=1, source=source) if source else body).encode()
                    if source and header is None and "retry" in json.loads(body):
                        header = str(-int(-json.loads(body)["retry"]["after_seconds"] // 1))
                self.send_response(status)
                if header is not None:
                    self.send_header("Retry-After", header)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            do_GET = do_POST = answer

            def log_message(self, *_):
                pass
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Server)
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
        self.dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.dir.cleanup()

    def open(self, token="alice"):
        """The app starts, with what it saved before."""
        return client.Client("http://127.0.0.1:%d" % self.server.server_address[1], token, self.dir.name + "/state.json",
                             sleep=self.slept.append, rng=random.Random(1), on_event=self.events.append)

    def play(self, *answers):
        self.script[:], self.seen[:], self.slept[:], self.events[:] = answers, [], [], []

    def holding(self, ticket=None, pass_token=None, token="alice"):
        c = self.open(token)
        c.ticket, c.pass_token = ticket, pass_token
        c.save()
        return c

    def sent(self):
        return [x[:4] for x in self.seen]

    def done(self):
        self.assertEqual(self.script, [], "answers nobody asked for")

    def test_01_a_new_ticket_replaces_the_old_and_a_pass_ends_the_ticket(self):
        c = self.open()
        self.play(waiting(ticket="t1"), waiting(), waiting(ticket="t2"), waiting(), admitted())
        c.enter()
        self.assertEqual([x[2] for x in self.sent()], [None, "t1", "t1", "t2", "t2"])
        self.assertEqual((c.ticket, c.pass_token), (None, "p1"))
        again = self.open()
        self.assertEqual((again.ticket, again.pass_token), (None, "p1"))
        self.done()

    def test_02_it_waits_exactly_after_seconds(self):
        self.play(waiting(7.8, "t1"), waiting(0.3), admitted())
        self.open().enter()
        self.assertEqual(self.slept, [7.8, 0.3])

    def test_03_after_a_restart_it_asks_at_once_with_what_it_saved(self):
        self.play(waiting(ticket="t1"))
        self.open().look()
        self.play(admitted())
        self.open().enter()
        self.assertEqual((self.sent(), self.slept), ([("GET", "/queue", "t1", None)], []))
        self.play(OK)
        self.assertEqual(self.open().call("GET", "/api").status, 200)
        self.assertEqual(self.sent(), [("GET", "/api", None, "p1")])

    def test_04_an_unknown_eta_is_not_shown_as_a_number(self):
        self.play(waiting(ticket="t1", eta=None), waiting(eta=3), admitted())
        self.open().enter()
        self.assertEqual([e["eta_seconds"] for e in self.events if e["type"] == "waiting"], [None, 3])

    def test_05_a_paused_queue_keeps_its_own_pace(self):
        self.play(*[waiting(8.1, "t1", eta=None)] * 12, admitted())
        self.open().enter()
        self.assertEqual(self.slept, [8.1] * 12)
        self.done()

    def test_06_the_position_shown_is_always_the_one_told(self):
        self.play(waiting(ticket="t1", position=900), waiting(position=20), waiting(position=0, after=190), admitted())
        self.open().enter()
        self.assertEqual([e["position"] for e in self.events if e["type"] == "waiting"], [900, 20, 0])
        self.assertEqual(self.slept[-1], 190)

    def test_07_a_busy_guard_gets_the_same_request_with_the_same_pass(self):
        c = self.holding(pass_token="p1")
        self.play(error(429, "capacity", 1.7, "backend-guard"), error(503, "guard_unavailable", 2.2, "backend-guard"), OK)
        self.assertEqual(c.call("POST", "/api", b'{"a":1}').status, 200)
        self.assertEqual([x[:5] for x in self.seen], [("POST", "/api", None, "p1", b'{"a":1}')] * 3)
        self.assertEqual((self.slept, c.pass_token), ([1.7, 2.2], "p1"))

    def test_08_a_429_without_a_source_follows_the_header_and_keeps_all(self):
        c = self.holding(ticket="t1")
        self.play(bare(429, "3"), bare(429), admitted(), bare(429, "4"), bare(429), OK)
        c.call("GET", "/api")
        self.assertEqual(self.sent(), [("GET", "/queue", "t1", None)] * 3 + [("GET", "/api", None, "p1")] * 3)
        self.assertEqual((self.slept[0], self.slept[2]), (3, 4))
        self.assertTrue(all(5 <= self.slept[i] <= 7 for i in (1, 3)), self.slept)

    def test_08_a_strange_error_keeps_the_ticket_and_the_pass(self):
        c = self.holding(ticket="t1", pass_token=None)
        self.play(bare(502), bare(404, "2"), admitted())
        c.enter()
        self.assertEqual([x[2] for x in self.sent()], ["t1"] * 3)
        self.play(bare(500))
        self.assertEqual((c.call("GET", "/api").status, c.pass_token), (500, "p1"))

    def test_08_a_401_without_a_source_asks_for_a_login_and_keeps_all(self):
        for held in ({"ticket": "t1"}, {"pass_token": "p1"}):
            for answer in (bare(401), error(401, "identity_missing")):
                with self.subTest(held=held, source=answer[2]):
                    c = self.holding(token=jwt("alice", 1), **held)
                    self.play(answer)
                    self.assertRaises(client.LoginRequired, c.call, "GET", "/api")
                    self.assertEqual({k: getattr(c, k) for k in held}, held)
                    c.sign_in(jwt("alice", 2))          # the same user with a new token goes on
                    self.assertEqual({k: getattr(c, k) for k in held}, held)
                    self.play(OK if "pass_token" in held else admitted(), OK)
                    self.assertEqual(c.call("GET", "/api").status, 200)
                    self.assertEqual(self.seen[0][5], "Bearer " + jwt("alice", 2))
                    self.assertEqual([x for x in self.sent() if x[0] == "POST"], [])

    def test_08_a_new_token_of_the_same_user_after_a_restart(self):
        self.holding(ticket="t1", token=jwt("alice", 1))
        self.assertEqual(self.open(jwt("alice", 2)).ticket, "t1")
        self.assertIsNone(self.open(jwt("bob", 2)).ticket)
        self.holding(ticket="t1", token=jwt(123, 1))
        self.assertEqual(self.open(jwt(123.0, 2)).ticket, "t1", "one number, written in two ways")

    def test_11_the_same_name_at_another_issuer_or_of_another_type_is_another_user(self):
        for other in (jwt("123", 1, iss="web"), jwt(123, 1), "123"):
            self.holding(ticket="t1", token=jwt("123", 1))
            self.assertIsNone(self.open(other).ticket, other)

    def test_09_the_header_is_enough_for_a_client_that_cannot_read_the_body(self):
        c = self.holding(ticket="t1")
        self.play((503, b"<html>", None, "2"), (503, b"", None, "8"), admitted())
        c.enter()
        self.assertEqual((self.slept, [x[2] for x in self.sent()]), ([2, 8], ["t1"] * 3))

    # Rule 10 is about browsers: smoke.py cors.

    def test_11_another_account_or_a_logout_ends_both(self):
        for leave in (lambda c: c.sign_in("bob"), lambda c: c.sign_out()):
            c = self.holding(ticket="t1", pass_token="p1")
            leave(c)
            self.assertEqual((c.ticket, c.pass_token), (None, None))
            for who in ("alice", "bob"):
                again = self.open(who)
                self.assertEqual((again.ticket, again.pass_token), (None, None), who)

    def test_12_a_403_of_the_queue_drops_the_pass_waits_and_then_takes_a_number(self):
        for reason in ("pass_missing", "pass_expired", "pass_invalid"):
            with self.subTest(reason=reason):
                c, order = self.holding(pass_token="old"), []
                c.sleep = lambda s: order.append((s, len(self.seen), c.pass_token))
                self.play(error(403, reason, 1.3), admitted("new"), OK)
                self.assertEqual(c.call("GET", "/api").status, 200)
                self.assertEqual(self.sent(), [("GET", "/api", None, "old"), ("POST", "/queue", None, None), ("GET", "/api", None, "new")])
                self.assertEqual(order, [(1.3, 1, None)])


if __name__ == "__main__":
    unittest.main()
