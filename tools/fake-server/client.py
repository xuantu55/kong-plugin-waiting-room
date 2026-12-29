#!/usr/bin/env python3
"""A sample client that follows the client contract in the README of the plugin."""
import argparse
import base64
import hashlib
import http.client
import json
import os
import random
import tempfile
import time
import urllib.parse

MAX_STRANGE = 5     # the same dead end this many times in a row is reported instead of repeated


class LoginRequired(Exception):
    pass


class GaveUp(Exception):
    pass


def user_of(token):
    """Who the token is for: `iss` and `sub` of a JWT, so that a renewed token is still the same user; else the token itself."""
    try:
        part = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
        sub = claims["sub"]
        if isinstance(sub, float) and sub.is_integer():
            sub = int(sub)      # 1.0 is the same user as 1, as in the plugin
        return json.dumps([claims.get("iss"), sub])     # as JSON 1 and "1" stay two users
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return token


class Response:
    def __init__(self, status, headers, raw):
        self.status, self.headers = status, headers
        try:
            self.body = json.loads(raw)
        except ValueError:
            self.body = None
        fields = self.body if isinstance(self.body, dict) else {}
        self.source, self.reason = fields.get("source"), fields.get("reason")
        # What the plugin says, by status and reason together. Anything else drops nothing.
        self.says = (status, self.reason) if self.source == "waiting-room" else None


class Client:
    """`token` is the user's login token. Ticket and pass survive a restart in `state_path`."""

    def __init__(self, base_url, token, state_path, sleep=time.sleep, rng=None, on_event=None):
        self.url, self.path = urllib.parse.urlsplit(base_url), state_path
        self.sleep, self.rng, self.on_event = sleep, rng or random.Random(), on_event or (lambda event: None)
        self.strange, self.replaced = 0, False
        self.owner = self.ticket = self.pass_token = None
        try:
            with open(state_path) as f:
                saved = json.load(f)
            self.owner, self.ticket, self.pass_token = saved["owner"], saved["ticket"], saved["pass"]
        except (OSError, ValueError, KeyError, TypeError):
            pass
        self.sign_in(token)

    def sign_in(self, token):
        """Rules 8 and 11: a new token of the same user keeps ticket and pass, another user must not inherit them."""
        owner = hashlib.sha256(user_of(token).encode()).hexdigest()
        self.token = token
        if owner != self.owner:
            self.ticket = self.pass_token = None
            self.owner = owner
            self.save()

    def sign_out(self):
        self.token = self.owner = self.ticket = self.pass_token = None
        self.save()

    def save(self):
        folder = os.path.dirname(os.path.abspath(self.path))
        fd, name = tempfile.mkstemp(dir=folder)     # readable by this user only
        with os.fdopen(fd, "w") as f:
            json.dump({"owner": self.owner, "ticket": self.ticket, "pass": self.pass_token}, f)
        os.replace(name, self.path)

    def keep(self, body):
        """Rule 1: a new ticket replaces the old one, a pass replaces the ticket."""
        if body.get("ticket"):
            self.ticket = body["ticket"]
        if body.get("pass"):
            self.pass_token, self.ticket = body["pass"], None
        self.save()

    def send(self, method, path, headers=None, body=None):
        kind = http.client.HTTPSConnection if self.url.scheme == "https" else http.client.HTTPConnection
        conn = kind(self.url.netloc, timeout=30)
        try:
            conn.request(method, path, body=body, headers=dict(headers or {}, Authorization="Bearer " + self.token))
            r = conn.getresponse()
            return Response(r.status, r.headers, r.read())
        finally:
            conn.close()

    def wait_of(self, r):
        """Rule 2: the exact delay. Rule 8, for an answer without `source`: the header, else 5-7 seconds."""
        try:
            if r.source:
                return float(r.body["retry"]["after_seconds"])
        except (KeyError, TypeError, ValueError):
            pass
        try:
            return float(r.headers.get("Retry-After"))
        except (TypeError, ValueError):
            return 5 + self.rng.uniform(0, 2)

    def look(self):
        """Ask once. Seconds to wait before the next look, or None when the pass is in hand."""
        try:
            if self.ticket:
                r = self.send("GET", "/queue", {"X-Waiting-Room-Ticket": self.ticket})
            else:
                r = self.send("POST", "/queue")
        except (OSError, http.client.HTTPException):
            r = Response(0, {}, b"")
        if r.source == "waiting-room" and r.status == 200:
            self.strange = 0
            self.keep(r.body)
            if self.pass_token:
                self.replaced = False
                self.on_event({"type": "admitted", "pass_expires_in": r.body["pass_expires_in"]})
                return None
            self.on_event({"type": "waiting", "position": r.body["position"], "eta_seconds": r.body["eta_seconds"]})
        elif r.status == 401:       # of the queue or of the login plugin in front of it
            raise LoginRequired
        elif r.says in ((400, "ticket_invalid"), (410, "ticket_expired")):
            if r.reason == "ticket_invalid":
                if self.replaced:
                    raise GaveUp("a fresh ticket was refused as well")
                self.replaced = True
            self.ticket = None
            self.save()
            self.on_event({"type": r.reason})
        elif r.status == 429 or r.says in ((503, "queue_full"), (503, "unavailable")):
            self.strange = 0
            self.on_event({"type": r.reason or "rate_limited"})
        else:       # rule 8: anything unknown keeps the ticket
            self.strange += 1
            self.on_event({"type": "strange_error", "status": r.status})
            if self.strange >= MAX_STRANGE:
                self.strange = 0
                raise GaveUp("the queue keeps answering with HTTP %d" % r.status)
        return self.wait_of(r)

    def enter(self):
        while not self.pass_token:
            seconds = self.look()
            if seconds is not None:
                self.sleep(seconds)

    def call(self, method, path, body=None):
        """Call a protected API, going through the queue when needed. Network errors are the caller's to handle:
        the request may have reached the backend."""
        refused = 0
        while True:
            self.enter()
            r = self.send(method, path, {"X-Waiting-Room-Pass": self.pass_token}, body)
            if r.status == 429 or (r.status, r.source) == (503, "backend-guard"):  # rules 7 and 8: same request, same pass
                self.on_event({"type": r.reason or "rate_limited"})
            elif r.status == 401:
                raise LoginRequired
            elif r.says in ((403, "pass_missing"), (403, "pass_expired"), (403, "pass_invalid")):
                self.pass_token = None
                self.save()
                self.on_event({"type": r.reason})
                refused += 1
                if refused >= MAX_STRANGE:
                    raise GaveUp("every new pass is refused: %s" % r.reason)
            else:
                return r
            self.sleep(self.wait_of(r))


def main():
    p = argparse.ArgumentParser(description="Go through the queue and call one protected API.")
    p.add_argument("--base", default="http://127.0.0.1:8080")
    p.add_argument("--user", default="alice", help="login token: any text, or a JWT")
    p.add_argument("--state", default=os.path.join(tempfile.gettempdir(), "waiting-room-client.json"))
    p.add_argument("path", nargs="?", default="/api/orders")
    args = p.parse_args()
    c = Client(args.base, args.user, args.state, on_event=lambda event: print(json.dumps(event), flush=True))
    try:
        r = c.call("GET", args.path)
    except LoginRequired:
        p.exit(1, "Sign in again.\n")
    except (GaveUp, OSError) as wrong:
        p.exit(1, "%s\n" % wrong)
    except KeyboardInterrupt:
        p.exit(130)
    print(r.status, json.dumps(r.body))


if __name__ == "__main__":
    main()
