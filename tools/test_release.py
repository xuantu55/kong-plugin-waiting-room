"""luarocks-upload.sh against a server of its own, over HTTPS, and the tags that release-check.sh refuses. Needs curl, jq, openssl and docker."""
import http.server
import json
import os
import pathlib
import ssl
import subprocess
import tempfile
import threading

TOOLS = pathlib.Path(__file__).resolve().parent
KEY, NAME = "k" * 20 + "7" * 20, "kong-plugin-waiting-room-9.8.7rc6-5"
got, state = [], {"version": None, "errors": None, "published": b"the rockspec"}
bad = []


class Rocks(http.server.BaseHTTPRequestHandler):
    def answer(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        got.append((self.command, self.path, body))
        if self.path == "/manifests/xuantu55/%s.rockspec" % NAME and state["published"]:
            out = state["published"]
        elif state["errors"]:
            out = {"errors": state["errors"]}
        elif self.path.endswith("/upload"):
            out = {"version": {"id": 42}, "module_url": "x"}
        elif "check_rockspec" in self.path:
            out = {"version": {"id": 41}} if state["version"] else {}
        else:
            out = {"rock": {}}
        out = out if isinstance(out, bytes) else json.dumps(out).encode()
        self.send_response(404 if self.path.startswith("/manifests/") and not state["published"] else 200)
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)
    do_GET = do_POST = answer

    def log_message(self, *_):
        pass


def want(name, is_, should):
    print(("ok   " if is_ == should else "FAIL ") + name, flush=True)
    if is_ != should:
        bad.append("%s: got %r, want %r" % (name, is_, should))


with tempfile.TemporaryDirectory() as d:
    d = pathlib.Path(d)
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                    "-keyout", d / "key", "-out", d / "cert"], check=True, capture_output=True)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Rocks)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(d / "cert", d / "key")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    server.handle_error = lambda *_: None      # a client that hangs up at the certificate
    threading.Thread(target=server.serve_forever, daemon=True).start()
    spec, rock = d / (NAME + ".rockspec"), d / (NAME + ".src.rock")
    spec.write_text("the rockspec"), rock.write_bytes(b"PK\0\r\n the rock")
    # A curl in front of the real one that writes down its arguments.
    real = subprocess.run(["sh", "-c", "command -v curl"], capture_output=True, text=True, check=True).stdout.strip()
    (d / "bin").mkdir()
    (d / "bin/curl").write_text('#!/bin/sh\nprintf "%%s\\n" "$*" >> "%s/args"\nexec "%s" "$@"\n' % (d, real))
    (d / "bin/curl").chmod(0o755)

    def upload(key=KEY, trust=True, rock=rock, scheme="https"):
        got.clear()
        (d / "args").write_text("")
        env = {**os.environ, "PATH": "%s:%s" % (d / "bin", os.environ["PATH"]), "LUAROCKS_API_KEY": key, "LUAROCKS_SERVER": "%s://localhost:%d" % (scheme, server.server_port)}
        env.pop("CURL_CA_BUNDLE", None)
        if trust:
            env["CURL_CA_BUNDLE"] = str(d / "cert")
        r = subprocess.run(["bash", TOOLS / "luarocks-upload.sh", spec, rock], capture_output=True, text=True, env=env)
        want("the key is not in the output or the arguments", KEY in r.stdout + r.stderr + (d / "args").read_text(), False)
        return r.returncode

    api = "/api/1/%s/" % KEY
    want("a new version: exit code", upload(), 0)
    want("a new version: the calls", [(m, p) for m, p, _ in got],
         [("GET", api + "check_rockspec?package=kong-plugin-waiting-room&version=9.8.7rc6-5"), ("POST", api + "upload"), ("POST", api + "upload_rock/42")])
    want("a new version: the files", [f in body and n in body for (_, _, body), f, n in zip(got[1:], (spec.read_bytes(), rock.read_bytes()), (b'name="rockspec_file"', b'name="rock_file"'))], [True, True])
    want("a server that nobody vouches for: exit code", upload(trust=False), 1)
    want("a server that nobody vouches for: it gets nothing", got, [])
    want("plain HTTP: exit code", upload(scheme="http"), 1)
    want("plain HTTP: it gets nothing", got, [])
    state["version"] = True
    want("a rockspec that is there: exit code", upload(), 0)
    want("a rockspec that is there: only the rock goes out", [p for _, p, _ in got], [got[0][1], "/manifests/xuantu55/%s.rockspec" % NAME, api + "upload_rock/41"])
    for name, text in (("another rockspec", b"the rockspec of before"), ("a rockspec that cannot be read", None)):
        state["published"] = text
        want(name + " is there: exit code", upload(), 1)
        want(name + " is there: nothing goes out", [p for m, p, _ in got if m == "POST"], [])
    state.update(version=None, errors=["Invalid key"])
    want("a refused key: exit code", upload(), 1)
    want("a refused key: one call", len(got), 1)
    state["errors"] = None
    want("no key: exit code", upload(key=""), 1)
    want("a key that could change the address: exit code", upload(key='a"/x'), 1)
    want("the rock of another version: exit code", upload(rock=d / "kong-plugin-waiting-room-9.8.6-1.src.rock"), 1)

    # The same check on a tree of its own, so that this file does not change with the version.
    (d / "t/tools").mkdir(parents=True)
    (d / "t/tools/release-check.sh").write_text((TOOLS / "release-check.sh").read_text())
    URL = "git+https://github.com/xuantu55/kong-plugin-waiting-room.git"
    SPEC, LOG = 'package = "kong-plugin-waiting-room"\nversion = "9.8.7rc6-1"\nsource = {\n  url = "%s",\n  tag = "v9.8.7-rc.6",\n}\n' % URL, "## [9.8.7-rc.6] - 2026-12-29\n"

    def check(tag="v9.8.7-rc.6", spec=SPEC, log=LOG, name="kong-plugin-waiting-room-9.8.7rc6-1.rockspec", more=()):
        for f in (d / "t").glob("*.*"):
            f.unlink()
        for f in (name, *more):
            (d / "t" / f).write_text(spec)
        (d / "t/CHANGELOG.md").write_text(log)
        return subprocess.run(["sh", d / "t/tools/release-check.sh", tag], capture_output=True).returncode

    want("tag: good", check(), 0)
    want("tag: a release", check("v9.8.7", SPEC.replace("rc6", "").replace("-rc.6", ""), LOG.replace("-rc.6", ""), "kong-plugin-waiting-room-9.8.7-1.rockspec"), 0)
    for tag in ("v9.8.7rc6", "9.8.7-rc.6", "v9.8.7", "v9.8.7-rc.7", "v9.8.7-rc.6\nv9.8.7-rc.6", ""):
        want("tag: %r is refused" % tag, check(tag), 1)
    want("tag: the right one only in a comment", check(spec=SPEC.replace('  tag = "v9.8.7-rc.6"', '  -- tag = "v9.8.7-rc.6",\n  tag = "v9.8.7-rc.5"')), 1)
    want("tag: another version inside", check(spec=SPEC.replace("rc6-1", "rc5-1")), 1)
    for name, more in (("source", 'source = {\n  url = "%s",\n  branch = "main",\n}\n' % URL), ("version", 'version = "9.8.7rc7-1"\n'), ("package", 'package = "x"\n')):
        want("tag: a second %s after the right one" % name, check(spec=SPEC + more), 1)
    want("tag: a branch besides the tag", check(spec=SPEC.replace("  tag", '  branch = "main",\n  tag')), 1)
    want("tag: the code of another repository", check(spec=SPEC.replace("xuantu55", "someone")), 1)
    want("tag: two rockspecs", check(more=("kong-plugin-waiting-room-1.0.0-1.rockspec",)), 1)
    want("tag: no date in the changelog", check(log="## [9.8.7-rc.6] - unreleased\n"), 1)

print("\n".join(bad))
raise SystemExit(bool(bad))
