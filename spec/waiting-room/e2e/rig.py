"""Docker rig: Kong nodes with the plugin, a fake backend, a real Redis of each kind. Everything is removed at the end.

Images: KONG_IMAGE (kong:3.9.1) and redis:$WR_REDIS (7.2; valkey9 is Valkey 9). The rig works on a copy of the source, made when it starts:
Docker on a Mac may show the old text of a file written a moment ago.
"""
import base64
import hashlib
import hmac
import http.client
import json
import os
import pathlib
import random
import secrets
import shutil
import socket
import subprocess
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "tools/fake-server"))
import client  # noqa: E402  (the sample client that app teams read)

KONG, REDIS = os.environ.get("KONG_IMAGE", "kong:3.9.1"), ("redis:" + os.environ.get("WR_REDIS", "7.2")).replace("redis:valkey", "valkey/valkey:")
GUARD = "release/backend-guard-0.1.2"
INSTALLED = bool(os.environ.get("WR_INSTALLED"))  # the plugins are in the image, as rocks: Kong sees no source (test_rock.py)
PORTS = iter(random.sample(range(20000, 32000), 12000))     # below those that Linux and macOS give to connections that go out
PASSWORD_REF, KEY_REF = "{vault://env/wr-redis-password}", "{vault://env/wr-key}"


def sh(*a, check=True, **k):
    r = subprocess.run(a, capture_output=True, text=True, **k)
    if check and r.returncode:
        raise RuntimeError("%s: %s%s" % (a, r.stdout, r.stderr))
    return r.stdout.strip()


def until(what, fn, timeout=30, every=0.1):
    """what: a text, or a function that gives one when the time is over."""
    end = time.time() + timeout
    while True:
        got = fn()
        if got:
            return got
        if time.time() > end:
            raise RuntimeError("not in %s s: %s" % (timeout, what() if callable(what) else what))
        time.sleep(every)


def free_port():
    """A UDP socket on a port where no program of this machine listens with TCP. As long as it is open, no other rig takes that port for a
    container, also while ours is stopped. Docker would pick a port without a look at a Mac, where it runs in a machine of its own. When a
    program of the Mac holds that port, it answers in the place of Kong."""
    for p in PORTS:
        mine = socket.socket(type=socket.SOCK_DGRAM)
        with socket.socket() as tcp:
            try:
                mine.bind(("127.0.0.1", p))
                tcp.bind(("127.0.0.1", p))
                return mine
            except OSError:
                mine.close()
    raise RuntimeError("no free port")


def claims(token):
    """What a ticket or a pass says, without a check."""
    part = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))


def eq(got, want, what):
    if got != want:
        raise AssertionError("%s: got %r, want %r" % (what, got, want))


def jwt(key, secret, **claims):
    def part(b):
        return base64.urlsafe_b64encode(b).decode().rstrip("=")
    text = part(b'{"alg":"HS256","typ":"JWT"}') + "." + part(json.dumps(dict(claims, iss=key)).encode())
    return text + "." + part(hmac.new(secret.encode(), text.encode(), hashlib.sha256).digest())


class Answer:
    def __init__(self, status, headers, raw):
        self.status, self.headers, self.raw = status, headers, raw
        try:
            self.body = json.loads(raw)
        except ValueError:
            self.body = {}


class Rig:
    def __init__(self, subnet=None, tls=None):
        """subnet: with one of its own, a container may come back with the address that it had.
        tls: every Redis and Sentinel speaks only TLS, with a certificate for this name from a CA of its own (/rig/ca.crt)."""
        self.tls = tls
        self.subnet = ["--subnet", subnet] if subnet else []
        self.id = "wre" + secrets.token_hex(4)
        self.dir = pathlib.Path.home() / ".cache/waiting-room-rig" / self.id
        self.ports, self.held, self.nodes = {}, [], []
        # Known words, so that a case can look for them in the logs.
        self.key, self.password, self.login = ("key-" + secrets.token_hex(20), "redis-" + secrets.token_hex(10), "login-" + secrets.token_hex(16))

    def __enter__(self):
        (self.dir / "src").mkdir(parents=True)
        for part in ("spec",) if INSTALLED else ("kong", "spec"):
            shutil.copytree(ROOT / part, self.dir / "src" / part)
        sh("docker", "network", "create", *self.subnet, self.id)
        try:
            if self.tls:
                self.certificates()
            self.run("backend", KONG, "/usr/local/openresty/nginx/sbin/nginx", "-p", "/tmp", "-c", "/w/spec/waiting-room/e2e/backend.conf", "-g", "daemon off;")
        except Exception:
            self.__exit__(True)
            raise
        return self

    def __exit__(self, kind, *_):
        if kind is not None:
            for name in self.nodes:
                (self.dir / (name + ".log")).write_text(self.logs(name))
        ids = sh("docker", "ps", "-aq", "--filter", "label=wr=" + self.id).split()
        if ids:
            sh("docker", "rm", "-fv", *ids, check=False)
        sh("docker", "network", "rm", self.id, check=False)
        for mine in self.held:
            mine.close()
        shutil.rmtree(self.dir / "src")
        if kind is None:
            shutil.rmtree(self.dir)
        else:
            print("logs kept in", self.dir, file=sys.stderr)

    def run(self, name, image, *cmd, env=None, ports=(), user=None):
        # --dns: Kong asks for an SRV record of "redis" first, and Docker sends that on to the DNS of the machine. When that one took
        # 4 s to say no, each call to Redis was over its limit of 1.5 s. With an address where nobody listens the no comes at once.
        a = ["docker", "run", "-d", "--label", "wr=" + self.id, "--dns", "127.0.0.1", "--network", self.id, "--name", self.id + "-" + name,
             "--network-alias", name, "--ulimit", "nofile=65535:65535", "-v", "%s:/w:ro" % (self.dir / "src"), "-v", "%s:/rig:ro" % self.dir]
        if user:
            a += ["--user", user]
        for k, v in (env or {}).items():
            a += ["-e", "%s=%s" % (k, v)]
        for p in ports:
            mine = free_port()      # nodes start side by side
            self.held.append(mine)
            self.ports[name, p] = mine.getsockname()[1]         # it stays the same when the container starts again
            a += ["-p", "127.0.0.1:%d:%d" % (self.ports[name, p], p)]
        sh(*a, image, *cmd)

    def exec(self, name, *cmd, check=True):
        return sh("docker", "exec", self.id + "-" + name, *cmd, check=check)

    # For the load tests, which also run in Kubernetes (load/kube.py): a clock, and the seconds that the start of a crowd takes more there.
    lead = 0

    def now(self):
        return time.time()

    def put(self, file, text):
        """A file for the containers, as /rig/<file>, all of it at once."""
        new = self.dir / "new"
        new.write_text(text)
        new.rename(self.dir / file)

    def job(self, name, i, *cmd):
        """A long command in a container; what it says goes to the files out-<i> and err-<i> here."""
        with open(self.dir / ("out-%d" % i), "w") as out, open(self.dir / ("err-%d" % i), "w") as err:
            return subprocess.Popen(["docker", "exec", self.id + "-" + name, *cmd], stdout=out, stderr=err)

    def running(self, name):
        return sh("docker", "inspect", "-f", "{{.State.Running}}", self.id + "-" + name) == "true"

    def pause(self, name):
        sh("docker", "pause", self.id + "-" + name)

    def unpause(self, name):
        sh("docker", "unpause", self.id + "-" + name)

    def kill(self, name, for_good=False):
        """for_good: it does not come back. Nothing else to do here; elsewhere (load/kube.py) it matters."""
        sh("docker", "kill", self.id + "-" + name)

    def start(self, name):
        sh("docker", "start", self.id + "-" + name)

    def quit(self, name):
        """Takes a Kong away after its last request."""
        sh("docker", "stop", "-t", "15", "-s", "QUIT", self.id + "-" + name)
        self.nodes.remove(name)

    def ip(self, name):
        return sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", self.id + "-" + name)

    def certificates(self):
        """In /rig, all for one key, redis.key: good.crt; name.crt, for another name; ca.crt is the CA of both; stranger.crt, from a CA that nobody trusts."""
        def openssl(*a):
            sh("openssl", *a, cwd=self.dir)
        openssl("genrsa", "-out", "redis.key", "2048")
        for ca in ("ca", "other-ca"):
            openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=%s of this test" % ca, "-keyout", ca + ".key", "-out", ca + ".crt")
        for crt, name, ca in (("good", self.tls, "ca"), ("name", "other.test", "ca"), ("stranger", self.tls, "other-ca")):
            (self.dir / "name.ext").write_text("subjectAltName=DNS:%s\n" % name)
            openssl("req", "-new", "-key", "redis.key", "-subj", "/CN=" + name, "-out", "redis.csr")
            openssl("x509", "-req", "-in", "redis.csr", "-CA", ca + ".crt", "-CAkey", ca + ".key", "-CAcreateserial", "-days", "2", "-extfile", "name.ext", "-out", crt + ".crt")
        (self.dir / "redis.key").chmod(0o644)       # Redis runs as another user

    def tls_settings(self, port):
        """name -> value, for a redis-server or a Sentinel."""
        if not self.tls:
            return {"port": str(port)}
        # Redis 8 checks the name when servers call each other, and they do so by address.
        name = {"tls-expected-peer-name": self.tls} if REDIS.startswith("redis:8") else {}
        return {"port": "0", "tls-port": str(port), "tls-cert-file": "/rig/good.crt", "tls-key-file": "/rig/redis.key", "tls-ca-cert-file": "/rig/ca.crt",
                "tls-auth-clients": "no", "tls-replication": "yes", **name}

    def server(self, name, *settings):
        tls = [x for k, v in self.tls_settings(6379).items() for x in ("--" + k, v)]
        self.run(name, REDIS, "redis-server", "--save", "", "--requirepass", self.password, "--masterauth", self.password, *tls, *settings)

    def cli(self, name, *cmd, port=6379, password=None, check=False):
        """check: no connection is an error, not an empty answer."""
        auth = ["-a", password, "--no-auth-warning"] if password else []
        if self.tls:
            auth += ["--tls", "--insecure"]     # redis-cli 8 wants the address it calls in the certificate
        return self.exec(name, "redis-cli", "-p", str(port), *auth, *cmd, check=check)

    # Redis -> the `redis` part of the config. The password is always told through the vault `env`.

    def redis(self, kind="standalone"):
        return getattr(self, kind)()

    def standalone(self):
        self.server("redis")
        until("redis", lambda: self.cli("redis", "ping", password=self.password) == "PONG")
        self.redis_hosts = ["redis"]
        return {"mode": "standalone", "host": "redis", "password": PASSWORD_REF}

    def slow(self):
        """The Redis of standalone behind a proxy that keeps the replies of the script for as long as `delay` says."""
        there = self.standalone()
        self.run("slow", KONG, "/usr/local/openresty/nginx/sbin/nginx", "-p", "/tmp", "-c", "/w/spec/waiting-room/e2e/slow.conf", "-g", "daemon off;", ports=(7000,))
        self.delay(0)
        return {**there, "host": "slow"}

    def delay(self, seconds):
        """Comes back only when the proxy has taken the new delay."""
        def told():
            try:
                with socket.create_connection(("127.0.0.1", self.ports["slow", 7000]), 5) as s:
                    s.sendall(b"%g\n" % seconds)
                    return s.recv(10) == b"ok\n"
            except OSError:
                return False
        until("the proxy", told)

    def cluster(self, replicas=0):
        names = ["c%d" % (i + 1) for i in range(3 + 3 * replicas)]
        # Redis 8 wants TLS between the nodes, or this.
        bus = ["--cluster-bus-port-protected-mode", "no"] if REDIS.startswith("redis:8") else []
        for n in names:
            self.server(n, "--cluster-enabled", "yes", "--cluster-node-timeout", "5000", *(["--tls-cluster", "yes"] if self.tls else bus))
        for n in names:
            until(n, lambda: self.cli(n, "ping", password=self.password) == "PONG")
        self.cli("c1", "--cluster", "create", *[self.ip(n) + ":6379" for n in names], "--cluster-replicas", str(replicas), "--cluster-yes", password=self.password)
        for n in names:
            until("cluster " + n, lambda: "cluster_state:ok" in self.cli(n, "cluster", "info", password=self.password))
        self.redis_hosts = names
        return {"mode": "cluster", "cluster_nodes": [{"host": n, "port": 6379} for n in names], "password": PASSWORD_REF}

    def sentinel(self):
        self.server("h1")
        until("h1", lambda: self.cli("h1", "ping", password=self.password) == "PONG")
        h1 = self.ip("h1")
        for n in ("h2", "h3"):
            self.server(n, "--replicaof", h1, "6379")
        for n in ("h2", "h3"):
            until(n, lambda: "master_link_status:up" in self.cli(n, "info", "replication", password=self.password))
        lines = [k + " " + v for k, v in self.tls_settings(26379).items()] + ["requirepass " + self.password, "sentinel monitor main %s 6379 2" % h1, "sentinel auth-pass main " + self.password,
                 "sentinel down-after-milliseconds main 1000", "sentinel failover-timeout main 5000"]
        for n in ("s1", "s2", "s3"):
            self.run(n, REDIS, "sh", "-c", "printf '%s\\n' \"$@\" > /tmp/s.conf; exec redis-server /tmp/s.conf --sentinel", "sh", *lines)
        for n in ("s1", "s2", "s3"):
            def ready():
                got = self.cli(n, "sentinel", "master", "main", port=26379, password=self.password).split("\n")
                facts = dict(zip(got[::2], got[1::2]))
                return (facts.get("num-slaves"), facts.get("num-other-sentinels")) == ("2", "2")
            until("sentinel " + n, ready)
        self.redis_hosts = ["h1", "h2", "h3"]
        return {"mode": "sentinel", "sentinel_master": "main", "sentinel_nodes": [{"host": n, "port": 26379} for n in ("s1", "s2", "s3")],
                "sentinel_password": PASSWORD_REF, "password": PASSWORD_REF}

    def queue_keys(self):
        """Keys of the queues, wherever Redis put them."""
        return sorted({k for h in self.redis_hosts for k in self.cli(h, "--scan", "--pattern", "*{wr:*", password=self.password).split()})

    # Kong

    def config(self, redis, auth="jwt", users=(), queue=None, door=None, api=(), front=(), everywhere=()):
        """Two services: /queue and /api. users: for key-auth, where each is a consumer.
        queue, door: settings of the plugin in each role. api, front, everywhere: more plugins."""
        same = {"queue": "loan", "signing_keys": [{"id": "k1", "secret": KEY_REF}],
                "identity": {"source": "jwt_claim", "name": "sub"} if auth == "jwt" else {"source": "consumer"}}
        login = {"name": auth, "config": {"key_claim_name": "iss"} if auth == "jwt" else {"key_names": ["apikey"]}}
        q = {"name": "waiting-room", "config": {**same, "role": "queue_endpoint", "admit_rate": 5, "claim_window": 30, "redis": redis, **(queue or {})}}
        d = {"name": "waiting-room", "config": {**same, "role": "pass_check", **(door or {})}}
        consumers = [{"username": "app", "jwt_secrets": [{"key": "app", "secret": self.login}]}] if auth == "jwt" else [
            {"username": u, "keyauth_credentials": [{"key": u + "-" + self.login}]} for u in users]
        return {"_format_version": "3.0", "consumers": consumers, "plugins": list(everywhere), "services": [
            {"name": "queue", "url": "http://127.0.0.1:1", "routes": [{"name": "queue", "paths": ["/queue"], "strip_path": False}], "plugins": [login, q, *front]},
            {"name": "api", "url": "http://backend:9000", "retries": 0, "routes": [{"name": "api", "paths": ["/api"], "strip_path": False}],
             "plugins": [login, d, *api]}]}

    def kong(self, name, config, workers=2, dict_size="10m", env=None, plugins="bundled,waiting-room", user=None, first=None):
        """first: a command of sh before Kong starts."""
        folder = self.dir / name
        folder.mkdir(exist_ok=True)
        (folder / "kong.json").write_text(json.dumps(config))
        cmd = ["sh", "-c", first + " && exec /docker-entrypoint.sh kong docker-start"] if first else []
        self.run(name, KONG, *cmd, env={**self.kong_env(name, workers, dict_size, plugins), **(env or {})}, ports=(8000, 8001), user=user)
        self.nodes.append(name)

        def up():
            if not self.running(name):
                raise RuntimeError("%s stopped:\n%s" % (name, self.logs(name)[-3000:]))
            try:
                return self.ask(name, "GET", "/status", port=8001).status == 200
            except (OSError, http.client.HTTPException):
                return False
        until(name + " answers", up, 60)

    def kong_env(self, name, workers=2, dict_size="10m", plugins="bundled,waiting-room"):
        dicts = ["kong_backend_guard 10m"] if "backend-guard" in plugins else []
        if dict_size:
            dicts.append("kong_waiting_room " + dict_size)
        e = {"KONG_DATABASE": "off", "KONG_DECLARATIVE_CONFIG": "/rig/%s/kong.json" % name, "KONG_PLUGINS": plugins,
             "KONG_LUA_PACKAGE_PATH": ";;" if INSTALLED else "/w/?.lua;/w/spec/waiting-room/vendor/?.lua;;", "KONG_NGINX_WORKER_PROCESSES": workers,
             "KONG_ADMIN_LISTEN": "0.0.0.0:8001", "KONG_PROXY_ACCESS_LOG": "/dev/stdout", "KONG_PROXY_ERROR_LOG": "/dev/stderr",
             "KONG_LOG_LEVEL": "info", "WR_REDIS_PASSWORD": self.password, "WR_KEY": self.key}
        if dicts:
            e["KONG_NGINX_HTTP_LUA_SHARED_DICT"] = ";lua_shared_dict ".join(dicts)
        return e

    def configure(self, node, config):
        """A new config for a node that runs."""
        r = self.ask(node, "POST", "/config", {"Content-Type": "application/json"}, json.dumps(config), port=8001)
        eq(r.status, 201, "the new config of %s: %s" % (node, r.raw[:500]))

    def add_guard(self):
        """backend-guard 0.1.2, from its branch in this repository, or from the folder WR_GUARD where there is no such branch."""
        if INSTALLED:
            return
        where = self.dir / "src/kong/plugins/backend-guard"
        if os.environ.get("WR_GUARD"):
            shutil.copytree(pathlib.Path(os.environ["WR_GUARD"]) / "kong/plugins/backend-guard", where)
            return
        tar = subprocess.run(["git", "-C", str(ROOT), "archive", GUARD, "kong/plugins/backend-guard"], capture_output=True, check=True).stdout
        subprocess.run(["tar", "-xf", "-", "-C", str(self.dir / "src")], input=tar, check=True)

    def logs(self, name):
        r = subprocess.run(["docker", "logs", self.id + "-" + name], capture_output=True, text=True)
        return r.stdout + r.stderr

    def ask(self, node, method, path, headers=None, body=None, port=8000):
        wait = 30 + float((headers or {}).get("x-hold", 0))      # the backend holds it that long
        # On a Mac, the port relay of Docker cuts some of many connections that come at once. Again only while nothing was sent.
        for left in range(5, -1, -1):
            c = http.client.HTTPConnection("127.0.0.1", self.ports[node, port], timeout=wait)
            try:
                c.connect()
                break
            except ConnectionResetError:
                c.close()
                if not left:
                    raise
                time.sleep(0.05)
        try:
            c.request(method, path, body=body, headers=headers or {})
            r = c.getresponse()
            return Answer(r.status, r.headers, r.read())
        finally:
            c.close()

    def metrics(self, node):
        """The samples of the plugin on one node: {'serving{queue="loan"}': 3.0}"""
        out, r = {}, self.ask(node, "GET", "/metrics", port=8001)
        eq(r.status, 200, "the metrics of " + node)
        for line in r.raw.decode().splitlines():
            if line.startswith("kong_waiting_room_"):
                k, v = line[len("kong_waiting_room_"):].rsplit(" ", 1)
                out[k] = float(v)
        return out

    def bearer(self, user):
        return "Bearer " + jwt("app", self.login, sub=user, exp=int(time.time()) + 3600)


def main(cases, together=4):
    """Runs the cases named on the command line, or all of them, and ends with the summary line of every test here."""
    def one(name):
        start = time.time()
        try:
            return name, None, cases[name](), time.time() - start
        except Exception:
            return name, traceback.format_exc(), None, time.time() - start
    with ThreadPoolExecutor(together) as pool:
        results = list(pool.map(one, sys.argv[1:] or cases))
    for name, err, note, took in results:
        print("FAIL" if err else "ok  ", "%s (%.0f s)" % (name, took), note or "", "\n" + err if err else "")
    bad = sum(bool(r[1]) for r in results)
    print("%d cases, %d failed, 0 pending" % (len(results), bad))
    sys.exit(bad > 0 or not results)
