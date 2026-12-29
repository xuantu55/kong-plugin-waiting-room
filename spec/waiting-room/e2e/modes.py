"""T32: the plugin where Kong does not read its config from a file: with a database, and in hybrid mode.
usage: [KONG_IMAGE=kong:3.9.5] modes.py [case ...]"""
import json
import time
from concurrent.futures import ThreadPoolExecutor

from rig import KONG, Rig, eq, main, sh, until
from smoke import PROMETHEUS, Guest, each_open, names, quiet_logs

POSTGRES = "postgres:17"


class Modes(Rig):
    others = ("cp", "pg")       # their logs are kept too when a case fails

    def __exit__(self, kind, *rest):
        self.nodes += [n for n in self.others if sh("docker", "ps", "-aq", "--filter", "name=%s-%s$" % (self.id, n))]
        super().__exit__(kind, *rest)

    def database(self, config):
        """Postgres, with the tables of Kong and this config in it."""
        self.run("pg", POSTGRES, env={"POSTGRES_USER": "kong", "POSTGRES_DB": "kong", "POSTGRES_PASSWORD": self.password})
        until("postgres", lambda: "accepting" in self.exec("pg", "pg_isready", "-h", "pg", "-U", "kong", check=False), 60)
        self.put("first.json", json.dumps(config))
        env = {**self.kong_env("setup"), **self.with_database()}
        sh("docker", "run", "--rm", "--label", "wr=" + self.id, "--dns", "127.0.0.1", "--network", self.id, "-v", "%s:/w:ro" % (self.dir / "src"),
           "-v", "%s:/rig:ro" % self.dir, *[x for k, v in env.items() for x in ("-e", "%s=%s" % (k, v))], KONG,
           "sh", "-c", "kong migrations bootstrap && kong config db_import /rig/first.json")

    def with_database(self):
        return {"KONG_DATABASE": "postgres", "KONG_PG_HOST": "pg", "KONG_PG_USER": "kong", "KONG_PG_PASSWORD": self.password, "KONG_DECLARATIVE_CONFIG": ""}

    def node(self, name, env, dict_size="10m", path="/status"):
        """env: None takes a variable away."""
        env = {**self.kong_env(name, dict_size=dict_size), **env}
        self.run(name, KONG, env={k: v for k, v in env.items() if v is not None}, ports=(8000, 8001))
        self.answers(name, path)

    def answers(self, name, path="/status"):
        def up():
            if not self.running(name):
                raise RuntimeError("%s stopped:\n%s" % (name, self.logs(name)[-3000:]))
            try:
                return self.ask(name, "GET", path, port=8001).status == 200
            except OSError:
                return False
        until(name + " answers", up, 60)

    def again(self, name):
        """A restart, without a request that is cut."""
        self.quit(name)
        self.start(name)
        self.find_ports(name)
        self.nodes.append(name)
        self.answers(name)

    def admin(self, node, method, path, body=None, want=200):
        r = self.ask(node, method, path, {"Content-Type": "application/json"}, None if body is None else json.dumps(body), port=8001)
        eq(r.status, want, "%s %s: %s" % (method, path, r.raw[:500]))
        return r.body

    def plugin(self, node, role):
        return next(p for p in self.admin(node, "GET", "/plugins")["data"] if p["name"] == "waiting-room" and p["config"]["role"] == role)


def visit(rig, nodes, n):
    """n guests come at once and all reach the API; without a pass nobody does."""
    guests = [Guest(rig, name, nodes) for name in names(n)]
    for node in nodes:
        r = rig.ask(node, "GET", "/api", guests[0].login())
        eq((r.status, r.body.get("reason")), (403, "pass_missing"), "no pass on " + node)
    with ThreadPoolExecutor(n) as pool:
        eq([r.status for r in pool.map(lambda g: g.call("GET", "/api"), guests)], [200] * n, "the API")
    eq([g.count("POST") for g in guests], [1] * n, "numbers for each guest")
    return guests


def changes(rig, admin, nodes):
    """What an operator does while Kong runs: `enforce` off and on, a second queue, and that queue gone again."""
    old, late = rig.plugin(admin, "queue_endpoint"), Guest(rig, names(1)[0], nodes)
    for enforce in (False, True):
        rig.admin(admin, "PATCH", "/plugins/" + old["id"], {"config": {"enforce": enforce}})
        for n in nodes:
            until("enforce is %s on %s" % (enforce, n), lambda: gauge(rig, n, "enforce") == enforce, 20, 0.3)
    for n in nodes:
        until("the nodes agree, says " + n, lambda: gauge(rig, n, "config_conflict") == 0, 20, 0.3)
    route = rig.admin(admin, "POST", "/services/queue/routes", {"name": "second", "paths": ["/second"], "strip_path": False}, 201)
    config = {**old["config"], "queue": "second", "redis": {k: v for k, v in old["config"]["redis"].items() if v is not None}}
    new = rig.admin(admin, "POST", "/routes/second/plugins", {"name": "waiting-room", "config": {k: v for k, v in config.items() if v is not None}}, 201)
    for n in nodes:
        until("the second queue is open on " + n, lambda: rig.ask(n, "POST", "/second", late.login()).status == 200, 20, 0.3)
        until("it has gauges on " + n, lambda: 'serving{queue="second"}' in rig.metrics(n), 20, 0.3)
    rig.admin(admin, "DELETE", "/plugins/" + new["id"], want=204)
    rig.admin(admin, "DELETE", "/routes/" + route["id"], want=204)
    for n in nodes:
        until("the second queue is gone on " + n, lambda: rig.ask(n, "POST", "/second", late.login()).status == 404, 20, 0.3)
        until("so are its gauges on " + n, lambda: 'serving{queue="second"}' not in rig.metrics(n), 20, 0.3)


def gauge(rig, node, name):
    return rig.metrics(node)['%s{queue="loan"}' % name]


def database():
    """Two nodes with one database."""
    with Modes() as rig:
        rig.database(rig.config(rig.redis(), queue={"admit_rate": 3}, everywhere=[PROMETHEUS]))
        nodes = ["k1", "k2"]
        with ThreadPoolExecutor() as pool:
            list(pool.map(lambda n: rig.node(n, rig.with_database()), nodes))
        rig.nodes += nodes
        each_open(rig)
        guests = visit(rig, nodes, 8)
        changes(rig, "k1", nodes)
        before = gauge(rig, "k1", "serving")
        rig.again("k2")
        each_open(rig)
        eq(gauge(rig, "k2", "serving") >= before, True, "the number that is served after a restart")
        guests += visit(rig, nodes, 3)
        quiet_logs(rig, guests)
        rig.kill("pg", for_good=True)
        visit(rig, nodes, 3)


def hybrid():
    """A control plane, which has the database and the Admin API, and two data planes, which see the guests."""
    with Modes() as rig:
        rig.database(rig.config(rig.redis(), queue={"admit_rate": 3}, everywhere=[PROMETHEUS]))
        pem = sh("docker", "run", "--rm", KONG, "sh", "-c", "cd /tmp && kong hybrid gen_cert >/dev/null && cat cluster.crt cluster.key")
        cut = pem.index("-----BEGIN", 10)
        rig.put("cluster.crt", pem[:cut])
        rig.put("cluster.key", pem[cut:])
        certs = {"KONG_CLUSTER_CERT": "/rig/cluster.crt", "KONG_CLUSTER_CERT_KEY": "/rig/cluster.key"}
        # As a user would: no shared dict on the control plane, and none of the secrets, which only the data planes need.
        rig.node("cp", {**rig.with_database(), **certs, "KONG_ROLE": "control_plane", "WR_KEY": None, "WR_REDIS_PASSWORD": None}, dict_size=None)
        eq([x.split("=")[0] for x in rig.exec("cp", "env").splitlines() if x.startswith("WR_")], [], "secrets on the control plane")
        eq(rig.queue_keys(), [], "keys in Redis before a data plane runs")
        plane = {**certs, "KONG_ROLE": "data_plane", "KONG_DECLARATIVE_CONFIG": "", "KONG_ADMIN_LISTEN": "off", "KONG_STATUS_LISTEN": "0.0.0.0:8001",
                 "KONG_CLUSTER_CONTROL_PLANE": "cp:8005", "KONG_CLUSTER_TELEMETRY_ENDPOINT": "cp:8006"}
        nodes = ["d1", "d2"]
        with ThreadPoolExecutor() as pool:
            list(pool.map(lambda n: rig.node(n, plane), nodes))
        rig.nodes += nodes
        each_open(rig)
        guests = visit(rig, nodes, 8)
        changes(rig, "cp", nodes)
        quiet_logs(rig, guests, "cp")
        eq([x for x in rig.logs("cp").splitlines() if "waiting-room:" in x], [], "what the plugin says on the control plane")
        rig.kill("cp", for_good=True)
        before = gauge(rig, "d1", "serving")
        rig.again("d2")
        each_open(rig)
        eq(gauge(rig, "d2", "serving") >= before, True, "the number that is served after a restart")
        visit(rig, nodes, 3)


if __name__ == "__main__":
    main({"database": database, "hybrid": hybrid})
