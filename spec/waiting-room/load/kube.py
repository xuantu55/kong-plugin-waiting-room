"""The rig of the load tests as pods: WR_KUBE=<namespace> load.py ...

The namespace must be there and hold nothing else. KUBECONFIG and WR_KUBE_CONTEXT say where it is: another context is refused.
KONG_IMAGE and WR_REDIS_IMAGE: images that the cluster can pull. One rig at a time in a namespace, for the services have plain names.
Everything of a rig has the label wr=<id>, and only that is deleted at the end.
"""
import collections
import gzip
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import threading
import time
from base64 import b64encode

from rig import KONG, ROOT, Rig, until

SPACE = os.environ.get("WR_KUBE")
REDIS = os.environ.get("WR_REDIS_IMAGE", "redis:7.2")
MINE = "deployment,horizontalpodautoscaler,pod,service,configmap"
CPU = {"clients": (4, 8), "redis": (1, 2)}      # asked for, and the most; the others: half a core, and 2
# The process that `pause` and `kill` mean is a child here, so that the pod and its address stay.
KEEP_REDIS = 'while :; do [ -e /tmp/off ] || "$@"; sleep 0.05; done'


def kubectl(*a, stdin=None, check=True, text=True):
    r = subprocess.run(["kubectl", "--context", os.environ["WR_KUBE_CONTEXT"], "-n", SPACE, *a], input=stdin, capture_output=True, text=text)
    if check and r.returncode:
        raise RuntimeError("kubectl %s: %s%s" % (a[:6], r.stdout[-2000:], r.stderr[-2000:]))
    return r.stdout.strip() if text else r.stdout


class Job:
    """A command that goes on in the pod when the connection to it breaks."""

    def __init__(self, rig, name, i, cmd):
        self.rig, self.name, self.i = rig, name, i
        rig.exec(name, "sh", "-c", 'i=$1; shift; (nohup "$@" > /rig/out-$i 2> /rig/err-$i < /dev/null; echo $? > /rig/new-$i; mv /rig/new-$i /rig/code-$i) > /dev/null 2>&1 &',
                 "sh", str(i), *cmd)

    def wait(self, timeout):
        end = time.time() + timeout
        while True:
            code = self.rig.exec(self.name, "cat", "/rig/code-%d" % self.i, check=False)
            if code:
                break
            if time.time() > end:
                raise subprocess.TimeoutExpired(self.name, timeout)
            time.sleep(2)
        for f in ("out-%d" % self.i, "err-%d" % self.i):
            for left in range(3, -1, -1):
                try:
                    raw = kubectl("exec", self.rig.id + "-" + self.name, "--", "gzip", "-c", "/rig/" + f, text=False)
                    if not raw:         # gzip makes some bytes of an empty file too
                        raise EOFError("nothing of " + f)
                    (self.rig.dir / f).write_bytes(gzip.decompress(raw))    # breaks when the end is missing
                    break
                except (RuntimeError, EOFError, OSError):
                    if not left:
                        raise
        return int(code)

    def kill(self):
        self.rig.exec(self.name, "pkill", "-9", "resty", check=False)


class KubeRig(Rig):
    lead = 30

    def __enter__(self):
        left = kubectl("get", MINE, "-l", "wr", "-o", "name")
        if left:
            raise RuntimeError("something of another rig is in %s: %s" % (SPACE, left.split()[:5]))
        self.dir.mkdir(parents=True)
        self.forwards, self.ips, self.lock = {}, {}, threading.Lock()
        out = io.BytesIO()
        with tarfile.open(fileobj=out, mode="w:gz") as t:
            for part in ("kong/plugins/waiting-room", "spec/waiting-room"):
                t.add(ROOT / part, part, filter=lambda x: None if "__pycache__" in x.name else x)
        try:
            self.apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": self.meta("src"), "binaryData": {"src.tgz": b64encode(out.getvalue()).decode()}})
            self.run("backend", KONG, "/usr/local/openresty/nginx/sbin/nginx", "-p", "/tmp", "-c", "/w/spec/waiting-room/e2e/backend.conf", "-g", "daemon off;")
        except BaseException:
            self.__exit__(True)
            raise
        return self

    def __exit__(self, kind, *_):
        if kind is not None:
            for name in self.nodes:
                (self.dir / (name + ".log")).write_text(self.logs(name))
        for p, _ in self.forwards.values():
            p.kill()
        kubectl("delete", MINE, "-l", "wr=" + self.id, "--grace-period=0", "--force", "--wait=true", check=False)
        if kind is None:
            shutil.rmtree(self.dir)
        else:
            print("logs kept in", self.dir, file=sys.stderr)

    def meta(self, name, **labels):
        return {"name": name, "labels": {"wr": self.id, **labels}}

    def apply(self, *things):
        kubectl("create", "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": things}))

    def pod(self, name, image, cmd, env, kind):
        """What is the same for a pod by itself and for those of a Deployment."""
        ask, most = CPU.get(kind, (0.5, 2))
        if kind == "redis" and cmd[0] == "redis-server":
            cmd = ["sh", "-c", KEEP_REDIS, "sh", *cmd]
        if not cmd:
            cmd = ["/entrypoint.sh", "kong", "docker-start"]
        volumes = [{"name": "src", "configMap": {"name": "src"}}, {"name": "w", "emptyDir": {}}, {"name": "rig", "emptyDir": {}}]
        mounts = [{"name": "src", "mountPath": "/src"}, {"name": "w", "mountPath": "/w"}, {"name": "rig", "mountPath": "/rig"}]
        if kind == "kong":
            volumes.append({"name": "config", "configMap": {"name": "config-" + name}})
            mounts.append({"name": "config", "mountPath": "/rig/" + name})
        return {"automountServiceAccountToken": False, "enableServiceLinks": False, "restartPolicy": "Never", "terminationGracePeriodSeconds": 15,
                "topologySpreadConstraints": [{"maxSkew": 1, "topologyKey": "kubernetes.io/hostname", "whenUnsatisfiable": "DoNotSchedule",
                                               "labelSelector": {"matchLabels": {"wr": self.id}}}],
                "volumes": volumes, "containers": [{
                    "name": "main", "image": image, "volumeMounts": mounts, "env": [{"name": k, "value": str(v)} for k, v in (env or {}).items()],
                    "command": ["sh", "-c", 'tar -xzf /src/src.tgz -C /w && exec "$@"', "sh", *cmd],
                    "resources": {"requests": {"cpu": str(ask), "memory": "512Mi"}, "limits": {"cpu": str(most), "memory": "2Gi"}}}]}

    def run(self, name, image, *cmd, env=None, ports=()):
        kind = "kong" if name in self.configs() else "redis" if image.startswith("redis:") else name
        if kind == "redis":
            image = REDIS
        self.apply({"apiVersion": "v1", "kind": "Pod", "metadata": self.meta(self.id + "-" + name, part=name, kind=kind),
                    "spec": self.pod(name, image, list(cmd), env, kind)},
                   # No port in it: only the name, for the address of the pod.
                   {"apiVersion": "v1", "kind": "Service", "metadata": self.meta(name),
                    "spec": {"clusterIP": "None", "publishNotReadyAddresses": True, "selector": {"wr": self.id, "part": name}}})
        until(name + " runs", lambda: self.running(name) and self.ip(name), 120, 0.5)
        if name == "clients":
            self.tell_time(name)
        if ports:
            self.forward(name, ports)

    def configs(self):
        return {p.parent.name for p in self.dir.glob("*/kong.json")}

    def kong(self, name, config, **k):
        self.apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": self.meta("config-" + name), "data": {"kong.json": json.dumps(config)}})
        (self.dir / name).mkdir(exist_ok=True)
        (self.dir / name / "kong.json").write_text("")      # so that `run` knows it for a Kong
        super().kong(name, config, **k)

    def fleet(self, config, low, high, cpu):
        """Kongs behind the service `kong`, as many as the autoscaler of the cluster wants. cpu: what one of them should use.
        The probe and the goodbye are those of the Helm chart of Kong."""
        name = "kong"
        env = {**self.kong_env(name, workers=1), "KONG_STATUS_LISTEN": "0.0.0.0:8100", "KONG_PROXY_ACCESS_LOG": "/dev/stdout"}
        spec = {**self.pod(name, KONG, [], env, "kong"), "restartPolicy": "Always", "terminationGracePeriodSeconds": 30}
        spec["containers"][0].update(
            lifecycle={"preStop": {"exec": {"command": ["kong", "quit", "--wait=15"]}}},
            readinessProbe={"httpGet": {"path": "/status/ready", "port": 8100}, "initialDelaySeconds": 5, "periodSeconds": 10, "timeoutSeconds": 5})
        labels = {"wr": self.id, "part": name}
        self.apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": self.meta("config-" + name), "data": {"kong.json": json.dumps(config)}},
                   {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": self.meta(name),
                    "spec": {"replicas": low, "selector": {"matchLabels": labels}, "template": {"metadata": {"labels": labels}, "spec": spec}}},
                   {"apiVersion": "v1", "kind": "Service", "metadata": self.meta(name), "spec": {"selector": labels, "ports": [{"port": 8000}]}},
                   # Down after 15 s, not after 5 minutes: the test has to see it.
                   {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler", "metadata": self.meta(name),
                    "spec": {"minReplicas": low, "maxReplicas": high, "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": name},
                             "metrics": [{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "AverageValue", "averageValue": cpu}}}],
                             "behavior": {"scaleDown": {"stabilizationWindowSeconds": 15}}}})
        self.ips[name] = kubectl("get", "service", name, "-o", "jsonpath={.spec.clusterIP}")
        until("%d Kongs are ready" % low, lambda: len(self.ready()) == low, 180, 1)

    def wanted(self):
        """How many Kongs the autoscaler wants now."""
        return int(kubectl("get", "deployment", "kong", "-o", "jsonpath={.spec.replicas}"))

    def ready(self):
        """The Kongs of the fleet that get requests. One that began again would hide a crash, so that ends the case."""
        pods = json.loads(kubectl("get", "pod", "-l", "part=kong,wr=" + self.id, "-o", "json"))["items"]
        again = [p["metadata"]["name"] for p in pods for c in p["status"].get("containerStatuses", ()) if c["restartCount"]]
        if again:
            raise RuntimeError("Kongs that began again: %s" % again)
        return {p["metadata"]["name"] for p in pods if "deletionTimestamp" not in p["metadata"]
                and any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", ()))}

    def served(self, pod):
        """Its answers to the crowd by status, from its access log."""
        return collections.Counter(re.findall(r'"(?:GET|POST) /(?:queue|api)[^"]*" (\d+) ', kubectl("logs", pod)))

    def forward(self, name, ports):
        """The ports of a pod on this machine, where Rig.ask looks for them."""
        p = subprocess.Popen(["kubectl", "--context", os.environ["WR_KUBE_CONTEXT"], "-n", SPACE, "port-forward", "pod/%s-%s" % (self.id, name), "--address", "127.0.0.1", *(":%d" % x for x in ports)],
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.forwards[name] = p, ports
        for _ in ports:
            line = p.stdout.readline()
            got = re.match(r"Forwarding from 127\.0\.0\.1:(\d+) -> (\d+)", line)
            if not got:
                raise RuntimeError("port-forward of %s: %r" % (name, line))
            self.ports[name, int(got[2])] = int(got[1])
        threading.Thread(target=p.stdout.read, daemon=True).start()     # it tells of every connection, and stops when nobody reads that

    def ask(self, node, *a, **k):
        # A port-forward ends for good when nobody listens yet, or when the connection to the cluster breaks.
        with self.lock:
            p, ports = self.forwards[node]
            if p.poll() is not None:
                try:
                    self.forward(node, ports)
                except RuntimeError as x:
                    raise ConnectionError(str(x))
        return super().ask(node, *a, **k)

    def tell_time(self, name):
        """The crowd goes by the clock of its pod, and so do we."""
        best = None
        for _ in range(7):
            a = time.time()
            there = float(self.exec(name, "date", "+%s.%N"))
            b = time.time()
            if best is None or b - a < best[0]:
                best = (b - a, there - (a + b) / 2)
        self.ahead = best[1]

    def now(self):
        return time.time() + self.ahead

    def put(self, file, text):
        kubectl("exec", "-i", self.id + "-clients", "--", "sh", "-c", 'gzip -dc > "/rig/new" && mv /rig/new "/rig/$1"', "sh", file, stdin=gzip.compress(text.encode()), text=False)

    def job(self, name, i, *cmd):
        return Job(self, name, i, cmd)

    def exec(self, name, *cmd, check=True):
        return kubectl("exec", self.id + "-" + name, "--", *cmd, check=check)

    def running(self, name):
        return kubectl("get", "pod", self.id + "-" + name, "-o", "jsonpath={.status.containerStatuses[0].state.running.startedAt}") != ""

    def ip(self, name):
        if name not in self.ips:        # kept: the address of a pod that is gone is still asked for
            got = kubectl("get", "pod", self.id + "-" + name, "-o", "jsonpath={.status.podIP}")
            if not got:
                return ""
            self.ips[name] = got
        return self.ips[name]

    def logs(self, name):
        return kubectl("logs", self.id + "-" + name, check=False)

    def pause(self, name):
        self.exec(name, "pkill", "-STOP", "redis-server")

    def unpause(self, name):
        self.exec(name, "pkill", "-CONT", "redis-server")

    def kill(self, name, for_good=False):
        if for_good:
            kubectl("delete", "pod", self.id + "-" + name, "--grace-period=0", "--force")
        else:
            self.exec(name, "sh", "-c", "touch /tmp/off; pkill -9 redis-server")

    def start(self, name):
        self.exec(name, "rm", "/tmp/off")

    def quit(self, name):
        self.exec(name, "kong", "quit", "--timeout", "15", check=False)
        kubectl("delete", "pod", self.id + "-" + name, "--grace-period=5")
        self.nodes.remove(name)
