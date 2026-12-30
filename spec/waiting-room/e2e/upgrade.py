"""T36: another version of the plugin while people wait, and the way back. usage: [KONG_IMAGE=kong:3.9.5] upgrade.py [case ...]

pods: new nodes come for the old ones, one at a time, so two versions share the queue for a while. reload: the files change under a Kong
that goes on, so the new version finds what the old one left in the shared dict. first: from FIRST. last: from the release before this
source. Both come from their tags, so this needs a clone with its history and its tags.
"""
import copy
import functools
import io
import re
import subprocess
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from claims import PROMETHEUS, open_queue
from crowd import Crowd, Person, check_crowd, total
from faults import Watch
from rig import ROOT, Rig, eq, main, sh, until

FIRST = "v2.0.0-rc.1"
RATE = 6                # people let in each second
SLOW, FAST = 1, 12      # reload: while the files change, and once the other version is alone


def git(*words):
    r = subprocess.run(["git", "-C", str(ROOT), *words], capture_output=True)
    eq(r.returncode, 0, "git %s: %s" % (" ".join(words), r.stderr.decode()))
    return r.stdout


class TwoVersions(Rig):
    """`old` is the release of a tag, `new` this source."""
    VERSION = {"old": "0.0.1", "new": "0.0.2"}      # Kong tells only x.y.z, which is the same for all release candidates
    FOLDER = {"old": "/rig/old", "new": "/w"}

    def __init__(self, tag):
        super().__init__()
        self.tag = tag

    def __enter__(self):
        super().__enter__()
        try:
            tarfile.open(fileobj=io.BytesIO(git("archive", self.tag, "kong/plugins/waiting-room"))).extractall(self.dir / "old")
            for which, folder in (("old", "old"), ("new", "src")):
                file = self.dir / folder / "kong/plugins/waiting-room/handler.lua"
                text, n = re.subn(r'VERSION = "[^"]+"', 'VERSION = "%s"' % self.VERSION[which], file.read_text())
                eq(n, 1, "the version in " + str(file))
                file.write_text(text)
        except Exception:
            self.__exit__(True)
            raise
        return self

    def path(self, which):
        return "KONG_LUA_PACKAGE_PATH", self.FOLDER[which] + "/?.lua;/w/spec/waiting-room/vendor/?.lua;;"

    def runs(self, node):
        plugins = self.ask(node, "GET", "/", port=8001).body["plugins"]["available_on_server"]
        return next(k for k, v in self.VERSION.items() if v == plugins["waiting-room"]["version"])

    def node(self, name, config, which):
        self.kong(name, config, env=dict([self.path(which)]))
        eq(self.runs(name), which, "the version of " + name)
        open_queue(self, [name])

    def agree(self):
        """Two versions with the same settings must not take each other for nodes with other settings."""
        eq({n: self.metrics(n)['config_conflict{queue="loan"}'] for n in self.nodes}, {n: 0 for n in self.nodes}, "config_conflict")


def begin(rig, names, rate=RATE):
    config = rig.config(rig.redis(), queue={"admit_rate": rate}, everywhere=[PROMETHEUS])
    for n in names:
        rig.node(n, config, "old")
    return config, Watch(rig, names), Crowd(rig, names)


def no_recovery(rig, nodes=None):
    eq(total(rig, "recovery_windows_total", nodes), 0, "recoveries")


def everybody(rig, crowd, watch, by, cuts=()):
    """What is true at the end, whatever changed meanwhile. by(answer): "old", "new", or None where the test cannot know.
    cuts: from when to when a call may be cut, as its worker goes."""
    late, calls = crowd.join(150), watch.end()
    check_crowd(crowd, late, watch.holders)
    asked = crowd.seen(path="/queue")
    bad = [x for x in asked if x.status != 200 and not (any(a <= x.at <= b for a, b in cuts) and (x.status, x.reason) in ((503, "unavailable"), (0, None)))]
    eq(bad[:5], [], "answers other than 200")
    eq([p.name for p in crowd.people if len({(x.g, x.n) for x in p.numbers}) > 1], [], "people who had to take a second number")
    # The old version is back. Each pass is shown to it, also those that the new one gave; the new one saw those of the holders.
    let_in = {p.name: next(x for x in reversed(p.log) if x.path == "/queue") for p in crowd.people}
    with ThreadPoolExecutor(8) as pool:
        got = list(pool.map(Person.api, crowd.people))
    eq([(p.name, g) for p, g in zip(crowd.people, got) if g[0] != 200][:5], [], "calls of the API at the end")
    # Who took a number from one version and was let in by the other: without them, a case shows nothing.
    way = [(by(p.numbers[0]), by(let_in[p.name])) for p in crowd.people if p.numbers]
    there, back = way.count(("old", "new")), way.count(("new", "old"))
    eq(there >= 10 and back >= 10, True, "let in by the other version: %d by the new one, %d by the old one" % (there, back))
    time.sleep(2)       # Kong adds up the counters of its workers once a second
    no_recovery(rig)
    return "%d people in, %d with a number of the old version and a pass of the new one, %d the other way; %d of %d answers cut; %d calls with a pass" % (
        len(crowd.people), there, back, sum(x.status != 200 for x in asked), len(asked), calls + len(got))


def pods(tag):
    with TwoVersions(tag) as rig:
        nodes = ["a1", "a2"]
        config, watch, crowd = begin(rig, nodes)
        for out, into, which in (("a1", "b1", "new"), ("a2", "b2", "new"), ("b1", "c1", "old"), ("b2", "c2", "old")):
            rig.node(into, config, which)
            crowd.add(100, 2)       # only now, so that they still wait when the node is changed, however long it took to start
            rig.agree()
            nodes[nodes.index(out)] = into      # as a load balancer does it
            time.sleep(2)
            no_recovery(rig, [out])
            rig.quit(out)
            time.sleep(2)
            rig.agree()
        return everybody(rig, crowd, watch, lambda x: "new" if x.node[0] == "b" else "old")


def reload(tag):
    """Nothing here depends on how fast Kong reloads: at SLOW, 186 people wait for 186 s, and all the waits before FAST end after 120 s."""
    with TwoVersions(tag) as rig:
        config, watch, crowd = begin(rig, ["k1"], SLOW)      # Kong reads this config again at each reload
        fast = copy.deepcopy(config)
        fast["services"][0]["plugins"][1]["config"]["admit_rate"] = FAST
        cuts = []

        def by(x):
            if any(a <= x.at <= b for a, b in cuts):
                return None
            return "new" if cuts[0][1] < x.at < cuts[1][0] else "old"
        for which in ("new", "old"):
            again = threading.Event()

            def forget(p):
                p.take()
                eq(again.wait(120), True, "the reload")
                before, p.ticket = p.numbers[-1], None
                p.take()            # asks for a number once more, and gets the one that the node has kept for them, not a pass
                eq((p.numbers[-1].g, p.numbers[-1].n, p.pass_token), (before.g, before.n, None), "what a lost ticket is replaced by")
                p.enter()
            rig.configure("k1", config)
            waiting = [*crowd.add(180, 3), *crowd.add(6, act=forget)]
            until("everybody has a ticket", lambda: all(p.ticket or p.pass_token for p in waiting), 20)     # the first may get in at once
            start = time.time()
            sh("docker", "exec", rig.id + "-k1", "env", "=".join(rig.path(which)), "kong", "reload", timeout=30)
            until("the other version", lambda: rig.runs("k1") == which, 30, 0.2)       # one question may take 30 s more
            time.sleep(6)           # the old workers go on for up to 5 s
            cuts.append((start - 1, time.time()))       # a call that began before the reload may be cut too
            again.set()
            until("those who lost their ticket have it back", lambda: all(len(p.numbers) > 1 or p.error for p in waiting[-6:]), 20)
            rig.configure("k1", fast)
            # From here on this version alone answers, and nothing may fail. They all have a number of the version before.
            until("people come in", lambda: sum((p.admitted_at or 0) > cuts[-1][1] for p in waiting) >= 30, 60)
            # A version is gone 30 s after its last worker. rc.9 has its own in the memory of the worker, and the ones before it tell none.
            want = {tuple('build_info{version="%s"}' % rig.VERSION[which] for _ in range(which == "new" or not re.search(r"-rc\.[1-8]$", tag)))}
            until("the metrics tell only the version that runs", lambda: {tuple(k for k in rig.metrics("k1") if k.startswith("build_info")) for _ in range(20)} == want, 40)
        return everybody(rig, crowd, watch, by, cuts)


def last():
    """The release before this commit. HEAD^, as HEAD may itself be one."""
    return git("describe", "--tags", "--abbrev=0", "--match", "v2.*", "HEAD^").decode().strip()


CASES = {"%s_%s" % (kind.__name__, name): functools.partial(lambda kind, tag: kind(tag()), kind, tag)
         for kind in (pods, reload) for name, tag in (("first", lambda: FIRST), ("last", last))}

if __name__ == "__main__":
    main(CASES, 2)
