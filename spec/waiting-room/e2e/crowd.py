"""A crowd for the tests of T13: guests with the sample client who write down every answer, and what must be true of all of them."""
import collections
import http.client
import threading
import time

from rig import claims, client, eq
from smoke import PASS, TICKET, Guest

Seen = collections.namedtuple("Seen", "at node method path status source reason")
Number = collections.namedtuple("Number", "at node g n nb")


class Stop(Exception):
    pass


class Person(Guest):
    """nodes: the list of a load balancer. It is shared, and a test may change it at any moment."""

    def __init__(self, rig, name, nodes, gone=None):
        super().__init__(rig, name, nodes)
        self.log, self.numbers, self.gone, self.admitted_at, self.error = [], [], gone or threading.Event(), None, None
        self.sleep = self.nap

    def nap(self, seconds):
        if self.gone.wait(seconds):
            raise Stop

    def send(self, method, path, headers=None, body=None):
        node = self.nodes[len(self.sent) % len(self.nodes)]
        at = time.time()
        try:
            r = self.rig.ask(node, method, path, {**(headers or {}), **self.login()}, body)
        except (OSError, http.client.HTTPException):
            self.sent.append((method, path, 0, None, None))     # so the next try goes to another node
            self.log.append(Seen(at, node, method, path, 0, None, None))
            raise
        return self.note(at, node, method, path, r)

    def note(self, at, node, method, path, r):
        """Keeps an answer."""
        source, reason = r.body.get("source"), r.body.get("reason")
        self.sent.append((method, path, r.status, source, reason))
        self.log.append(Seen(at, node, method, path, r.status, source, reason))
        if r.body.get("ticket"):
            c = claims(r.body["ticket"])
            self.numbers.append(Number(at, node, c["g"], c["n"], c.get("nb")))
            self.last = r.body["ticket"]
        if r.body.get("pass") and not self.admitted_at:
            self.admitted_at = time.time()

        return client.Response(r.status, r.headers, r.raw)

    def take(self):
        """POST until there is a ticket or a pass, and nothing more."""
        while not (self.ticket or self.pass_token):
            wait = self.look()
            if wait is not None and not self.ticket:
                self.sleep(wait)

    def api(self):
        """One call with the pass in hand -> status, reason. It never goes back to the queue."""
        r = self.send("GET", "/api", {PASS: self.pass_token or ""})
        return r.status, r.reason

    def poll(self):
        """One question with the ticket in hand -> the answer."""
        r = self.send("GET", "/queue", {TICKET: self.ticket})
        if r.status == 200:
            self.keep(r.body)
        return r


class Crowd:
    """Each person on a thread of its own, through the queue as the sample client does it."""

    def __init__(self, rig, nodes, prefix="p"):
        self.rig, self.nodes, self.prefix, self.people, self.threads, self.gone = rig, nodes, prefix, [], [], threading.Event()

    def add(self, n, over=0.0, act=None):
        """n new people, spread over so many seconds. act(person): what they do; default: enter."""
        start, new = time.time(), []
        for i in range(n):
            p = Person(self.rig, "%s%d" % (self.prefix, len(self.people)), self.nodes, self.gone)
            self.people.append(p)
            new.append(p)
            t = threading.Thread(target=self.live, args=(p, act or Person.enter), daemon=True)
            self.threads.append(t)
            time.sleep(max(0, start + over * i / n - time.time()))
            t.start()
        return new

    @staticmethod
    def live(p, act):
        try:
            act(p)
        except Stop:
            p.error = "stopped"
        except Exception as wrong:
            p.error = repr(wrong)

    def join(self, timeout):
        end = time.time() + timeout
        for t in self.threads:
            t.join(max(0, end - time.time()))
        late = sum(t.is_alive() for t in self.threads)
        self.gone.set()
        for t in self.threads:
            t.join(35)
        return late

    def seen(self, **want):
        """Answers with these fields, of all people."""
        return [x for p in self.people for x in list(p.log) if all(getattr(x, k) == v for k, v in want.items())]


def twins(people):
    """Numbers that two people hold: must be empty."""
    who = collections.defaultdict(set)
    for p in people:
        for x in p.numbers:
            who[x.g, x.n].add(p.name)
    return {k: sorted(v) for k, v in who.items() if len(v) > 1}


def stuck(people):
    return [(p.name, p.error, p.sent[-3:]) for p in people if not p.pass_token]


def check_crowd(crowd, late, others=()):
    """others: people outside the crowd whose numbers count too."""
    eq(stuck(crowd.people)[:5], [], "people who never came in")
    eq([(p.name, p.error) for p in crowd.people if p.error][:5], [], "people whose client broke")
    eq(late, 0, "people still at it at the end")
    eq(twins([*crowd.people, *others]), {}, "numbers held by two people")


def state(rig, host="redis"):
    """The hash of the queue in Redis."""
    key = rig.queue_keys()[0]
    got = rig.cli(host, "hgetall", key, password=rig.password).split("\n")
    return dict(zip(got[::2], got[1::2]))


def total(rig, name, nodes=None, queue="loan", **labels):
    """A counter, summed over the nodes. One that never moved is not shown, so a page with nothing of the plugin must not pass for 0."""
    want = "".join(',%s="%s"' % x for x in labels.items())
    pages = {n: rig.metrics(n) for n in nodes or rig.nodes}
    eq([n for n, page in pages.items() if 'recovering{queue="%s"}' % queue not in page], [], "nodes that show nothing of the queue")
    return int(sum(page.get('%s{queue="%s"%s}' % (name, queue, want), 0) for page in pages.values()))
