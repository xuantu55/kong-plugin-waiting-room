"""T9.6, T9.11 and the last line of T9: batch.lua and sync.lua in eight real nginx workers, with a real Redis 7.2.

usage: run-workers.sh batch_hammer
"""
import json
import os
import re
import subprocess
import sys
import time
import traceback
from collections import Counter

ID, FILES, IMAGE = os.environ["WR_ID"], os.environ["WR_FILES"], os.environ["KONG_IMAGE"]
NET, GAP = ID + "-net", 1.5
RESULTS = []


def docker(*args, check=True):
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True).stdout


def case(name, problems):
    RESULTS.append(bool(problems))
    print("%s %s" % ("FAIL" if problems else "ok  ", name))
    for p in problems[:5]:
        print("     " + str(p)[:1500])


class Box:
    def __init__(self, name, **env):
        self.name = ID + "-" + name
        docker("run", "-d", "--label", "wr=" + ID, "--network", NET, "--name", self.name, "-v", FILES + ":/w:ro",
               *[x for k, v in env.items() for x in ("-e", "%s=%s" % (k, v))], IMAGE, "sh", "-c",
               "mkdir -p /tmp/h/logs /tmp/h/c && exec /usr/local/openresty/nginx/sbin/nginx -p /tmp/h/ -c /w/spec/waiting-room/workers/batch_hammer.conf")

    def sh(self, script):
        return docker("exec", self.name, "sh", "-c", "cd /tmp/h/c && " + script, check=False)

    def files(self, prefix, n, timeout):
        end = time.time() + timeout
        while time.time() < end:
            if self.sh("ls | grep -c '^%s\\.[0-9]*$'" % prefix).strip() == str(n):
                return
            time.sleep(0.2)
        raise RuntimeError("no %d files %s: %s %s" % (n, prefix, self.sh("ls; cat error.*"), docker("logs", "--tail", "15", self.name)))

    def calls(self):
        """(sent, pid, take, recovering or -) of every call, by the time it was sent"""
        out = []
        for line in self.sh("cat calls.*").splitlines():
            at, pid, take, rec = line.split()
            out.append((float(at), int(pid), int(take), rec))
        return sorted(out)


def gens():
    seen, bad = [], []
    for start in ("first", "second"):
        box = Box("gens-" + start, WR_MODE="gens", WR_CALLS=6250)
        box.files("gens", 8, 60)
        seen += box.sh("cat gens.*").split()
        docker("rm", "-f", box.name)
    if len(seen) != 100_000:
        bad.append("%d calls, want 100000" % len(seen))
    # 22 characters hold 132 bits: the last one has only two bits of the 16 bytes
    bad += ["not 16 bytes in base64url: %r" % g for g in seen if not re.fullmatch(r"[A-Za-z0-9_-]{21}[AQgw]", g)]
    bad += ["%s came %d times" % x for x in Counter(seen).most_common(3) if x[1] > 1]
    case("T9.11 100,000 calls of 8 workers and two starts: no new_gen twice", bad)


def settled(box):
    end = time.time() + 30
    while time.time() < end:
        if any(c[3] == "0" for c in box.calls()):
            return
        time.sleep(0.5)
    raise RuntimeError("the queue never ended its recovery: %s %s" % (box.calls()[-5:], docker("logs", "--tail", "15", box.name)))


def longest(calls, start):
    good = [c for c in calls if c[3] != "-" and c[0] >= start]
    return max((b[0] - a[0], a[1], b[1]) for a, b in zip(good, good[1:]))


def real():
    docker("run", "-d", "--label", "wr=" + ID, "--network", NET, "--network-alias", "redis", "--name", ID + "-redis", "redis:7.2", "redis-server", "--save", "")
    box = Box("real", WR_MODE="real")
    settled(box)
    time.sleep(4)
    calls = box.calls()
    last = [c for c in calls if c[0] > calls[-1][0] - 3]
    bad = [] if 11 <= len(last) <= 14 else ["%d calls in 3 s, want 12 or 13" % len(last)]
    if len({c[1] for c in last}) != 1:
        bad.append("more than one worker sends: %s" % {c[1] for c in last})
    case("T9.6 a quiet queue: one worker of the node, every 0.25 s", bad)

    box.sh("touch go")
    box.files("out", 8, 40)
    outs = [json.loads(x) for x in box.sh("for f in out.*; do cat $f; echo; done").splitlines() if x]
    guests = [g for o in outs for g in o["guests"]]
    numbers = [g["n"] for g in guests if "n" in g]
    bad = ["%s came %d times" % x for x in Counter(numbers).most_common(3) if x[1] > 1]
    if len(guests) != 5000 or len(numbers) < 4900:
        bad.append("%d guests, %d numbers, errors %s" % (len(guests), len(numbers), Counter(g.get("err") for g in guests)))
    if sum(o["issued"] for o in outs) != len(numbers):
        bad.append("issued_total is %d for %d numbers" % (sum(o["issued"] for o in outs), len(numbers)))
    bad += ["the saved ticket is another one: %s" % g for g in guests if "n" in g and not g["same"]]
    bad += ["the mark is still there: %s" % g for g in guests if not g["free"]]
    takes = [c for c in box.calls() if c[2] > 0]
    if len(takes) > 8 * 40:
        bad.append("%d calls for 5,000 guests: they are not gathered" % len(takes))
    print("     %d numbers, %d takes, Redis tail %s" % (len(numbers), len(takes), docker("exec", ID + "-redis", "redis-cli", "hget", "waiting-room:{wr:q}", "tail").strip()))
    case("T9 8 workers, 5,000 guests, Redis 7.2: no number twice, every ticket saved, every mark gone", bad)

    def many(name, act, want_new, wait=4):
        bad, worst = [], 0
        for i in range(6):
            time.sleep(1.5)
            calls = box.calls()
            holder, start = [c for c in calls if c[2] == 0][-1][1], calls[-1][0]
            act(holder)
            time.sleep(wait)
            calls = box.calls()
            gap = longest(calls, start)
            worst = max(worst, gap[0])
            if gap[0] >= GAP:
                bad.append("round %d: %.2f s without a call, from pid %d to %d" % ((i + 1,) + gap))
            if want_new and calls[-1][1] == holder:
                bad.append("round %d: pid %d still sends" % (i + 1, holder))
            if any(c[3] == "1" for c in calls if c[0] > start):
                bad.append("round %d: the queue went into recovery" % (i + 1))
        print("     longest silence %.2f s" % worst)
        case(name, bad)
    many("T9.6 the worker that holds the lock is killed (kill -9), 6 times: another one goes on within 1.5 s", lambda pid: box.sh("kill -9 %d" % pid), True)
    many("T9.6 reload, 6 times: the leaving worker goes on for 5 s and then stops, no silence of 1.5 s", lambda pid: box.sh("kill -HUP $(cat ../nginx.pid)"), True, 7)
    case("T9 no error in any worker", [e for e in [box.sh("cat error.* 2>/dev/null")] if e.strip()])


def main():
    docker("network", "create", "--label", "wr=" + ID, NET)
    try:
        for part in (gens, real):
            try:
                part()
            except Exception:
                case("%s ran to its end" % part.__name__, [traceback.format_exc()])
    finally:
        docker("rm", "-f", *docker("ps", "-aq", "--filter", "label=wr=" + ID).split(), check=False)
        docker("network", "rm", NET, check=False)
    print("%d cases, %d failed, 0 pending" % (len(RESULTS), sum(RESULTS)))
    sys.exit(any(RESULTS))


if __name__ == "__main__":
    main()
