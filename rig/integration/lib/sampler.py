"""Redis-side state sampler for the integration suite (stdlib only).

Runs inside the python image on the suite network. Every INTERVAL_MS, for
each queue listed in the control file, it runs ONE read-only script on the
primary that serves the queue's slot and records, atomically:
Redis TIME, the leases ZSET and the queue ZSET (members with scores).
It follows MOVED (refreshes its slot map) and ASK (ASKING + retry) itself,
so it never depends on the plugin's Redis client.

Control file (JSON, re-read when it changes):
  {"case": name, "out": path, "queues": [{"rk", "leases", "queue", "slot"}]}
  {"case": null}  -> idle
Output: one JSON object per sample appended to "out":
  {"t": "sec.usec" (Redis TIME), "rk": route_key, "ok": true, "node": ip,
   "l": [[member, "score"], ...], "q": [[member, "score"], ...]}
  {"t": "wall time", "rk": route_key, "ok": false, "err": "..."}
Times and scores stay decimal strings (no float on the way).
"""
import json
import os
import socket
import time

SCRIPT = ("local t = redis.call('TIME') "
          "return {t[1], t[2], "
          "redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES'), "
          "redis.call('ZRANGE', KEYS[2], 0, -1, 'WITHSCORES')}")
TIMEOUT_S = 1.0


class RespError(Exception):
    pass


def encode(args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        if not isinstance(a, bytes):
            a = str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)


class Conn:
    def __init__(self, host, password, timeout=TIMEOUT_S):
        self.host = host
        self.sock = socket.create_connection((host, 6379), timeout=timeout)
        self.buf = b""
        if password:
            self.call("AUTH", password)

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def _line(self):
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise OSError("connection closed")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _exact(self, n):
        while len(self.buf) < n + 2:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise OSError("connection closed")
            self.buf += chunk
        data, self.buf = self.buf[:n], self.buf[n + 2:]
        return data

    def read(self):
        line = self._line()
        t, rest = line[:1], line[1:]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            return RespError(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            return None if n < 0 else self._exact(n).decode()
        if t == b"*":
            n = int(rest)
            return None if n < 0 else [self.read() for _ in range(n)]
        raise OSError("bad RESP type %r" % t)

    def call(self, *args):
        self.sock.sendall(encode(args))
        r = self.read()
        if isinstance(r, RespError):
            raise r
        return r

    def calls(self, cmds):
        self.sock.sendall(b"".join(encode(c) for c in cmds))
        return [self.read() for _ in cmds]


class Sampler:
    def __init__(self, nodes, password, standalone=None):
        self.nodes = nodes
        self.password = password
        self.conns = {}
        self.slot_map = {}  # slot -> host
        # standalone lane: one Redis, no slot map, no MOVED/ASK (LANE env of
        # the sampler container, also seen by `docker exec ... admin`)
        self.standalone = (os.environ.get("LANE") == "standalone"
                           if standalone is None else standalone)

    def conn(self, host):
        c = self.conns.get(host)
        if c is None:
            c = Conn(host, self.password)
            self.conns[host] = c
        return c

    def drop(self, host):
        c = self.conns.pop(host, None)
        if c:
            c.close()

    def refresh(self):
        if self.standalone:
            return
        for host in self.nodes:
            try:
                slots = self.conn(host).call("CLUSTER", "SLOTS")
            except (OSError, RespError):
                self.drop(host)
                continue
            m = {}
            for entry in slots:
                a, b, primary = entry[0], entry[1], entry[2]
                for s in range(a, b + 1):
                    m[s] = primary[0]
            if m:
                self.slot_map = m
                return

    def sample(self, q):
        host = self.slot_map.get(q["slot"]) or self.nodes[0]
        asking = False
        for _ in range(4):
            try:
                c = self.conn(host)
                cmd = ["EVAL_RO", SCRIPT, 2, q["leases"], q["queue"]]
                if asking:
                    r = c.calls([["ASKING"], cmd])[1]
                else:
                    r = c.calls([cmd])[0]
            except (OSError, ValueError) as exc:
                self.drop(host)
                return {"ok": False, "err": "%s: %s" % (host, exc)}
            if isinstance(r, RespError):
                msg = str(r)
                if msg.startswith("MOVED "):
                    host = msg.split()[2].rsplit(":", 1)[0]
                    self.slot_map[q["slot"]] = host
                    asking = False
                    continue
                if msg.startswith("ASK "):
                    host = msg.split()[2].rsplit(":", 1)[0]
                    asking = True
                    continue
                return {"ok": False, "err": "%s: %s" % (host, msg[:120])}
            # exact decimal strings end to end (scores as Redis prints them)
            t = "%d.%06d" % (int(r[0]), int(r[1]))
            pairs = lambda flat: [[flat[i], flat[i + 1]]
                                  for i in range(0, len(flat), 2)]
            return {"ok": True, "t": t, "node": host, "l": pairs(r[2]),
                    "q": pairs(r[3])}
        return {"ok": False, "err": "too many redirects"}


def admin(password, ops):
    """Host-side admin through this RESP client, so the Redis password never
    appears on a command line. ops: list of
      {"op": "cmd", "host", "args", "asking"?, "timeout"?}
      {"op": "probe", "nodes", "q": {"leases", "queue", "slot"}}
      {"op": "migrate", "src", "dst", "slot"}   all keys of a slot, MIGRATE
    Returns a list of {"ok": bool, "r"|"err"}."""
    out = []
    conns = {}

    def conn(host, timeout):
        c = conns.get(host)
        if c is None:
            c = Conn(host, password, timeout)
            conns[host] = c
        c.sock.settimeout(timeout)
        return c

    for op in ops:
        try:
            if op["op"] == "cmd":
                c = conn(op["host"], op.get("timeout", 5.0))
                cmds = ([["ASKING"]] if op.get("asking") else []) + [op["args"]]
                r = c.calls(cmds)[-1]
                if isinstance(r, RespError):
                    out.append({"ok": False, "err": str(r)})
                else:
                    out.append({"ok": True, "r": r})
            elif op["op"] == "probe":
                s = Sampler(op["nodes"], password)
                s.refresh()
                out.append({"ok": True, "r": s.sample(op["q"])})
            elif op["op"] == "migrate":
                src = conn(op["src"], 10.0)
                moved = 0
                while True:
                    keys = src.call("CLUSTER", "GETKEYSINSLOT", op["slot"], 100)
                    if not keys:
                        break
                    src.call("MIGRATE", op["dst"], 6379, "", 0, 5000,
                             "AUTH", password, "KEYS", *keys)
                    moved += len(keys)
                out.append({"ok": True, "r": moved})
            else:
                out.append({"ok": False, "err": "unknown op"})
        except (OSError, ValueError, RespError) as exc:
            conns.pop(op.get("host") or op.get("src"), None)
            out.append({"ok": False, "err": str(exc)[:300]})
    for c in conns.values():
        c.close()
    return out


def read_control(path):
    try:
        with open(path) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {"case": None}


def main():
    with open(os.environ["SECRET_FILE"]) as fh:
        password = fh.read().strip()
    nodes = os.environ["NODES"].split()
    control = os.environ["CONTROL"]
    interval = int(os.environ.get("INTERVAL_MS", "200")) / 1000.0
    s = Sampler(nodes, password)
    raw_seen = None
    ctl = {"case": None}
    out = None
    last_refresh = 0.0
    while True:
        # Compare content, not mtime: bind mounts may have 1 s mtime resolution.
        try:
            with open(control) as fh:
                raw = fh.read()
        except OSError:
            raw = ""
        if raw != raw_seen:
            raw_seen = raw
            ctl = read_control(control)
            if out:
                out.close()
                out = None
            if ctl.get("case"):
                out = open(ctl["out"], "a", buffering=1)
                s.refresh()
        if not ctl.get("case"):
            time.sleep(0.1)
            continue
        if time.time() - last_refresh > 2.0:
            s.refresh()
            last_refresh = time.time()
        start = time.time()
        for q in ctl["queues"]:
            row = s.sample(q)
            row["rk"] = q["rk"]
            if not row["ok"]:
                row["t"] = "%.6f" % time.time()
            out.write(json.dumps(row, separators=(",", ":")) + "\n")
        left = interval - (time.time() - start)
        if left > 0:
            time.sleep(left)


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "admin":
        with open(os.environ["SECRET_FILE"]) as fh:
            secret = fh.read().strip()
        print(json.dumps(admin(secret, json.load(sys.stdin))))
    else:
        main()
