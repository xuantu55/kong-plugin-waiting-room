"""Redis Cluster inspection through `docker exec ... redis-cli` (host side).

The password travels in the environment of the `docker exec` caller
(`-e REDISCLI_AUTH` with no value): it is on no command line, neither on the
host nor inside the container.
"""
import os
import subprocess

SLOT_COUNT = 16384


def redis_cli(container, password, args, timeout=3.0):
    """Run redis-cli on the node itself (127.0.0.1). Returns stdout or None."""
    cmd = ["docker", "exec", "-e", "REDISCLI_AUTH", container,
           "redis-cli", "-h", "127.0.0.1", "-p", "6379"] + list(args)
    env = dict(os.environ, REDISCLI_AUTH=password)
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    except subprocess.TimeoutExpired:
        return None
    if res.returncode != 0:
        return None
    return res.stdout


def parse_cluster_nodes(text):
    """Parse CLUSTER NODES output into a list of dicts."""
    nodes = []
    for line in (text or "").splitlines():
        parts = line.split()
        if len(parts) < 8:
            continue
        addr = parts[1].split("@", 1)[0].split(",", 1)[0]
        host, _, port = addr.rpartition(":")
        flags = set(parts[2].split(","))
        slots = []
        for item in parts[8:]:
            if item.startswith("["):
                continue  # migrating/importing markers
            if "-" in item:
                a, b = item.split("-", 1)
                slots.append((int(a), int(b)))
            else:
                slots.append((int(item), int(item)))
        nodes.append({
            "id": parts[0],
            "ip": host,
            "port": int(port) if port.isdigit() else 0,
            "flags": flags,
            "master_id": None if parts[3] == "-" else parts[3],
            "link": parts[7],
            "slots": slots,
        })
    return nodes


def slot_owner(nodes, slot):
    """The node currently serving `slot` according to this view (or None)."""
    for n in nodes:
        if "master" not in n["flags"]:
            continue
        for a, b in n["slots"]:
            if a <= slot <= b:
                return n
    return None


def parse_info(text):
    out = {}
    for line in (text or "").splitlines():
        line = line.strip()
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k] = v
    return out


def topology_problems(nodes, primaries, replicas_per_primary):
    """Return a list of human-readable problems; empty list means healthy."""
    problems = []
    total = primaries * (1 + replicas_per_primary)
    if len(nodes) != total:
        problems.append("known nodes %d != %d" % (len(nodes), total))
    masters = [n for n in nodes if "master" in n["flags"] and n["slots"]]
    if len(masters) != primaries:
        problems.append("primaries with slots %d != %d" % (len(masters), primaries))
    covered = sum(b - a + 1 for n in masters for a, b in n["slots"])
    if covered != SLOT_COUNT:
        problems.append("slots covered %d != %d" % (covered, SLOT_COUNT))
    for n in nodes:
        bad = n["flags"] & {"fail", "fail?", "handshake", "noaddr"}
        if bad:
            problems.append("%s flags %s" % (n["ip"], ",".join(sorted(bad))))
        if n["link"] != "connected" and "myself" not in n["flags"]:
            problems.append("%s link %s" % (n["ip"], n["link"]))
    for m in masters:
        reps = [n for n in nodes if n["master_id"] == m["id"]
                and ("slave" in n["flags"] or "replica" in n["flags"])]
        if len(reps) != replicas_per_primary:
            problems.append("%s has %d replicas" % (m["ip"], len(reps)))
    return problems
