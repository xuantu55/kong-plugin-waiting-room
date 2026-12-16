"""Parameters, case catalog, compose model and key derivation for the
storage integration suite. Pure functions only (unit-tested offline).
"""
import hashlib
import json
import math
import os

import rigconf

# name -> (default, type); every parameter is an environment variable of the
# same name (run.sh maps --foo-bar VALUE onto FOO_BAR).
PARAMS = {
    "PLUGIN_DIR": ("", str),              # default: <repo>/kong/plugins/waiting-room
    "EXTRA_LUA_DIR": ("", str),           # extra Lua path (e.g. a library)
    "KONG_IMAGE": ("kong:3.9.1", str),
    "REDIS_IMAGE": ("redis:7.2", str),
    "SAMPLER_IMAGE": ("python:3.12-alpine", str),
    "IT_SUBNET_PREFIX": ("172.29.214", str),
    "REPLICAS_PER_PRIMARY": (1, int),
    "NODE_TIMEOUT_MS": (5000, int),
    "CASES": ("all", str),                # comma list or "all"
    "REDIS_TIMEOUT_MS": (2000, int),      # plugin redis_timeout (schema default)
    "LEASE_TTL_S": (30, int),
    "RECOVER_TIMEOUT_S": (60.0, float),   # the only gated timing
    "SAMPLE_INTERVAL_MS": (200, int),
    "KILL_HOLD_S": (20, int),
    "PAUSE_HOLD_S": (35, int),
    "WARMUP_S": (5, int),
    "POST_FAULT_S": (10, int),
    "AMBIG_REDIS_TIMEOUT_MS": (1000, int),
    "AMBIG_BLOCK_MS": (3000, int),
    "CONCURRENCY_THREADS": (200, int),
    "HANG_GUARD_S": (30.0, float),        # a call longer than this = hang
    "CASE_TIMEOUT_S": (420, int),
    "RESTY_SHDICTS": ("waiting_room_store 16m,kong_locks 4m,kong 4m", str),
    "AMBIG_ATTEMPTS": (3, int),           # setups per step until the write executed
    "MIN_CASE_SAMPLES": (1, int),         # ok Redis samples per queue while the driver runs
    "MIN_LOAD_SAMPLES": (10, int),        # ... per queue while load loops run
    "MIN_POST_PROMOTION_SAMPLES": (5, int),  # ... per affected queue after promotion
    # Strict by default. Opt-in expected failures (expected_failure_current_client)
    # for the documented defects of today's client: see OLD_CLIENT_XFAIL.
    "XFAIL_CASES": ("none", str),
    # Topology of the Redis under test: "cluster" (default, 3 primaries + replicas)
    # or "standalone" (one Redis, no cluster mode, no replicas).
    "LANE": ("cluster", str),
}

LANES = ("cluster", "standalone")

# The value that reproduces the old-client result (README). Only these cases
# can be expected failures, and only on XFAIL_ASSERTIONS in itverify.
OLD_CLIENT_XFAIL = "ambiguous_pause,ambiguous_late,failover_kill,failover_pause"

CASES = (
    "lifecycle",
    "concurrency",
    "replay",
    "multi_shard",
    "config_digest",
    "script_flush",
    "reshard",
    "ambiguous_pause",
    "ambiguous_late",
    "no_quorum",
    "unreachable",
    "failover_kill",
    "failover_pause",
)

# The only cases the standalone lane may run (the others need slots, replicas
# or a cluster fault injector). Also its default case list.
STANDALONE_CASES = (
    "lifecycle",
    "concurrency",
    "replay",
    "config_digest",
    "script_flush",
    "unreachable",
)

PRIMARIES = 3
DRIVER_IP_SUFFIX = 5
SAMPLER_IP_SUFFIX = 7
BLACKHOLE_IP_SUFFIXES = (250, 251, 252)
REFUSED_PORT = 6390
PROJECT_PREFIX = "wr-it-"
PLUGIN_MOUNT = "/usr/local/share/lua/5.1/kong/plugins/waiting-room"


def load_params(env=None, repo_root=""):
    env = os.environ if env is None else env
    out = {}
    for name, (default, typ) in PARAMS.items():
        raw = env.get(name, "")
        if raw == "":
            out[name] = default
            continue
        try:
            out[name] = typ(raw)
        except ValueError:
            raise SystemExit("it: %s must be %s, got %r" % (name, typ.__name__, raw))
        if typ is not str and not math.isfinite(out[name]):
            raise SystemExit("it: %s must be a finite number" % name)
    if not out["PLUGIN_DIR"]:
        out["PLUGIN_DIR"] = os.path.join(repo_root, "kong", "plugins", "waiting-room")
    out["PLUGIN_DIR"] = os.path.abspath(out["PLUGIN_DIR"])
    if out["EXTRA_LUA_DIR"]:
        out["EXTRA_LUA_DIR"] = os.path.abspath(out["EXTRA_LUA_DIR"])
    validate(out)
    return out


def lane(p):
    return p.get("LANE", "cluster")


def is_standalone(p):
    return lane(p) == "standalone"


def lane_cases(p):
    """The cases the lane of p may run, in catalog order."""
    return STANDALONE_CASES if is_standalone(p) else CASES


def selected_cases(p):
    if p["CASES"] == "all":
        return list(lane_cases(p))
    return [c.strip() for c in p["CASES"].split(",") if c.strip()]


def xfail_cases(p):
    if p["XFAIL_CASES"].strip() in ("none", ""):
        return set()
    return set(c.strip() for c in p["XFAIL_CASES"].split(",") if c.strip())


def validate(p):
    errors = []
    if lane(p) not in LANES:
        raise SystemExit("it: invalid parameters:\n  LANE must be one of %s, got %r"
                         % (", ".join(LANES), lane(p)))
    if not selected_cases(p):
        errors.append("CASES selects no case (use \"all\" or a comma list)")
    for c in selected_cases(p):
        if c not in CASES:
            errors.append("unknown case %r (known: %s)" % (c, ", ".join(CASES)))
        elif c not in lane_cases(p):
            errors.append("case %r cannot run on the %s lane (allowed: %s)"
                          % (c, lane(p), ", ".join(lane_cases(p))))
    allowed = OLD_CLIENT_XFAIL.split(",")
    for c in sorted(xfail_cases(p)):
        if c not in allowed:
            errors.append("XFAIL_CASES: %r cannot be an expected failure (allowed: %s)"
                          % (c, ", ".join(allowed)))
        elif c not in lane_cases(p):
            errors.append("XFAIL_CASES: %r cannot run on the %s lane (the lane is strict)"
                          % (c, lane(p)))
    if p["AMBIG_ATTEMPTS"] < 1:
        errors.append("AMBIG_ATTEMPTS must be >= 1")
    if not 1 <= p["REPLICAS_PER_PRIMARY"] <= 2:
        errors.append("REPLICAS_PER_PRIMARY must be 1..2")
    for name in ("REDIS_TIMEOUT_MS", "AMBIG_REDIS_TIMEOUT_MS"):
        if not 1 <= p[name] <= 60000:
            errors.append("%s must be 1..60000" % name)
    if p["AMBIG_BLOCK_MS"] <= p["AMBIG_REDIS_TIMEOUT_MS"]:
        errors.append("AMBIG_BLOCK_MS must exceed AMBIG_REDIS_TIMEOUT_MS")
    if p["AMBIG_BLOCK_MS"] >= 4500:
        errors.append("AMBIG_BLOCK_MS must stay below 4500 (Redis busy threshold"
                      " and cluster-node-timeout margin)")
    if p["AMBIG_BLOCK_MS"] > p["NODE_TIMEOUT_MS"] - 1500:
        errors.append("AMBIG_BLOCK_MS must stay at least 1500 below NODE_TIMEOUT_MS"
                      " (a stalled node must not be flagged as failing)")
    for name in ("LEASE_TTL_S", "KILL_HOLD_S", "PAUSE_HOLD_S", "SAMPLE_INTERVAL_MS",
                 "CONCURRENCY_THREADS", "CASE_TIMEOUT_S"):
        if p[name] < 1:
            errors.append("%s must be >= 1" % name)
    if p["RECOVER_TIMEOUT_S"] <= 0:
        errors.append("RECOVER_TIMEOUT_S must be > 0")
    parts = p["IT_SUBNET_PREFIX"].split(".")
    if len(parts) != 3 or not all(x.isdigit() and 0 <= int(x) <= 255 for x in parts):
        errors.append("IT_SUBNET_PREFIX must look like 172.29.214")
    elif p["IT_SUBNET_PREFIX"] == "172.29.213":
        errors.append("IT_SUBNET_PREFIX 172.29.213 belongs to the failover rig")
    if errors:
        raise SystemExit("it: invalid parameters:\n  " + "\n  ".join(errors))


def rig_params(p):
    """The subset rigconf/fault expect (same names as the failover rig)."""
    return {
        "REPLICAS_PER_PRIMARY": p["REPLICAS_PER_PRIMARY"],
        "NODE_TIMEOUT_MS": p["NODE_TIMEOUT_MS"],
        "MIN_REPLICAS_TO_WRITE": 0,
        "RIG_SUBNET_PREFIX": p["IT_SUBNET_PREFIX"],
        "SCENARIO": "none",
        "FAULT_AT_S": 0,
        "HOLD_S": 1,
        "FAULT_ROUTE": 1,
    }


def ip(p, suffix):
    return "%s.%d" % (p["IT_SUBNET_PREFIX"], suffix)


def nodes(p):
    """[(service_name, ip)] of the Redis nodes of the lane: the cluster nodes,
    or the single standalone Redis (same address as cluster node 1)."""
    if is_standalone(p):
        return [("redis-1", ip(p, rigconf.REDIS_IP_BASE + 1))]
    return rigconf.redis_nodes(rig_params(p))


def standalone_redis_conf(password, slowlog_slower_than_us=None):
    """redis.conf of the standalone lane: one plain Redis, no cluster mode, no
    replication. Auth like the cluster lane (requirepass)."""
    lines = [
        "port 6379",
        "bind 0.0.0.0",
        "protected-mode no",
        "appendonly no",
        'save ""',
        "requirepass %s" % password,
    ]
    if slowlog_slower_than_us is not None:
        lines += ["slowlog-log-slower-than %d" % slowlog_slower_than_us,
                  "slowlog-max-len 1024"]
    return "\n".join(lines + [""])


# -- key derivation (mirrors redis_v7_keys.lua, checked by a test vector) ----
def md5_hex(text):
    return hashlib.md5(text.encode()).hexdigest()


def owner_tag(route_key):
    return md5_hex("route:" + route_key)


def queue_keys(route_key):
    base = "wr:v7:{%s}" % owner_tag(route_key)
    return {s: base + ":" + s for s in
            ("meta", "queue", "leases", "poll_times", "eta", "claims",
             "claim_expiries")}


def route_slot(route_key):
    return rigconf.key_slot(owner_tag(route_key))


def member(route_key, kind, value):
    prefix = {"queue": "q", "lease": "l", "claim": "c"}[kind]
    rk = route_key.encode()
    v = value.encode()
    pre = b"member:" + kind.encode() + b":" + str(len(rk)).encode() + b":" + rk \
        + b":" + str(len(v)).encode() + b":" + v
    return "%s:%s:%s" % (prefix, owner_tag(route_key), hashlib.md5(pre).hexdigest())


def pick_route_keys(prefix, slot_owner_of, wanted):
    """Deterministic route keys whose slots land on wanted primaries.

    slot_owner_of(slot) -> primary id (or None); wanted: list of primary ids
    (one entry per queue, repeats allowed). Slots never repeat.
    """
    out = []
    used = set()
    i = 0
    for target in wanted:
        while True:
            i += 1
            if i > 200000:
                raise RuntimeError("cannot place a queue on %s" % target)
            rk = "%s-%d" % (prefix, i)
            slot = route_slot(rk)
            if slot in used:
                continue
            if slot_owner_of(slot) == target:
                used.add(slot)
                out.append(rk)
                break
    return out


def pick_warm_route_key(prefix, owner_ip_of_slot, owner_ip, avoid_slot):
    """Throwaway route key whose slot is owned by owner_ip, not avoid_slot."""
    for i in range(1, 200001):
        rk = "%s-%d" % (prefix, i)
        slot = route_slot(rk)
        if slot != avoid_slot and owner_ip_of_slot(slot) == owner_ip:
            return rk
    raise RuntimeError("cannot place a warm queue on %s" % owner_ip)


# -- compose -----------------------------------------------------------------
def compose(p, project, run_dir, it_dir):
    rp = rig_params(p)
    pre = p["IT_SUBNET_PREFIX"]
    labels = {"wr-it.project": project}
    services, volumes = {}, {}
    for name, node_ip in nodes(p):
        vol = "%s-data" % name
        volumes[vol] = {"labels": labels}
        services[name] = {
            "image": p["REDIS_IMAGE"],
            "pull_policy": "never",
            "command": ["redis-server", "/it/redis.conf"],
            "volumes": ["%s/gen/%s.conf:/it/redis.conf:ro" % (run_dir, name),
                        "%s:/data" % vol],
            "networks": {"it": {"ipv4_address": node_ip}},
            "labels": labels,
            "restart": "no",
        }
    driver_vols = [
        "%s:%s:ro" % (p["PLUGIN_DIR"], PLUGIN_MOUNT),
        "%s/lua:/it/lua:ro" % it_dir,
        "%s:/out" % run_dir,
    ]
    if p["EXTRA_LUA_DIR"]:
        driver_vols.append("%s:/it/extra:ro" % p["EXTRA_LUA_DIR"])
    services["driver"] = {
        "image": p["KONG_IMAGE"],
        "pull_policy": "never",
        "entrypoint": ["sleep", "infinity"],
        "user": "root",
        "volumes": driver_vols,
        "networks": {"it": {"ipv4_address": ip(p, DRIVER_IP_SUFFIX)}},
        "ulimits": {"nofile": {"soft": 65536, "hard": 65536}},
        "labels": labels,
        "restart": "no",
        "init": True,
    }
    sampler_env = {
        "SECRET_FILE": "/out/gen/secret",
        "NODES": " ".join(n_ip for _, n_ip in nodes(p)),
        "CONTROL": "/out/sampler/control.json",
        "INTERVAL_MS": str(p["SAMPLE_INTERVAL_MS"]),
    }
    if is_standalone(p):
        sampler_env["LANE"] = "standalone"   # no CLUSTER SLOTS / MOVED handling
    services["sampler"] = {
        "image": p["SAMPLER_IMAGE"],
        "pull_policy": "never",
        "command": ["python3", "-u", "/it/lib/sampler.py"],
        "environment": sampler_env,
        "volumes": ["%s/lib:/it/lib:ro" % it_dir, "%s:/out" % run_dir],
        "networks": {"it": {"ipv4_address": ip(p, SAMPLER_IP_SUFFIX)}},
        "labels": labels,
        "restart": "no",
    }
    for name, svc in services.items():
        svc["container_name"] = "%s-%s" % (project, name)
    return {
        "name": project,
        "services": services,
        "networks": {"it": {
            "name": project,
            "driver": "bridge",
            "labels": labels,
            "ipam": {"config": [{"subnet": "%s.0/24" % pre,
                                 "ip_range": "%s.128/25" % pre}]},
        }},
        "volumes": volumes,
    }


def resty_args(p, spec_path):
    args = ["resty", "-c", "4096", "--errlog-level", "error"]
    for item in p["RESTY_SHDICTS"].split(","):
        item = item.strip()
        if item:
            args += ["--shdict", item]
    args += ["-I", "/it/lua"]
    if p["EXTRA_LUA_DIR"]:
        args += ["-I", "/it/extra"]
    args += ["/it/lua/driver.lua", spec_path]
    return args


def case_spec(p, case, run_id, queues, out_dir, extra=None):
    spec = {
        "case": case,
        "run_id": run_id,
        "lane": lane(p),
        "seeds": [{"host": n_ip, "port": 6379} for _, n_ip in nodes(p)],
        "secret_file": "/out/gen/secret",
        "redis_timeout": p["REDIS_TIMEOUT_MS"],
        "lease_ttl": p["LEASE_TTL_S"],
        "queues": queues,
        "out_dir": out_dir,
        "ctl_dir": out_dir + "/ctl",
        "params": {k: p[k] for k in (
            "RECOVER_TIMEOUT_S", "WARMUP_S", "POST_FAULT_S", "AMBIG_REDIS_TIMEOUT_MS",
            "AMBIG_BLOCK_MS", "AMBIG_ATTEMPTS", "CONCURRENCY_THREADS", "HANG_GUARD_S", "KILL_HOLD_S",
            "PAUSE_HOLD_S")},
        "driver_ip": ip(p, DRIVER_IP_SUFFIX),
        "refused_port": REFUSED_PORT,
        "blackhole_ips": [ip(p, s) for s in BLACKHOLE_IP_SUFFIXES],
    }
    if is_standalone(p):
        # one endpoint, no seeds: the driver builds redis_host/redis_port from it
        node_ip = nodes(p)[0][1]
        spec["seeds"] = []
        spec["redis"] = {"host": node_ip, "port": 6379}
    spec.update(extra or {})
    return spec


def dumps(obj):
    return json.dumps(obj, indent=1, sort_keys=True)
