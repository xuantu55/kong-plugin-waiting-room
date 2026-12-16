"""Rig parameters and generated artefacts (compose file, Kong config, targets).

Pure functions only: nothing here talks to Docker, so it is unit-testable.
"""
import hashlib
import json
import math
import os
import uuid

import kongverdict

# name -> (default, type). Every parameter can be set by environment variable
# of the same name (run.sh maps its --flags onto these).
PARAMS = {
    "PLUGIN_DIR": ("", str),            # default: <repo>/kong/plugins/waiting-room
    "EXTRA_LUA_DIR": ("", str),
    "KONG_IMAGE": ("kong:3.9.1", str),
    "REDIS_IMAGE": ("redis:7.2", str),
    "K6_IMAGE": ("grafana/k6:0.54.0", str),
    "BACKEND_IMAGE": ("python:3.12-alpine", str),
    "REPLICAS_PER_PRIMARY": (2, int),
    "NODE_TIMEOUT_MS": (5000, int),
    "MIN_REPLICAS_TO_WRITE": (0, int),
    "KONG_WORKERS": (4, int),
    "ROUTES": (6, int),
    "LIMIT": (3, int),
    "QUEUE_MAX_SIZE": (500, int),
    "BACKEND_LATENCY_MS": (300, int),
    "RATE": (30, int),
    "DURATION_S": (90, int),
    "FAULT_AT_S": (25, int),
    "HOLD_S": (35, int),
    "FAULT_ROUTE": (1, int),            # 1-based route whose primary is faulted
    "RECOVERY_BUDGET_S": (10.0, float),
    "PLUGIN_CONFIG_OVERRIDES": ("", str),
    "SCENARIO": ("none", str),
    "RIG_SUBNET_PREFIX": ("172.29.213", str),  # /24, fixed addresses inside it
    "SAMPLE_INTERVAL_MS": (500, int),
    # Load-validity gates (see README "Verdict").
    "MIN_REQUESTS_PER_ROUTE": (20, int),      # before the fault and after recovery
    "MIN_LEASE_SAMPLES": (20, int),           # valid Redis samples per route
    "DROPPED_TOLERANCE_PCT": (0.5, float),    # k6 dropped iterations / scheduled
    "MAX_CLOCK_DRIFT_MS": (250.0, float),     # VM-host offset change during the run
    "MAX_DEADLINE_FLOWS_PCT": (0.0, float),   # flows that hit their own deadline, % of flows
    "MAX_STALL_503_PCT": (1.0, float),        # worker-stall: safe 503 % above the baseline
}

# Plugin fields the rig owns: the oracles (limit check, per-route lease keys,
# X-Client-ID duplicate detection, safe-503 contract) and the secret handling
# depend on them, so PLUGIN_CONFIG_OVERRIDES may not change them.
RIG_OWNED_FIELDS = (
    "limit", "capacity_group", "strategy", "redis_mode", "wait_mode",
    "unique_by", "header_name", "redis_password", "queue_token_secret",
    "fail_policy", "queue_max_size",
)

# Any override key containing one of these is refused too (secrets must never
# be stored in run files).
SECRET_WORDS = ("secret", "password")

# kong-kill and worker-stall act on the Kong pod and exist only on the k8s rig.
SCENARIOS = ("none", "kill", "pause", "partition") + kongverdict.SCENARIOS
PRIMARIES = 3
ROUTE_NS = uuid.UUID("6f1d3c52-8a57-4f0e-9a43-0d6b1b1e7a10")
KONG_IP_SUFFIX = 5
BACKEND_IP_SUFFIX = 6
SAMPLER_IP_SUFFIX = 7
REDIS_IP_BASE = 10  # redis-1 -> .11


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
            raise SystemExit("rig: %s must be %s, got %r" % (name, typ.__name__, raw))
        if typ is not str and not math.isfinite(out[name]):
            raise SystemExit("rig: %s must be a finite number, got %r" % (name, raw))
    if not out["PLUGIN_DIR"]:
        out["PLUGIN_DIR"] = os.path.join(repo_root, "kong", "plugins", "waiting-room")
    ov = out["PLUGIN_CONFIG_OVERRIDES"]
    if ov.startswith("@"):
        path = ov[1:]
        if not os.path.isabs(path) and repo_root:
            path = os.path.join(repo_root, path)
        try:
            with open(path) as fh:
                out["PLUGIN_CONFIG_OVERRIDES"] = json.dumps(json.load(fh), sort_keys=True)
        except (OSError, ValueError) as exc:
            raise SystemExit("rig: PLUGIN_CONFIG_OVERRIDES file %s: %s" % (path, exc))
    validate(out)
    return out


def validate(p):
    errors = []
    for name, (_, typ) in PARAMS.items():
        if typ is not str and not math.isfinite(p[name]):
            errors.append("%s must be a finite number" % name)
    if errors:  # comparisons below are meaningless with NaN
        raise SystemExit("rig: invalid parameters:\n  " + "\n  ".join(errors))
    if p["SCENARIO"] not in SCENARIOS:
        errors.append("SCENARIO must be one of %s" % ", ".join(SCENARIOS))
    if not 1 <= p["REPLICAS_PER_PRIMARY"] <= 4:
        errors.append("REPLICAS_PER_PRIMARY must be 1..4")
    if p["ROUTES"] < 2 or p["ROUTES"] > 60:
        errors.append("ROUTES must be 2..60")
    if not 1 <= p["FAULT_ROUTE"] <= p["ROUTES"]:
        errors.append("FAULT_ROUTE must be 1..ROUTES")
    for name in ("LIMIT", "RATE", "DURATION_S", "KONG_WORKERS", "NODE_TIMEOUT_MS"):
        if p[name] < 1:
            errors.append("%s must be >= 1" % name)
    if p["MIN_REPLICAS_TO_WRITE"] < 0:
        errors.append("MIN_REPLICAS_TO_WRITE must be >= 0")
    if p["SCENARIO"] != "none":
        if not 0 < p["FAULT_AT_S"] < p["DURATION_S"]:
            errors.append("FAULT_AT_S must be inside (0, DURATION_S)")
        if p["HOLD_S"] < 1:
            errors.append("HOLD_S must be >= 1")
    window_s = 2 * kongverdict.WINDOW_MS // 1000
    if p["SCENARIO"] == "kong-kill":
        need = p["FAULT_AT_S"] + kongverdict.lease_ttl_s(p) + kongverdict.CAPACITY_EXTRA_S \
            + window_s
        if p["DURATION_S"] < need:
            errors.append("kong-kill needs DURATION_S >= FAULT_AT_S + lease_ttl + %d + %d = %.0f"
                          " (time to see capacity come back)"
                          % (kongverdict.CAPACITY_EXTRA_S, window_s, need))
    if p["SCENARIO"] == "worker-stall":
        need = p["FAULT_AT_S"] + p["HOLD_S"] + window_s
        if p["DURATION_S"] < need:
            errors.append("worker-stall needs DURATION_S >= FAULT_AT_S + HOLD_S + %d = %d"
                          % (window_s, need))
        if p["KONG_WORKERS"] < 2:
            errors.append("worker-stall needs KONG_WORKERS >= 2")
    if not 0 <= p["MAX_STALL_503_PCT"] <= 100:
        errors.append("MAX_STALL_503_PCT must be 0..100")
    if not 0 <= p["MAX_DEADLINE_FLOWS_PCT"] <= 100:
        errors.append("MAX_DEADLINE_FLOWS_PCT must be 0..100")
    if p["RECOVERY_BUDGET_S"] < 0:
        errors.append("RECOVERY_BUDGET_S must be >= 0 (0 disables)")
    if p["PLUGIN_CONFIG_OVERRIDES"]:
        try:
            ov = json.loads(p["PLUGIN_CONFIG_OVERRIDES"])
            if not isinstance(ov, dict):
                errors.append("PLUGIN_CONFIG_OVERRIDES must be a JSON object")
            else:
                owned = sorted(k for k in ov if k in RIG_OWNED_FIELDS
                               or any(w in str(k).lower() for w in SECRET_WORDS))
                if owned:
                    errors.append("PLUGIN_CONFIG_OVERRIDES may not set rig-owned or secret-like fields: %s"
                                  " (use the rig parameter, e.g. LIMIT, instead)"
                                  % ", ".join(owned))
        except ValueError:
            errors.append("PLUGIN_CONFIG_OVERRIDES is not valid JSON")
    for name in ("MIN_REQUESTS_PER_ROUTE", "MIN_LEASE_SAMPLES"):
        if p[name] < 0:
            errors.append("%s must be >= 0" % name)
    parts = p["RIG_SUBNET_PREFIX"].split(".")
    if len(parts) != 3 or not all(x.isdigit() and 0 <= int(x) <= 255 for x in parts):
        errors.append("RIG_SUBNET_PREFIX must look like 172.29.213")
    if errors:
        raise SystemExit("rig: invalid parameters:\n  " + "\n  ".join(errors))


def node_count(p):
    return PRIMARIES * (1 + p["REPLICAS_PER_PRIMARY"])


def redis_nodes(p):
    """[(service_name, ip)] in creation order; the first 3 become primaries."""
    pre = p["RIG_SUBNET_PREFIX"]
    return [("redis-%d" % i, "%s.%d" % (pre, REDIS_IP_BASE + i))
            for i in range(1, node_count(p) + 1)]


def ip(p, suffix):
    return "%s.%d" % (p["RIG_SUBNET_PREFIX"], suffix)


def routes(p):
    """Deterministic route catalog: same ids (and Redis slots) on every run."""
    out = []
    for i in range(1, p["ROUTES"] + 1):
        rid = str(uuid.uuid5(ROUTE_NS, "route-%d" % i))
        sid = str(uuid.uuid5(ROUTE_NS, "service-%d" % i))
        owner = rid + ":" + sid
        tag = hashlib.md5(("route:" + owner).encode()).hexdigest()
        out.append({
            "index": i,
            "name": "rig-q%d" % i,
            "path": "/rig/q%d" % i,
            "route_id": rid,
            "service_id": sid,
            "owner": owner,
            "owner_tag": tag,
            "slot": key_slot(tag),
            "leases_key": "wr:v7:{%s}:leases" % tag,
        })
    return out


def _crc16(data):
    crc = 0
    for byte in data:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) if crc & 0x8000 else (crc << 1)
            crc &= 0xFFFF
    return crc


def key_slot(key):
    """Redis Cluster hash slot (honours {hash tags})."""
    s = key.find("{")
    if s >= 0:
        e = key.find("}", s + 1)
        if e > s + 1:
            key = key[s + 1:e]
    return _crc16(key.encode()) % 16384


def redis_conf(p, node_ip, password, debug_command=False, slowlog_slower_than_us=None):
    """debug_command: the integration suite stalls a node with DEBUG SLEEP
    (rig/integration ambiguous_late); the failover rig leaves it off.
    slowlog_slower_than_us (suite only, with debug_command): log only commands at
    least this long, so the SLOWLOG proof of the block is kept."""
    return "\n".join([
        "port 6379",
        "bind 0.0.0.0",
        "protected-mode no",
        "cluster-enabled yes",
        "cluster-config-file /data/nodes.conf",
        "cluster-node-timeout %d" % p["NODE_TIMEOUT_MS"],
        "cluster-announce-ip %s" % node_ip,
        "cluster-require-full-coverage yes",
        "cluster-replica-validity-factor 10",
        "min-replicas-to-write %d" % p["MIN_REPLICAS_TO_WRITE"],
        "min-replicas-max-lag 10",
        "appendonly no",
        'save ""',
        "requirepass %s" % password,
        "masterauth %s" % password,
    ] + (["enable-debug-command yes"] if debug_command else []) + (
        ["slowlog-log-slower-than %d" % slowlog_slower_than_us,
         "slowlog-max-len 1024"]
        if debug_command and slowlog_slower_than_us is not None else []) + [
        "",
    ])


def plugin_config(p, password, token_secret):
    """Only what the rig needs; every other field keeps the schema default.

    Each key here is documented in README ("Plugin configuration").
    """
    seeds = [{"host": node_ip, "port": 6379} for _, node_ip in redis_nodes(p)]
    conf = {
        "strategy": "redis",
        "redis_mode": "cluster",
        "redis_cluster_seeds": seeds,
        "redis_password": password,
        "fail_policy": "fail_closed",
        "wait_mode": "polling",
        "limit": p["LIMIT"],
        "queue_max_size": p["QUEUE_MAX_SIZE"],
        "unique_by": "header",
        "header_name": "X-Client-ID",
        "queue_token_secret": token_secret,
    }
    if p["PLUGIN_CONFIG_OVERRIDES"]:
        conf.update(json.loads(p["PLUGIN_CONFIG_OVERRIDES"]))
    return conf


def kong_config(p, password, token_secret):
    upstream = "http://%s:8080" % ip(p, BACKEND_IP_SUFFIX)
    services, rts, plugins = [], [], []
    conf = plugin_config(p, password, token_secret)
    for r in routes(p):
        services.append({"id": r["service_id"], "name": r["name"], "url": upstream,
                         "connect_timeout": 2000, "read_timeout": 30000,
                         "write_timeout": 30000, "retries": 0})
        rts.append({"id": r["route_id"], "name": r["name"],
                    "service": {"id": r["service_id"]},
                    "paths": [r["path"]], "strip_path": False,
                    "protocols": ["http"]})
        plugins.append({"id": str(uuid.uuid5(ROUTE_NS, "plugin-%d" % r["index"])),
                        "name": "waiting-room", "route": {"id": r["route_id"]},
                        "config": conf})
    return {"_format_version": "3.0", "services": services, "routes": rts,
            "plugins": plugins}


def targets(p):
    return [{"owner": r["owner"], "path": r["path"]} for r in routes(p)]


def k6_env(p, run_id):
    duration = p["DURATION_S"]
    # Flows pile up while the fault lasts (polling at the 503 retry hint), and
    # k6 drops iterations while it initialises VUs mid-test. Pre-allocate all
    # VUs (80 s of arrivals) so a dropped iteration means every VU was busy.
    pre = min(6000, max(100, p["RATE"] * 80))
    return {
        "BASE_URL": "http://%s:8000" % ip(p, KONG_IP_SUFFIX),
        "TARGETS_JSON": json.dumps(targets(p), separators=(",", ":")),
        "RUN_ID": run_id,
        "LABEL": "wr-rig",
        "FAILOVER_MODE": p["SCENARIO"],
        "FAILOVER_PROFILE": "rig",
        "LOG_FLOW_SUMMARY": "1",
        "RATE": str(p["RATE"]),
        "TIME_UNIT": "1s",
        "DURATION": "%ds" % duration,
        "PRE_ALLOCATED_VUS": str(pre),
        "MAX_VUS": str(max(pre, min(6000, p["RATE"] * 80))),
        "FLOW_DEADLINE": "90s",
        "REQUEST_TIMEOUT": "15s",
        "GRACEFUL_STOP": "115s",
        "MAX_POLLS": "2000",
        "POLL_MIN": "0.05",
        "POLL_CAP": "2",
        "CLAIM_WINDOW": "1",
        "DISTRIBUTION": "uniform",
    }


def compose(p, project, run_dir, rig_dir, password):
    """Compose model as a dict (written as JSON, which compose accepts)."""
    pre = p["RIG_SUBNET_PREFIX"]
    net = "rig"
    services = {}
    volumes = {}
    for name, node_ip in redis_nodes(p):
        vol = "%s-data" % name
        volumes[vol] = {}
        services[name] = {
            "image": p["REDIS_IMAGE"],
            "pull_policy": "missing",
            "command": ["redis-server", "/rig/redis.conf"],
            "volumes": [
                "%s/gen/%s.conf:/rig/redis.conf:ro" % (run_dir, name),
                "%s:/data" % vol,
            ],
            "networks": {net: {"ipv4_address": node_ip}},
            "restart": "no",
        }
    kong_env = {
        "KONG_DATABASE": "off",
        "KONG_DECLARATIVE_CONFIG": "/rig/kong.json",
        "KONG_PLUGINS": "bundled,waiting-room",
        "KONG_NGINX_HTTP_LUA_SHARED_DICT": "waiting_room_store 64m",
        "KONG_NGINX_WORKER_PROCESSES": str(p["KONG_WORKERS"]),
        "KONG_PROXY_LISTEN": "0.0.0.0:8000 reuseport",
        "KONG_ADMIN_LISTEN": "127.0.0.1:8001",
        "KONG_STATUS_LISTEN": "off",
        "KONG_PROXY_ACCESS_LOG": "off",
        "KONG_ADMIN_ACCESS_LOG": "off",
        "KONG_PROXY_ERROR_LOG": "/dev/stderr",
        "KONG_ADMIN_ERROR_LOG": "/dev/stderr",
        "KONG_LOG_LEVEL": "notice",
        "KONG_ANONYMOUS_REPORTS": "off",
    }
    kong_vols = [
        "%s/gen/kong.json:/rig/kong.json:ro" % run_dir,
        "%s:/usr/local/share/lua/5.1/kong/plugins/waiting-room:ro" % p["PLUGIN_DIR"],
    ]
    if p["EXTRA_LUA_DIR"]:
        kong_vols.append("%s:/opt/rig-extra-lua:ro" % p["EXTRA_LUA_DIR"])
        kong_env["KONG_LUA_PACKAGE_PATH"] = (
            "/opt/rig-extra-lua/?.lua;/opt/rig-extra-lua/?/init.lua;;")
    services["kong"] = {
        "image": p["KONG_IMAGE"],
        "pull_policy": "missing",
        "environment": kong_env,
        "volumes": kong_vols,
        "networks": {net: {"ipv4_address": ip(p, KONG_IP_SUFFIX)}},
        "ulimits": {"nofile": {"soft": 65536, "hard": 65536}},
        "restart": "no",
    }
    services["backend"] = {
        "image": p["BACKEND_IMAGE"],
        "pull_policy": "missing",
        "command": ["python3", "-u", "/rig/backend.py"],
        "environment": {
            "PORT": "8080",
            "BACKEND_LATENCY_MS": str(p["BACKEND_LATENCY_MS"]),
            "HITS_OUT": "/out/backend-hits.ndjson",
            "STATS_OUT": "/out/backend-stats.json",
        },
        "volumes": ["%s/lib/backend.py:/rig/backend.py:ro" % rig_dir,
                    "%s:/out" % run_dir],
        "networks": {net: {"ipv4_address": ip(p, BACKEND_IP_SUFFIX)}},
        "restart": "no",
    }
    services["sampler"] = {
        "image": p["REDIS_IMAGE"],
        "pull_policy": "missing",
        "entrypoint": ["bash", "/rig/sampler.sh"],
        "environment": {
            "REDISCLI_AUTH": password,
            "NODES": " ".join(n_ip for _, n_ip in redis_nodes(p)),
            "KEYS": " ".join(r["leases_key"] for r in routes(p)),
            "INTERVAL_MS": str(p["SAMPLE_INTERVAL_MS"]),
            "OUT": "/out/lease-samples.tsv",
        },
        "volumes": ["%s/lib/sampler.sh:/rig/sampler.sh:ro" % rig_dir,
                    "%s:/out" % run_dir],
        "networks": {net: {"ipv4_address": ip(p, SAMPLER_IP_SUFFIX)}},
        "restart": "no",
        "profiles": ["sampler"],
    }
    for name, svc in services.items():
        svc["container_name"] = "%s-%s" % (project, name)
    k6_env_map = k6_env(p, project)
    services["k6"] = {
        "image": p["K6_IMAGE"],
        "pull_policy": "missing",
        "command": ["run", "--quiet", "--no-color",
                    "/rig/k6/multi-queue-failover.js"],
        "environment": k6_env_map,
        "volumes": ["%s/k6:/rig/k6:ro" % rig_dir],
        "networks": [net],
        "profiles": ["load"],
        "restart": "no",
    }
    return {
        "name": project,
        "services": services,
        "networks": {net: {
            "name": project,
            "driver": "bridge",
            "ipam": {"config": [{"subnet": "%s.0/24" % pre,
                                 "ip_range": "%s.128/25" % pre}]},
        }},
        "volumes": volumes,
    }
