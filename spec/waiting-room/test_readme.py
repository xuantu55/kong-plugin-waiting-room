"""README of waiting-room: its examples load in Kong, and it names every config field, metric, reason and known limit."""
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spec/waiting-room/e2e"))
from rig import jwt     # noqa: E402
P = ROOT / "kong/plugins/waiting-room"
text = (P / "README.md").read_text()
flat = " ".join(text.split())
bad = []

# Config: the fields come from the schema that Kong loads, not from its text.
DUMP = """
local out = {}
local function walk(prefix, fields)
  for _, f in ipairs(fields) do
    local name, def = next(f)
    local path = prefix .. name
    if def.type == "record" then walk(path .. ".", def.fields)
    else
      out[#out + 1] = path .. "\\t" .. (type(def.default) == "table" and "" or tostring(def.default == nil and "" or def.default))
      if def.type == "array" and def.elements.type == "record" then walk(path .. "[].", def.elements.fields) end
    end
  end
end
for _, f in ipairs(require("kong.plugins.waiting-room.schema").fields) do
  if f.config then walk("", f.config.fields) end
end
print(table.concat(out, "\\n"))
"""


# What the ingress controller does with the Kubernetes example: it puts the secrets into the configs. Gives the config for Kong as JSON.
CONTROLLER = """
local json, secrets, plugins, routes = require("cjson"), {}, {}, {}
for _, o in ipairs(require("lyaml").load(io.open("/c/k8s.yml"):read("*a"), { all = true })) do
  local at = o.metadata.namespace .. "/"
  if o.kind == "Secret" then secrets[at .. o.metadata.name] = o.stringData
  elseif o.kind == "KongPlugin" then
    for _, patch in ipairs(o.configPatches) do
      local ref, to, last = patch.valueFrom.secretKeyRef, o.config, nil
      for key in patch.path:gmatch("[^/]+") do
        if last then to = assert(to[last], patch.path) end
        last = key:match("^%d+$") and key + 1 or key
      end
      to[last] = json.decode((assert(assert(secrets[at .. ref.name], ref.name)[ref.key], ref.key)))
    end
    plugins[at .. o.metadata.name] = { name = o.plugin, config = o.config }
  else
    for name in o.metadata.annotations["konghq.com/plugins"]:gmatch("[^,]+") do routes[#routes + 1] = at .. name end
  end
end
local services, used = {}, 0
for name, plugin in pairs(plugins) do services[#services + 1] = { name = name:gsub("/", "-"), url = "http://127.0.0.1:1", plugins = { plugin } } end
for _, name in ipairs(routes) do used = used + (plugins[name] and 1 or 0) end
assert(#services == 2 and used == 1, "want two plugins, and a route that names one of them")
print(json.encode({ _format_version = "3.0", services = services }))
"""


def kong(folder, *cmd, options=()):
    return subprocess.run(["docker", "run", *(options or ["--rm"]), "-v", f"{ROOT}:/w:ro", "-v", f"{folder}:/c:ro", "-e", "KONG_DATABASE=off",
        "-e", "KONG_PLUGINS=bundled,waiting-room", "-e", "KONG_LUA_PACKAGE_PATH=/w/?.lua;/w/spec/waiting-room/vendor/?.lua;;",
        "-e", "KONG_NGINX_HTTP_LUA_SHARED_DICT=kong_waiting_room 1m", os.environ.get("KONG_IMAGE", "kong:3.9.1"), *cmd],
        capture_output=True, text=True)


# "Changing the settings" names the same fields once more, for another question.
before, title, after = text.partition("## Changing the settings\n")
changing, more, after = after.partition("\n## ")
rows = {m[0].strip("`"): line for line in (before + more + after).splitlines() if line.startswith("| `") for m in [re.findall(r"`[^`]+`", line)]}
CACHE = pathlib.Path.home() / ".cache"      # below the home: Docker on a Mac sees it
CACHE.mkdir(exist_ok=True)      # a new machine has none
with tempfile.TemporaryDirectory(dir=CACHE) as d:
    d = pathlib.Path(d)
    d.chmod(0o755)
    (d / "dump.lua").write_text(DUMP)
    r = kong(d, "sh", "-c", "LUA_PATH='/w/?.lua;/usr/local/share/lua/5.1/?.lua;/usr/local/share/lua/5.1/?/init.lua;;' resty /c/dump.lua")
    fields = dict(l.split("\t") for l in r.stdout.splitlines() if "\t" in l)
    if len(fields) < 30:
        bad.append(f"the test found only {len(fields)} fields in the schema: {(r.stdout + r.stderr)[-500:]}")
    for f, default in fields.items():
        if f not in rows:
            bad.append(f"config field `{f}` has no row in a table")
        elif default and f"`{default}`" not in rows[f]:
            bad.append(f"the row of `{f}` does not give its default `{default}`")
        if f != "role" and "`" + re.split(r"[.\[]", f)[0] not in changing:
            bad.append(f"what a change of `{f}` means for people who wait is not said")

    # Metrics, with the prefix that prometheus shows.
    lua = (P / "metrics.lua").read_text()
    names = re.findall(r'^  (\w+) = (?:{ )?"', lua, re.M) + re.findall(r'"waiting_room_(\w+)"', lua)
    if len(names) != 18:
        bad.append(f"the test found {len(names)} metrics, want 18")
    bad += [f"metric `kong_waiting_room_{n}` has no row in a table" for n in names if f"kong_waiting_room_{n}" not in rows]

    # Every reason that the plugin can answer with.
    contract = json.loads((ROOT / "spec/waiting-room/contract.json").read_text())
    reasons = set(re.findall(r'"((?:ticket|pass|identity|queue)_(?:invalid|expired|missing|full)|method_not_allowed|unavailable)"', json.dumps(contract)))
    if len(reasons) != 9:
        bad.append(f"the test found {sorted(reasons)} in contract.json, want 9 reasons")
    bad += [f"reason `{n}` is not in the README" for n in sorted(reasons) if f"`{n}`" not in text]

    # What an operator must know. The words are the check; whether the text is true is for a reader.
    NEED = {
        "dry run": ["enforce: false", "queue_endpoint` first"], "keys": ["## Changing a signing key"], "Redis": ["noeviction", "min-replicas-to-write", "INFO"],
        "identity": ["remove the header", "own consumer"], "dict": ["KONG_NGINX_HTTP_LUA_SHARED_DICT", "kong_waiting_room 32m", "128-byte"],
        "browser": ["CORS", "X-Waiting-Room-Ticket", "X-Waiting-Room-Pass", "Access-Control-Expose-Headers", "Retry-After"],
        "limits": ["## Known limits", "claim_window + 10", "less than 5 s", "backend-guard", "no-shows", "same number", "SIGSTOP"],
        "client": ["schema_version", "after_seconds", "eta_seconds", "position"], "install": ["kong/plugins/waiting-room/", "kong-redis-cluster", "## Upgrading"],
    }
    bad += [f"{part}: `{n}` is not mentioned" for part, words in NEED.items() for n in words if n not in flat]

    # The examples.
    yaml = re.findall(r"```yaml\n(.*?)```", text, re.S)
    blocks, snippets = [b for b in yaml if "_format_version" in b], [b for b in yaml if b.startswith("redis:")]
    cluster = [b for b in yaml if "kind: KongPlugin" in b]
    if len(blocks) + len(snippets) + len(cluster) != len(yaml) or not cluster:
        bad.append("a yaml block is neither a whole config, a `redis:` part nor for Kubernetes, so nobody checks it")
    (d / "controller.lua").write_text(CONTROLLER)
    for b in cluster:
        (d / "k8s.yml").write_text(b)
        r = kong(d, "resty", "/c/controller.lua")
        (d / "k8s.json").write_text(r.stdout)
        if r.returncode == 0:
            r = kong(d, "kong", "config", "parse", "/c/k8s.json")
        if r.returncode or "parse successful" not in r.stdout + r.stderr:
            said = [l for l in (r.stdout + r.stderr).splitlines() if l.strip() and not l.startswith("\t") and "[warn]" not in l]
            bad.append("the example for Kubernetes: " + "\n".join(said)[-500:])
    modes = {m for b in yaml for m in re.findall(r"mode: (\w+)", b)}
    bad += [f"no yaml example for redis mode {m}" for m in ("standalone", "sentinel", "cluster") if m not in modes]
    whole = [b for b in blocks if "role: queue_endpoint" in b and "role: pass_check" in b]
    if not whole:
        bad.append("no example with both roles")
    HEAD = """_format_version: "3.0"
plugins:
  - name: waiting-room
    config:
      role: queue_endpoint
      queue: q
      identity: { source: consumer }
      signing_keys: [{ id: a, secret: "%s" }]
      admit_rate: 1
""" % ("x" * 32)
    for n, b in enumerate(blocks + [HEAD + "".join(f"      {l}\n" for l in s.splitlines()) for s in snippets]):
        (d / "kong.yml").write_text(b)
        r = kong(d, "kong", "config", "parse", "/c/kong.yml")
        if r.returncode or "parse successful" not in r.stdout + r.stderr:
            bad.append(f"yaml example {n + 1}: {(r.stdout + r.stderr).strip()[-500:]}")

    # The whole example lets a signed-in user through to the plugin, in both roles (there is no Redis here, so no number either).
    for b in whole:
        (d / "whole.yml").write_text(b)      # a new name: a container may still see the old size of a file that was written again
        box = "wr-readme-%d" % os.getpid()
        r = kong(d, options=["-d", "--name", box, "-p", "127.0.0.1::8000", "-e", "WR_KEY_2026_12=" + "k" * 32, "-e", "KONG_DECLARATIVE_CONFIG=/c/whole.yml"])
        try:
            port = subprocess.run(["docker", "port", box, "8000"], capture_output=True, text=True).stdout.split(":")[-1].strip()
            issuer = re.search(r"key: ([\w-]+), secret: ([\w-]+)", b)
            for method, path, want in (("GET", "/api", "pass_missing"), ("POST", "/queue", "unavailable")):
                token = jwt(*(issuer.groups() if issuer else ("none", "none")), sub="u1", exp=int(time.time()) + 600)
                got, last, end = None, "", time.time() + 40
                while time.time() < end and got is None:
                    try:
                        q = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, headers={"Authorization": "Bearer " + token})
                        got = urllib.request.urlopen(q, timeout=10).read().decode()
                    except urllib.error.HTTPError as e:
                        got = e.read().decode()
                    except OSError as e:
                        last = repr(e)
                        time.sleep(0.5)
                if want not in str(got) or '"waiting-room"' not in str(got):
                    log = subprocess.run(["docker", "logs", box], capture_output=True, text=True).stderr
                    bad.append(f"the example answers {method} {path} of a signed-in user with {got}, want {want}: {last} {log[-600:]}")
        finally:
            subprocess.run(["docker", "rm", "-f", box], capture_output=True)

bad += [f"{f.relative_to(ROOT)} is outside the plugin directory" for f in sorted((ROOT / "kong").rglob("*.lua")) if P not in f.parents]
print("\n".join(bad) or f"ok: {len(blocks)} examples, {len(snippets)} redis parts, {len(cluster)} for Kubernetes, {len(fields)} fields, {len(names)} metrics, {len(reasons)} reasons")
sys.exit(bool(bad))
