"""T14.2, T14.3: installs the rocks of waiting-room and backend-guard 0.1.2 into one Kong image, compares their files,
and runs smoke.py there, with no source of a plugin in reach of Kong.

Each rock is also installed alone, into a tree of its own: no path may be in both but those of the library that both need, none may be
one of Kong, and in the image every file must be the one that its rock, or Kong, brought.

usage: test_rock.py [case ...]   the cases of smoke.py; default: all
Needs the network: luarocks fetches kong-redis-cluster. LuaRocks runs in ROCKS_IMAGE (kong:3.9.5), which has 3.12 or later;
the result is copied into KONG_IMAGE (kong:3.9.1). WR_GUARD: as in rig.py. WR_GUARD_ROCK=1 installs the guard from luarocks.org, as a
user does, and not from its source; what comes must be the same as that source.
"""
import hashlib
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spec/waiting-room/e2e"))
from rig import GUARD, KONG, eq, sh  # noqa: E402

# --deps-mode=all: what Kong already has is not installed again, as when the tree is the one of Kong. Without it the libraries bring a
# newer lua-resty-openssl, and the last COPY puts it over the one of Kong.
DOCKERFILE = """
FROM %s AS rocks
USER root
RUN apt-get update -qq && apt-get install -y -qq curl >/dev/null
COPY waiting-room /src/waiting-room
RUN cd /src/waiting-room && for tree in /ours /rocks; do luarocks make --deps-mode=all --tree $tree *.rockspec || exit 1; done
COPY backend-guard /src/backend-guard
RUN cd /src/backend-guard && for tree in /guard /rocks; do %s --deps-mode=all --tree $tree || exit 1; done
FROM %s
COPY --from=rocks /ours/ /alone/ours/
COPY --from=rocks /guard/ /alone/guard/
COPY --from=rocks /rocks/ /usr/local/
"""
FROM_SOURCE, FROM_LUAROCKS = "luarocks make *.rockspec", "luarocks install --only-server=https://luarocks.org kong-plugin-backend-guard 0.1.2-1"
LIBRARY = "kong-redis-cluster"


def modules(image, rock):
    out = sh("docker", "run", "--rm", image, "luarocks", "show", "--modules", rock)
    return set(out.split())


def files(folder):
    return {str(p.relative_to(folder)).removesuffix(".lua").replace("/", ".") for p in (folder / "kong").rglob("*.lua")}


def sums(image, folder):
    """{path: hash} of every file below the folder, without the index that luarocks writes over all rocks of a tree."""
    out = sh("docker", "run", "--rm", image, "sh", "-c", "cd %s && find . -type f ! -name manifest -exec sha256sum {} +" % folder)
    return {path[2:]: digest for digest, path in (x.split(maxsplit=1) for x in out.splitlines())}


def compare(image):
    """No rock writes over a file of the other or of Kong. -> how many files are only of ours, only of the guard, and of the library."""
    ours, guard, both, kong = sums(image, "/alone/ours"), sums(image, "/alone/guard"), sums(image, "/usr/local"), sums(KONG, "/usr/local")
    shared = set(ours) & set(guard)
    parts = sh("docker", "run", "--rm", image, "luarocks", "--tree", "/alone/ours", "show", "--modules", LIBRARY).split()
    library = {"share/lua/5.1/%s.lua" % m.replace(".", "/") for m in parts} | {p for p in shared if p.startswith("lib/luarocks/rocks-5.1/%s/" % LIBRARY)}
    eq(sorted(shared ^ library), [], "files in both rocks, against those of " + LIBRARY)
    eq(sorted(p for p in shared if ours[p] != guard[p]), [], "files of the library that differ")
    eq(sorted((set(ours) | set(guard)) & set(kong)), [], "files of a rock that Kong has as well")
    for name, alone in (("Kong", kong), ("waiting-room", ours), ("backend-guard", guard)):
        eq(sorted(p for p, digest in alone.items() if both.get(p) != digest), [], "files of %s that are not the same once both are installed" % name)
    return len(ours) - len(shared), len(guard) - len(shared), len(shared), len(kong)


def main():
    tag = "waiting-room-rock-test:%d" % os.getpid()
    with tempfile.TemporaryDirectory() as d:
        d = pathlib.Path(d)
        ours, guard = d / "waiting-room", d / "backend-guard"
        shutil.copytree(ROOT / "kong/plugins/waiting-room", ours / "kong/plugins/waiting-room")
        for spec in ROOT.glob("kong-plugin-waiting-room-*.rockspec"):
            shutil.copy(spec, ours)
        guard.mkdir()
        if os.environ.get("WR_GUARD"):
            src = pathlib.Path(os.environ["WR_GUARD"])
            shutil.copytree(src / "kong/plugins/backend-guard", guard / "kong/plugins/backend-guard")
            shutil.copy(src / "kong-plugin-backend-guard-0.1.2-1.rockspec", guard)
        else:
            tar = subprocess.run(["git", "-C", str(ROOT), "archive", GUARD, "kong/plugins/backend-guard", "kong-plugin-backend-guard-0.1.2-1.rockspec"],
                                 capture_output=True, check=True).stdout
            subprocess.run(["tar", "-xf", "-", "-C", str(guard)], input=tar, check=True)
        (d / "Dockerfile").write_text(DOCKERFILE % (
            os.environ.get("ROCKS_IMAGE", "kong:3.9.5"), FROM_LUAROCKS if os.environ.get("WR_GUARD_ROCK") else FROM_SOURCE, KONG))
        sh("docker", "build", "-q", "-t", tag, str(d))
        try:
            a, b = modules(tag, "kong-plugin-waiting-room"), modules(tag, "kong-plugin-backend-guard")
            eq(a, files(ours), "the modules of the installed waiting-room")
            eq(b, files(guard), "the modules of the installed backend-guard")
            eq(a & b, set(), "modules in both rocks")
            print("ok: %d and %d modules, none in both" % (len(a), len(b)), flush=True)
            print("ok: %d and %d files, none in both but %d of the library; the %d files of Kong are as before" % compare(tag), flush=True)
            for name, src in (("waiting-room", ours), ("backend-guard", guard)):
                here, there = src / "kong/plugins" / name, "/usr/local/share/lua/5.1/kong/plugins/" + name
                eq(sums(tag, there), {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in here.glob("*.lua")}, "the installed code of %s and its source" % name)
            return subprocess.run([sys.executable, str(ROOT / "spec/waiting-room/e2e/smoke.py"), *sys.argv[1:]],
                                  env={**os.environ, "KONG_IMAGE": tag, "WR_INSTALLED": "1"}).returncode
        finally:
            sh("docker", "rmi", "-f", tag, check=False)


if __name__ == "__main__":
    sys.exit(main())
