#!/usr/bin/env python3
"""Public-tree check (called by tools/ci/public-check.sh).

usage: public_check.py [DIR]

DIR defaults to the repo root. With tools/allowlist.py present (internal repo) the checked set is the tracked
files that match tools/public-allowlist.txt, with .gitignore replaced by tools/public.gitignore, and every
include pattern must match at least one file. Without it (the exported tree, where DIR is the tree) every
file of DIR is checked. Fails with file:line on any denylist hit, on a missing allowlisted file, and on a
markdown link to a path that is not in the public set.
"""
import os
import re
os.environ["GIT_NO_REPLACE_OBJECTS"] = "1"  # read the real blobs, never replacement objects
import subprocess
import sys

# Built from pieces so that this file does not match its own denylist.
DENY = re.compile("|".join([
    "home" + "credit", "home" + " credit", "hc" + "net", "kong" + "-system", "api" + "gw",
    "mmc" + "-aks", "git" + "ops", "argo" + "cd", "wr" + "-bench", r"\." + "claude", "/Us" + "ers/",
    r"\d{8}t\d{6}-", "rig" + r"/out/\d",  # internal rig run id and a run directory under its output dir
]), re.I)
# Tracked files allowed to contain NUL bytes (none today: a binary would escape the text denylist).
BINARY_ALLOWED = frozenset()
LINK = re.compile(r"\]\(([^)\s]+)")


def git_entries(root):
    """path -> (mode, blob sha) from the index; the checker reads these bytes, never the work tree."""
    out = subprocess.run(["git", "ls-files", "-s", "-z"], cwd=root, check=True, capture_output=True)
    entries = {}
    for rec in out.stdout.decode("utf-8").split("\0"):
        if rec:
            meta, path = rec.split("\t", 1)
            mode, sha, stage = meta.split()
            if stage != "0":
                raise SystemExit("public-check: FAIL unmerged index entry " + path)
            entries[path] = (mode, sha)
    return entries


def blob(root, sha):
    return subprocess.run(["git", "cat-file", "blob", sha], cwd=root, check=True, capture_output=True).stdout


def main(argv):
    root = os.path.abspath(argv[1]) if len(argv) > 1 else os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    errors = []
    allow_py = os.path.join(root, "tools", "allowlist.py")
    internal = os.path.isfile(allow_py)
    content_path = {}  # public path -> key of the entry whose content is checked
    entries = {}       # key -> (mode, sha), or (mode, None) for a file read from disk
    if internal:
        sys.path.insert(0, os.path.join(root, "tools"))
        import allowlist
        rules = allowlist.load(os.path.join(root, "tools", "public-allowlist.txt"))
        entries = git_entries(root)
        tracked = sorted(entries)
        files = [f for f in tracked if allowlist.is_public(f, rules)]
        for pat in allowlist.unmatched(tracked, rules):
            errors.append("missing: no tracked file matches allowlist pattern " + pat)
        for f in files:
            content_path[f] = f
        # The exported .gitignore comes from tools/public.gitignore, not from the internal one.
        content_path[".gitignore"] = "tools/public.gitignore"
        if "tools/public.gitignore" not in entries:
            errors.append("missing: tools/public.gitignore")
    else:
        if os.path.isdir(os.path.join(root, ".git")):
            entries = git_entries(root)
            files = sorted(entries)
        else:
            files = [os.path.relpath(os.path.join(d, n), root) for d, _, ns in os.walk(root) for n in ns]
            for f in files:
                st = os.lstat(os.path.join(root, f))
                entries[f] = ("120000" if os.path.islink(os.path.join(root, f)) else "100644", None)
        for f in files:
            content_path[f] = f
        if ".gitignore" not in content_path:
            errors.append("missing: .gitignore")
    public = set(content_path)
    dirs = {os.path.dirname(p) for p in public}
    for p in list(dirs):
        while p:
            p = os.path.dirname(p)
            dirs.add(p)
    for pub, real in sorted(content_path.items()):
        m = DENY.search(pub)
        if m:
            errors.append("%s: denylist hit in file name '%s'" % (pub, m.group(0)))
        if real not in entries:
            if pub in files:
                errors.append("missing: %s is allowlisted but not tracked" % pub)
            continue
        mode, sha = entries[real]
        if mode not in ("100644", "100755"):
            errors.append("%s: not a regular file (mode %s: symlink or gitlink)" % (pub, mode))
            continue
        if sha is not None:
            data = blob(root, sha)
        else:
            with open(os.path.join(root, real), "rb") as fh:
                data = fh.read()
        if b"\0" in data:
            if pub not in BINARY_ALLOWED:
                errors.append("%s: binary content (NUL byte) not in the binary allowlist" % pub)
            continue
        for n, line in enumerate(data.decode("utf-8", "replace").splitlines(), 1):
            m = DENY.search(line)
            if m:
                errors.append("%s:%d: denylist hit '%s'" % (pub, n, m.group(0)))
            if pub.endswith(".md"):
                for target in LINK.findall(line):
                    if re.match(r"^([a-zA-Z][a-zA-Z0-9+.-]*:|#|/)", target):
                        continue
                    target = target.split("#", 1)[0].split("?", 1)[0]
                    if not target:
                        continue
                    t = os.path.normpath(os.path.join(os.path.dirname(pub), target))
                    if t not in public and t not in dirs:
                        errors.append("%s:%d: link to non-public path %s" % (pub, n, target))
    for e in errors:
        print("FAIL " + e)
    if errors:
        print("public-check: %d problem(s)" % len(errors))
        return 1
    print("public-check: OK (%d files)" % len(public))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
