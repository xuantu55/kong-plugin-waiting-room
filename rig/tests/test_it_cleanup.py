"""cleanup.sh acts only on resources with this run's ownership label (finding 16).

Runs the script against a fake `docker` on PATH that records its arguments.
The fake lists the labelled ids for a label filter and, for a plain name
listing, names of another project that a name match would catch.
"""
import os
import stat
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
CLEANUP = os.path.join(HERE, "..", "integration", "cleanup.sh")

FAKE = r"""#!/bin/sh
echo "$*" >> "$LOG"
case "$1 $2" in
  "ps -aq"|"network ls"|"volume ls")
    case "$*" in
      *"label=wr-it.project=wr-it-run1"*)
        if [ -f "$STATE.removed" ]; then exit 0; fi
        case "$1" in ps) echo c1 ;; network) echo n1 ;; volume) echo v1 ;; esac ;;
      *"label="*) ;;
      *) printf 'wr-it-run1-other\nwr-it-run1-redis-1\n' ;;
    esac ;;
  "ps -a")
    printf 'wr-it-run1-other\nwr-it-run1-redis-1\n' ;;
  "volume rm")
    touch "$STATE.removed" ;;
esac
exit 0
"""


class CleanupByLabel(unittest.TestCase):
    def run_cleanup(self, project):
        d = tempfile.mkdtemp()
        fake = os.path.join(d, "docker")
        with open(fake, "w") as fh:
            fh.write(FAKE)
        os.chmod(fake, stat.S_IRWXU)
        log = os.path.join(d, "log")
        env = dict(os.environ, PATH=d + os.pathsep + os.environ["PATH"], LOG=log,
                   STATE=os.path.join(d, "state"))
        res = subprocess.run(["bash", CLEANUP, project], env=env, capture_output=True,
                             text=True, timeout=30)
        calls = open(log).read().splitlines() if os.path.exists(log) else []
        return res, calls

    def test_only_labelled_resources(self):
        res, calls = self.run_cleanup("wr-it-run1")
        self.assertEqual(res.returncode, 0, res.stderr)
        listings = [c for c in calls if c.startswith(("ps", "network ls", "volume ls"))]
        self.assertTrue(listings)
        for c in listings:
            self.assertIn("--filter label=wr-it.project=wr-it-run1", c)
        removed = [c for c in calls if c.startswith(("rm ", "network rm", "volume rm",
                                                     "unpause"))]
        self.assertIn("rm -f -v c1", removed)
        self.assertIn("network rm n1", removed)
        self.assertIn("volume rm -f v1", removed)
        self.assertFalse(any("wr-it-run1-" in c for c in removed), removed)

    def test_rejects_other_names(self):
        for bad in ("", "wr-rig-x", "wr-it-", "wr-it-a.*", "wr-it-a b"):
            res, calls = self.run_cleanup(bad)
            self.assertEqual(res.returncode, 2, bad)
            self.assertEqual(calls, [], bad)


if __name__ == "__main__":
    unittest.main()
