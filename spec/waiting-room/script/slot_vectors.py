"""Slots of late numbers, made by the Python model, for unit/decide_spec.lua (T3.3).

usage: slot_vectors.py          writes unit/slot_vectors.lua
       slot_vectors.py check    exits with 1 when that file is not what the model gives now
"""
import math
import pathlib
import random
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "sim/waiting-room"))
from model import slot  # noqa: E402

rng, lines = random.Random(20261224), []
for i in range(1000):
    n = rng.choice((rng.randint(1, 50), rng.randint(1, 10**6), rng.randint(1, 2**50)))
    period = rng.choice((30, 60, 120, 600, rng.randint(30, 600)))
    now = rng.choice((1.7e9 + rng.random() * 1e8, rng.random() * 1e4))
    if i % 10 == 0:                      # exactly on a slot, and just after it
        now = slot(n, now, period)
    elif i % 10 == 1:
        now = math.nextafter(slot(n, now, period), math.inf)
    lines.append("{%d,%.17g,%d,%.17g}," % (n, now, period, slot(n, now, period)))
text = "-- Made by script/slot_vectors.py from sim/waiting-room/model.py: { n, now, claim_window, slot }.\nreturn {\n%s\n}\n" % "\n".join(lines)
path = ROOT / "spec/waiting-room/unit/slot_vectors.lua"
if sys.argv[1:] == ["check"]:
    sys.exit(path.read_text() != text)
path.write_text(text)
