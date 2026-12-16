#!/bin/sh
# Python unit tests of the rig (and of the export tooling when present in the internal repo).
. "$(dirname "$0")/lib.sh"
python3 -m unittest discover -s rig/tests || exit 1
if [ -d tools/tests ]; then python3 -m unittest discover -s tools/tests || exit 1; fi
