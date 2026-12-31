"""The seven boxes of the evaluation loop, as small modules. Stdlib only.

reference/boxes.md says what each box does and which rules hold. This file
only puts the other script folders on the path, so a box can import the
skill's existing code by its plain module name.
"""
import pathlib
import sys

sys.dont_write_bytecode = True  # a host may mount this package read-only

_SCRIPTS = pathlib.Path(__file__).resolve().parent.parent
for _p in (_SCRIPTS, _SCRIPTS.parent.parent / "eval-answer" / "scripts",
           _SCRIPTS.parent.parent / "eval-import" / "scripts"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))
