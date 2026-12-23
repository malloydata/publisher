"""Read R's state.json: the one reader for record.py and every script beside it. Stdlib only.

A missing file is no run. A file that is there and cannot be read is refused, never read as no run: it stands
for work already paid for, and a command that took it for a new folder would begin another run over it. Reading
changes nothing.
"""
from __future__ import annotations

import json
import pathlib
import re
import shlex

NAME = "state.json"
WORKFLOW = r"\d{12}_[0-9a-f]{6}"  # record.workflow_id


class StateUnreadable(SystemExit):
    def __init__(self, why: str, fix: str):
        super().__init__(f"Refused: {why}\nFix: {fix}")
        self.why, self.fix = why, fix


def read(out: pathlib.Path | str) -> dict:
    """The state in R's out folder, {} when there is none. Raises StateUnreadable."""
    path = pathlib.Path(out) / NAME
    try:
        raw = path.read_bytes()
    except (FileNotFoundError, NotADirectoryError):
        return {}
    except OSError as exc:
        raise StateUnreadable(f"the run's state file {path} cannot be read ({exc.strerror}). R left it as it is.",
                              f"make it readable, then run the command again:\n  chmod u+rw {shlex.quote(str(path))}"
                              ) from None
    try:
        state = json.loads(raw)
    except ValueError as exc:
        raise damaged(path, raw, f"is not valid JSON ({exc})" if raw.strip() else "is empty") from None
    if not isinstance(state, dict):
        raise damaged(path, raw, f"holds a JSON {type(state).__name__}, not an object")
    return state


def damaged(path: pathlib.Path, raw: bytes, what: str) -> StateUnreadable:
    """The refusal, with the commands that rebuild the run from its stored rows. The run is the one the damaged
    text still names, else the newest with rows here. This folder's rows are the whole run only when it began
    here (`R begin` writes the batch `<wf>`) and was not resumed from rows elsewhere."""
    out, text = path.parent, raw.decode(errors="replace")
    named = re.search(rf'"workflow": "({WORKFLOW})"', text)
    here = sorted(m.group(1) for f in out.glob("opt_*.csv") for m in [re.search(rf"_({WORKFLOW})(?=[_.])", f.name)] if m)
    wf = named.group(1) if named else here[-1] if here else None
    whole = wf and (out / f"opt_workflow__{wf}.csv").is_file() and '"resumed": true' not in text
    aside, n = path.with_name(f"{NAME}.damaged"), 1
    while aside.exists():
        n += 1
        aside = path.with_name(f"{NAME}.damaged-{n}")
    fix = "move it aside, then rebuild the run from its stored rows:\n" \
          f"  mv {shlex.quote(str(path))} {shlex.quote(str(aside))}\n" \
          f"  R begin --resume {wf or '<W>'} --rows {shlex.quote(str(out)) if whole else '<dir>'}"
    if not whole:
        fix += (f"\n<dir> is a folder with all the run's stored rows; R begin --resume {wf or '<W>'} --print-queries "
                f"says what to fetch")
    if not wf:
        fix += ". When the run stored no rows, begin again once the file is moved: R begin --task <task> --target <target>"
    return StateUnreadable(f"the run's state file {path} {what}, so R cannot tell what the run has done. R left it "
                           f"as it is. Do not begin another run over it.", fix)
