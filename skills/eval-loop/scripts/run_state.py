"""Read R's state.json, and join what two commands of one run changed in it. The one reader for record.py and
every script beside it. Stdlib only.

A missing file is no run. A file that is there and cannot be read is refused, never read as no run: it stands
for work already paid for, and a command that took it for a new folder would begin another run over it. Reading
changes nothing.

Commands of one run overlap (`R repair` while `R judge-check` runs), and each works from the state it read at its
start. So no command writes that state back as it is: under the lock (`locked`, held for the read and the write
and never for work) it reads the file again and writes only what it changed itself (`merge`; record.State.save).
"""
from __future__ import annotations

import contextlib
import json
import pathlib
import re
import shlex

NAME = "state.json"
LOCK = ".state.lock"  # in the out folder; the system lets go of it when its process ends, so none is ever stale
# The state's own totals: two commands that each added to one have both added. Every other number is a value.
TOTALS = ("extra_usd", "agent_usd", "definitions_usd", "repair_usd", "probe_usd", "routes_usd", "derived_usd",
          "confirmed_usd", "estimated_usd", "repair_n")
GONE = object()  # merge: the key is not there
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


@contextlib.contextmanager
def locked(out: pathlib.Path):
    """Hold the state file's lock while it is read, joined and written: milliseconds. A second one in the same
    process would wait for ever, so nothing that saves is called inside."""
    import fcntl
    with (out / LOCK).open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


def merge(base, mine, theirs, clash: list[tuple[str, object, object]], at: str = ""):
    """`theirs` (the file now) with what `mine` changed since both were `base`. A part only one side changed is
    that side's; dicts are joined key by key; items both added to a list are all kept, and so is what both added to
    a total. Anything else both changed stays as the file has it and goes in `clash`: (where, theirs, mine)."""
    if at in TOTALS and mine is not GONE and theirs is not GONE:
        return round(theirs + mine - (0 if base is GONE else base), 4)
    if mine == base or mine == theirs:
        return theirs
    if theirs == base:
        return mine
    if isinstance(mine, dict) and isinstance(theirs, dict):
        was = base if isinstance(base, dict) else {}
        both = {k: merge(was.get(k, GONE), mine.get(k, GONE), theirs.get(k, GONE), clash, f"{at}.{k}" if at else k)
                for k in [*theirs, *(k for k in mine if k not in theirs)]}
        return {k: v for k, v in both.items() if v is not GONE}
    if isinstance(mine, list) and isinstance(theirs, list):
        was = base if isinstance(base, list) else []
        ours = added(was, mine)
        if ours is not None and added(was, theirs) is not None:
            return theirs + [x for x in ours if x not in theirs]
    clash.append((at, theirs, mine))
    return theirs


def added(was: list, now: list) -> list | None:
    """What `now` adds to `was`; None when it took something out, changed it or moved it."""
    left, new = list(was), []
    for x in now:
        if left and x == left[0]:
            left.pop(0)
        else:
            new.append(x)
    return None if left else new


def adopt(live: dict, was: dict, now: dict) -> None:
    """Bring `live`, which reads `was`, to `now` in place: a caller that holds a part of it still holds it."""
    for k in [k for k in was if k not in now]:
        live.pop(k, None)
    for k, v in now.items():
        if k in was and was[k] == v:
            continue
        if isinstance(live.get(k), dict) and isinstance(v, dict):
            adopt(live[k], was[k], v)
        elif isinstance(live.get(k), list) and isinstance(v, list):
            live[k][:] = v
        else:
            live[k] = v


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
