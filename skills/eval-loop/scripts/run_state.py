"""Read R's state.json, and join what two commands of one run changed in it. The one reader for record.py and
every script beside it. Stdlib only.

A missing file is no run. A file that is there and cannot be read is refused, never read as no run: it stands
for work already paid for, and a command that took it for a new folder would begin another run over it. Reading
changes nothing.

One command at a time works on a run: it holds the run while it lasts, and a second one is refused (`held`). The
few that may run beside it (record.ALONGSIDE) save through `merge`: under the state's own lock (`locked`, held for
the read and the write and never for work) a save reads the file again and writes only what the command changed.
"""
from __future__ import annotations

import contextlib
import json
import os
import pathlib
import re
import shlex
import uuid

NAME = "state.json"
LOCK = ".state.lock"  # in the out folder; the system lets go of it when its process ends, so none is ever stale
# The state's own totals: two commands that each added to one have both added. Every other number is a value.
TOTALS = ("extra_usd", "agent_usd", "definitions_usd", "repair_usd", "probe_usd", "routes_usd", "derived_usd",
          "confirmed_usd", "estimated_usd", "repair_n")
HOLD = ".running.lock"  # in the out folder: held by the command that works on the run (held)
JUDGE_HOLD = ".judge-check.lock"  # in the out folder: held by `R judge-check`, which runs beside another command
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


class Busy(Exception):
    """Another command holds the run: `who` is {"command", "pid", "at"}, as far as its lock file says."""

    def __init__(self, who: dict):
        super().__init__(who)
        self.who = who


@contextlib.contextmanager
def held(out: pathlib.Path, command: str, at: str, name: str = HOLD):
    """Hold the run in `out` for the whole of one command, or raise Busy at once. The system lets go when the
    process ends, however it ends. A command that this one starts, in its process or as a child, goes on under
    its holds: $R_HELD names them, and the lock file says whose it is. The folder must be there: a command that
    may open a run in a new one makes it first."""
    import fcntl
    with (out / name).open("a+") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            f.seek(0)
            try:
                who = json.loads(f.read())
            except ValueError:
                who = {}
            if who.get("hold") and who["hold"] in os.environ.get("R_HELD", "").split():
                yield
                return
            raise Busy(who) from None
        hold, was = uuid.uuid4().hex, os.environ.get("R_HELD")
        f.truncate(0)
        f.write(json.dumps({"command": command, "pid": os.getpid(), "at": at, "hold": hold}))
        f.flush()
        os.environ["R_HELD"] = f"{was or ''} {hold}".strip()
        try:
            yield
        finally:
            f.truncate(0)
            os.environ.pop("R_HELD")
            if was is not None:
                os.environ["R_HELD"] = was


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
    that side's; dicts are joined key by key; what both added to a total is all kept. Anything else both changed
    goes in `clash` ((where, theirs, mine)), and the whole of its top-level key stays as the file has it: half of
    one command's check with half of another's is no check."""
    if at in TOTALS and mine is not GONE and theirs is not GONE:
        return round(theirs + mine - (0 if base is GONE else base), 4)
    if mine == base or mine == theirs:
        return theirs
    if theirs == base:
        return mine
    if isinstance(mine, dict) and isinstance(theirs, dict):
        was, found = base if isinstance(base, dict) else {}, len(clash)
        both = {k: merge(was.get(k, GONE), mine.get(k, GONE), theirs.get(k, GONE), clash, f"{at}.{k}" if at else k)
                for k in [*theirs, *(k for k in mine if k not in theirs)]}
        if not at:
            both.update({k: theirs.get(k, GONE) for k in {c[0].split(".")[0] for c in clash[found:]}})
        return {k: v for k, v in both.items() if v is not GONE}
    clash.append((at, theirs, mine))
    return theirs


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
