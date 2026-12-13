#!/usr/bin/env python3
"""What a script can check about an edit an agent made, on the served model. Stdlib only.

  python3 edit_checks.py --set <set-dir> [--workload <workload.jsonl>] [--publisher URL]

Propose's rules say which checks an edit's kind needs and what each failure
means (boxes/propose_rules.py: EDIT_CHECKS, edit_refusals). This file only
asks the model server the two questions a curate edit needs, and judges
nothing:

  package_compiles  every file of the package still compiles (the compile
                    route at scope `package`, which reads the files as saved)
  workload_runs     each query people really ran (the latency loop's
                    workload file, one query a line) still compiles on the
                    edit. Compiled, never run: free, and no warehouse is read.

The edit must be saved and reloaded first: both read what the server serves.
`R measure` and `R decide` call this for a curate candidate. Run by hand, it
prints what it found and exits 0 when both hold, 1 when one does not, 2 when
it could not ask.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

HERE = pathlib.Path(__file__).resolve().parent
for d in (HERE, HERE.parent.parent / "eval-answer" / "scripts"):
    if str(d) not in sys.path:
        sys.path.insert(0, str(d))

import publisher_rest  # noqa: E402

# The set's own workload of real queries, when it keeps one (measure-latency.md, "A written workload").
WORKLOAD_FILE = "workload.jsonl"
# How one query is compiled: publisher_rest.compiled_sql, replaced in tests.
COMPILE: Callable[..., tuple] | None = None
# How the whole package is compiled: `package_problems`, replaced in tests.
COMPILE_PACKAGE: Callable[..., list[str]] | None = None
# The model server the set names: golden_routes.Server, replaced in tests.
SERVER: Callable[..., Any] | None = None


class CannotAsk(Exception):
    """The model server could not be asked."""


def package_problems(base: str, environment: str, package: str, model: str, timeout: int = 120) -> list[str]:
    """The errors of a whole-package compile of what the server holds on disk
    (`POST .../models/{model}/compile`, scope `package`), each as
    `file:line: message`. Empty when it compiles. Raises CannotAsk."""
    url = (f"{base.rstrip('/')}/api/v0/environments/{urllib.parse.quote(environment)}/packages/"
           f"{urllib.parse.quote(package)}/models/{urllib.parse.quote(model, safe='')}/compile")
    req = urllib.request.Request(url, data=json.dumps({"scope": "package"}).encode(),
                                 headers={"Content-Type": "application/json", **publisher_rest.auth_headers(url)})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            payload = json.loads(r.read().decode())
    except urllib.error.HTTPError as exc:
        raise CannotAsk(f"HTTP {exc.code}: {exc.read().decode(errors='replace')[:200]}") from exc
    except Exception as exc:  # noqa: BLE001
        raise CannotAsk(f"{exc}"[:200] or exc.__class__.__name__) from exc
    out = []
    for p in (payload.get("problems") or []) if isinstance(payload, dict) else []:
        if isinstance(p, dict) and p.get("severity") == "error":
            at = p.get("at") if isinstance(p.get("at"), dict) else {}
            line = p.get("line") or ((at.get("range") or {}).get("start") or {}).get("line")
            where = ":".join(str(x) for x in (p.get("model") or p.get("file") or at.get("url"), line) if x)
            out.append((f"{where}: " if where else "") + str(p.get("message") or "error"))
    return out


def workload_file(set_dir: pathlib.Path, named: pathlib.Path | None) -> pathlib.Path | None:
    """The workload to check: the one named, else the set's own; None with neither."""
    if named:
        return named
    f = set_dir / WORKLOAD_FILE
    return f if f.is_file() else None


def check(set_dir: pathlib.Path, workload: pathlib.Path | None = None,
          publisher: str | None = None) -> tuple[list[str] | None, dict[str, Any]]:
    """(the package's compile errors, the workload's result) on the served
    edit, as propose_rules.edit_refusals reads them. The errors are None, and
    the workload says why in `missing`, when the server could not be asked."""
    import golden_routes  # noqa: E402
    import query_replay  # noqa: E402
    s = (SERVER or golden_routes.Server)(set_dir, publisher)
    try:
        errors = (COMPILE_PACKAGE or package_problems)(s.publisher, s.environment, s.package, s.model_path)
    except CannotAsk as exc:
        return None, {"queries": 0, "failed": [], "missing": f"the model server at {s.publisher} could not be "
                                                             f"asked to compile the package ({exc})"}
    f = workload_file(set_dir, workload)
    if f is None:
        return errors, {"queries": 0, "failed": [],
                        "missing": f"the set keeps no {WORKLOAD_FILE} and none was named"}
    try:
        rows = query_replay.workload(f, s.model_path or None)
    except (SystemExit, OSError) as exc:
        return errors, {"queries": 0, "failed": [], "missing": f"{f} could not be read ({str(exc)[:160]})"}
    compile_one = COMPILE or publisher_rest.compiled_sql
    failed = []
    for r in rows:
        _, why = compile_one(s.publisher, s.environment, s.package, r.get("modelPath") or s.model_path,
                             r["query"], givens=r.get("givens"))
        if why:
            failed.append({"qid": r.get("qid"), "why": why})
    return errors, {"queries": len(rows), "failed": failed, "missing": None, "file": str(f)}


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, required=True)
    ap.add_argument("--workload", type=pathlib.Path, default=None)
    ap.add_argument("--publisher", default=None)
    a = ap.parse_args(argv)
    errors, wl = check(a.set_dir, a.workload, a.publisher)
    if errors is None:
        print(f"Could not check: {wl['missing']}.")
        return 2
    print("the package compiles" if not errors else f"the package does not compile: {len(errors)} error(s)")
    for e in errors:
        print(f"  {e}")
    if wl.get("missing"):
        print(f"the workload was not checked: {wl['missing']}")
    else:
        print(f"{wl['queries'] - len(wl['failed'])} of {wl['queries']} workload queries compile on the edit")
        for f in wl["failed"]:
            print(f"  {f['qid']}: {f['why']}")
    return 1 if errors or wl["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
