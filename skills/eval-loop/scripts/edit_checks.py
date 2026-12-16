#!/usr/bin/env python3
"""What a script can check about an edit an agent made, on the served model. Stdlib only.

  python3 edit_checks.py --set <set-dir> [--workload <workload.jsonl>] [--publisher URL]

Propose's rules say which checks an edit's kind needs and what each failure
means (boxes/propose_rules.py: EDIT_CHECKS, edit_refusals). This file only
asks the model server the questions a curate edit needs, and judges nothing:

  package_compiles  every file of the package still compiles (the compile
                    route at scope `package`, which reads the files as saved)
  workload_runs     each query people really ran (the latency loop's
                    workload file, one query a line) still compiles on the
                    edit. Compiled, never run: free, and no warehouse is read.
                    A query whose model file the package no longer serves
                    fails too, whatever it compiles to: once a package has an
                    `index.malloy`, a query sent to any other model file
                    answers 404, and the compile route does not show it.
  reports_load      every report of the package still loads its tiles: each
                    tile's query is run on the report's own path, with no
                    givens, as opening the report does. Run, not compiled:
                    the compile route does not hold a query to the package's
                    published surface, and a tile over a source the edit took
                    off it answers 404 only when it is run.
  apps_query        every model file a data app under `public/` names is
                    still served and still publishes something to query. The
                    model files are the `.malloy` names quoted in the app's
                    own files; an app that quotes none cannot be checked, and
                    the script says so.

The edit must be saved and reloaded first: both read what the server serves.
`R measure` and `R decide` call this for a curate candidate. Run by hand, it
prints what it found and exits 0 when both hold, 1 when one does not, 2 when
it could not ask.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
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


# How a package's served model files are listed: publisher_rest.model_paths, replaced in tests.
MODEL_PATHS: Callable[..., list[str]] | None = None


def served_models(s: Any) -> list[str]:
    """The model files the package serves now; empty when the list cannot be read (then nothing is
    said of a query's model file)."""
    try:
        return list((MODEL_PATHS or publisher_rest.model_paths)(s.publisher, s.environment, s.package))
    except Exception:  # noqa: BLE001
        return []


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
    served = served_models(s)
    failed = []
    for r in rows:
        path = r.get("modelPath") or s.model_path
        if served and path and path not in served:
            failed.append({"qid": r.get("qid"), "why": (
                f"its model file {path} is no longer served (the package serves {', '.join(served[:4])}): a "
                f"query sent there answers 404")})
            continue
        _, why = compile_one(s.publisher, s.environment, s.package, path, r["query"], givens=r.get("givens"))
        if why:
            failed.append({"qid": r.get("qid"), "why": why})
    return errors, {"queries": len(rows), "failed": failed, "missing": None, "file": str(f)}


# How one GET is made (publisher_rest.get_json) and one query run (publisher_rest.try_query_cut, its
# rows and its error), replaced in tests.
GET: Callable[..., Any] | None = None
RUN: Callable[..., tuple] | None = None
# A data app's own files, read for the model files it names. A vendored library is not the app's.
APP_FILES = (".html", ".htm", ".js", ".mjs", ".ts", ".tsx", ".jsx")
APP_SKIP_DIRS = ("vendor", "node_modules", "kit")
MODEL_NAMED = re.compile(r"""["'`]((?:\./)?[\w./-]+\.malloy)["'`]""")
JS_COMMENT = re.compile(r"/\*.*?\*/|(?<![:\w\\])//[^\n]*", re.S)


def _package(s: Any) -> str:
    return (f"/api/v0/environments/{urllib.parse.quote(s.environment)}/packages/"
            f"{urllib.parse.quote(s.package)}")


def reports_load(s: Any) -> dict[str, Any]:
    """Each report of the served package, its tiles run on its own path:
    {"reports", "tiles", "failed": [{"report", "tile", "why"}], "missing"}.
    A text tile has nothing to run. A report's single query is a name; a
    tile's query is an expression (docs/reports.md)."""
    get = GET or publisher_rest.get_json
    # A result the server's row limit cut still loaded: only an error fails a tile.
    run = RUN or (lambda *a: (lambda rows, err, cap: (rows, err))(*publisher_rest.try_query_cut(*a)))
    try:
        listed = get(s.publisher, _package(s) + "/reports")
    except Exception as exc:  # noqa: BLE001
        return {"reports": 0, "tiles": 0, "failed": [], "missing": f"the reports could not be listed ({str(exc)[:160]})"}
    failed, tiles = [], 0
    reports = [r for r in listed or [] if isinstance(r, dict) and r.get("path")]
    for r in reports:
        try:
            man = get(s.publisher, _package(s) + "/reports/" + urllib.parse.quote(r["path"]))
        except Exception as exc:  # noqa: BLE001
            failed.append({"report": r["path"], "tile": "", "why": f"its page could not be read ({str(exc)[:160]})"})
            continue
        queries = [("run: " + t["query"], t.get("label") or t["query"]) for t in (man or {}).get("tiles") or []
                   if isinstance(t, dict) and t.get("kind", "query") == "query" and t.get("query")]
        if (man or {}).get("query"):
            queries.append(("run: " + str(man["query"]), str(man["query"])))
        for q, name in queries:
            tiles += 1
            _, why = run(s.publisher, s.environment, s.package, r["path"], q)
            if why:
                failed.append({"report": r["path"], "tile": name, "why": str(why)[:300]})
    return {"reports": len(reports), "tiles": tiles, "failed": failed, "missing": None}


def app_models(repo: pathlib.Path | None) -> tuple[list[str] | None, str]:
    """(the model files the package's data app names, why they are not known).
    None with the reason when the script cannot tell: the package's files are
    not at hand, or the app's files quote no `.malloy` name. An empty list:
    the package has no data app."""
    if repo is None or not pathlib.Path(repo).is_dir():
        return None, "the package's files are not at hand ([model] repo), so its public/ folder was not read"
    public = pathlib.Path(repo) / "public"
    files = [f for f in sorted(public.rglob("*")) if f.is_file() and f.suffix in APP_FILES
             and not any(p in APP_SKIP_DIRS for p in f.relative_to(public).parts)] if public.is_dir() else []
    if not files:
        return [], ""
    named: list[str] = []
    for f in files:
        try:
            text = JS_COMMENT.sub(" ", f.read_text())
        except (OSError, UnicodeDecodeError):
            continue
        for m in MODEL_NAMED.findall(text):
            path = m[2:] if m.startswith("./") else m
            if path not in named and (pathlib.Path(repo) / path).is_file():
                named.append(path)
    if not named:
        return None, (f"the data app under public/ ({len(files)} file(s)) quotes no model file of the package, "
                      f"so the script cannot tell which model files it queries")
    return named, ""


def apps_query(s: Any) -> dict[str, Any]:
    """Each model file the data app names, asked of the server:
    {"models": [...], "failed": [{"model", "why"}], "missing"}. A file the
    server no longer serves (404 on a curated package), or one that publishes
    no source and no query, cannot answer the app."""
    named, why = app_models(getattr(s, "repo", None))
    if named is None:
        return {"models": [], "failed": [], "missing": why}
    get = GET or publisher_rest.get_json
    failed = []
    for path in named:
        try:
            doc = get(s.publisher, _package(s) + "/models/" + urllib.parse.quote(path))
        except Exception as exc:  # noqa: BLE001
            failed.append({"model": path, "why": f"the server does not serve it ({str(exc)[:160]})"})
            continue
        if not ((doc or {}).get("sources") or (doc or {}).get("queries")):
            failed.append({"model": path, "why": "it publishes no source and no query now"})
    return {"models": named, "failed": failed, "missing": None}


def surface(set_dir: pathlib.Path, publisher: str | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """(reports_load, apps_query) on the served edit: what curation can break
    that a compile does not show."""
    import golden_routes  # noqa: E402
    s = (SERVER or golden_routes.Server)(set_dir, publisher)
    return reports_load(s), apps_query(s)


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
    reports, apps = surface(a.set_dir, a.publisher)
    if reports.get("missing"):
        print(f"the reports were not checked: {reports['missing']}")
    else:
        print(f"{reports['tiles'] - len(reports['failed'])} of {reports['tiles']} tiles of {reports['reports']} "
              f"report(s) load on the edit")
        for f in reports["failed"]:
            print(f"  {f['report']}: {f['tile']}: {f['why']}")
    if apps.get("missing"):
        print(f"the data app was not checked: {apps['missing']}")
    else:
        print(f"{len(apps['models']) - len(apps['failed'])} of {len(apps['models'])} model file(s) a data app "
              f"names are still queryable" if apps["models"] else "the package has no data app under public/")
        for f in apps["failed"]:
            print(f"  {f['model']}: {f['why']}")
    return 1 if errors or wl["failed"] or reports["failed"] or apps["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
