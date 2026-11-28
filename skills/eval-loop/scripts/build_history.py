#!/usr/bin/env python3
"""Every run of one set, as model 2 of the optimization package. Stdlib only.

  python3 eval.py history --set <set-dir>

Reads the runs in the set's workdir (including any pulled from the store,
run_store.py) and the routines' result files, and rewrites four of the
optimization package's tables (runs, versions, tag_scores, routines, attempts,
flips), which `optimization.malloy`, `optimization_report.malloy` and the
package's app read. Then registers the package on the truth server,
as a run package is, because it names the questions' tags and verdicts.

The package is the one optimization_package.py lays down, so the production
history ingest_logs.py appends sits beside it and is never touched here.
These four tables are a view, rebuilt from the runs every time and never
edited, so two people building from the same runs get the same page. The version rows come from `run_index.versions`, the same code
`eval.py versions` prints, so the page and the terminal cannot disagree.
"""
from __future__ import annotations

import argparse
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
import run_index  # noqa: E402
from build_run_package import register, stamp_version, write_csv  # noqa: E402
from flip_table import verdicts  # noqa: E402
from ledger import read_jsonl  # noqa: E402
from optimization_package import REBUILT, install_for  # noqa: E402

RUN_COLUMNS = list(REBUILT["runs"])
VERSION_COLUMNS = list(REBUILT["versions"])
TAG_COLUMNS = list(REBUILT["tag_scores"])
ROUTINE_COLUMNS = list(REBUILT["routines"])
ATTEMPT_COLUMNS = list(REBUILT["attempts"])
FLIP_COLUMNS = list(REBUILT["flips"])


def all_cases(cfg: config.Config) -> dict[str, dict[str, Any]]:
    """Every case a run of this set may have asked: the set's own and every
    version build-set wrote into the optimization package. Their qids do not
    collide (a version's are `prod-...`)."""
    out: dict[str, dict[str, Any]] = {}
    for f in [cfg.set_dir / "cases.jsonl",
              *sorted((cfg.optimization_dir() / "sets").glob("*/cases.jsonl"))]:
        if f.is_file():
            for c in read_jsonl(f):
                out.setdefault(c["qid"], c)
    return out


def attempt_rows(cfg: config.Config) -> list[dict[str, Any]]:
    """One row per edit put to the acceptance check: the set's attempts file
    and the optimization package's, which every set version shares."""
    seen, out = set(), []
    for f in (cfg.set_dir / "attempts.jsonl", cfg.optimization_dir() / "attempts.jsonl"):
        if not f.is_file():
            continue
        for a in read_jsonl(f):
            key = (a.get("at"), a.get("what"))
            if key in seen:
                continue
            seen.add(key)
            eff, patch = a.get("effect") or {}, a.get("patch") or ""
            failed = a.get("failedRules") or {}
            out.append({
                "at": a.get("at"), "outcome": a.get("outcome"), "what": a.get("what"),
                "issue": ", ".join(a.get("issueIds") or []),
                "targets": len(a.get("targets") or []), "targets_fixed": eff.get("targetsFixed"),
                "regressions": len(eff.get("regressions") or []),
                "failed_rule": "; ".join(f"{k}: {v}" for k, v in failed.items()) or None,
                "baseline": a.get("baseline"), "candidates": ", ".join(a.get("candidates") or []),
                "lines_changed": sum(1 for line in patch.splitlines()
                                     if line[:1] in "+-" and line[:3] not in ("+++", "---")) or None,
                "lesson": a.get("lesson")})
    out.sort(key=lambda r: r["at"] or "")
    return out


def flip_rows(rows: list[dict[str, Any]], versions: list[dict[str, Any]],
              cases: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """The questions behind each version's fixed and broke counts."""
    path = {r["run"]: pathlib.Path(r["path"]) for r in rows if r.get("path")}
    vrun = {v["version"]: v.get("run") for v in versions}
    out = []
    for v in versions:
        before_run = vrun.get(v.get("vs"))
        if not v.get("vs") or v.get("run") not in path or before_run not in path:
            continue
        a, b = verdicts(path[before_run]), verdicts(path[v["run"]])
        for qid in sorted(set(a) & set(b)):
            pa, pb = a[qid]["passed"], b[qid]["passed"]
            if pa is None or pb is None or bool(pa) == bool(pb):
                continue
            out.append({"version": v["version"], "vs": v["vs"], "run": v["run"], "vs_run": before_run,
                        "qid": qid, "question": (cases.get(qid) or {}).get("question"),
                        "before": "right" if pa else "wrong", "after": "right" if pb else "wrong"})
    return out


def routine_rows(workdir: pathlib.Path) -> list[dict[str, Any]]:
    """One row per routine result file: what the routine did, in one line."""
    import json
    out = []
    for f in sorted((workdir / "routines").glob("*.json")):
        try:
            r = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        n, imp = r.get("number") or {}, r.get("improve") or {}
        cost = n.get("costUsd") or {}
        edits = imp.get("edits") or []
        out.append({"label": r.get("label"), "kind": r.get("kind"), "mode": r.get("mode"),
                    "started": r.get("started"), "finished": r.get("finished"),
                    "exit": r.get("exit"), "reason": r.get("reason"), "run": r.get("run"),
                    "passed": n.get("passed"), "decided": n.get("decided"),
                    "total_ms": n.get("totalMs"),
                    # The run, its judging and diagnosis, and every edit an improve tried.
                    "cost_usd": (round(sum(v or 0 for v in cost.values())
                                       + (imp.get("costUsd") or 0), 4) if cost or imp else None),
                    "keys_verified": r.get("keysVerified", True if r.get("kind") == "quality" else None),
                    "edits_tried": len(edits) if imp else None,
                    "edits_accepted": sum(e.get("outcome") == "accepted" for e in edits) if imp else None,
                    "branch": imp.get("branch")})
    out.sort(key=lambda x: x["started"] or "")
    return out


def version_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for v in run_index.versions(rows):
        perf, speed, flips = v.get("perf") or {}, v.get("speed") or {}, v.get("flips") or {}
        out.append({"version": v["version"], "run": v.get("run"), "passed": v.get("passed"),
                    "decided": v.get("decided"), "vs": v.get("vs"), "fixed": flips.get("fixed"),
                    "broke": flips.get("broke"), "perf_run": perf.get("run"),
                    "p50_ms": perf.get("p50_ms"), "total_ms": perf.get("total_ms"),
                    "faster": speed.get("faster"), "slower": speed.get("slower"),
                    "rows_changed": speed.get("rows_changed"),
                    "total_ratio": speed.get("total_ratio")})
    return out


def tag_rows(rows: list[dict[str, Any]], cases: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    tags = {q: c.get("tags") or [] for q, c in cases.items()}
    out = []
    for r in rows:
        if r["kind"] not in ("run", "slice") or r.get("status") != "complete":
            continue
        tally: dict[str, list[int]] = {}
        for qid, v in verdicts(pathlib.Path(r["path"])).items():
            if v["passed"] is None:
                continue
            for t in tags.get(qid, []):
                t2 = tally.setdefault(t, [0, 0])
                t2[0] += int(bool(v["passed"]))
                t2[1] += 1
        out += [{"run": r["run"], "version": r.get("version") or run_index.WORKING_COPY,
                 "experiment": r.get("experiment"), "started": r.get("started"), "tag": t,
                 "passed": p, "decided": d} for t, (p, d) in sorted(tally.items())]
    return out


def build(cfg: config.Config) -> dict[str, int]:
    rows = run_index.set_runs(cfg)
    out = cfg.optimization_dir()
    data = install_for(cfg)
    runs = [{**r, "version": r.get("version") or run_index.WORKING_COPY,
             "dataset_version": r.get("datasetVersion")} for r in rows]
    cases = all_cases(cfg)
    versions, tags = version_rows(rows), tag_rows(rows, cases)
    write_csv(data / "runs.csv", runs, RUN_COLUMNS)
    write_csv(data / "versions.csv", versions, VERSION_COLUMNS)
    write_csv(data / "tag_scores.csv", tags, TAG_COLUMNS)
    routines = routine_rows(cfg.workdir())
    write_csv(data / "routines.csv", routines, ROUTINE_COLUMNS)
    attempts = attempt_rows(cfg)
    write_csv(data / "attempts.csv", attempts, ATTEMPT_COLUMNS)
    flips = flip_rows(rows, versions, cases)
    write_csv(data / "flips.csv", flips, FLIP_COLUMNS)
    stamp_version(out / "publisher.json")   # a rebuild publishes as a new version
    return {"runs": len(runs), "versions": len(versions), "tag rows": len(tags),
            "routines": len(routines), "attempts": len(attempts), "flips": len(flips)}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--no-register", action="store_true")
    a = ap.parse_args(argv)
    cfg = config.load(a.set_dir)
    out = cfg.optimization_dir()
    counts = build(cfg)
    print(out)
    print("  " + ", ".join(f"{v} {k}" for k, v in counts.items()))
    base, env = cfg.truth_publisher(), cfg.get("truth", "environment")
    if not base or a.no_register:
        print(f"  not registered{'' if base else ': the set has no truth server'}. "
              f"Serve {out} on a Publisher the answerer cannot reach.")
        return 0
    failed = register(base, env, out)
    if failed:
        print(f"  ! could not register on {base}: {failed}", file=sys.stderr)
        return 1
    print(f"  eval runs:  {base}/environments/{env}/packages/{out.name}/optimization/")
    print(f"  production: {base}/environments/{env}/packages/{out.name}/history/")
    print(f"  report:     {base}/{env}/{out.name}/optimization_report")
    return 0


if __name__ == "__main__":
    sys.exit(main())
