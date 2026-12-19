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
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
from boxes import golden_rules  # noqa: E402
import ledger  # noqa: E402
import rules  # noqa: E402
import run_index  # noqa: E402
import export_run  # noqa: E402
import score_retrieval  # noqa: E402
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
            for c in ledger.read_cases(f.parent):  # the held-out goldens too: the app shows them to a person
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
                    "edits_accepted": sum(e.get("outcome") == "kept" for e in edits) if imp else None,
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


# --------------------------------------------------------------- drill-down
#
# Every run's per-question record, so the app can go from a score to a
# question to the agent's tool calls. Built from export_run.py's builders,
# the same rows a run's own export writes; this only keeps the columns the
# optimization package's model reads, and adds the parsed tool calls.

TRANSCRIPT_CHARS = 20000   # keeps the package small enough to load; the run dir has the whole file
DRILL = ("questions", "answers", "answer_texts", "tool_calls", "issues", "timings",
         "options", "option_queries", "touches")


def cut(text: str | None, n: int = TRANSCRIPT_CHARS) -> str | None:
    if text is None or len(text) <= n:
        return text
    return text[:n] + f"\n\n[cut at {n:,} of {len(text):,} characters; the run directory has all of it]"


def question_rows(cfg: config.Config, cases: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    import json
    meta = {}
    try:
        meta = json.loads((cfg.set_dir / "set.json").read_text())
    except (OSError, ValueError):
        pass
    note = meta.get("sourceNote") or meta.get("description")
    out = []
    for r in export_run.rows_cases("", None, list(cases.values())):
        g = (json.loads(r["golden"]) if r.get("golden") else None) or {}
        ver = g.get("verification") or {}
        out.append({"set_name": meta.get("name") or cfg.set_name, "qid": r["qid"],
                    "question": r["question"],
                    "tags": ", ".join(json.loads(r["tags"]) if r.get("tags") else []),
                    "split": r.get("split") or "dev", "golden_kind": g.get("kind"),
                    "golden_status": g.get("status"),
                    "golden_value": export_run.as_text(g.get("value")),
                    "rubric": golden_rules.rubric_text(g) or g.get("criteria"), "must_state": g.get("mustState"),
                    "derived_first": ver.get("primaryAxis"), "derived_second": ver.get("variesAxis"),
                    "verify_note": ver.get("note"), "canonical_query": g.get("canonicalQuery"),
                    "verify_query": ver.get("verifyQuery"), "source_note": note})
    return out


def quality_rows(path: pathlib.Path, cases: dict[str, dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """One quality run's answers, texts, tool calls and issues."""
    events = read_jsonl(path / "events.jsonl") if (path / "events.jsonl").is_file() else []
    out: dict[str, list[dict[str, Any]]] = {t: [] for t in ("answers", "answer_texts", "tool_calls", "issues")}
    scores = {(e.get("qid"), e.get("sample")): e for e in events if e.get("kind") == "score"}
    for r in export_run.rows_attempts(path, events, cases):
        s = scores.get((r["qid"], r.get("sample")), {})
        rec = {"recall": r.get("recall"), "precision": r.get("precision")}
        case = cases.get(r["qid"])
        if case and (case.get("expectedEntities") or {}) and rec["recall"] is None:
            got = score_retrieval.score_case(case, events, (r["qid"], r.get("sample"), r.get("phase")),
                                             r.get("verdict"))
            rec = {"recall": got.get("recall"), "precision": got.get("precision")}
        out["answers"].append({**{k: r.get(k) for k in REBUILT["answers"]}, **rec,
                               "split": r.get("split") or "dev", "judge_reason": s.get("reason")})
    for r in export_run.rows_transcripts(path, events):
        out["answer_texts"].append({"run_id": r["run_id"], "qid": r["qid"], "answer": cut(r["answer"]),
                                    "judge": cut(r["judge"]), "transcript": cut(r["transcript"])})
    seq: dict[str, int] = {}
    for e in events:
        if e.get("kind") != "tool_call":
            continue
        q = e.get("qid")
        seq[q] = seq.get(q, 0) + 1
        ranked = (e.get("rankedSummary") or {}).get("entityIds") or []
        asked = e.get("targets") or [f"{t.get('target_type')}: {t.get('search_text')}"
                                     for t in e.get("search_targets") or []]
        out["tool_calls"].append({
            "run_id": path.name, "qid": q, "seq": seq[q], "tool": e.get("tool"),
            "asked": "; ".join(asked) or None, "query": e.get("query"),
            "returned": ", ".join(ranked[:12]) + (f" and {len(ranked) - 12} more" if len(ranked) > 12 else "")
                        if ranked else None,
            "n_returned": len(ranked) if ranked else None, "retrieval_mode": e.get("retrieval_mode"),
            "error": e.get("error") if isinstance(e.get("error"), str) else export_run.as_text(e.get("error"))})
    findings = ledger.read_findings(path)
    status = {e.get("issue_id"): e.get("status") for e in findings if e.get("kind") == "issue_status"}
    for e in findings:
        if e.get("kind") != "issue":
            continue
        for q in e.get("qids") or [None]:
            out["issues"].append({"run_id": path.name, "issue_id": e.get("issue_id"), "qid": q,
                                  "primary_code": e.get("primary_code"), "component": e.get("component"),
                                  "owner": e.get("owner"), "severity": e.get("severity"),
                                  "diagnosis": e.get("diagnosis"), "status": status.get(e.get("issue_id"))})
    return out


def timing_rows(path: pathlib.Path, meta: dict[str, Any]) -> list[dict[str, Any]]:
    """One replay's per-query timings, with what answered each and why a table was passed over."""
    raw = {r.get("qid"): r for r in read_jsonl(path / "results.jsonl")} if (path / "results.jsonl").is_file() else {}
    out = []
    for r in export_run.rows_timings(path, meta):
        x = raw.get(r["qid"]) or {}
        sb = x.get("served_by") if isinstance(x.get("served_by"), dict) else {}
        shape = x.get("shape") or {}
        out.append({**{k: r.get(k) for k in REBUILT["timings"]},
                    "tags": ", ".join(x.get("tags") or []), "answered_by": sb.get("kind"),
                    "table_id": sb.get("tableId"),
                    "skipped": "; ".join(sorted({f"{k.get('reason')}: {k.get('detail') or ''}".strip(": ")
                                                for k in x.get("skipped") or []})) or None,
                    "measures": ", ".join(shape.get("measures") or []) or None,
                    "count": x.get("count") or 1,
                    # Where it ran, from the tier that answered: a rollup is
                    # in the warehouse, an extract in the lake.
                    "engine": rules.ran_on(sb.get("kind"), sb.get("tier"), x.get("served_from"))})
    return out


def option_rows(workdir: pathlib.Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Every simulation's options and per-query forecasts, from simulations/*/options.json."""
    import datetime
    import json
    opts, preds = [], []
    for f in sorted((workdir / "simulations").glob("*/options.json")):
        try:
            sim = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        # The objective's number is seconds a day only under the weighted-time
        # objective; under `latency` or `p95_ms` it is a p95, so the seconds
        # columns stay empty there. The options and forecasts are kept either way.
        weighted = (sim.get("objective") or {}).get("objective") in (None, "weighted_ms")
        label = sim.get("label") or f.parent.name
        made = datetime.datetime.fromtimestamp(f.stat().st_mtime, datetime.timezone.utc).isoformat(timespec="seconds")
        base = next((o for o in sim.get("options") or [] if o.get("option") == "baseline"), {})
        for o in sim.get("options") or []:
            sec = lambda v: None if v is None or not weighted else round(v / 1000, 2)
            opts.append({"simulation": label, "made_at": made, "option": o["option"],
                         "setpoints": ", ".join(o.get("also") or []) or None,
                         "how_found": o.get("how_found"), "kind": o.get("kind"),
                         "tables": "; ".join(t.get("name") or f"{t.get('kind')} of {t.get('source')} by "
                                             f"{','.join(t.get('grain') or []) or '-'}"
                                             for t in o.get("tables") or []) or None,
                         "model_change": any(t.get("model_change") for t in o.get("tables") or []),
                         "feasible": o.get("feasible"), "why_not": o.get("why_not"),
                         "seconds_per_day": sec(o.get("objective_after")),
                         "seconds_low": sec(o.get("objective_low")),
                         "seconds_high": sec(o.get("objective_high")),
                         "baseline_seconds": sec(base.get("objective_after")),
                         "usd_per_day": o.get("usd_per_day"), "baseline_usd": base.get("usd_per_day"),
                         "covered": o.get("covered"), "cost_method": o.get("cost_method"),
                         "tier": sim.get("tier"),
                         # Physical units, which the app shows instead of dollars.
                         "live_bytes_per_day": o.get("live_bytes_per_day"),
                         "build_bytes_per_day": o.get("build_bytes_per_day"),
                         "baseline_live_bytes": base.get("live_bytes_per_day"),
                         "lake_compute_seconds_per_day": o.get("lake_compute_seconds_per_day"),
                         "stored_bytes": o.get("stored_bytes"),
                         "queries_failing": o.get("queries_failing"),
                         "queries_served_live": o.get("queries_served_live"),
                         "scan_ratio": o.get("scan_ratio")})
        for p in sim.get("predictions") or []:
            preds.append({"simulation": label, "option": p.get("option"), "qid": p.get("qid"),
                          "source": p.get("source"), "count": p.get("count"),
                          "before_ms": p.get("before_ms"), "predicted_ms": p.get("predicted_ms"),
                          "low_ms": p.get("low_ms"), "high_ms": p.get("high_ms"),
                          "answered_by": p.get("answered_by"), "table_name": p.get("table"),
                          "method": p.get("method"), "covered": p.get("covered"),
                          "why_not": p.get("why_not"), "bytes": p.get("bytes"),
                          "ran_on": p.get("ran_on"), "fails": p.get("fails")})
    return opts, preds


def touch_rows(cfg: config.Config, questions: list[dict[str, Any]],
               timings: list[dict[str, Any]], cases: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """What each question reaches in the model: its source and measures. A
    workload query's come from its path report; an eval question's from its
    canonical query's text (the source after `run:`, and the model's measure
    names it mentions), which is a reading of text, not a compile."""
    import re
    import simulate
    repo = cfg.get("model", "repo")
    measures = set(simulate.measure_kinds(pathlib.Path(repo) if repo else None))
    out, seen = [], set()

    def add(origin: str, qid: str, kind: str, name: str | None) -> None:
        if name and (origin, qid, kind, name) not in seen:
            seen.add((origin, qid, kind, name))
            out.append({"origin": origin, "qid": qid, "kind": kind, "name": name})
    for q in questions:
        # A golden that names its entities (`expectedEntities`) says exactly what
        # it needs, in the served model's names; otherwise read the golden's
        # query, which may be written against the truth package's names.
        exp = (cases.get(q["qid"]) or {}).get("expectedEntities") or {}
        ids = [*(exp.get("required") or []), *[e for g in exp.get("requiredAnyOf") or [] for e in g[:1]]]
        if ids:
            for e in ids:
                kind, _, rest = e.partition(":")
                src, _, name = rest.partition(":")
                add("eval set", q["qid"], "source", src)
                if kind == "measure":
                    add("eval set", q["qid"], "measure", name)
            continue
        text = q.get("canonical_query") or ""
        m = re.search(r"run:\s*([A-Za-z_]\w*)", text)
        add("eval set", q["qid"], "source", m.group(1) if m else None)
        for w in sorted(set(re.findall(r"[A-Za-z_]\w*", text)) & measures):
            add("eval set", q["qid"], "measure", w)
    for t in timings:
        add("workload", t["qid"], "source", t.get("source"))
        for w in (t.get("measures") or "").split(", "):
            add("workload", t["qid"], "measure", w.split(".")[-1] if w else None)
    return out


def drill_rows(cfg: config.Config, rows: list[dict[str, Any]],
               cases: dict[str, dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    import json
    out: dict[str, list[dict[str, Any]]] = {t: [] for t in DRILL}
    out["questions"] = question_rows(cfg, cases)
    for r in rows:
        path = pathlib.Path(r["path"])
        try:
            meta = json.loads((path / "run.json").read_text())
        except (OSError, ValueError):
            continue
        if meta.get("phase") == "query-replay":
            out["timings"] += timing_rows(path, meta)
        elif r["kind"] in ("run", "slice"):
            for t, v in quality_rows(path, cases).items():
                out[t] += v
    out["options"], out["option_queries"] = option_rows(cfg.workdir())
    # Only the latest replay of each query says what the workload touches.
    latest: dict[str, dict[str, Any]] = {}
    for t in out["timings"]:
        latest[t["qid"]] = t
    out["touches"] = touch_rows(cfg, out["questions"], list(latest.values()), cases)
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
    drill = drill_rows(cfg, rows, cases)
    for t, v in drill.items():
        write_csv(data / f"{t}.csv", v, list(REBUILT[t]))
    stamp_version(out / "publisher.json")   # a rebuild publishes as a new version
    return {"runs": len(runs), "versions": len(versions), "tag rows": len(tags),
            "routines": len(routines), "attempts": len(attempts), "flips": len(flips),
            **{t: len(v) for t, v in drill.items()}}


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
    # One app at the package root reads both models.
    print(f"  data app:   {base}/environments/{env}/packages/{out.name}/")
    print(f"  report:     {base}/{env}/{out.name}/optimization_report")
    return 0


if __name__ == "__main__":
    sys.exit(main())
