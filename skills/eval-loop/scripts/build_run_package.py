#!/usr/bin/env python3
"""Turn one or more runs into a Malloy package you can serve. Stdlib only.

  python build_run_package.py --run <workdir>/runs/sonnet --run <workdir>/runs/opus \
      --set <set-dir>      # --out defaults to <workdir>/packages/eval-<run>

Writes CSVs, a Malloy model over them, a report (`run_report.malloy`) for the
analytical tables and an in-package HTML app for the case matrix. Query replays
go to build_speed_package.py instead, which writes the same three parts.

WHY BOTH A REPORT AND AN APP

They are not redundant, and the split is not stylistic. Publisher renders a
`.malloy` report natively, so the aggregate tables -- pass rate, effort, most-missed
entities, the backlog -- are best expressed as Malloy and left alone: no
JavaScript to drift out of step with the model. What a report cannot do is
open a drawer, and reading an eval is mostly drilling into one case. So the
matrix and its drawer are an HTML app, and both read the same model, which is
what keeps the two from disagreeing.

Scoring is imported from eval-answer rather than reimplemented. It was
reimplemented once, and the copy here kept a bug the original had already been
fixed for -- a report whose two tables disagreed about how many failures there
were.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import csv
import json
import re
import pathlib
import shlex
import shutil
import sys
import time
import urllib.error
import urllib.request
from typing import Any

TEMPLATE = pathlib.Path(__file__).resolve().parent.parent / "templates" / "eval-run-package"
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import config  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
from score_retrieval import delivery, groups, score_case  # noqa: E402
from boxes.score_rules import counts, outcome  # noqa: E402  (Score's rules, one home)
from boxes import golden_rules, score_rules  # noqa: E402


def read_jsonl(path: pathlib.Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(l) for l in path.read_text().splitlines() if l.strip()]


def read_json(path: pathlib.Path) -> dict[str, Any]:
    return json.loads(path.read_text()) if path.exists() else {}


def flatten(v: Any) -> Any:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (list, tuple)):
        return " | ".join(str(flatten(x)) for x in v)
    if isinstance(v, dict):
        return json.dumps(v, separators=(",", ":"))
    return v


def write_csv(path: pathlib.Path, rows: list[dict[str, Any]],
              columns: list[str]) -> None:
    """One CSV. An EMPTY table is written as a header only, which DuckDB types
    as all-VARCHAR -- so every numeric column the model aggregates is cast in
    eval_run.malloy rather than trusted to inference. A clean run has no
    clusters, and a viewer that breaks on a clean run is the wrong way round."""
    with path.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({c: flatten(r.get(c)) for c in columns})


def key(e: dict[str, Any]) -> tuple:
    return (e.get("qid"), e.get("sample"), e.get("phase"))


def attempt_key(run_id: str, e: dict[str, Any]) -> str:
    """The grain of the whole package, as one column.

    attempts, scores and retrieval are one-to-one at (run, case, sample), but
    joining on the parts breaks the moment a case is sampled twice, and breaks
    quietly -- as a fan-out that inflates every count. One key makes the grain
    declarable as a primary key instead.
    """
    return f"{run_id}|{e.get('qid')}|{e.get('sample')}|{e.get('phase')}"


def split_entity(eid: str) -> tuple[str, str, str]:
    parts = (eid or "").split(":")
    if len(parts) >= 3:
        return parts[0], parts[1], ":".join(parts[2:])
    if len(parts) == 2:
        return parts[0], "", parts[1]
    return "", "", eid or ""


def golden_display(g: dict[str, Any], rows: list[dict[str, Any]] | None = None
                   ) -> str:
    """One short human-readable line for the golden, whatever its shape.

    `rows` are a rows golden's rows when they live in a file, not in `value`.
    """
    if not g:
        return ""
    if g.get("kind") == "unanswerable":
        return "(unanswerable -- the model cannot answer this)"
    v = g.get("value")
    if v is None and rows is not None:
        v = rows
    if v is None:
        return "(unanswerable -- the model cannot answer this)"
    if isinstance(v, dict):
        nums = {k: x for k, x in v.items()
                if isinstance(x, (int, float)) and k not in ("round",)}
        if len(nums) == 1:
            k, x = next(iter(nums.items()))
            unit = v.get("currency", "")
            return f"{k} = {x:,.2f}{' ' + unit.upper() if unit else ''}"
        return json.dumps(v, separators=(", ", ": "))[:300]
    if isinstance(v, list):
        return f"{len(v)} rows: " + json.dumps(v[:2], separators=(",", ":"))[:250]
    return str(v)[:300]


_IDENT = re.compile(r"(?<![A-Za-z0-9_])[a-z][a-z0-9]*(?:_[a-z0-9]+)+(?![A-Za-z0-9_])")


# The run viewer used to keep its own copy of the raw reader, so a get_context
# result the CLI had spilled to a file showed the "<persisted-output>" note as
# its detail and no result count. run_baseline.result_text reads the file back
# when it is still there; when it is gone the note stays, and the summary the
# ledger recorded (none, for an unmeasured call) is what the viewer shows.
from boxes.measure_answer import result_text as _result_text  # noqa: E402  (same directory)


def _payload(text: str) -> Any:
    """The JSON inside a tool result, whichever wrapper the surface used."""
    m = re.search(r"\[Resource from publisher at [^\]]+\]\s*(\{.*)", text, re.S)
    for cand in ((m.group(1) if m else None), text.strip()):
        if cand and cand.startswith("{"):
            try:
                return json.loads(cand)
            except json.JSONDecodeError:
                continue
    return None


def walk_transcript(path: pathlib.Path) -> tuple[list[dict[str, Any]], str]:
    """Every step of one attempt, in order, plus the text of every source doc
    get_context returned.

    The viewer's first job is to let a reader tell a wrong query from a right
    query summarised wrongly, and the ledger cannot answer that: it keeps
    call counts and the final query, not the sequence. The transcript has
    the sequence -- each tool call's input beside its result -- so the
    package carries it as `steps`. Assistant prose between calls is kept
    too, because the reasoning that chose the next query is part of the
    evidence.
    """
    steps: list[dict[str, Any]] = []
    docs: list[str] = []
    if not path.exists():
        return steps, ""
    pending: dict[str, dict[str, Any]] = {}
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        e = json.loads(line)
        if e.get("type") == "assistant":
            for c in e["message"].get("content") or []:
                if c.get("type") == "text" and c["text"].strip():
                    steps.append({"kind": "text", "label": c["text"].strip(),
                                  "detail": "", "n_results": None,
                                  "is_error": False})
                elif c.get("type") == "tool_use":
                    name, inp = c["name"], c.get("input") or {}
                    short = name.split("__")[-1]
                    if short == "Skill":
                        st = {"kind": "skill", "label": inp.get("skill", ""),
                              "detail": ""}
                    elif short in ("get_context", "malloy_getContext"):
                        tg = inp.get("search_targets") or []
                        st = {"kind": "get_context",
                              "label": " · ".join(
                                  f"{t.get('target_type', '?')}: "
                                  f"{t.get('search_text', '(listing)')}"
                                  for t in tg) if tg else "(listing)",
                              "detail": ""}
                    elif short in ("execute_query", "malloy_executeQuery"):
                        st = {"kind": "execute_query",
                              "label": inp.get("query") or inp.get("query_name")
                              or "", "detail": inp.get("model_path")
                              or inp.get("modelPath") or ""}
                    else:
                        st = {"kind": short, "label": json.dumps(inp)[:300],
                              "detail": ""}
                    st.update({"n_results": None, "is_error": False})
                    steps.append(st)
                    pending[c["id"]] = st
        elif e.get("type") == "user":
            for c in e["message"].get("content") or []:
                if not (isinstance(c, dict) and c.get("type") == "tool_result"):
                    continue
                st = pending.pop(c.get("tool_use_id"), None)
                if st is None:
                    continue
                text = _result_text(c)
                if c.get("is_error"):
                    st["is_error"] = True
                    st["detail"] = text[:400]
                    continue
                pl = _payload(text)
                if st["kind"] == "get_context" and isinstance(pl, dict):
                    n = 0
                    for src in pl.get("sources") or []:
                        n += 1 + len(src.get("entities") or [])
                        info = src.get("source_info") or {}
                        # A hosted shape may carry the source text under
                        # `summary` (LLM-written) plus `docs`/`one_line_summary`;
                        # Publisher's under `docs`. Take every string field.
                        docs.append(" ".join(str(v) for v in info.values()
                                             if isinstance(v, str)))
                        if isinstance(src.get("docs"), str):
                            docs.append(src["docs"])
                    if not pl.get("sources") and isinstance(pl.get("results"), list):
                        n = len(pl["results"])
                    st["n_results"] = n
                elif st["kind"] == "execute_query" and isinstance(pl, dict):
                    if pl.get("error"):
                        st["is_error"] = True
                        st["detail"] = str(pl["error"])[:400]
                    else:
                        rows = pl.get("rows") if isinstance(pl.get("rows"), list) \
                            else pl.get("data") if isinstance(pl.get("data"), list) \
                            else None
                        if rows is not None:
                            st["n_results"] = len(rows)
                            st["detail"] = json.dumps(rows[:3],
                                                      separators=(",", ":"))[:600]
                elif pl is None and text:
                    st["detail"] = text[:300]
    return steps, "\n".join(docs)


def try_columns(s: dict[str, Any], case: dict[str, Any], set_dir: pathlib.Path) -> dict[str, Any]:
    """One try's outcome and, when wrong, its tag, each with the words a
    reader sees: Score's rule (score_rules.try_outcome) over what the run
    folder holds. The judge's tag and policy reply are on the score event; a
    script's veto is a forbidden field. The route is not in a run folder (the
    record keeps it), so a right answer reads plain right here, as the rule
    says of a route nobody checked. The words are Score's lists, so the page
    types none."""
    from boxes import score_answer
    golden = case.get("golden") if isinstance(case.get("golden"), dict) else {}
    try_out, tag = score_rules.try_outcome(
        s.get("verdict"), counts=counts(s), route="forbidden" if s.get("must_not_use_hits") else "unchecked",
        policy_applies=score_answer.policy_for_judge(golden, set_dir)[0], policy=s.get("policy"),
        tag=s.get("wrong_tag"))
    words = {o["name"]: o["words"] for o in score_rules.TRY_OUTCOMES.values()}
    return {"try_outcome": try_out, "try_outcome_words": words.get(try_out),
            "wrong_tag": tag, "wrong_tag_words": score_rules.WRONG_TAGS.get(tag)}


def build(run_dirs: list[pathlib.Path], set_dir: pathlib.Path,
          out: pathlib.Path) -> dict[str, int]:
    data = out / "data"
    data.mkdir(parents=True, exist_ok=True)

    cases = ledger.read_cases(set_dir)
    by_qid = {c["qid"]: c for c in cases}

    case_rows = []
    for c in cases:
        g = c.get("golden") or {}
        exp = c.get("expectedEntities") or {}
        # A rows golden may keep its rows in a file; an unreadable one is shown
        # as it was before (no value) and reported by the run itself.
        try:
            file_rows = (golden_rows.load_rows(g, set_dir, c["qid"])
                         if g.get("kind") == "rows" else None)
        except golden_rows.GoldenRowsError:
            file_rows = None
        shown = g.get("value") if g.get("value") is not None else file_rows
        case_rows.append({
            "qid": c["qid"], "question": c.get("question"),
            "split": c.get("split"), "coverage": c.get("coverage"),
            "coverage_note": c.get("coverageNote"),
            "golden_kind": g.get("kind"), "golden_status": g.get("status"),
            "golden_revision": c.get("goldenRevision"),
            "golden_display": golden_display(g, file_rows),
            "golden_value": json.dumps(shown)[:40000]
            if shown is not None else "",
            "rubric": golden_rules.rubric_text(g)[:2000],
            "must_state": g.get("mustState"),
            "n_required": len(exp.get("required") or []),
            "required_entities": sorted(exp.get("required") or []),
            "tags": c.get("tags"),
            "has_structural_alternate": any(
                not a.get("accept") for a in (g.get("alternates") or [])),
        })
    write_csv(data / "cases.csv", case_rows, [
        "qid", "question", "split", "coverage", "coverage_note", "golden_kind",
        "golden_status", "golden_revision", "golden_display", "golden_value",
        "rubric", "must_state", "n_required", "required_entities", "tags",
        "has_structural_alternate"])

    runs, attempts, scores, retr, ents, issues, calls = [], [], [], [], [], [], []
    steps_rows, required_rows = [], []

    for rd in run_dirs:
        cfg = read_json(rd / "run.json")
        run_id = cfg.get("runId") or rd.name
        # WHICH BUILD AND WHICH RETRIEVER ANSWERED, carried through to the
        # browsable package and not just to run.json and flip_table's console.
        # `judge_version` and `set_version` above are pins of exactly the same
        # kind, so leaving these four in the ledger meant the data app could
        # show two arms side by side with no way to see they measured different
        # models. Null on runs written before each field existed.
        reexec = cfg.get("reExecution") or {}
        runs.append({
            "run_id": run_id, "label": cfg.get("label") or rd.name,
            "target": cfg.get("target"), "model": cfg.get("answererModel"),
            "effort": cfg.get("effort"), "started": cfg.get("started"),
            "judge_version": cfg.get("judgeVersion"),
            "set_version": cfg.get("datasetVersion"),
            "retrieval_mode": cfg.get("retrievalMode"),
            "target_version": cfg.get("targetVersion"),
            "model_git_sha": cfg.get("modelGitSha"),
            "model_repo": cfg.get("modelRepo"),
            "reexec_attempted": reexec.get("attempted"),
            "reexec_ok": reexec.get("ok"),
            "reexec_failed": reexec.get("failed"),
            "reexec_no_query": reexec.get("noQuery"),
            "reexec_not_re_executed": reexec.get("notReExecuted"),
            "reexec_not_judged": reexec.get("notJudged"),
            "reexec_missing": reexec.get("missing"),
        })
        events = read_jsonl(rd / "events.jsonl")
        verdicts = {key(e): e for e in events if e.get("kind") == "score"}
        tool_calls: dict[tuple, list[dict[str, Any]]] = {}
        for e in events:
            if e.get("kind") == "tool_call":
                tool_calls.setdefault(key(e), []).append(e)

        # issues.csv is keyed by `qid` and carries a `status`, but the issue
        # event has neither: the schema gives it `qids` (a LIST of affected
        # cases) and keeps status in separate `issue_status` events whose
        # latest wins for an issue_id (both in ledger-schema-events.md).
        # Both are in the run's findings.jsonl (ledger.read_findings).
        findings = ledger.read_findings(rd)
        latest_status: dict[str, str] = {}
        for e in findings:
            if e.get("kind") == "issue_status" and e.get("issue_id"):
                latest_status[e["issue_id"]] = e.get("status")
        for e in findings:
            if e.get("kind") != "issue":
                continue
            row = {"run_id": run_id, **e,
                   "status": latest_status.get(e.get("issue_id"))}
            # One row per affected case, so the CSV joins to the case tables.
            # An issue with no qids still gets a row, or it vanishes entirely.
            for qid in (e.get("qids") or [None]):
                issues.append({**row, "qid": qid})

        for e in events:
            if e.get("kind") != "attempt":
                continue
            kk = key(e)
            qid = e.get("qid")
            ak = attempt_key(run_id, e)
            s = verdicts.get(kk, {})
            case = by_qid.get(qid) or {}

            tpath = rd / (e.get("transcriptPath") or f"artifacts/{qid}/answerer.jsonl")
            steps, docs = walk_transcript(tpath)
            for i, st in enumerate(steps, 1):
                steps_rows.append({"attempt_key": ak, "run_id": run_id, "qid": qid,
                                   "step_index": i, **st})
            # prediction.json is {"query", "rendered"}: the re-executed rows as
            # JSON or as a pipe-separated text table, or a "(not re-executed:
            # ...)" note. Passed through verbatim; the viewer renders each.
            pred_path = rd / "artifacts" / str(qid) / "prediction.json"
            pred = read_json(pred_path) if pred_path.exists() else {}
            rendered = pred.get("rendered") if isinstance(pred, dict) else None
            if not isinstance(rendered, str):
                rendered = json.dumps(rendered) if rendered is not None else ""
            attempts.append({"attempt_key": ak, "run_id": run_id, **e,
                             "n_steps": len(steps),
                             "prediction": rendered[:40000]})
            scores.append({"attempt_key": ak, "run_id": run_id, "qid": qid,
                           "sample": e.get("sample"), "phase": e.get("phase"),
                           # Classified here, by the same function the acceptance check
                           # uses, so the package cannot disagree with the
                           # flip table about what a flip is.
                           "outcome": outcome(s.get("verdict")),
                           # Whether this score belongs in the aggregates, by
                           # the same function run_baseline.py uses before it
                           # prints one. Written as a column so the measures
                           # read the rule rather than restating it.
                           "counts": counts(s),
                           **s,
                           **try_columns(s, case, set_dir)})

            mine = tool_calls.get(kk, [])
            for i, t in enumerate(mine, 1):
                # A get_context call with no rankedSummary was never measured:
                # the CLI's saved result file was gone by the time of a rebuild,
                # or the call errored. It used to show as n_returned 0, the same
                # row a search that found nothing writes, and empty_calls
                # counted it. n_returned stays empty and `unmeasured` says why.
                rs = t.get("rankedSummary")
                unmeasured = t.get("tool") == "get_context" and rs is None
                eids = (rs or {}).get("entityIds") or []
                calls.append({
                    "attempt_key": ak,
                    "run_id": run_id, "qid": qid, "sample": e.get("sample"),
                    "call_index": i, "tool": t.get("tool"),
                    "targets": t.get("targets"),
                    "n_returned": None if unmeasured else len(eids),
                    "unmeasured": unmeasured,
                    "entity_ids": eids[:40],
                    "error": t.get("error"),
                    # Which retriever answered this call. Absent on a server
                    # with no embedding provider, and on any run written before
                    # the harness recorded it.
                    "retrieval_mode": t.get("retrieval_mode"),
                })

            # The one scoring implementation, shared with eval-answer.
            r = score_case(case or {"qid": qid, "coverage": "unknown",
                                    "expectedEntities": {}},
                           mine, kk, s.get("verdict"))
            retr.append({"attempt_key": ak, "run_id": run_id, **r})

            exp = case.get("expectedEntities") or {}
            required_groups = groups(exp)
            required = {e for g in required_groups for e in g}
            acceptable = set(exp.get("acceptable") or []) | required
            got: dict[str, None] = {}
            mine_tokens: list[str] = []
            for t in mine:
                if t.get("tool") == "get_context":
                    rs = t.get("rankedSummary") or {}
                    for eid in rs.get("entityIds") or []:
                        got.setdefault(eid, None)
                    mine_tokens += rs.get("docTokens") or []

            # One implementation of "did this entity reach the answerer":
            # score_retrieval.delivery, fed the ranked ids plus the identifiers
            # named in returned source docs (from the ledger when the run
            # recorded them, else from the transcript walked above).
            tokens = {t for t in mine_tokens} | set(_IDENT.findall(docs))
            # ONE ROW PER GROUP, not per entity. `groups()` is the unit recall
            # is scored in -- a `requiredAnyOf` group is satisfied by any one
            # member -- and flattening it here made the app's badge disagree
            # with the recall metric printed beside it: a case with one
            # `required` plus a three-way alternative rendered four dots and
            # read `2/4` in red on a case whose recall was 2 of 2. Nine of the
            # storefront set's twelve cases carry such a group.
            RANK = {"exact": 0, "alias": 1, "in_docs": 2, "missing": 3}
            for g in sorted(required_groups, key=lambda g: sorted(g)[0]):
                best = min(((delivery(e, set(got)), e) for e in g),
                           key=lambda p: RANK.get(p[0], 3))
                status, eid = best
                required_rows.append({
                    "attempt_key": ak, "run_id": run_id, "qid": qid,
                    "entity_id": eid if len(g) == 1 else
                                 f"{eid} (any of {len(g)})",
                    "status": status})

            roles: list[tuple[str, str]] = []
            roles += [(eid, "required") for eid in sorted(required)]
            roles += [(eid, "returned") for eid in sorted(got)]
            if r["recall"] is not None:
                # Same definition of "missing" as the `status` column six lines
                # above. Raw `required - got.keys()` knows only exact matches, so
                # an entity delivered under an alias (or found in the docs) came
                # out `status: alias` in required.csv and `role: missing` here,
                # in the same export -- inflating the missing counts and the
                # backlog built from them.
                roles += [(eid, "missing") for eid in sorted(required)
                          if delivery(eid, set(got)) == "missing"]
                roles += [(eid, "noise") for eid in sorted(got.keys() - acceptable)]
            for eid, role in roles:
                kind, src, name = split_entity(eid)
                ents.append({"run_id": run_id, "qid": qid,
                             "sample": e.get("sample"), "entity_id": eid,
                             "entity_kind": kind, "entity_source": src,
                             "entity_name": name, "role": role})

    # Every arm's clusters, tagged by run. Reading only run_dirs[0] left the
    # second arm of an A/B with no clusters at all.
    cluster_rows, member_rows = [], []
    for rd in run_dirs:
        rid = read_json(rd / "run.json").get("runId") or rd.name
        # The diagnose agent's clusters when the run was diagnosed; otherwise
        # the mechanical candidates, labelled as such so nobody reads a
        # by-retrieval-outcome grouping as a diagnosis.
        src = rd / "clusters.jsonl"
        if not src.exists() and (rd / "clusters-mechanical.jsonl").exists():
            src = rd / "clusters-mechanical.jsonl"
            print(f"  ! {rid}: no diagnosis; clusters are the mechanical "
                  f"candidates (run diagnose.py for clusters of record)")
        for c in read_jsonl(src):
            c = {**c, "clusterId": f"{rid}|{c.get('clusterId')}", "run_id": rid}
            cluster_rows.append({
                "run_id": rid, "cluster_source": c.get("source") or "mechanical",
                "cluster_id": c.get("clusterId"), "label": c.get("label"),
            "where_to_fix": c.get("whereToFix"), "component": c.get("component"),
            "owner": c.get("owner"), "lever": c.get("lever"),
            "n_cases": len(c.get("qids") or []),
            "proposed_edit": c.get("proposedEdit"),
                "evidence": c.get("evidence"), "confidence": c.get("confidence"),
            })
            for qid in c.get("qids") or []:
                member_rows.append({"cluster_id": c.get("clusterId"), "qid": qid})
    if not cluster_rows:
        if all((rd / "clusters.jsonl").exists() for rd in run_dirs):
            print("  no failure clusters: diagnose found nothing to diagnose")
        else:
            print("  ! no clusters.jsonl in any run: the data app's cluster "
                  "views will be empty (run diagnose first)")

    write_csv(data / "runs.csv", runs, [
        "run_id", "label", "target", "model", "effort", "started",
        "judge_version", "set_version",
        "retrieval_mode", "target_version", "model_git_sha", "model_repo",
        "reexec_attempted", "reexec_ok", "reexec_failed", "reexec_no_query",
        "reexec_not_re_executed", "reexec_not_judged", "reexec_missing"])
    write_csv(data / "attempts.csv", attempts, [
        "attempt_key", "run_id", "qid", "sample", "phase", "submitted", "final_query",
        "answer_text", "n_get_context", "n_execute", "n_execute_errors",
        "host_tool_uses", "mcp_tool_uses", "reported_calls", "contaminated",
        "final_query_source", "final_givens", "servedRevision",
        "input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens",
        "cost_usd",
        "num_turns", "wall_seconds", "run_error", "transcriptPath",
        "n_steps", "prediction"])
    write_csv(data / "steps.csv", steps_rows, [
        "attempt_key", "run_id", "qid", "step_index", "kind", "label", "detail",
        "n_results", "is_error"])
    write_csv(data / "required.csv", required_rows, [
        "attempt_key", "run_id", "qid", "entity_id", "status"])
    write_csv(data / "scores.csv", scores, [
        "attempt_key", "run_id", "qid", "sample", "phase", "verdict", "outcome",
        "try_outcome", "try_outcome_words", "wrong_tag", "wrong_tag_words",
        "counts", "reason", "confidence",
        "judge_version", "rubric_sha", "golden_revision", "judge_doubt",
        "contaminated", "judge_verdict", "must_not_use_hits", "artifactPath"])
    write_csv(data / "retrieval.csv", retr, [
        "attempt_key", "run_id", "qid", "sample", "phase", "coverage", "verdict", "failed",
        "recall", "precision", "n_required", "n_returned", "n_get_context",
        "missing", "noise", "component", "owner", "where_to_fix", "why"])
    write_csv(data / "calls.csv", calls, [
        "attempt_key", "run_id", "qid", "sample", "call_index", "tool", "targets",
        "n_returned", "unmeasured", "entity_ids", "error", "retrieval_mode"])
    write_csv(data / "entities.csv", ents, [
        "run_id", "qid", "sample", "entity_id", "entity_kind", "entity_source",
        "entity_name", "role"])
    write_csv(data / "issues.csv", issues, [
        "run_id", "qid", "component", "owner", "summary", "evidence", "status",
        "lever", "severity"])
    write_csv(data / "clusters.csv", cluster_rows, [
        "run_id", "cluster_source", "cluster_id", "label", "where_to_fix", "component", "owner", "lever",
        "n_cases", "proposed_edit", "evidence", "confidence"])
    write_csv(data / "cluster_members.csv", member_rows, ["cluster_id", "qid"])

    for name in ("publisher.json", "eval_run.malloy", "run_report.malloy"):
        src = TEMPLATE / f"{name}.tmpl"
        if src.exists():
            shutil.copy(src, out / name)
    stamp_version(out / "publisher.json")
    if (TEMPLATE / "public").exists():
        shutil.copytree(TEMPLATE / "public", out / "public", dirs_exist_ok=True)

    return {"runs": len(runs), "cases": len(case_rows), "attempts": len(attempts),
            "scores": len(scores), "calls": len(calls), "entities": len(ents),
            "clusters": len(cluster_rows), "issues": len(issues),
            "steps": len(steps_rows)}


def stamp_version(manifest: pathlib.Path) -> None:
    """Give this build a version of its own, higher than any earlier build's.

    Publisher publishes a package from its location as the version its
    publisher.json declares, and refuses different content under a version it
    already holds (409). A version per build lets a rebuilt report replace the
    one served: the highest version becomes `latest`. The patch is the time in
    milliseconds, and above any version already in the file, so a second stamp
    in the same millisecond still rises. Builds from different machines rely
    on their clocks: one whose clock runs behind publishes a lower version,
    which does not become `latest`.
    """
    if not manifest.exists():
        return
    body = json.loads(manifest.read_text())
    previous = str(body.get("version", "")).rsplit(".", 1)[-1]
    floor = int(previous) + 1 if previous.isdigit() else 0
    body["version"] = f"1.0.{max(time.time_ns() // 1_000_000, floor)}"
    manifest.write_text(json.dumps(body, indent=4) + "\n")


def serving_lines(cfg: config.Config, run_dirs: list[pathlib.Path],
                  out: pathlib.Path, on_model_server: bool = False,
                  report: str = "run_report") -> list[str]:
    """The registration command and both URLs, which are in different path spaces.

    Registered on the truth server when the set has one. The package holds the
    golden, and the truth server is the one the answerer has no route to.
    With no truth server the only Publisher is the answerer's, so the command
    is printed only when asked for, and with the DELETE that must follow it.
    """
    run = read_json(run_dirs[0] / "run.json")
    name = out.name
    base = cfg.truth_publisher()
    env = cfg.get("truth", "environment")
    if not base and not on_model_server:
        return [f"# not registered: {cfg.file_hint} has no [truth] section, so the",
                "# only Publisher is the model server, and this package holds the",
                "# golden. Registered there, the next run's answerer can read it.",
                "# Fix: add [truth] and start it with `eval.py serve truth`, then",
                "# package again. Or pass --on-model-server for the command, and",
                "# DELETE the package before the next run."]
    note, tail = [], []
    if not base:
        base = run.get("publisher") or cfg.model_publisher()
        env = run.get("environment") or cfg.get("model", "environment") or "<env>"
        note = ["# this is the MODEL server: the package holds the golden,",
                "# so delete it before the next run answers from this server"]
        tail = [f"curl -sS -X DELETE {base}/api/v0/environments/{env}/packages/{name}"]
    body = json.dumps({"name": name, "location": str(out.resolve())})
    return [*note,
            f"curl -sS -X POST {base}/api/v0/environments/{env}/packages \\",
            f"    -H 'content-type: application/json' -d {shlex.quote(body)}",
            f"# data app:    {base}/environments/{env}/packages/{name}/",
            f"# report:      {base}/{env}/{name}/{report}",
            *tail]


def register(base: str, env: str, out: pathlib.Path) -> str | None:
    """Register the built package on `base`, or return why it could not be.

    A POST publishes the build as the version stamp_version gave it, so a
    rebuilt report becomes the package's `latest` and replaces the one it
    served; no delete is needed first. (An older server with versioning off
    re-copies the package instead, to the same effect.)
    """
    body = json.dumps({"name": out.name, "location": str(out.resolve())}).encode()
    req = urllib.request.Request(
        f"{base.rstrip('/')}/api/v0/environments/{env}/packages", data=body,
        method="POST", headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=120):
            return None
    except urllib.error.HTTPError as e:
        return f"HTTP {e.code}: {e.read().decode(errors='replace')[:300]}"
    except (urllib.error.URLError, OSError) as e:
        return str(getattr(e, "reason", e))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", action="append", required=True, type=pathlib.Path,
                    help="run directory with events.jsonl; repeat for an A/B. eval.py package takes "
                         "--label L instead, for <workdir>/runs/L")
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--out", type=pathlib.Path, default=None,
                    help="default: <workdir>/packages/eval-<run>, outside the "
                         "repository")
    ap.add_argument("--without-diagnosis", action="store_true",
                    help="build from runs with no clusters.jsonl. The cluster "
                         "views are then empty, or show the mechanical "
                         "candidates, which are not a diagnosis")
    ap.add_argument("--on-model-server", action="store_true",
                    help="with no truth server, print the command that registers "
                         "the report on the model server anyway, and the DELETE "
                         "that removes it before the next run")
    ap.add_argument("--no-register", action="store_true",
                    help="build and print the registration command, but do not "
                         "register the report on the truth server")
    a = ap.parse_args(argv)
    cfg = config.load(a.set_dir)
    import build_speed_package as speed
    replays = [r for r in a.run if speed.is_replay(r)]
    if replays and len(replays) != len(a.run):
        raise SystemExit(
            "these runs mix query replays and answer runs: "
            + ", ".join(r.name for r in a.run) + ". Fix: package the replays "
            "together and the answer runs together, as two packages")
    out = a.out or cfg.workdir() / "packages" / (
        f"speed-{a.run[-1].name}" if replays else f"eval-{a.run[0].name}")

    outer = config.enclosing_package(out)
    if outer:
        raise SystemExit(
            f"{out} is inside the Malloy package {outer}. Built there, it puts "
            f"that package into loadErrors. Fix: pass an --out outside any "
            f"package, or omit it for {cfg.workdir() / 'packages'}")
    # A run that answered nothing (a retrieval-only run: searches, no answer) has nothing this report shows: its calls
    # and entities are rows of an answer attempt. Built anyway, it was an empty report that said it succeeded.
    unanswered = [] if replays else [
        r for r in a.run if not any(e.get("kind") == "attempt" for e in read_jsonl(r / "events.jsonl"))]
    if unanswered:
        raise SystemExit(
            "no answer attempt in " + ", ".join(str(r) for r in unanswered) + ": `package` reports answer runs, and "
            "this one would be an empty report. A retrieval-only run's scores are in its results.jsonl and "
            "summary.json. Fix: package a run that answered the questions")
    undiagnosed = [r for r in a.run if not (r / "clusters.jsonl").exists()]
    if undiagnosed and not a.without_diagnosis and not replays:
        raise SystemExit(
            "no clusters.jsonl in " + ", ".join(str(r) for r in undiagnosed)
            + ": the report's cluster views would be empty. Fix: run "
              "`eval.py diagnose` on each run first, or pass "
              "--without-diagnosis")

    counts = speed.build(a.run, out) if replays else build(a.run, a.set_dir, out)
    lines = serving_lines(cfg, a.run, out, a.on_model_server,
                          "speed_report" if replays else "run_report")
    (out / "README.md").write_text(
        "# Serving this report\n\n```bash\n" + "\n".join(lines) + "\n```\n")
    print(f"{out}")
    print("  " + ", ".join(f"{v} {k}" for k, v in counts.items()))
    base = cfg.truth_publisher()
    if base and not a.no_register:
        env = cfg.get("truth", "environment")
        failed = register(base, env, out)
        if failed is None:
            print(f"registered on the truth server, {base}")
            print("\n".join(l for l in lines if l.startswith("# ")))
            return 0
        print(f"  ! could not register on {base}: {failed}. Is `eval.py serve "
              f"truth` running? Start it, then run:", file=sys.stderr)
        print("\n".join(lines))
        return 1
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
