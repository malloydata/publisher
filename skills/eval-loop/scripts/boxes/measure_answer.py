"""Measure, answer instrument: what a blind answerer did for each item. Stdlib only.

In: the workload's items, which carry no golden, a Subject, and a finished
answer run's folder. Out: a Measurement holding, per item, the question
sent and the answerer's settings (`request`), and what it did (`event`): its
answer text, every query and its final one, the rows that final query
returned when re-executed, its tool calls, how long it took, what it cost,
and any error. It never reads a golden and never scores.

It reads a run that `run_baseline.py` already made. It does not spawn the
answerer: that still happens only in run_baseline.py, whose answering is
tied to its run folder, its server checks and its cost cap (see
reference/boxes.md). The reading is run_baseline's own `--rebuild` path,
called in place: `capture_answerer` reads the saved transcript and
`derive_attempt` turns it into the attempt, with no model call. As a
rebuild does, it rewrites each item's `answer.md` from its transcript.
"""
from __future__ import annotations

import argparse
import json
import pathlib
from typing import Any

from boxes import measure_rules, values
from boxes.measure_search import key_fields_in

import ledger  # noqa: E402
import run_baseline as rb  # noqa: E402

INSTRUMENT = "answer"
# The run's pins that say how the answerer ran. Score adds the judge's.
SETTINGS = ("answererModel", "answererManifest", "maxTurns", "effort", "target", "retrievalModel",
            "retrievalJudgeModel")


def run_json(run_dir: pathlib.Path) -> dict[str, Any]:
    p = run_dir / "run.json"
    return json.loads(p.read_text()) if p.is_file() else {}


def namespace(run: dict[str, Any], set_dir: pathlib.Path, package: str) -> argparse.Namespace:
    """The few settings `derive_attempt` reads, as a rebuild of this run sets them."""
    target = run.get("target") or "local"
    if target != "local":
        raise ValueError(f"Refused: this run answered against the {target!r} target, and only a local run "
                         "can be read back here (its hosted tool list is not recorded).\n"
                         "Fix: measure a local run.")
    return argparse.Namespace(target=target, package_skills=run.get("packageSkillsMode") or "off",
                              set_dir=pathlib.Path(set_dir), package=package,
                              answerer_skills=run.get("answererSkills") or [], package_skill_names=[],
                              rebuild=True)


def recorded_seconds(run_dir: pathlib.Path) -> dict[str, float]:
    """Each item's wall time as the run recorded it. A transcript read back
    has none, so the run's own attempt event is the only place it is kept."""
    p = run_dir / "events.jsonl"
    return {e["qid"]: e["wall_seconds"] for e in (ledger.read_jsonl(p) if p.is_file() else [])
            if e.get("kind") == "attempt" and e.get("wall_seconds") is not None}


def measure_run(run_dir: pathlib.Path, items: list[dict[str, Any]], subject: values.Subject,
                workload_id: str, set_dir: pathlib.Path) -> values.Measurement:
    """Every item, read back from the run's saved transcripts. An item with
    no transcript is recorded with an error and no event, so Score still
    sees it. Refuses an item that carries a key field, and a run whose
    recorded model is not the subject's."""
    leaked = {it.get("qid"): key_fields_in(it) for it in items if key_fields_in(it)}
    if leaked:
        qid, fields = next(iter(leaked.items()))
        raise ValueError(f"Refused: Measure was handed a golden. Item {qid} carries {', '.join(fields)}. "
                         "Fix: build the items with pin.workload, which keeps only workload fields.")
    run_dir = pathlib.Path(run_dir)
    run = run_json(run_dir)
    if not run:
        raise ValueError(f"Refused: {run_dir} holds no run.json, so it is not a finished run.\n"
                         f"Fix: name a run folder that run_baseline.py wrote.")
    served = run.get("packageSha")
    if served and served != subject.content_hash:
        raise ValueError(f"Refused: {run_dir.name} answered from content {served[:12]}, not the subject's "
                         f"{subject.content_hash[:12]}.\nFix: pin the subject that run measured.")
    a = namespace(run, set_dir, subject.package)
    settings = {k: run.get(k) for k in SETTINGS}
    seconds = recorded_seconds(run_dir)
    art = run_dir / "artifacts"
    out = []
    for it in items:
        qid = it["qid"]
        request = {"question": it.get("question"), "settings": settings}
        d = art / qid
        if not (d / "answerer.jsonl").is_file():
            out.append({"qid": qid, "request": request, "event": None, "latency_s": None,
                        "error": "no saved transcript"})
            continue
        # Only the qid and the question: what the answerer was given.
        case = {"qid": qid, "question": it.get("question")}
        events, elapsed = rb.capture_answerer(case, a, d)
        att = rb.derive_attempt(events, case, a, art, elapsed)
        if att.get("wall_seconds") is None:
            att["wall_seconds"] = seconds.get(qid)
        att["rows"] = rb.predicted_rows(case, att, art)
        # Where the transcript was read from: the judge's saved replies sit beside it.
        att["artifacts"] = str(art)
        out.append({"qid": qid, "request": request, "event": att, "latency_s": att["wall_seconds"],
                    "error": att.get("error")})
    return values.Measurement(
        instrument=INSTRUMENT, workload_id=workload_id, subject_id=subject.id,
        search_mode=subject.search_mode, started_at=run.get("started") or "", ended_at=ledger.now(),
        finished=not any(measure_rules.void_kind(i["event"] or {"error": i["error"]}) for i in out),
        items=out, settings={**settings, "run": run_dir.name})
