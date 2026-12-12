"""The chain the workflow runs for one finished run: Pin, Measure, Score. Stdlib only.

`R measure` and `R begin --resume` record a finished answer run through
here, so the record holds the run as values: its Workload and Subject, its
Measurement (each item's result whole) and its Scorecard (a verdict per
item, with what search delivered). Nothing is asked of a model or a server:
the answer run's Measure reads the saved transcripts and its Score reads the
saved judge replies. A latency replay goes the same way (`replay_run`): its
Measure reads the replay's results.jsonl and rows/, and its Score checks each
query's rows against the base replay's.
"""
from __future__ import annotations

import json
import pathlib
from typing import Any

from boxes import (measure_answer, measure_replay, pin, pin_replay, score_answer, score_replay,
                   store as box_store, values)

import ledger  # noqa: E402


def answered(run_dir: pathlib.Path) -> set[str]:
    """The questions the run answered: an attempt event each."""
    p = run_dir / "events.jsonl"
    return {e["qid"] for e in (ledger.read_jsonl(p) if p.is_file() else []) if e.get("kind") == "attempt"}


def run_scorecard(set_dir: pathlib.Path, run_dir: pathlib.Path, w: values.Workload, k: values.Golden,
                  s: values.Subject | None = None) -> tuple[values.Measurement, values.Scorecard, values.Scorer]:
    """Measure and Score one finished answer run, storing nothing. The
    Measurement holds the items the run answered (a focus or rerun run
    answers some); each verdict carries the question the run asked and the
    golden revision its judge read. `s` is the Subject (default: the run's
    own pins)."""
    s = s or pin.subject_of_run(json.loads((run_dir / "run.json").read_text()))
    asked = answered(run_dir)
    m = measure_answer.measure_run(run_dir, [it for it in w.items if it["qid"] in asked], s, w.id, set_dir)
    by = score_answer.scorer(m)
    return m, score_answer.score(m, k, w, by), by


def answer_run(st: box_store.Store, set_dir: pathlib.Path, run_dir: pathlib.Path,
               bookkeeping: dict[str, Any] | None = None, batch: str = "") -> tuple[values.Measurement, values.Scorecard]:
    """Record a finished answer run as values, under the run's own name. The
    Workload is the set as it is."""
    w = pin.workload(set_dir)
    s = pin.subject_of_run(json.loads((run_dir / "run.json").read_text()))
    m, sc, by = run_scorecard(set_dir, run_dir, w, score_answer.goldens(set_dir, w.id), s)
    # The Workload, Subject and Scorer of the runs before it are written once.
    if not any(r.get("goldens_version") == w.goldens_version for r in st.rows("workload", workload_id=w.id)):
        st.write_workload(w)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    st.write_measurement(m, s, w, run_id=run_dir.name, bookkeeping=bookkeeping, searches=False, batch=batch)
    if not st.rows("scorer", scorer_id=by.id):
        st.write_scorer(by)
    st.write_scorecard(sc)
    return m, sc


def replay_keys(base: values.Measurement | None, w: values.Workload) -> values.Golden:
    """The golden of each query of `w`: the row the base replay recorded for
    the same query id (score_replay.KEY_FIELDS). The base may have replayed
    another workload (a rewritten one, or all of it beside a narrowed one):
    each query is keyed by its id, and Score says when its text differs."""
    if base is None:
        return values.Golden(workload_id=w.id, items=[])
    return values.Golden(workload_id=w.id, items=[
        {**{k: it["event"].get(k) for k in score_replay.KEY_FIELDS if k in it["event"]}, "qid": it["qid"],
         "measurement_id": base.id} for it in base.items])


def replay_base(st: box_store.Store, run_dir: pathlib.Path, base: str | None) -> values.Measurement | None:
    """The base replay's Measurement: the one the record holds under its
    name, else its folder beside this one read again (it was recorded in
    another out folder). None when there is no base, or neither is here."""
    if not base:
        return None
    rows = st.rows("measurement", run_id=base)
    mid = rows[-1].get("measurement_id") if rows else None
    if mid and rows[-1].get("instrument") == score_replay.INSTRUMENT:
        return st.measurement(mid)
    folder = run_dir.parent / base
    if not (folder / "results.jsonl").is_file():
        return None
    meta = json.loads((folder / "run.json").read_text())
    return measure_replay.measure_run(folder, pin_replay.workload_of_run(folder), pin_replay.subject_of_run(meta))


def replay_run(st: box_store.Store, run_dir: pathlib.Path, base: str | None = None,
               bookkeeping: dict[str, Any] | None = None, batch: str = "",
               rewritten: set[str] | None = None) -> tuple[values.Measurement, values.Scorecard]:
    """Record a finished latency replay as values, under its own name: the
    queries it ran (the Workload), what it ran against (the Subject), each
    query's replay row whole (the Measurement) and each query checked
    against the base replay's rows (the Scorecard; `base` is the base
    replay's name, none for a baseline, which is scored against itself)."""
    meta = json.loads((run_dir / "run.json").read_text())
    w = pin_replay.workload_of_run(run_dir)
    s = pin_replay.subject_of_run(meta)
    m = measure_replay.measure_run(run_dir, w, s)
    keys = replay_keys(replay_base(st, run_dir, base) if base else m, w)
    by = score_replay.scorer(rewritten=rewritten)
    sc = score_replay.score(m, keys, w, by=by)
    if not any(r.get("goldens_version") == w.goldens_version for r in st.rows("workload", workload_id=w.id)):
        st.write_workload(w)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    st.write_measurement(m, s, w, run_id=run_dir.name, bookkeeping=bookkeeping, searches=False, batch=batch)
    if not st.rows("scorer", scorer_id=by.id):
        st.write_scorer(by)
    st.write_scorecard(sc)
    return m, sc
