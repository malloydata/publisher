"""The chain the workflow runs for one finished run: Pin, Measure, Score. Stdlib only.

`R measure` and `R begin --resume` record a finished answer run through
here, so the record holds the run as values: its Workload and Subject, its
Measurement (each item's result whole) and its Scorecard (a verdict per
item, with what search delivered). Nothing is asked of a model or a server:
the answer run's Measure reads the saved transcripts and its Score reads the
saved judge replies.
"""
from __future__ import annotations

import json
import pathlib
from typing import Any

from boxes import measure_answer, pin, score_answer, store as box_store, values

import ledger  # noqa: E402


def answered(run_dir: pathlib.Path) -> set[str]:
    """The questions the run answered: an attempt event each."""
    p = run_dir / "events.jsonl"
    return {e["qid"] for e in (ledger.read_jsonl(p) if p.is_file() else []) if e.get("kind") == "attempt"}


def answer_run(st: box_store.Store, set_dir: pathlib.Path, run_dir: pathlib.Path,
               bookkeeping: dict[str, Any] | None = None, batch: str = "") -> tuple[values.Measurement, values.Scorecard]:
    """Record a finished answer run as values, under the run's own name. The
    Workload is the set as it is; the Measurement holds the items the run
    answered (a focus or rerun run answers some)."""
    run = json.loads((run_dir / "run.json").read_text())
    w = pin.workload(set_dir)
    s = pin.subject_of_run(run)
    asked = answered(run_dir)
    m = measure_answer.measure_run(run_dir, [it for it in w.items if it["qid"] in asked], s, w.id, set_dir)
    by = score_answer.scorer(m)
    sc = score_answer.score(m, score_answer.goldens(set_dir, w.id), w, by)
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
