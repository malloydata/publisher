"""Score, answer instrument: a Measurement and the Keys in, a Scorecard out. Stdlib only.

The only box that reads keys. The judging is the answer run's own, called
in place: `run_baseline.run_judge` (its gates, the rule-based scorer and the
saved judge replies) and `run_baseline.settle_verdict` (the `mustNotUse`
veto, the golden status the case declares, the void of a contaminated
attempt). This module only turns the settled verdict into a status.

It scores from the judge replies saved beside each item's transcript, as
`run_baseline.py --rebuild` does, so it makes no model call. An item with
no saved reply is `undecided` (reason `no_saved_verdict`). Judging afresh
still happens only in run_baseline.py.

STATUS of an item, best first (STATUSES), by `score_rules.outcome`:

  pass       the verdict is `match`.
  near       neither (`near_match` or `needs_human`): not a pass, and not a fail.
  fail       `no_match` (and the older fail words score_rules knows).
  undecided  no verdict: the attempt was voided (out of turns, an
             environment failure, contaminated), the golden is not
             established, the judge's reply could not be read, or there is
             none; or the judge says the golden is wrong (score_rules.counts).
             Never a pass, and never left out of `items`.

`score` is 1.0 for a pass, 0.0 for any other judged verdict, None when
undecided: what accept.py counts, where an attempt is any verdict and a
failure any verdict that is not a pass.

A golden the judge doubts (`judge_doubt` suspect) is flagged on the verdict
(`doubted`) and still counted in every total. A golden the judge says is
verified wrong is flagged too, and is in no total (score_rules.counts).

THE SCORER (`scorer`) records how the verdicts were made: the judge's
model, version and prompt hashes as the run pinned them, how many votes a
question may get (`votes`), how the saved votes are tallied (`tally`:
`majority`, run_baseline.tally_votes, or `first`, the first vote alone, as
--judge-once records it), whether the `mustNotUse` veto applies (`veto`),
and that a saved code-scorer verdict is read when there is no saved reply
(`code_scorer`). Only `tally` and `veto` can change without a judge call:
`FREE_SETTINGS`.

Totals: `items`, the count of each status, `doubted`, and the pass rate
(score_rules.pass_rate: passes over passes plus fails) over the working
(dev, or no split) items and over the held-out (holdout) items. `settings` names how the answerer and the judge
ran, so Decide can tell two runs that changed more than the model.
"""
from __future__ import annotations

import argparse
import json
import pathlib
from typing import Any

from boxes import score_rules, values

import ledger  # noqa: E402
import run_baseline as rb  # noqa: E402

INSTRUMENT = "answer"
STATUSES = ["pass", "near", "fail"]
UNDECIDED = "undecided"
DOUBTED = score_rules.DOUBTED
# The run's pins that say how the judge ran. Measure records the answerer's.
JUDGE_SETTINGS = ("judgeModel", "judgeVersion", "rubricSha", "judgePromptSha")
TALLIES = ("majority", "first")
# The Scorer settings that only re-read the saved judge replies: changing one
# costs no judge call. Any other change needs a judge run.
FREE_SETTINGS = ("tally", "veto")


def goldens(set_dir: pathlib.Path, workload_id: str) -> values.Golden:
    """Each case's golden and its revision, sealed held-out goldens read back in."""
    return values.Golden(workload_id=workload_id, items=[
        {"qid": c.get("qid"), "golden": c.get("golden"), "goldenRevision": c.get("goldenRevision")}
        for c in ledger.read_cases(set_dir)])


def run_pins(m: values.Measurement) -> dict[str, Any]:
    """The run.json beside the replies a Measurement's transcripts were read from; {} with none."""
    first = next((i for i in m.items if i.get("event")), None)
    if first is None:
        return {}
    run_json = pathlib.Path(first["event"]["artifacts"]).parent / "run.json"
    return json.loads(run_json.read_text()) if run_json.is_file() else {}


def scorer(m: values.Measurement, tally: str = "majority", veto: bool = True) -> values.Scorer:
    """The answer run's Scorer: the judge the run pinned, and how its saved replies are read."""
    if tally not in TALLIES:
        raise ValueError(f"Invalid answer scorer tally {tally!r}: expected one of {', '.join(TALLIES)}. "
                         f"Fix: --tally majority")
    run = run_pins(m)
    return values.Scorer(instrument=INSTRUMENT, settings={
        **{k: run.get(k) for k in JUDGE_SETTINGS}, "votes": rb.JUDGE_VOTES, "tally": tally, "veto": bool(veto),
        "code_scorer": True})


def undecided(qid: str, why: str, item: dict[str, Any]) -> dict[str, Any]:
    return {"qid": qid, "status": UNDECIDED, "score": None, "verdict": None, "reason": why,
            "judge_doubt": None, "doubted": False, "must_not_use": [],
            "split": item.get("split"), "tags": list(item.get("tags") or []), "judge": {}}


def verdict(m_item: dict[str, Any], key: dict[str, Any] | None, w_item: dict[str, Any],
            set_dir: pathlib.Path, settings: dict[str, Any] | None = None) -> dict[str, Any]:
    qid = m_item["qid"]
    att = m_item.get("event")
    if att is None:
        return undecided(qid, m_item.get("error") or "nothing was measured", w_item)
    if key is None:
        return undecided(qid, "no golden for this item", w_item)
    s = settings or {"tally": "majority", "veto": True}
    golden = key.get("golden")
    if not s.get("veto", True) and isinstance(golden, dict):
        golden = {k: x for k, x in golden.items() if k != "mustNotUse"}
    case = {**w_item, "qid": qid, "golden": golden, "goldenRevision": key.get("goldenRevision")}
    # rebuild and not rejudge: run_judge reads the saved replies and never calls a model.
    a = argparse.Namespace(rebuild=True, rejudge=False, set_dir=pathlib.Path(set_dir))
    try:
        v = rb.run_judge(case, att, a, pathlib.Path(att["artifacts"]), "", "", False)
    except Exception as e:  # the answer run records a judge that raised the same way
        v = {"verdict": None, "reason": f"judge_error: {e}"[:200], "confidence": None}
    if s.get("tally") == "first" and v.get("scorer") == "llm" and "," in str(v.get("judge_votes") or ""):
        # The first saved vote alone, as a run judged once records it.
        one = rb.saved_votes(pathlib.Path(att["artifacts"]) / qid)[0]
        v = {**one, "judge_votes": one.get("raw_verdict"), "judge_agree": None}
    hits = rb.settle_verdict(v, case, att)
    outcome = score_rules.row_outcome(v)
    status = {"pass": "pass", "fail": "fail", "neither": "near"}.get(outcome, UNDECIDED)
    return {"qid": qid, "status": status,
            "score": None if status == UNDECIDED else 1.0 if status == "pass" else 0.0,
            "verdict": v.get("verdict"), "reason": v.get("reason"), "judge_doubt": v.get("judge_doubt"),
            "doubted": v.get("judge_doubt") in DOUBTED, "must_not_use": hits,
            "split": w_item.get("split"), "tags": list(w_item.get("tags") or []),
            # The settled verdict whole (votes, scorer, the judge's own verdict under a veto).
            "judge": {k: x for k, x in v.items() if k not in rb.VOTE_ONLY_KEYS}}


def judge_settings(m: values.Measurement) -> dict[str, Any]:
    """How the answerer ran (from the Measurement) and how the judge ran (from
    the run.json beside the replies it read)."""
    first = next((i for i in m.items if i.get("event")), None)
    if first is None:
        return {}
    run = run_pins(m)
    return {**(first["request"] or {}).get("settings", {}), **{k: run.get(k) for k in JUDGE_SETTINGS}}


def rate(vs: list[dict[str, Any]], prefix: str) -> dict[str, Any]:
    """score_rules' pass rate over these items: `tries` is passes plus fails."""
    rows = [{"verdict": v["verdict"], "judge_doubt": v["judge_doubt"]} for v in vs if v["status"] != UNDECIDED]
    t = score_rules.tally(rows)
    return {f"{prefix}_passes": t["passed"], f"{prefix}_tries": t["decided"],
            f"{prefix}_pass_rate": score_rules.pass_rate(rows)}


def totals(verdicts: list[dict[str, Any]], settings: dict[str, Any]) -> dict[str, Any]:
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    return {"items": len(verdicts), **count, "doubted": sum(1 for v in verdicts if v["doubted"]),
            **rate([v for v in verdicts if (v["split"] or "dev") == "dev"], "working"),
            **rate([v for v in verdicts if v["split"] == "holdout"], "held_out"),
            "settings": settings}


def score(m: values.Measurement, k: values.Golden, workload: values.Workload,
          by: values.Scorer | None = None) -> values.Scorecard:
    """One verdict per measured item, in the measurement's order: none is
    dropped. `by` is the Scorer (default: `scorer(m)`, the run's own reading)."""
    by = by or scorer(m)
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the goldens ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    by_key = {x["qid"]: x for x in k.items}
    by_item = {x["qid"]: x for x in workload.items}
    verdicts = [verdict(it, by_key.get(it["qid"]), by_item.get(it["qid"], {}), pathlib.Path(workload.set_dir),
                        by.settings) for it in m.items]
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, golden_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=values.stamp(verdicts, workload), totals=totals(verdicts, judge_settings(m)),
        at=ledger.now(), scorer_id=by.id, items_version=workload.items_version, goldens_version=workload.goldens_version)


def line(sc: values.Scorecard) -> str:
    """What `box.py score` prints for this instrument."""
    t = sc.totals

    def pct(x: float | None) -> str:
        return "-" if x is None else f"{x:.0%}"
    return (f"scored {sc.id}: working passed {t['working_passes']} of {t['working_tries']} "
            f"({pct(t['working_pass_rate'])}), held-out {t['held_out_passes']} of {t['held_out_tries']} "
            f"({pct(t['held_out_pass_rate'])}); pass {t['pass']}, near {t['near']}, fail {t['fail']}, "
            f"undecided {t['undecided']} of {t['items']}; doubted goldens {t['doubted']}")


# ------------------------------------------------------------ the instrument
def measure_cli(a: Any, w: values.Workload, s: values.Subject) -> values.Measurement:
    """The answer run: read a finished run's saved transcripts. No server is
    asked: the run says which model it answered from, and Measure refuses one
    that is not the subject's."""
    from boxes import measure_answer
    if not a.run:
        raise SystemExit("Refused: the answer instrument reads a finished run.\nFix: pass --run <run folder>.")
    try:
        return measure_answer.measure_run(a.run, w.items, s, w.id, pathlib.Path(w.set_dir))
    except ValueError as e:
        raise SystemExit(str(e)) from None


def workload_now(a: Any, st: Any, w: values.Workload) -> tuple[values.Workload, str]:
    from boxes import pin
    return pin.workload_now(a, st, w)


def score_cli(st: Any, m: values.Measurement, w: values.Workload, by: values.Scorer,
              ctx: dict[str, Any]) -> values.Scorecard:
    return score(m, goldens(pathlib.Path(ctx["set"]), w.id), w, by)


def keep_rule(a: Any) -> dict[str, Any]:
    from boxes import decide
    return decide.answer_rule(final=bool(getattr(a, "final", False)),
                              explanation=getattr(a, "explanation", None) or "")


def redo_refusal(old: values.Scorer, new: values.Scorer) -> str | None:
    """A change outside FREE_SETTINGS needs new judge votes, which are paid."""
    moved = sorted(k for k in set(old.settings) | set(new.settings)
                   if old.settings.get(k) != new.settings.get(k) and k not in FREE_SETTINGS)
    if not moved:
        return None
    return (f"needs a judge run: {', '.join(moved)} changed, and only {' and '.join(FREE_SETTINGS)} can be "
            f"made again from the saved judge replies. Fix: run the judge with run_baseline.py, then measure "
            f"and score that run.")


def _spec():
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="quality", statuses=tuple(STATUSES), measure=measure_cli, live=False,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(m, tally=a.tally, veto=not a.no_veto),
        context=lambda a: {"set": str(a.set) if a.set else None},
        context_of=lambda sc, w: {"set": w.set_dir}, score=score_cli, line=line,
        headline=("working pass rate", "working_pass_rate"), keep_rule=keep_rule, pooled=True,
        rest_totals=lambda vs, t: totals(vs, t.get("settings")),
        # A failure is any verdict that is not a pass, near included, as accept.py counts it.
        readings={"passed": by_status(("pass",), ("near", "fail"))}, redo_refusal=redo_refusal)


SPEC = _spec()
