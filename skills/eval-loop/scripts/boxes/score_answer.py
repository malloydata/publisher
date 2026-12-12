"""Score, answer instrument: a Measurement and the Keys in, a Scorecard out. Stdlib only.

The only box that reads keys. The judging is the answer run's own, called
in place: `run_baseline.run_judge` (its gates, the rule-based scorer and the
saved judge replies) and `run_baseline.settle_verdict` (the `mustNotUse`
veto, the key status the case declares, the void of a contaminated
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
             environment failure, contaminated), the key is not
             established, the judge's reply could not be read, or there is
             none; or the judge says the key is wrong (score_rules.counts).
             Never a pass, and never left out of `items`.

`score` is 1.0 for a pass, 0.0 for any other judged verdict, None when
undecided: what accept.py counts, where an attempt is any verdict and a
failure any verdict that is not a pass.

A key the judge doubts (`gold_status` suspect) is flagged on the verdict
(`doubted`) and still counted in every total. A key the judge says is
verified wrong is flagged too, and is in no total (score_rules.counts).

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


def keys(set_dir: pathlib.Path, workload_id: str) -> values.Key:
    """Each case's golden and its revision, sealed held-out keys read back in."""
    return values.Key(workload_id=workload_id, items=[
        {"qid": c.get("qid"), "golden": c.get("golden"), "goldenRevision": c.get("goldenRevision")}
        for c in ledger.read_cases(set_dir)])


def undecided(qid: str, why: str, item: dict[str, Any]) -> dict[str, Any]:
    return {"qid": qid, "status": UNDECIDED, "score": None, "verdict": None, "reason": why,
            "gold_status": None, "doubted": False, "must_not_use": [],
            "split": item.get("split"), "tags": list(item.get("tags") or []), "judge": {}}


def verdict(m_item: dict[str, Any], key: dict[str, Any] | None, w_item: dict[str, Any],
            set_dir: pathlib.Path) -> dict[str, Any]:
    qid = m_item["qid"]
    att = m_item.get("event")
    if att is None:
        return undecided(qid, m_item.get("error") or "nothing was measured", w_item)
    if key is None:
        return undecided(qid, "no key for this item", w_item)
    case = {**w_item, "qid": qid, "golden": key.get("golden"), "goldenRevision": key.get("goldenRevision")}
    # rebuild and not rejudge: run_judge reads the saved replies and never calls a model.
    a = argparse.Namespace(rebuild=True, rejudge=False, set_dir=pathlib.Path(set_dir))
    try:
        v = rb.run_judge(case, att, a, pathlib.Path(att["artifacts"]), "", "", False)
    except Exception as e:  # the answer run records a judge that raised the same way
        v = {"verdict": None, "reason": f"judge_error: {e}"[:200], "confidence": None}
    hits = rb.settle_verdict(v, case, att)
    outcome = score_rules.row_outcome(v)
    status = {"pass": "pass", "fail": "fail", "neither": "near"}.get(outcome, UNDECIDED)
    return {"qid": qid, "status": status,
            "score": None if status == UNDECIDED else 1.0 if status == "pass" else 0.0,
            "verdict": v.get("verdict"), "reason": v.get("reason"), "gold_status": v.get("gold_status"),
            "doubted": v.get("gold_status") in DOUBTED, "must_not_use": hits,
            "split": w_item.get("split"), "tags": list(w_item.get("tags") or []),
            # The settled verdict whole (votes, scorer, the judge's own verdict under a veto).
            "judge": {k: x for k, x in v.items() if k not in rb.VOTE_ONLY_KEYS}}


def judge_settings(m: values.Measurement) -> dict[str, Any]:
    """How the answerer ran (from the Measurement) and how the judge ran (from
    the run.json beside the replies it read)."""
    first = next((i for i in m.items if i.get("event")), None)
    if first is None:
        return {}
    run_json = pathlib.Path(first["event"]["artifacts"]).parent / "run.json"
    run = json.loads(run_json.read_text()) if run_json.is_file() else {}
    return {**(first["request"] or {}).get("settings", {}), **{k: run.get(k) for k in JUDGE_SETTINGS}}


def rate(vs: list[dict[str, Any]], prefix: str) -> dict[str, Any]:
    """score_rules' pass rate over these items: `tries` is passes plus fails."""
    rows = [{"verdict": v["verdict"], "gold_status": v["gold_status"]} for v in vs if v["status"] != UNDECIDED]
    t = score_rules.tally(rows)
    return {f"{prefix}_passes": t["passed"], f"{prefix}_tries": t["decided"],
            f"{prefix}_pass_rate": score_rules.pass_rate(rows)}


def totals(verdicts: list[dict[str, Any]], settings: dict[str, Any]) -> dict[str, Any]:
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    return {"items": len(verdicts), **count, "doubted": sum(1 for v in verdicts if v["doubted"]),
            **rate([v for v in verdicts if (v["split"] or "dev") == "dev"], "working"),
            **rate([v for v in verdicts if v["split"] == "holdout"], "held_out"),
            "settings": settings}


def score(m: values.Measurement, k: values.Key, workload: values.Workload) -> values.Scorecard:
    """One verdict per measured item, in the measurement's order: none is dropped."""
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the keys ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    by_key = {x["qid"]: x for x in k.items}
    by_item = {x["qid"]: x for x in workload.items}
    verdicts = [verdict(it, by_key.get(it["qid"]), by_item.get(it["qid"], {}), pathlib.Path(workload.set_dir))
                for it in m.items]
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, key_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=verdicts, totals=totals(verdicts, judge_settings(m)), at=ledger.now())


def line(sc: values.Scorecard) -> str:
    """What `box.py score` prints for this instrument."""
    t = sc.totals

    def pct(x: float | None) -> str:
        return "-" if x is None else f"{x:.0%}"
    return (f"scored {sc.id}: working passed {t['working_passes']} of {t['working_tries']} "
            f"({pct(t['working_pass_rate'])}), held-out {t['held_out_passes']} of {t['held_out_tries']} "
            f"({pct(t['held_out_pass_rate'])}); pass {t['pass']}, near {t['near']}, fail {t['fail']}, "
            f"undecided {t['undecided']} of {t['items']}; doubted keys {t['doubted']}")


# ------------------------------------------------------------ the record
def write_verdicts(st: Any, sc: values.Scorecard) -> None:
    """The `answer_verdict` rows: a few columns to filter on, and the verdict whole."""
    st.put("answer_verdict", sc.id, [{
        "scorecard_id": sc.id, "measurement_id": sc.measurement_id, "target": st.target, "qid": v["qid"],
        "seq": n, "status": v["status"], "score": v["score"], "verdict": v["verdict"],
        "gold_status": v["gold_status"], "doubted": v["doubted"], "split": v["split"],
        "verdict_json": json.dumps(v, sort_keys=True, ensure_ascii=False)}
        for n, v in enumerate(sc.items, 1)])


def scorecard_of(st: Any, r: dict[str, Any]) -> values.Scorecard:
    """A Scorecard read back from its `scorecard` row and its `answer_verdict` rows."""
    items = [json.loads(v["verdict_json"]) for v in st.rows("answer_verdict", scorecard_id=r["scorecard_id"])]
    return values.Scorecard(
        instrument=r["instrument"], measurement_id=r["measurement_id"], key_id=r["key_id"],
        workload_id=r["workload_id"], workload_version=r["workload_version"], subject_id=r["subject_id"],
        search_mode=r["search_mode"], statuses=json.loads(r["statuses_json"]), items=items,
        totals=json.loads(r["totals_json"]), at=r["at"], candidate_id=r.get("candidate_id") or "")
