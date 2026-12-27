"""Redo: make the boxes after a change again from what is stored. Nothing is measured again.

Given a Scorecard and a changed Scorer or keep rule, `redo` makes:

  1. for each Comparison that used the Scorecard (or, with none, the
     Scorecard alone), every Scorecard of that Comparison again under the new
     Scorer, from its STORED Measurement (instruments.Instrument.score with
     the context read back from the old Scorecard, `context_of`). Both sides
     are scored the same way, so the new Comparison compares like with like;
  2. a new Comparison of the new Scorecards, with the noise the old one was
     decided with when the instrument measures noise (the replay);
  3. a new Decision for each Decision made on the old Comparison, under the
     new keep rule when one is given, else the rule the old Decision stored.

Every new value has a new id; nothing old is overwritten and the old values
stay in the record. A Scorer that needs a paid call (the answer run's judge
votes, instruments.Instrument.redo_refusal) refuses before anything is
written.

`scorer_for(m, w, old)` gives the new Scorer for one Measurement: box.py
builds it from the command's arguments.
"""
from __future__ import annotations

import argparse
import dataclasses
from typing import Any, Callable

from boxes import compare, decide, instruments, values


class RedoRefused(SystemExit):
    pass


@dataclasses.dataclass
class Step:
    """One value redo made, with the one it replaces."""
    kind: str
    new: Any
    old_id: str


def rescore(st: Any, old: values.Scorecard, scorer_for: Callable[..., values.Scorer]
            ) -> tuple[values.Scorer, values.Scorecard, str]:
    """The Scorecard `old` made again under the new Scorer, from its stored Measurement."""
    inst = instruments.get(old.instrument)
    m = st.measurement(old.measurement_id)
    w = st.workload(old.workload_id)
    ctx = inst.context_of(old, w)
    w, note = inst.workload_now(argparse.Namespace(**{"set": None, **ctx}), st, w)
    by = scorer_for(m, w, old)
    was = st.scorer(old.scorer_id) if old.scorer_id else None
    why = inst.redo_refusal(was, by) if was is not None else None
    if why:
        raise RedoRefused(f"Refused: scorecard {old.id} {why}")
    return by, inst.score(st, m, w, by, ctx), note


def rule_for(old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    """`new`, with what the old Decision's rule knew of the edit: whether it changes the model's code is a fact no
    setting of a new rule says. An old rule that does not say leaves it not known (None): then a person approves."""
    said = {x["name"]: x.get("changes_code") for x in old.get("conditions") or []}
    return {**new, "conditions": [{**x, "changes_code": said.get(x["name"])} if "changes_code" in x else x
                                  for x in new["conditions"]]}


def redo(st: Any, scorecard_id: str, scorer_for: Callable[..., values.Scorer],
         rule: dict[str, Any] | None = None, at: str = "") -> list[Step]:
    """Make again every value downstream of a Scorecard (see the module doc). Writes them, and returns them."""
    old = st.scorecard(scorecard_id)
    used = [cid for t, cid in st.children(old.id) if t == "comparison"]
    steps: list[Step] = []
    made: dict[str, values.Scorecard] = {}
    pending: list[tuple[values.Scorer, values.Scorecard]] = []

    def again(sid: str) -> values.Scorecard:
        if sid not in made:
            by, sc, _ = rescore(st, st.scorecard(sid), scorer_for)
            pending.append((by, sc))
            made[sid] = sc
            steps.append(Step("scorecard", sc, sid))
        return made[sid]

    # Every Scorecard is made first, so a refusal writes nothing.
    comps = [st.comparison_to_decide(cid) for cid in used]
    again(old.id)
    for c in comps:
        for sid in [*(c.base_scorecard_ids or [c.base_scorecard_id]), *(c.candidate_scorecard_ids or [c.candidate_scorecard_id])]:
            again(sid)
    if all(sc.id == sid for sid, sc in made.items()) and rule is None:
        raise RedoRefused(f"Refused: scorecard {old.id} made again under this Scorer is the same Scorecard, and no "
                          f"keep rule was given, so there is nothing to redo.\nFix: pass a changed scorer setting "
                          f"or keep rule.")
    for by, sc in pending:
        st.write_scorer(by)
        st.write_scorecard(sc)
    for c in comps:
        inst = instruments.get(c.instrument)
        bases = [made[s] for s in (c.base_scorecard_ids or [c.base_scorecard_id])]
        cands = [made[s] for s in (c.candidate_scorecard_ids or [c.candidate_scorecard_id])]
        c2 = compare.pool(bases, cands) if inst.pooled else compare.compare(bases[0], cands[0])
        if inst.noise is not None:
            # The noise the old Comparison was decided with: over the same other replays of the base's
            # model (its base totals name their Scorecards), each read from the record.
            was = (c.base_totals or {}).get("noise") or {}
            others = [st.scorecard(x) for x in was.get("scorecard_ids") or [] if st.rows("scorecard", scorecard_id=x)]
            c2 = inst.noise(c2, bases[0], others, cands[0], runs=was.get("runs"))
        st.write_comparison(c2)
        steps.append(Step("comparison", c2, c.id))
        for t, did in st.children(c.id):
            if t != "decision":
                continue
            d = st.decision(did)
            d2 = decide.decide(c2, rule_for(d.rule, rule) if rule else d.rule, d.aims, d.candidate_id, at=at)
            st.write_decision(d2, c2)
            steps.append(Step("decision", d2, d.id))
    return steps
