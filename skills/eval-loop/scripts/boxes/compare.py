"""Compare: two Scorecards in, a Comparison out. Pure: it reads nothing else.

The same for every instrument. It pairs the items by qid and reads only
each verdict's `status` and `score`, and the order of statuses the
scorecards carry (best first).

HOW AN ITEM MOVED, base to candidate:

  gained     its status is better on the candidate; or the status is the
             same and its score (for the search check, the item's exact
             recall) is higher.
  lost       its status is worse; or the same status and a lower score.
  same       the same status and the same score (a score missing on either
             side counts as the same).
  undecided  one side is `undecided` (or the item is missing from it) and
             the other is not. Both undecided is `same`.

It refuses a pair whose workload version, instrument, search mode or status
order differ: their items were not measured the same way.
"""
from __future__ import annotations

from typing import Any

from boxes import values

MATCHED = (("workload_version", "workload version"), ("instrument", "instrument"),
           ("search_mode", "search mode"), ("statuses", "status order"))


class CompareRefused(ValueError):
    pass


def refusal(base: values.Scorecard, cand: values.Scorecard) -> str | None:
    """The refusal message for a pair that cannot be compared, else None."""
    diffs = [f"{words} (base {getattr(base, f)!r}, candidate {getattr(cand, f)!r})"
             for f, words in MATCHED if getattr(base, f) != getattr(cand, f)]
    if not diffs:
        return None
    return ("Refused: these scorecards were not measured the same way, so they are not compared: "
            + "; ".join(diffs) + " differ.")


def moved(a: dict[str, Any] | None, b: dict[str, Any] | None, order: list[str]) -> str:
    sa = a["status"] if a else None
    sb = b["status"] if b else None
    if sa not in order or sb not in order:
        return "same" if (sa not in order and sb not in order) else "undecided"
    ra, rb = order.index(sa), order.index(sb)
    if ra != rb:
        return "gained" if rb < ra else "lost"
    xa, xb = a.get("score"), b.get("score")
    if xa is None or xb is None or xa == xb:
        return "same"
    return "gained" if xb > xa else "lost"


def compare(base: values.Scorecard, cand: values.Scorecard) -> values.Comparison:
    why = refusal(base, cand)
    if why:
        raise CompareRefused(why)
    A = {v["qid"]: v for v in base.items}
    B = {v["qid"]: v for v in cand.items}
    qids = list(A) + [q for q in B if q not in A]
    items = []
    for q in qids:
        a, b = A.get(q), B.get(q)
        items.append({"qid": q, "base_status": a["status"] if a else None,
                      "candidate_status": b["status"] if b else None,
                      "base_score": a.get("score") if a else None,
                      "candidate_score": b.get("score") if b else None,
                      "moved": moved(a, b, base.statuses)})
    return values.Comparison(
        instrument=base.instrument, workload_version=base.workload_version, search_mode=base.search_mode,
        base_scorecard_id=base.id, candidate_scorecard_id=cand.id, base_subject_id=base.subject_id,
        candidate_subject_id=cand.subject_id, items=items, base_totals=dict(base.totals),
        candidate_totals=dict(cand.totals))


def moves(c: values.Comparison, way: str) -> list[str]:
    return [i["qid"] for i in c.items if i["moved"] == way]
