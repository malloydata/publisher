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

from boxes import compare_rules, values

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


# ------------------------------------------------------------ pooled
# An instrument whose verdicts vary from try to try (the answer run) is
# measured several times a side, and each item is read as "n of m tries
# passed". `pool` pairs several scorecards a side, each of one subject, item
# by item. Per item and side it counts:
#
#   tries     the scorecards that judged it (its status is in the order)
#   passes    those whose status is the best one (`statuses[0]`)
#   measured  the scorecards that hold it at all, judged or not
#   doubted   whether any of them flagged its key as doubted
#
# `score` is passes / tries. The item moved `gained` when that share is
# higher on the candidate, `lost` when lower, `same` when equal or tried on
# neither side, and `undecided` when tried on one side only. Its status on a
# side is the best status when every try reached it, the worst status when
# one did not, and `undecided` with no try. The scorecard ids of a side are
# listed in `base_scorecard_ids` and `candidate_scorecard_ids`, and the first
# of each is `base_scorecard_id` and `candidate_scorecard_id`.
# The totals of a side: how many scorecards, their ids, the tries and
# passes pooled (over every item, the working items and the held-out ones),
# and the `settings` every scorecard of the side shares (None, with
# `settings_differ` naming the keys, when they do not).
POOLED_FIELDS = ("split", "tags", "base_tries", "base_passes", "base_measured", "base_doubted",
                 "candidate_tries", "candidate_passes", "candidate_measured", "candidate_doubted")


def side_totals(scs: list[values.Scorecard], best: str) -> dict[str, Any]:
    order = scs[0].statuses
    every = [v for s in scs for v in s.items if v["status"] in order]

    def rate(vs: list[dict[str, Any]], prefix: str) -> dict[str, Any]:
        p = sum(1 for v in vs if v["status"] == best)
        return {f"{prefix}tries": len(vs), f"{prefix}passes": p, f"{prefix}pass_rate": p / len(vs) if vs else None}
    sets = [s.totals.get("settings") for s in scs]
    differ = sorted({k for x in sets for k in (x or {}) if any((y or {}).get(k) != x.get(k) for y in sets)})
    return {"measurements": len(scs), "scorecards": [s.id for s in scs], **rate(every, ""),
            **rate([v for v in every if (v.get("split") or "dev") == "dev"], "working_"),
            **rate([v for v in every if v.get("split") == "holdout"], "held_out_"),
            "settings": None if differ else sets[0], "settings_differ": differ}


def pool(bases: list[values.Scorecard], cands: list[values.Scorecard]) -> values.Comparison:
    if not bases or not cands:
        raise CompareRefused("Refused: a pooled comparison needs at least one scorecard on each side.")
    ids = [s.id for s in [*bases, *cands]]
    twice = sorted({i for i in ids if ids.count(i) > 1})
    if twice:
        raise CompareRefused(f"Refused: scorecard {', '.join(twice)} is named twice. Each try is its own "
                             "measurement. Fix: name each scorecard once, on one side.")
    for s in [*bases[1:], *cands]:
        why = refusal(bases[0], s)
        if why:
            raise CompareRefused(why)
    for side, scs in (("base", bases), ("candidate", cands)):
        subjects = sorted({s.subject_id for s in scs})
        if len(subjects) > 1:
            raise CompareRefused(f"Refused: the {side} scorecards measured {len(subjects)} subjects "
                                 f"({', '.join(subjects)}). The tries of one side are of one model. "
                                 f"Fix: pool only scorecards of one subject a side.")
    order, best = bases[0].statuses, bases[0].statuses[0]
    qids = list(dict.fromkeys(v["qid"] for s in [*bases, *cands] for v in s.items))

    def count(scs: list[values.Scorecard], q: str) -> dict[str, Any]:
        vs = [v for s in scs for v in s.items if v["qid"] == q]
        judged = [v for v in vs if v["status"] in order]
        passes = sum(1 for v in judged if v["status"] == best)
        return {"tries": len(judged), "passes": passes, "measured": len(vs),
                "doubted": any(v.get("doubted") for v in vs),
                "status": "undecided" if not judged else best if passes == len(judged) else order[-1],
                "score": passes / len(judged) if judged else None, "first": vs[0] if vs else {}}
    items = []
    for q in qids:
        a, b = count(bases, q), count(cands, q)
        if not a["tries"] or not b["tries"]:
            way = "same" if not a["tries"] and not b["tries"] else "undecided"
        else:
            # A pooled item carries no count of fails (no stored column holds
            # one yet), so every try that did not pass is read as a fail here.
            way = compare_rules.moved((a["passes"], a["tries"] - a["passes"], a["tries"]),
                                      (b["passes"], b["tries"] - b["passes"], b["tries"])) or "same"
        first = a["first"] or b["first"]
        items.append({"qid": q, "base_status": a["status"], "candidate_status": b["status"],
                      "base_score": a["score"], "candidate_score": b["score"], "moved": way,
                      "split": first.get("split"), "tags": list(first.get("tags") or []),
                      **{f"{side}_{k}": x[k] for side, x in (("base", a), ("candidate", b))
                         for k in ("tries", "passes", "measured", "doubted")}})
    return values.Comparison(
        instrument=bases[0].instrument, workload_version=bases[0].workload_version,
        search_mode=bases[0].search_mode, base_scorecard_id=bases[0].id, candidate_scorecard_id=cands[0].id,
        base_scorecard_ids=[s.id for s in bases], candidate_scorecard_ids=[s.id for s in cands],
        base_subject_id=bases[0].subject_id,
        candidate_subject_id=cands[0].subject_id, items=items, base_totals=side_totals(bases, best),
        candidate_totals=side_totals(cands, best))
