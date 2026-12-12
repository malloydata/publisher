"""Score, search instrument: a Measurement and the Keys in, a Scorecard out. Stdlib only.

The only box that reads keys. The scoring is the skill's own: each item is
scored by `retrieval_replay.score` (which reads `score_retrieval.score_case`
and `target_outcomes`), and its needs by `search_rows.needs`, the rows the
answer run writes. This module only turns those into a status.

STATUS of an item, best first (STATUSES):

  ready      every needed field came back under its exact id, every target's
             first hit is a needed field, and every target labelled `absent`
             returned nothing it should not.
  shaky      every needed field came back, but some only under a sibling
             source or by name in a description, or a first hit was not a
             needed field, or an `absent` target returned something.
  miss       a needed field did not come back.
  undecided  Score cannot judge it: the request failed, the item has no
             golden, or its golden names no needed field and no `absent` target.
             Never a pass, and never left out of a total.

THE SCORER (`scorer`) says which routes of delivery count as found
(`credits`): `exact` (the needed field under its own id), `alias` (the same
field under a sibling source) and `in_docs` (named in a returned source's
description). All three by default, which is the rule above. A route left
out reads as not returned, so a need delivered only that way is a miss.

Totals: `items` (every item, undecided included), the count and share of
each status, and `recall_exact`, the search-only run's own number
(`retrieval_replay.pooled`): the mean over the judged items of the share of
needs returned under their exact id. `recall` beside it credits a sibling
source and a name in a description too (score_rules.delivered).
"""
from __future__ import annotations

import pathlib
from typing import Any

from boxes import values

import ledger  # noqa: E402
import retrieval_replay as rr  # noqa: E402
import search_rows  # noqa: E402
from score_retrieval import groups  # noqa: E402

INSTRUMENT = "search"
STATUSES = ["ready", "shaky", "miss"]
UNDECIDED = "undecided"
# The routes a need can be delivered by (score_retrieval.delivery), best first.
CREDITS = ("exact", "alias", "in_docs")
STATUS_RULE = ("ready: every need exact and every first hit needed; shaky: every need found; "
               "miss: a need not found")


def scorer(credits: list[str] | tuple[str, ...] = CREDITS) -> values.Scorer:
    """The search check's Scorer: its status rule and the routes it credits."""
    bad = [c for c in credits if c not in CREDITS]
    if bad or "exact" not in credits:
        raise ValueError(f"Invalid search scorer credits {list(credits)!r}: expected `exact` and any of "
                         f"{', '.join(CREDITS[1:])}. Fix: --credits exact,alias,in_docs")
    return values.Scorer(instrument=INSTRUMENT, settings={"status_rule": STATUS_RULE,
                                                          "credits": [c for c in CREDITS if c in credits]})


def goldens(set_dir: pathlib.Path, workload_id: str) -> values.Golden:
    """The goldens of a set, sealed held-out goldens read back in (`ledger.read_cases`)."""
    out = []
    for c in ledger.read_cases(set_dir):
        problems = rr.label_problems(c.get("expectedEntities"), f"{c.get('qid')}: expectedEntities")
        for i, t in enumerate(c.get("searchTargets") or [], 1):
            problems += rr.label_problems(t.get("expectedEntities"), f"{c.get('qid')}: target {i}")
        if problems:
            raise SystemExit("Refused: a golden is malformed: " + "; ".join(problems[:3])
                             + "\nFix: correct cases.jsonl, then score again.")
        out.append({"qid": c.get("qid"), "expectedEntities": c.get("expectedEntities"),
                    "coverage": c.get("coverage"),
                    "targets": [t.get("expectedEntities") for t in c.get("searchTargets") or []]})
    return values.Golden(workload_id=workload_id, items=out)


def case_of(item: dict[str, Any], key: dict[str, Any]) -> dict[str, Any] | None:
    """The case retrieval_replay scores: what was sent, with the golden put back
    on each target by position. None when the two do not line up."""
    sent = (item.get("request") or {}).get("search_targets") or []
    if len(sent) != len(key.get("targets") or []):
        return None
    targets = [{**t, "expectedEntities": exp or {}} for t, exp in zip(sent, key["targets"])]
    return {"qid": item["qid"], "coverage": key.get("coverage"),
            "expectedEntities": key.get("expectedEntities"), "searchTargets": targets}


def undecided(qid: str, why: str, error: str | None = None) -> dict[str, Any]:
    return {"qid": qid, "status": UNDECIDED, "score": None, "why": why, "error": error,
            "needs": 0, "exact": 0, "weaker": 0, "missed": 0, "first_hits": 0, "first_hits_ok": 0,
            "missed_needs": [], "weaker_needs": [], "need_rows": [], "recall": None, "targets": []}


def target_outcome(t: dict[str, Any]) -> dict[str, Any]:
    """What Diagnose reads of one target's outcome (target_outcomes.outcome):
    what was searched, its first hit and whether that was needed, and the
    needed fields it did not return."""
    return {"index": t["index"], "target_type": t["target_type"], "search_text": t["search_text"],
            "best_pick": t["best_pick"], "best_pick_ok": t["best_pick_ok"], "found": t["found"],
            "missing": t["missing"],
            "absent": t["absent"], "not_found_ok": t["not_found_ok"]}


def verdict(item: dict[str, Any], key: dict[str, Any] | None,
            credits: list[str] | tuple[str, ...] = CREDITS) -> dict[str, Any]:
    qid = item["qid"]
    from boxes import measure_rules
    if measure_rules.skipped(item):
        return undecided(qid, "the question has no search targets")
    if item.get("error"):
        return undecided(qid, "the request failed", item["error"])
    if key is None:
        return undecided(qid, "no golden for this item")
    case = case_of(item, key)
    if case is None:
        return undecided(qid, "the golden's targets do not line up with what was sent")
    event = item["event"]
    row = rr.score(case, event)
    labels = rr.labels_of(case)
    need_rows = search_rows.needs({**case, "expectedEntities": labels}, [event], (qid, None, rr.PHASE))
    targets = row["targets"]
    absent = [t for t in targets if t["absent"]]
    if not groups(labels) and not absent:
        return undecided(qid, "the golden names no needed field")
    picks = [t for t in targets if t["best_pick_ok"] is not None]
    exact = [n["need"] for n in need_rows if n["delivery"] == "exact"]
    weaker = [n["need"] for n in need_rows if n["delivery"] in ("alias", "in_docs") and n["delivery"] in credits]
    # Delivered only by a route this Scorer does not credit: read as not returned.
    uncredited = [n["need"] for n in need_rows if n["delivery"] in ("alias", "in_docs")
                  and n["delivery"] not in credits]
    missed = [n["need"] for n in need_rows if n["found"] is False] + uncredited
    first_ok = sum(1 for t in picks if t["best_pick_ok"])
    absent_bad = [t for t in absent if not t["not_found_ok"]]
    if missed:
        gone = [q for q in missed if q not in uncredited]
        status, why = "miss", "; ".join(
            ([f"not returned: {', '.join(gone)}"] if gone else [])
            + ([f"only by a route this scorer does not credit: {', '.join(uncredited)}"] if uncredited else []))
    elif weaker or first_ok < len(picks) or absent_bad:
        parts = ([f"only by a weaker route: {', '.join(weaker)}"] if weaker else []) \
            + ([f"first hit not needed on {len(picks) - first_ok} of {len(picks)} targets"]
               if first_ok < len(picks) else []) \
            + ([f"{len(absent_bad)} not-found target(s) returned something"] if absent_bad else [])
        status, why = "shaky", "; ".join(parts)
    else:
        status, why = "ready", ("every needed field returned exactly, first" if need_rows
                                else "nothing is needed, and no not-found target returned what it should not")
    return {"qid": qid, "status": status, "score": row["recall_exact"], "why": why, "error": None,
            "needs": len(need_rows), "exact": len(exact), "weaker": len(weaker), "missed": len(missed),
            "first_hits": len(picks), "first_hits_ok": first_ok,
            "missed_needs": missed, "weaker_needs": weaker, "need_rows": need_rows,
            "recall": row["recall"], "targets": [target_outcome(t) for t in targets]}


def totals(verdicts: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(verdicts)
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    # retrieval_replay.pooled reads `recall_exact` off rows that have a recall.
    judged = [{"recall_exact": v["score"], "recall": v.get("recall"), "precision": None,
               "n_returned": 0} for v in verdicts if v["score"] is not None]
    pooled = rr.pooled(judged)
    # Exact recall is the headline; credited recall (score_rules.delivered) beside it.
    return {"items": n, **count, **{f"{s}_share": (count[s] / n if n else None) for s in count},
            "recall_exact": pooled["recall_exact"], "recall": pooled["recall"], "judged": len(judged)}


def score(m: values.Measurement, k: values.Golden, workload: values.Workload,
          by: values.Scorer | None = None) -> values.Scorecard:
    """One verdict per measured item, in the measurement's order: none is
    dropped. `by` is the Scorer (default: `scorer()`, every route credited)."""
    by = by or scorer()
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the goldens ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    by_qid = {x["qid"]: x for x in k.items}
    verdicts = [verdict(it, by_qid.get(it["qid"]), by.settings["credits"]) for it in m.items]
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, golden_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=values.stamp(verdicts, workload), totals=totals(verdicts), at=ledger.now(),
        scorer_id=by.id, items_version=workload.items_version, goldens_version=workload.goldens_version)


# ------------------------------------------------------------ the instrument
def measure_cli(a: Any, w: values.Workload, s: values.Subject) -> values.Measurement:
    from boxes import measure_rules, measure_search
    import run_baseline as rb  # noqa: E402
    timeout = a.timeout or measure_rules.SEARCH_TIMEOUT_S
    send = lambda args: rb.mcp_call(s.mcp_url, "get_context", args, timeout=timeout)  # noqa: E731
    return measure_search.measure(w.items, s, w.id, send, settings={"timeout": timeout})


def workload_now(a: Any, st: Any, w: values.Workload) -> tuple[values.Workload, str]:
    from boxes import pin
    return pin.workload_now(a, st, w)


def score_cli(st: Any, m: values.Measurement, w: values.Workload, by: values.Scorer,
              ctx: dict[str, Any]) -> values.Scorecard:
    return score(m, goldens(pathlib.Path(ctx["set"]), w.id), w, by)


def line(sc: values.Scorecard) -> str:
    """What `box.py score` prints for this instrument."""
    t = sc.totals
    rec = "-" if t["recall_exact"] is None else f"{t['recall_exact']:.3f}"
    return (f"scored {sc.id}: exact recall {rec}; ready {t['ready']}, shaky {t['shaky']}, "
            f"miss {t['miss']}, undecided {t['undecided']} of {t['items']}")


def need_rows(sc: values.Scorecard) -> dict[str, list[dict[str, Any]]]:
    """The needs, keyed by the Scorecard, so two Scorecards of one Measurement
    keep their own. The answer run's Scorecard writes its needs here too."""
    return {"search_need": [{"scorecard_id": sc.id, "measurement_id": sc.measurement_id, "qid": v["qid"], **n}
                            for v in sc.items for n in v.get("need_rows") or []]}


def keep_rule(a: Any) -> dict[str, Any]:
    from boxes import decide
    return decide.SEARCH_RULE


def _spec():
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="quality", statuses=tuple(STATUSES), measure=measure_cli, live=True,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(a.credits.split(",")),
        context=lambda a: {"set": str(a.set) if a.set else None},
        context_of=lambda sc, w: {"set": w.set_dir}, score=score_cli, line=line,
        headline=("exact recall", "recall_exact"), keep_rule=keep_rule,
        rest_totals=lambda vs, t: totals(vs), extra_rows=need_rows, diagnose="boxes.diagnose_search",
        # Found is ready or shaky (search_loop.FOUND).
        readings={"found": by_status(("ready", "shaky"), ("miss",))})


SPEC = _spec()
