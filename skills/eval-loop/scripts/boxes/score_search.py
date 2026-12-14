"""Score, search instrument: a Measurement and Golden's Routes in, a Scorecard out. Stdlib only.

The only box that reads goldens. An item's needs are its routes for this
model version (Golden's Routes value, golden_routes.py): search is found when
it returned every need of any ONE route, on that route's source
(score_rules.route_search). The same name on another source, or a name only
in a description, is not found, with one exception: a published source built
on the route's source, where the route's own query gives the golden's value
(a route's copies, which Golden checks). The case's own `expectedEntities`
are not read.

STATUS of an item, best first (STATUSES):

  ready            search returned every need of one route, and every
                   target's first hit is one of that route's needs.
  shaky            search returned every need of one route, but a target's
                   first hit is not one of them. It counts as found.
  copy             search returned every need of one route, some only on a
                   copy that gives the same answer ("found on a copy"). It
                   counts as found, and is no miss of the question's: that
                   the package publishes such a source is one finding about
                   the package (diagnose_search).
  nothing_to_find  the routes say the model lacks a definition the question
                   rests on (`missing`), so there is no field to return.
  miss             for every route, a need did not come back.
  undecided        Score cannot judge it: the request failed, the item has
                   no search targets, there are no routes for this model
                   version (the golden agent writes them; Score never
                   guesses), or a field came back only on a copy where the
                   route's query could not be checked (the server did not
                   run it). Never a pass, never a miss, and never left out
                   of a total.

THE SCORER (`scorer`) names the status rule and that the needs are the
routes'. There is nothing to choose: the old `--credits` choice (whether a
sibling source or a description counted) is gone, because neither counts.

Totals: `items` (every item, undecided included), the count and share of
each status, and `recall_exact`: the mean over the judged items of the share
of the closest route's needs search returned.
"""
from __future__ import annotations

import pathlib
from typing import Any

from boxes import score_rules, values

import ledger  # noqa: E402
import retrieval_replay as rr  # noqa: E402
import score_retrieval  # noqa: E402

INSTRUMENT = "search"
STATUSES = ["ready", "shaky", "copy", "nothing_to_find", "miss"]
UNDECIDED = "undecided"
STATUS_RULE = ("ready: every need of one route returned on its source, and every first hit one of them; shaky: "
               "every need of one route returned; copy: every need of one route returned, some only on a published "
               "source built on the route's source where the route's query gives the golden's value; "
               "nothing_to_find: the model lacks a definition the question rests on; miss: a need of every route "
               "not returned")


def scorer() -> values.Scorer:
    """The search check's Scorer: its status rule, and that it reads the routes."""
    return values.Scorer(instrument=INSTRUMENT, settings={"status_rule": STATUS_RULE, "needs": "routes"})


def goldens(set_dir: pathlib.Path, workload_id: str) -> values.Golden:
    """The set's questions, by qid: Score reads each one's routes, not a golden field."""
    return values.Golden(workload_id=workload_id, items=[{"qid": c.get("qid")} for c in ledger.read_cases(set_dir)])


def undecided(qid: str, why: str, error: str | None = None) -> dict[str, Any]:
    return {"qid": qid, "status": UNDECIDED, "score": None, "why": why, "error": error,
            "needs": 0, "exact": 0, "missed": 0, "first_hits": 0, "first_hits_ok": 0,
            "missed_needs": [], "need_rows": [], "recall": None, "targets": [], "route": None,
            "on_copy": {}, "hazards": {}}


def target_outcome(index: int, t: dict[str, Any], hits: list[str], needs: list[str]) -> dict[str, Any]:
    """What Diagnose reads of one target: what was searched, its first hit
    and whether that is a need of the route, and the needs it did not return."""
    first = hits[0] if hits else None
    return {"index": index, "target_type": t.get("target_type"), "search_text": t.get("search_text"),
            "best_pick": first, "best_pick_ok": None if first is None else any(
                score_rules.same_field(first, n) for n in needs),
            "found": [n for n in needs if any(score_rules.same_field(n, h) for h in hits)],
            "missing": [n for n in needs if not any(score_rules.same_field(n, h) for h in hits)]}


def verdict(item: dict[str, Any], key: dict[str, Any] | None, routes: dict[str, Any] | None) -> dict[str, Any]:
    qid = item["qid"]
    from boxes import measure_rules
    if measure_rules.skipped(item):
        return undecided(qid, "the question has no search targets")
    if item.get("error"):
        return undecided(qid, "the request failed", item["error"])
    if key is None:
        return undecided(qid, "no golden for this item")
    event = item["event"]
    got, _, _, asked = score_retrieval.retrieved([event], (qid, None, rr.PHASE))
    rs = score_rules.route_search(routes, got)
    if rs["status"] in ("no_routes", "unchecked"):
        # No routes to read, or a field that came back only on a copy nobody could check: not judged.
        return {**undecided(qid, rs["note"]), "route": rs}
    needs, missing = rs["needs"], rs["missing"]
    sent = (item.get("request") or {}).get("search_targets") or []
    targets = [target_outcome(i, t, [e for e, _ in score_retrieval.target_hits(t, event)[0]], needs)
               for i, t in enumerate(sent, 1)]
    picks = [t for t in targets if t["best_pick_ok"] is not None]
    first_ok = sum(1 for t in picks if t["best_pick_ok"])
    via, hazards = rs.get("on_copy") or {}, rs.get("hazards") or {}
    if rs["status"] == "nothing_to_find":
        status, why = "nothing_to_find", rs["note"]
    elif rs["status"] == "miss":
        status, why = "miss", "not returned on its source: " + ", ".join(missing) + (
            "; returned on a copy where the route's query gives another value: "
            + ", ".join(f"{n} as {h['copy']}" for n, h in sorted(hazards.items()))
            if hazards else "")
    elif rs["status"] == "copy":
        status, why = "copy", ("every need of one route returned, " + str(len(via)) + " only on a copy that gives "
                               "the golden's value: " + ", ".join(f"{n} as {c}" for n, c in sorted(via.items())))
    elif first_ok < len(picks):
        status, why = "shaky", f"first hit not one of the route's needs on {len(picks) - first_ok} of {len(picks)} targets"
    else:
        status, why = "ready", "every need of one route returned on its source, first"
    need_rows = [{"need": n, "kind": score_rules.split_id(n)[0], "found": n not in missing,
                  "delivery": "missing" if n in missing else "copy" if n in via else "exact",
                  "miss_reason": ("never_asked" if n in missing and score_rules.split_id(n)[0] not in asked
                                  and score_rules.split_id(n)[0] != "field" else ""),
                  "unmeasured": False} for n in needs]
    recall = (len(needs) - len(missing)) / len(needs) if needs else None
    return {"qid": qid, "status": status, "score": recall, "why": why, "error": None,
            "needs": len(needs), "exact": len(needs) - len(missing), "missed": len(missing),
            "first_hits": len(picks), "first_hits_ok": first_ok, "missed_needs": list(missing),
            "need_rows": need_rows, "recall": recall, "targets": targets, "route": rs,
            # Each need found only on a copy (need -> the copy's id), and each missing need that came back
            # on a copy that gives another value (need -> the copy and its state): Diagnose reads both.
            "on_copy": dict(via), "hazards": dict(hazards)}


def totals(verdicts: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(verdicts)
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    # retrieval_replay.pooled reads `recall_exact` off rows that have a recall.
    judged = [{"recall_exact": v["score"], "recall": v.get("recall"), "precision": None,
               "n_returned": 0} for v in verdicts if v["score"] is not None]
    pooled = rr.pooled(judged)
    # Recall over the closest route's needs is the headline (score_rules.route_search).
    return {"items": n, **count, **{f"{s}_share": (count[s] / n if n else None) for s in count},
            "recall_exact": pooled["recall_exact"], "recall": pooled["recall"], "judged": len(judged)}


def score(m: values.Measurement, k: values.Golden, workload: values.Workload,
          by: values.Scorer | None = None, routes: values.Routes | None = None) -> values.Scorecard:
    """One verdict per measured item, in the measurement's order: none is
    dropped. `routes` is Golden's Routes for the Measurement's Subject (None,
    or an item missing from it: no routes on this model version, undecided)."""
    by = by or scorer()
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the goldens ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    by_qid = {x["qid"]: x for x in k.items}
    by_route = {x["qid"]: x for x in (routes.items if routes else [])}
    verdicts = [verdict(it, by_qid.get(it["qid"]), by_route.get(it["qid"])) for it in m.items]
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, golden_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=values.stamp(verdicts, workload), totals=totals(verdicts), at=ledger.now(),
        scorer_id=by.id, items_version=workload.items_version, goldens_version=workload.goldens_version,
        routes_id=routes.id if routes else "")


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
    from boxes import pin
    return score(m, goldens(pathlib.Path(ctx["set"]), w.id), w, by,
                 st.routes(ctx["routes_id"]) if ctx.get("routes_id") else
                 pin.routes_for(st, ctx.get("set"), w, m.subject_id))


def line(sc: values.Scorecard) -> str:
    """What `box.py score` prints for this instrument."""
    t = sc.totals
    rec = "-" if t["recall_exact"] is None else f"{t['recall_exact']:.3f}"
    return (f"scored {sc.id}: exact recall {rec}; ready {t['ready']}, shaky {t['shaky']}, "
            f"found on a copy {t.get('copy', 0)}, "
            f"nothing to find {t['nothing_to_find']}, miss {t['miss']}, undecided {t['undecided']} of {t['items']}")


def need_rows(sc: values.Scorecard) -> dict[str, list[dict[str, Any]]]:
    """The needs, keyed by the Scorecard, so two Scorecards of one Measurement
    keep their own. The answer run's Scorecard writes its needs here too."""
    return {"search_need": [{"scorecard_id": sc.id, "measurement_id": sc.measurement_id, "qid": v["qid"], **n}
                            for v in sc.items for n in v.get("need_rows") or []]}


def keep_rule(a: Any) -> dict[str, Any]:
    from boxes import decide
    return decide.SEARCH_RULE


def _spec():
    from boxes import search_loop
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="quality", statuses=tuple(STATUSES), measure=measure_cli, live=True,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(),
        context=lambda a: {"set": str(a.set) if a.set else None},
        context_of=lambda sc, w: {"set": w.set_dir, "routes_id": sc.routes_id}, score=score_cli, line=line,
        headline=("exact recall", "recall_exact"), keep_rule=keep_rule,
        rest_totals=lambda vs, t: totals(vs), extra_rows=need_rows, diagnose="boxes.diagnose_search",
        # Found is ready, shaky or found on a copy (search_loop.FOUND), and a question gained or lost is one
        # that became found or stopped being found: the words of a search decision agree with the statuses.
        found=search_loop.FOUND,
        readings={"found": by_status(search_loop.FOUND, ("miss",))})


SPEC = _spec()
