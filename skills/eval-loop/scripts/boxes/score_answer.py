"""Score, answer instrument: a Measurement and the Goldens in, a Scorecard out. Stdlib only.

The only box that reads goldens. This module is the judge: `run_judge` (its
gates, the rule-based scorer `code_score`, and the judge agent with its
votes, or the votes saved beside a transcript) and `settle_verdict` (the
`mustNotUse` veto, the golden status the case declares, the void of a
contaminated attempt). `run_baseline.py` is the command over it.

`score` reads the saved votes only, as `run_baseline.py --rebuild` does, so
it makes no model call. An item with no saved reply and no
script verdict (`code_score.json`) is `undecided` (reason `no_saved_verdict`). Judging afresh is `run_judge` with `rebuild` unset.
Each verdict stores the judge's replies it was read from (`replies`, first
vote first) and what judging it cost (`judge.judge_cost_usd`). Made again
under another tally or veto (box.py redo, `context_of`), Score reads those
from the stored verdict, not from the run folder.

STATUS of an item, best first (STATUSES), by `score_rules.outcome`:

  pass       the try is right: right, right by another route, or it
             followed the set's policy for an unclear question
             (score_rules.RIGHT_OUTCOMES; the verdict is `match`).
  unsure     the judges left it for a person (`needs_human`): not a pass,
             and not a fail.
  fail       the try is wrong (`no_match`), with a tag for how when the
             judge gave one.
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
`majority`, tally_votes, or `first`, the first vote alone, as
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
import re
import shutil
import tempfile
from typing import Any

from boxes import golden_rules, measure_rules, pin_rules, score_rules, values
from boxes.measure_answer import as_givens, predicted_rows

import agent_harness  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
import verify_goldens  # noqa: E402
from agent_harness import build_workspace, no_text  # noqa: E402
from check_must_not_use import check as must_not_use_check  # noqa: E402
from check_must_not_use import judge_note as must_not_use_note  # noqa: E402
from json_scan import json_objects  # noqa: E402
from publisher_rest import try_query_cut  # noqa: E402

INSTRUMENT = "answer"
STATUSES = ["pass", "unsure", "fail"]
UNDECIDED = "undecided"
DOUBTED = score_rules.DOUBTED
# The run's pins that say how the judge ran. Measure records the answerer's.
JUDGE_SETTINGS = ("judgeModel", "judgeVersion", "rubricSha", "judgePromptSha")
TALLIES = ("majority", "first")
# The Scorer settings that only re-read the saved judge replies: changing one
# costs no judge call. Any other change needs a judge run.
FREE_SETTINGS = ("tally", "veto")


def goldens(set_dir: pathlib.Path, workload_id: str) -> values.Golden:
    """Each case's golden and its revision, sealed held-out goldens read back
    in, and the model entities the golden needs (`expectedEntities`,
    `coverage`), which score what search delivered."""
    return values.Golden(workload_id=workload_id, items=[
        {"qid": c.get("qid"), "golden": c.get("golden"), "goldenRevision": c.get("goldenRevision"),
         **{k: c[k] for k in ("expectedEntities", "coverage") if c.get(k) is not None}}
        for c in ledger.read_cases(set_dir)])


# What a verdict says of search (`search`): the one measure of search
# (score_rules, "the search outcome"), read off the calls this try's own agent
# made, by the same function the search check reads it with
# (score_search.reading). `search_outcome` is how the try got its fields; `source`
# the source that held every field of one route and `rank` its place among
# the sources that call returned; `missing` the fields no call returned;
# `first_missing` what the first search did not return, `by_listing` what
# only a listing did, and `fell_short` the search that fell short just
# before; `ranked_by` how the searches were ranked; `searches` and
# `listings` how many calls of each kind; `first_call_complete` whether the
# very first get_context call was a search that held everything
# (score_rules.first_call_complete); `stored_values` which of the stored
# values a right answer filters on came back (score_rules.value_reading),
# always against the question's stored routes. `stale_routes` is SC3: a route the
# golden agent wrote for this model version no longer gives the golden's
# value, or no longer runs (score_rules.stale_routes), with why in
# `stale_why`. It does not depend on the answer.
#
# The older columns are filled from the same reading, for the pages that
# still read them: `retrieval` is `complete` when some call delivered every
# field (any search outcome but never), `short` for never, `nothing_to_find` for a
# question with no route and `not_checkable` for one not judged; the needs
# are those of the route the reading names.
SEARCH_OUTCOME_AS_RETRIEVAL = {**{k: "complete" for k in score_rules.SEARCH_GOT_FIELDS}, "never": "short",
                       score_rules.NO_ROUTE: "nothing_to_find", score_rules.SEARCH_UNDECIDED: "not_checkable"}
NOT_CHECKABLE = {"entities_required": None, "entities_delivered": None, "retrieval": "not_checkable",
                 "retrieval_recall": None, "retrieval_recall_exact": None, "retrieval_needed": None,
                 "retrieval_found": None, "stale_routes": False, "stale_why": "",
                 "search_outcome": score_rules.SEARCH_UNDECIDED, "source": "", "rank": None, "route": None, "missing": [],
                 "first_missing": [], "by_listing": [], "fell_short": None, "ranked_by": "", "picked_by": "", "searches": 0,
                 "listings": 0, "note": "", "first_search": "", "lacks": "", "hazards": {}, "named": [],
                 "own_route": False, "search_ordered": False, "first_call_complete": None,
                 "stored_values": None}


def call_events(qid: str, att: dict[str, Any]) -> list[dict[str, Any]]:
    """An answer's tool calls as the events the search measure reads."""
    return [{**c, "kind": "tool_call", "qid": qid, "sample": None, "phase": None} for c in att.get("calls") or []]


def trace_complete(case: dict[str, Any], att: dict[str, Any]) -> bool:
    """Is the answer's record known to hold every get_context call it made, so that none recorded means none
    made? Its transcript is the host's own, reached its end and not in an error, it holds each call the answerer
    started, and no earlier question of the session (a follow-up's) could have done the searching."""
    held = sum(1 for c in att.get("calls") or [] if c.get("tool") == "get_context")
    return (att.get("host_log") is True and att.get("finished") is True and not att.get("error") and att.get("n_get_context") == held
            and not (case.get("context") or {}).get("priorQuestions"))


# What a reading says when the try was read by its own final query's fields (`own_route`).
OWN_ROUTE_NOTE = ("read by the source and fields its own final query read: the judges called the answer right, "
                  "so they are enough to answer")


def own_route(final: dict[str, Any] | None, try_out: str | None) -> dict[str, Any] | None:
    """The source and fields a try's own final query read, as a route for THAT try's reading, when the
    judges called the try right (score_rules.RIGHT_OUTCOMES): what a right answer read is, by definition,
    enough to answer. None for any other try, and for a final query the server sent no report of. Each
    field is a need of kind `field`, which matches whatever kind search returned it as. Whether a script
    can also find the golden's value in the query's rows is the routes file's business
    (golden_routes.add_answer_routes), not this try's."""
    if try_out not in score_rules.RIGHT_OUTCOMES or not final or not final.get("source") or not final.get("fields"):
        return None
    return {"source": final["source"], "fields": list(final["fields"]), "state": "runs", "origin": "answer",
            "from": "this try", "attested_by": "judges", "own": True,
            "needs": [f"field:{final['source']}:{f}" for f in final["fields"]]}


def retrieval(case: dict[str, Any], att: dict[str, Any], routes: dict[str, Any] | None,
              final: dict[str, Any] | None = None, try_out: str | None = None,
              joins: dict[str, dict[str, str]] | None = None) -> tuple[dict[str, Any], list[dict]]:
    """What search did for this try (score_search.reading over its own
    get_context calls and the question's routes for this model version), and
    each need of the route the reading names as a need row. A try the judges
    called right is also read against the fields its own final query read
    (`own_route`), and the better search outcome stands: so a right try reads "never"
    only when its own final query read a field no call returned. `joins` is what the model version
    says each join reads (score_rules.joins_of): a field on a joined source's own card counts by it."""
    from boxes import score_search
    events = call_events(case["qid"], att)
    guides = att.get("guide_tokens") or []
    whole = trace_complete(case, att)
    got = score_search.reading(events, routes, guides, joins, whole)
    own = own_route(final, try_out)
    if own and got["search_outcome"] != "first_search" and score_rules.no_route(routes) != "data":
        with_own = {"qid": case["qid"], "missing": (routes or {}).get("missing") or [],
                    "routes": [*((routes or {}).get("routes") or []), own]}
        mine = score_search.reading(events, with_own, guides, joins, whole)
        order = (*score_rules.SEARCH_OUTCOMES, score_rules.NO_ROUTE, score_rules.SEARCH_UNDECIDED)
        if order.index(mine["search_outcome"]) < order.index(got["search_outcome"]) or (
                mine["search_outcome"] == got["search_outcome"] == "never" and mine["route"] == len(with_own["routes"]) - 1):
            # The stored values are the stored routes' alone: this try's own query is no truth for them.
            got = {**mine, "note": OWN_ROUTE_NOTE, "own_route": True, "stored_values": got["stored_values"]}
    stale = score_rules.stale_routes(routes)
    out = {**NOT_CHECKABLE, **{k: got[k] for k in NOT_CHECKABLE if k in got},
           "stale_routes": bool(stale), "stale_why": "; ".join(stale)}
    out["retrieval"] = SEARCH_OUTCOME_AS_RETRIEVAL[got["search_outcome"]]
    if got["search_outcome"] not in score_rules.SEARCH_OUTCOMES:
        return out, []
    rows = score_search.need_rows_of(events, got, joins)
    needs = [r["need"] for r in rows]
    found = [r["need"] for r in rows if r["found"]]
    out["entities_required"] = ",".join(sorted(needs)) or None
    out["entities_delivered"] = ",".join(sorted(found)) or None
    out["retrieval_needed"], out["retrieval_found"] = len(needs), len(found)
    out["retrieval_recall"] = out["retrieval_recall_exact"] = len(found) / len(needs) if needs else None
    return out, rows


def field_rows(qid: str, att: dict[str, Any], final: dict[str, Any] | None,
               joins: dict[str, dict[str, str]] | None = None) -> list[dict[str, Any]]:
    """Each field the answer's final query read, with which of its calls
    first returned it on the source the query entered (score_rules.field_delivery),
    as `try_field` rows. None for a final query the server sent no report of."""
    from boxes import score_search
    if not final or not final.get("source") or not final.get("fields"):
        return []
    calls = score_search.calls_of(call_events(qid, att))
    return [{"source": final["source"], "field": d["field"], "delivery": d["delivery"],
             "call_seq": None if d["call"] is None else calls[d["call"]]["seq"], "found_on": d["found_on"]}
            for d in score_rules.field_delivery(calls, final["source"], final["fields"], joins)]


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
        **{k: run.get(k) for k in JUDGE_SETTINGS}, "votes": JUDGE_VOTES, "tally": tally, "veto": bool(veto),
        "code_scorer": True})


def undecided(qid: str, why: str, item: dict[str, Any]) -> dict[str, Any]:
    return {"qid": qid, "status": UNDECIDED, "score": None, "verdict": None, "reason": why,
            "judge_doubt": None, "doubted": False, "must_not_use": [],
            "split": item.get("split"), "tags": list(item.get("tags") or []), "judge": {},
            "outcome": "none", "counts": True, "golden_revision": None, "no_golden": False,
            "search": {**NOT_CHECKABLE, "group": score_rules.answer_search_group(None, "none")}, "need_rows": []}


def recorded_scores(run_dir: pathlib.Path) -> dict[str, dict[str, Any]]:
    """Each item's score event, as the run recorded it: what judging it cost,
    and the golden revision the judge read."""
    p = run_dir / "events.jsonl"
    return {e["qid"]: e for e in (ledger.read_jsonl(p) if p.is_file() else []) if e.get("kind") == "score"}


def verdict(m_item: dict[str, Any], key: dict[str, Any] | None, w_item: dict[str, Any],
            set_dir: pathlib.Path, settings: dict[str, Any] | None = None,
            saved: dict[str, Any] | None = None, routes: dict[str, Any] | None = None,
            joins: dict[str, dict[str, str]] | None = None) -> dict[str, Any]:
    """One item's verdict. `saved` is the item's stored verdict when the
    Scorecard is made again: its replies, cost and golden revision are read
    from it. Without it they are read from the run folder. `routes` is the
    item's entry in the Routes value for this model version (None: none).
    `joins` is what that model version says each join reads (score_rules.joins_of)."""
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
    was = (saved or {}).get("judge") or {}
    replies = list(saved.get("replies") or []) if saved is not None else \
        reply_texts(pathlib.Path(att["artifacts"]) / qid)
    try:
        # The first time, run_judge reads the run folder itself (`replies` None): given a list, even
        # an empty one, it does not look for the code scorer's verdict saved there.
        v = run_judge(case, att, a, pathlib.Path(att["artifacts"]), "", "", False,
                      replies=replies if saved is not None else None,
                      code=was if saved is not None and was.get("scorer") == "code" else None)
    except Exception as e:  # the answer run records a judge that raised the same way
        v = {"verdict": None, "reason": f"judge_error: {e}"[:200], "confidence": None}
    if s.get("tally") == "first" and v.get("scorer") == "llm" and "," in str(v.get("judge_votes") or ""):
        # The first saved vote alone, as a run judged once records it.
        one = votes_of(replies)[0]
        v = {**one, "judge_votes": one.get("raw_verdict"), "judge_agree": None}
    # A reply read back carries no cost: the stored verdict kept it, or the run on its score event.
    recorded = {"judge_cost_usd": was.get("judge_cost_usd"), "golden_revision": saved.get("golden_revision")} \
        if saved is not None else recorded_scores(pathlib.Path(att["artifacts"]).parent).get(qid) or {}
    if v.get("scorer") == "llm" and not v.get("judge_cost_usd"):
        v["judge_cost_usd"] = recorded.get("judge_cost_usd") or None
    hits = settle_verdict(v, case, att)
    counts = score_rules.counts(v)
    # The route is a script's: the final query's fields and source against the golden's routes for this
    # model version (ME1's record, Golden's Routes). The value and the policy are the judge's.
    final = measure_rules.final_record(att.get("query_records") or [])
    route, route_n, route_note = score_rules.route_check(final, routes, hits)
    applies, _ = policy_for_judge(golden if isinstance(golden, dict) else {}, set_dir)
    j_tag, j_policy = v.get("wrong_tag"), v.get("policy")
    try_out, tag = score_rules.try_outcome(v.get("verdict"), counts=counts, route=route,
                                           policy_applies=applies, policy=j_policy, tag=j_tag)
    # The verdict follows the outcome, so every reader of match and no_match agrees with it.
    if try_out in score_rules.RIGHT_OUTCOMES and v.get("verdict") != "match":
        v.setdefault("judge_verdict", v.get("verdict"))
        v["verdict"] = "match"
    elif try_out == "wrong" and v.get("verdict") != "no_match":
        v.setdefault("judge_verdict", v.get("verdict"))
        v["verdict"] = "no_match"
    outcome = score_rules.row_outcome(v)
    status = {"pass": "pass", "fail": "fail", "neither": "unsure"}.get(outcome, UNDECIDED)
    found, needs = retrieval(case, att, routes, final, try_out, joins)
    found["group"] = score_rules.answer_search_group(found.get("retrieval"), score_rules.answer_outcome(
        v.get("verdict"), counts))
    return {"qid": qid, "status": status,
            # The try's outcome (score_rules.TRY_OUTCOMES), how a wrong one was wrong, and the route check.
            "try_outcome": try_out, "wrong_tag": tag,
            "route": {"check": route, "index": route_n, "note": route_note},
            "score": None if status == UNDECIDED else 1.0 if status == "pass" else 0.0,
            "verdict": v.get("verdict"), "reason": v.get("reason"), "judge_doubt": v.get("judge_doubt"),
            "doubted": v.get("judge_doubt") in DOUBTED, "must_not_use": hits,
            "split": w_item.get("split"), "tags": list(w_item.get("tags") or []),
            # The settled verdict whole (votes, scorer, the judge's own verdict under a veto).
            "judge": {k: x for k, x in v.items() if k not in VOTE_ONLY_KEYS},
            # The verdict in the record's words (score_rules.answer_outcome), whether it counts, the
            # golden's revision, and no verdict because the golden is missing or not established.
            "outcome": score_rules.answer_outcome(v.get("verdict"), counts), "counts": counts,
            # What this item was when it was measured: the question the run asked
            # (`question_sha`) and the golden revision its judge read, which the
            # run recorded. The saved replies were made against that golden, so
            # Compare sets an item aside when either differs between two runs.
            "question_sha": att.get("question_sha"),
            "golden_revision": recorded.get("golden_revision", key.get("goldenRevision")),
            "no_golden": v.get("verdict") is None and str(v.get("reason") or "").startswith("golden_"),
            # The judge's replies the verdict was read from, first vote first.
            "replies": replies,
            "search": found, "need_rows": needs, "field_rows": field_rows(qid, att, final, joins)}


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


# The version of the rule below (an answer Scorecard's totals), to be stored beside each fact it makes.
TOTALS_VERSION = 1


def totals(verdicts: list[dict[str, Any]], settings: dict[str, Any]) -> dict[str, Any]:
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    return {"items": len(verdicts), **count, "doubted": sum(1 for v in verdicts if v["doubted"]),
            **rate([v for v in verdicts if (v["split"] or "dev") == "dev"], "working"),
            **rate([v for v in verdicts if v["split"] == "holdout"], "held_out"),
            "settings": settings}


def score(m: values.Measurement, k: values.Golden, workload: values.Workload,
          by: values.Scorer | None = None, saved: dict[str, dict[str, Any]] | None = None,
          routes: values.Routes | None = None,
          joins: dict[str, dict[str, str]] | None = None) -> values.Scorecard:
    """One verdict per measured item, in the measurement's order: none is
    dropped. `by` is the Scorer (default: `scorer(m)`, the run's own reading).
    `saved` is qid -> the stored verdict of the Scorecard made again, whose
    judge replies are read instead of the run folder's. `routes` is Golden's
    Routes for the Measurement's Subject (None, or an item missing from it:
    no routes for that question on this model version). `joins` is what the
    Subject's model version says each join reads (score_rules.joins_of over
    the fields Pin stored; None: not known)."""
    by = by or scorer(m)
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the goldens ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    by_key = {x["qid"]: x for x in k.items}
    by_item = {x["qid"]: x for x in workload.items}
    by_route = {x["qid"]: x for x in (routes.items if routes else [])}
    verdicts = [verdict(it, by_key.get(it["qid"]), by_item.get(it["qid"], {}), pathlib.Path(workload.set_dir),
                        by.settings, None if saved is None else saved.get(it["qid"], {}), by_route.get(it["qid"]),
                        joins)
                for it in m.items]
    from boxes import score_search
    for v in verdicts:
        # An answer whose search was served unpicked, on a server set to pick, is one try measured another
        # way (measure_rules.unpicked): marked, so Compare sets its question aside, and its search reads
        # as not judged, never as fields search did not return.
        found = v.get("search") or {}
        v["unpicked"] = int(measure_rules.unpicked(m.search_mode, found.get("picked_by")))
        if v["unpicked"]:
            # Nothing it missed is read as a miss: no need row, no finding, comes of it.
            v["search"] = {**NOT_CHECKABLE, **{k: found.get(k) for k in ("ranked_by", "picked_by", "searches", "listings",
                                                                           "first_search", "stale_routes", "stale_why", "search_ordered")},
                           "read_as": found.get("search_outcome"), "note": score_rules.UNPICKED_NOTE,
                           "first_call_complete": "unknown" if found.get("first_call_complete") else None,
                           "stored_values": score_search.not_judged(found.get("stored_values"))}
            v["need_rows"] = []
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, golden_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=values.stamp(verdicts, workload),
        # The settings a pair must share: how the answerer and the judge ran, and how the Scorer read the saved
        # replies (FREE_SETTINGS: Compare refuses a pair scored with another tally or veto).
        totals={**totals(verdicts, {**judge_settings(m), **{x: by.settings.get(x) for x in FREE_SETTINGS}}),
                **score_search.unpicked_totals(verdicts, len(verdicts))},
        at=ledger.now(), scorer_id=by.id, items_version=workload.items_version, goldens_version=workload.goldens_version,
        routes_id=routes.id if routes else "")


def line(sc: values.Scorecard) -> str:
    """What `box.py score` prints for this instrument."""
    t = sc.totals

    def pct(x: float | None) -> str:
        return "-" if x is None else f"{x:.0%}"
    return (f"scored {sc.id}: working passed {t['working_passes']} of {t['working_tries']} "
            f"({pct(t['working_pass_rate'])}), held-out {t['held_out_passes']} of {t['held_out_tries']} "
            f"({pct(t['held_out_pass_rate'])}); pass {t['pass']}, unsure {t['unsure']}, fail {t['fail']}, "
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
    from boxes import pin
    return score(m, goldens(pathlib.Path(ctx["set"]), w.id), w, by, ctx.get("saved"),
                 st.routes(ctx["routes_id"]) if ctx.get("routes_id") else
                 pin.routes_for(st, ctx.get("set"), w, m.subject_id),
                 joins=score_rules.joins_of(st.fields_of_version(m.subject_id)))


# What search delivered, as an answer verdict's columns (record.SCHEMA["verdict"]).
SEARCH_COLUMNS = ("entities_required", "entities_delivered", "retrieval", "retrieval_recall",
                  "retrieval_recall_exact", "retrieval_needed", "retrieval_found", "stale_routes")
# The search measure of an answer's own calls, as its verdict's columns: the verdict's `search` key -> the column.
SEARCH_OUTCOME_COLUMNS = {"search_outcome": "search_outcome", "source": "search_source", "rank": "search_rank",
                  "ranked_by": "search_ranked_by", "picked_by": "search_picked_by", "searches": "searches",
                  "listings": "listings", "first_call_complete": "first_call_complete"}


def verdict_columns(v: dict[str, Any]) -> dict[str, Any]:
    """An answer verdict as the history reads it, stored beside its detail:
    its split, the judge's verdict and reason, its outcome and whether it
    counts, the golden revision, the judge's votes, scorer and cost, the
    model gaps it named, what search delivered and the answer's search group.
    `v` is a verdict as Score makes it or as detail_json holds it."""
    import record  # here: record imports the boxes
    j, found = v.get("judge") or {}, v.get("search") or {}
    gaps = [str(g) for g in (j.get("model_gap") or []) if g not in (None, "")]
    return {"split": v.get("split"), "judge_verdict": v.get("verdict"), "outcome": v.get("outcome"),
            "golden_revision": v.get("golden_revision"), "no_golden": v.get("no_golden"),
            "judge_reason": record.clip("verdict", "judge_reason", v.get("reason")), "counts": v.get("counts"),
            "judge_cost_usd": j.get("judge_cost_usd"), "model_gap": "; ".join(gaps) or None,
            "scorer": j.get("scorer") or ("llm" if v.get("verdict") else None),
            "judge_votes": j.get("judge_votes"), "judge_agree": j.get("judge_agree"),
            **{c: found.get(c) for c in SEARCH_COLUMNS}, "search_group": found.get("group"),
            **{col: found.get(k) for k, col in SEARCH_OUTCOME_COLUMNS.items()},
            "search_missing": ",".join(found.get("missing") or found.get("first_missing") or []) or None,
            "try_outcome": v.get("try_outcome"), "wrong_tag": v.get("wrong_tag"),
            "route_check": (v.get("route") or {}).get("check")}


def keep_rule(a: Any) -> dict[str, Any]:
    """The rule `box.py decide` applies: the answer keep rule, or with --confirm the confirm check's
    (decide.confirm_rule; --search-kept when every edit it confirms was kept at its search check)."""
    from boxes import decide
    if getattr(a, "confirm", False):
        return decide.confirm_rule(search_kept=bool(getattr(a, "search_kept", False)))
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


def need_rows(sc: values.Scorecard) -> dict[str, list[dict[str, Any]]]:
    from boxes import score_search
    return score_search.need_rows(sc)


def decision_columns(d: Any, c: Any, keep: dict[str, Any] | None = None) -> dict[str, Any]:
    from boxes import keep_answer  # here: keep_answer reads accept, which reads this module
    return keep_answer.decision_columns(d, c, keep)


def _spec():
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="quality", statuses=tuple(STATUSES), measure=measure_cli, live=False,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(m, tally=a.tally, veto=not a.no_veto),
        context=lambda a: {"set": str(a.set) if a.set else None},
        # Made again, each verdict's judge replies come from the stored one.
        context_of=lambda sc, w: {"set": w.set_dir, "saved": {v["qid"]: v for v in sc.items},
                                  "routes_id": sc.routes_id},
        score=score_cli, line=line,
        headline=("working pass rate", "working_pass_rate"), keep_rule=keep_rule, pooled=True,
        rest_totals=lambda vs, t: totals(vs, t.get("settings")),
        # A failure is any try that is not a pass, an unsure one included, as accept.py counts it.
        readings={"passed": by_status(("pass",), ("unsure", "fail"))}, redo_refusal=redo_refusal,
        # Each need search had to deliver, keyed by the Scorecard, as the search check's are.
        extra_rows=need_rows, columns=verdict_columns, diagnose="boxes.diagnose_answer",
        # What an answer decision stores beside the Decision: the keep rule's score and each question's role.
        decision_columns=decision_columns)


SPEC = _spec()


def cut_said(n: int) -> str:
    """What the judge is told about a re-executed result the server cut off."""
    return (f"(first {n} rows; the result was cut by the server's default limit, so it may "
            f"leave rows out. Judge from the rows shown and the answer, and lower your "
            f"confidence for anything that needs the rest.)")


def format_rows(rows: list[dict], limit: int = 60) -> str:
    if not rows:
        return "(the query returned no rows)"
    head = rows[:limit]
    cols = list(head[0].keys())
    out = [" | ".join(cols), "-+-".join("-" * len(c) for c in cols)]
    out += [" | ".join("" if r.get(c) is None else str(r.get(c)) for c in cols)
            for r in head]
    if len(rows) > limit:
        out.append(f"... {len(rows) - limit} more rows (of {len(rows)} total)")
    return "\n".join(out)


def queries_for_judge(att: dict[str, Any]) -> str:
    """Every query the answerer ran, numbered, each with its givens.

    Givens are an argument beside the text, so a query shown without them
    reads as unfiltered next to rows that were filtered, and the judge can
    fail a correct answer for it. Each query's givens are the ones recorded
    with that call (`query_givens`), never looked up by text: the same text
    run under West and then East is two queries, and a lookup showed East on
    both. A record without them (a judge fixture, or an attempt parsed before
    they were kept) has only `final_givens`, shown on the last entry that is
    the final query.
    """
    queries = att.get("queries") or []
    per_query = att.get("query_givens")
    if not (isinstance(per_query, list) and len(per_query) == len(queries)):
        per_query = [None] * len(queries)
        final_givens = as_givens(att.get("final_givens"))
        final = att.get("final_query")
        hits = [i for i, q in enumerate(queries) if q == final]
        if final_givens and hits:
            per_query[hits[-1]] = final_givens
    out = []
    for i, (q, g) in enumerate(zip(queries, per_query), 1):
        g = as_givens(g)
        out.append(f"[{i}] {q}" + (f"\n    givens: {json.dumps(g, sort_keys=True)}"
                                   if g else ""))
    return "\n\n".join(out) or "(none)"


# What the judge reads above the rows run again. The second form is for an
# answer whose leading figure came from another query than the one run again
# (score_rules.rerun_is_another_query): it states which rows are which, and
# the judge's skill holds the rule for reading them.
RERUN_TITLE = ("RE-EXECUTED RESULT of the answerer's final query, run against the same model it\n"
               "queried:")
OTHER_QUERY_SAID = (
    "TWO RESULTS. The answer leads with {lead}. The query run again for you (query {rerun}) did not "
    "return that figure, and query {other}, which the answerer also ran, did. So the rows run again are "
    "the result of query {rerun}, not the result the answer's leading figure came from. Both are shown.\n\n"
    "RESULT OF QUERY {other}, as the answerer's own transcript recorded it (not run again): it holds the "
    "figure the answer leads with.\n{other_rows}\n\n"
    "RE-EXECUTED RESULT of query {rerun}, run against the same model it queried:")


def _query_number(att: dict[str, Any], query: str | None) -> str:
    """`[n]` for a query as queries_for_judge numbers it (its last run), or how it is named when it is not listed."""
    hits = [i for i, q in enumerate(att.get("queries") or [], 1) if q == query]
    return f"[{hits[-1]}]" if hits else "(not in the list above)"


def evidence_for_judge(att: dict[str, Any], prediction: str, rows: Any) -> str:
    """The rows the judge is shown, under a line that says what they are.
    `prediction` is the final query's rows run again, rendered; `rows` the
    same rows as values (None when nothing was run again, it failed, or the
    result was cut). When they do not hold the figure the answer leads with
    and another query the answerer ran did, both results are shown and the
    judge is told which is which."""
    lead = measure_rules.lead_figure(att.get("answer_text"))
    other = score_rules.rerun_is_another_query(lead, rows, att.get("lead_queries"))
    if other is None:
        return RERUN_TITLE + "\n" + prediction
    return OTHER_QUERY_SAID.format(
        lead=lead, rerun=_query_number(att, att.get("final_query")), other=_query_number(att, other.get("query")),
        other_rows=format_rows(other.get("rows") or [])) + "\n" + prediction


JUDGE_PROMPT = """/eval-judge

Follow skill:eval-judge. It holds every rule for this verdict, and the
`judge_doubt` judgement. Read it before you reply.

You are judging ONE attempt. Return ONLY a JSON object, no prose around it,
with the fields in exactly this order:

{{"why": "one or two sentences of reasoning",
  "verdict": "match|no_match|needs_human",
  "wrong_tag": null|"another_definition"|"another_population"|"statement_left_out"|"outside_tolerance",
  "policy": null|"followed"|"not_followed",
  "confidence": 1-10, "column_pairing": null,
  "judge_doubt": "verified|verified_benign|suspect|verified_wrong",
  "judge_doubt_note": null, "depends_on": [], "model_gap": []}}

QUESTION: {question}
{conversation}
GOLDEN ({kind}): {golden}

CASE RUBRIC: {rubric_note}

UNCLEAR QUESTION POLICY (the skill's rule 12): {policy_note}

MUST NOT USE (what only you can apply; the skill's rule 9):
{must_not_use}

THE ANSWER UNDER JUDGEMENT:
{answer}

QUERIES THE ANSWERER RAN, in order:
{query}

{evidence}

MODEL THE ANSWERER QUERIED (source, including docs):
{model}"""


# How much model text a judge is shown. It is the largest part of the prompt, it is paid for on every
# judgement, and no two questions share it (it follows the question, so nothing of it is read from a cache).
# A package longer than JUDGE_WHOLE_CHARS is shown as the sources this question is about, up to
# JUDGE_MODEL_CHARS, which also keeps the prompt under Linux's cap on one argument.
JUDGE_WHOLE_CHARS = 20_000
JUDGE_MODEL_CHARS = 100_000


def model_for_judge(files: dict[str, str], entry: str, about: str, partial: str | None = None,
                    cap: int = JUDGE_MODEL_CHARS, whole: int = JUDGE_WHOLE_CHARS) -> str:
    """The model text for one judgement: every file of the package (publisher_rest.served_model_files) when
    they fit in `whole`. Else the sources `about` names (the question, the golden and the answer's queries;
    those of the case's own file, `entry`, when it names none), with every source they join or are built on
    while they fit in `cap` (model_parts.choose). What is left out is named, so the judge never reads its
    absence as a gap in the model."""
    import model_parts
    if sum(map(len, files.values())) <= whole:
        text, out = "\n\n".join(f"-- {p}\n{t}" for p, t in sorted(files.items())), []
    else:
        found = model_parts.pieces(files)
        wanted = model_parts.named_in(found, about) or [n for p in found if p.file == entry for n in p.names]
        shown = model_parts.choose(found, wanted, cap) or model_parts.split(found, cap)[0]
        text = model_parts.render(found, shown)
        out = model_parts.dropped(found, model_parts.declared(found), shown)
    missing = "; ".join(x for x in (
        f"{len(out)} source(s) this question does not name were left out: {', '.join(out[:40])}"
        f"{', ...' if len(out) > 40 else ''}" if out else "", partial or "") if x)
    return text + (f"\n\n(Not the whole model: {missing}. A definition you do not see here may be there: "
                   f"never call it missing.)" if missing and text else "")


# Phrases that only appear when the judge has talked itself into agreeing with
# the answer. If one shows up under a no_match, the verdict contradicts its own
# reasoning: score_rules.rejudge_reason asks again, and in the
# tally this vote counts as unsure. Standing alone (--judge-once, or a rebuild
# of a run that saved one vote) it reads as unsure.
AGREEMENT = (
    r"matching the golden exactly",
    r"matches the golden exactly",
    r"exactly matches the golden",
    r"agrees with the golden exactly",
    r"identical to the golden",
    r"correct filter and value",
)


def contradicts(reason: str, verdict: str | None) -> bool:
    if verdict != "no_match" or not reason:
        return False
    low = reason.lower()
    return any(re.search(p, low) for p in AGREEMENT) and \
        not re.search(r"\b(but|however|except|although)\b", low)


def verdict_object(text: str) -> dict[str, Any] | None:
    """The judge's verdict object, from a reply that may hold other braces.

    `re.search(r"\\{.*\\}", re.S)` spans from the FIRST brace in the whole
    document to the last, so a judge that quotes a Malloy snippet before its
    verdict hands `json.loads` a blob starting mid-query. Reproduced: a reply
    opening with a fenced `run: orders -> { aggregate: n is count() }` and
    closing with a perfectly good verdict object parsed as `judge_unparseable`,
    and the case left every bucket -- including the denominator the pass rate
    is printed over.

    The scan itself is `check_coverage.json_objects`, which already solved this
    for the coverage judge and says so in the same words. Reading every object
    and choosing here is the whole of what this adds: LAST rather than first,
    because the judge is told to end with the object and prose reasoning toward
    it may quote a fragment on the way. Writing a second scanner is what the
    `where_to_fix` rename spent four commits undoing -- two copies of one
    parser drift, and the one that drifts is the one nobody is looking at.
    """
    for v in reversed(json_objects(text)):
        if "verdict" in v:
            return v
    return None


def parse_verdict(text: str) -> dict[str, Any]:
    v = verdict_object(text)
    if v is None:
        return {"verdict": None, "reason": "judge_unparseable", "confidence": None}
    verdict, conf = v.get("verdict"), v.get("confidence")
    raw = verdict if verdict in score_rules.JUDGE_VERDICTS else None
    if raw is None:
        # A word the prompt does not allow (an old reply's near_match among them) is no verdict.
        return {"verdict": None, "reason": "judge_unparseable", "confidence": None}
    reason = v.get("why", "")
    if isinstance(conf, int) and conf <= score_rules.UNSURE_CONFIDENCE:
        verdict = "needs_human"
    # Against the raw verdict for the vote, and against the verdict after the
    # confidence floor for this vote's own answer, as before votes existed.
    contradicted = contradicts(reason, raw)
    if contradicts(reason, verdict):
        # This vote's own answer, when no other vote is asked. A verdict its
        # own reasoning refutes is not counted as a failure on its own.
        verdict = "needs_human"
        reason = f"[verdict contradicted its own reasoning] {reason}"
    # Only the judge's four words survive in `judge_doubt`. Another word is
    # kept apart as `judge_doubt_unknown`, so it is reported rather than lost.
    gs = v.get("judge_doubt")
    unknown = gs if gs not in (None, "") and gs not in score_rules.JUDGE_DOUBTS else None
    if gs not in score_rules.JUDGE_DOUBTS:
        gs = None
    dep = v.get("depends_on")
    dep = sorted({d for d in dep if isinstance(d, int) and d > 0}) if isinstance(dep, list) else []
    gaps = model_gaps(v.get("model_gap"))
    # `raw_verdict` and `contradicted` are for `tally_votes` only and never
    # reach the ledger (VOTE_ONLY_KEYS).
    tag, policy = v.get("wrong_tag"), v.get("policy")
    return {"verdict": verdict, "reason": reason, "confidence": conf,
            "raw_verdict": raw, "contradicted": contradicted,
            # How a wrong answer was wrong, and how an unclear question was handled: the judge's words,
            # read by score_rules.try_outcome. Anything else is dropped.
            **({"wrong_tag": tag} if tag in score_rules.WRONG_TAGS and tag != measure_rules.UNFINISHED else {}),
            **({"policy": policy} if policy in score_rules.POLICY_REPLIES else {}),
            "column_pairing": v.get("column_pairing"),
            "judge_doubt": gs, "judge_doubt_note": v.get("judge_doubt_note"),
            **({"judge_doubt_unknown": str(unknown)[:40]} if unknown else {}),
            **({"depends_on": dep} if dep else {}),
            **({"model_gap": gaps} if gaps else {})}


# A gap names a term, never a value: diagnose files it as an issue the
# conductor reads, and the conductor never reads a golden. So short strings only,
# and a few of them.
MODEL_GAP_MAX, MODEL_GAP_CHARS = 5, 80


def model_gaps(raw: Any) -> list[str]:
    """The judge's `model_gap` list, kept to a few short, distinct strings."""
    if not isinstance(raw, list):
        return []
    out: list[str] = []
    for g in raw:
        if isinstance(g, str) and g.strip() and g.strip()[:MODEL_GAP_CHARS] not in out:
            out.append(g.strip()[:MODEL_GAP_CHARS])
    return out[:MODEL_GAP_MAX]


def void_contaminated(verdict: dict[str, Any],
                      breaches: list[str] | None) -> dict[str, Any]:
    """Null a verdict whose attempt breached isolation, and SAY SO.

    Mutates and returns the verdict, the way the `mustNotUse` veto beside it
    does, so the run summary and the retrieval attribution see what a reader of
    `events.jsonl` sees.

    The nulling itself is old and correct: an answer that may not have come
    through the model under test is not evidence about that model. What was
    missing is the word for it. A voided verdict kept the judge's `reason` and
    `confidence` beside `verdict: null`, which is indistinguishable from the
    field being DROPPED -- and a real run report drew exactly that conclusion,
    recovering nine "lost" verdicts by re-parsing the stored judge replies and
    filing the ledger's write path as buggy. Every one of the nine had been
    voided deliberately.

    `reference/ledger-schema.md` has documented `reason: contaminated` for this
    case all along, so this is the code keeping the schema's promise.
    """
    if not breaches:
        return verdict
    # `setdefault`, because the veto may have written it already: there it
    # holds what the JUDGE said, and that is the one worth keeping. Overwriting
    # would store the veto's own `no_match` and lose the judge's read.
    verdict.setdefault("judge_verdict", verdict.get("verdict"))
    verdict["verdict"] = None
    verdict["reason"] = "contaminated"
    return verdict


def veto_hits(case: dict[str, Any], att: dict[str, Any]) -> list[str]:
    """The `golden.mustNotUse` fields the final query uses. A hit makes the
    answer `no_match`, decided by a script before any judge is asked."""
    return list(must_not_use_check((case.get("golden") or {}).get("mustNotUse"),
                                   att.get("final_query"))["hits"])


def vetoed(hits: list[str]) -> dict[str, Any]:
    """The verdict of an answer the `mustNotUse` veto decides. No judge was
    asked, so `judge_verdict` is empty."""
    return {"verdict": "no_match", "confidence": None, "scorer": "veto",
            "reason": f"[must not use: {'; '.join(hits)}] the final query uses a field the golden forbids"[:500],
            "judge_verdict": None, "judge_votes": None, "judge_agree": None}


def settle_verdict(v: dict[str, Any], case: dict[str, Any], att: dict[str, Any]) -> list[str]:
    """The verdict, settled as the run records it: the golden's own status
    (`golden_status`) beside it, and the void of a contaminated attempt.
    Mutates `v`; returns the veto's hits, which `run_judge` already applied
    before any judge was asked.

    One function, so the answer run and the boxes' Score (boxes/score_answer.py)
    settle a verdict the same way.
    """
    hits = veto_hits(case, att)
    # The golden's own status, in its own field. `judge_doubt` is the judge's
    # word about the golden only: it used to take the set's status when the judge
    # gave none, which mixed the two vocabularies in one field.
    declared = (case.get("golden") or {}).get("status")
    if declared:
        v.setdefault("golden_status", declared)
    # The schema: a score copies the attempt's contamination flag and
    # a contaminated attempt carries no verdict. Written into the verdict, not
    # only the ledger row, so the run summary reads what the ledger says.
    #
    # Which void it is, is Measure's (measure_rules.void_kind): the error is
    # read before the breaches, so an answer whose server died is `failed`
    # (environment_failure, as run_judge already said) and never contaminated.
    kind = measure_rules.void_kind(att)
    if kind == "contaminated":
        void_contaminated(v, att.get("breaches"))
    elif kind == "failed" and not str(v.get("reason") or "").startswith(
            measure_rules.VOID_REASON["failed"]):
        # A breach that only says the server was not there, with no error:
        # the answerer ran without its tools. Voided as the environment's.
        why = next(b for b in att.get("breaches") or [] if measure_rules.environment_breach(b))
        v.setdefault("judge_verdict", v.get("verdict"))
        v["verdict"] = None
        v["reason"] = f"{measure_rules.VOID_REASON['failed']}: {why}"[:200]
    return hits


def judge_unusable(events: list[dict[str, Any]], text: str) -> bool:
    """Retry the judge when what came back cannot be scored with.

    `no_text` caught a judge that emitted nothing. It did not catch the more
    common miss: a judge that emitted PROSE where a JSON object was asked for.
    That parses to `judge_unparseable`, carries no verdict, and the case then
    counts in none of match, no_match or needs_human -- so it
    leaves the denominator without appearing anywhere, and the printed pass
    rate is over a set the run never says it shrank. Two cases went that way in
    one hosted run.

    Retrying is safe HERE and nowhere else. The judge is instrumentation: its
    output is a reading of the attempt, not a sample of behaviour, so a second
    reading of the same fixed attempt costs a judge call and biases nothing.
    The answerer is the opposite, which is why `no_events` stays its default --
    re-rolling a bad answer would put a second sample where the run records
    one.

    Reuses `parse_verdict` rather than re-deciding what parseable means; a
    second definition here would drift from the one that scores.
    """
    return no_text(events, text) or (
        parse_verdict(text).get("reason") == "judge_unparseable")


def prediction_for(case: dict[str, Any], att: dict[str, Any],
                   a: argparse.Namespace, art: pathlib.Path,
                   reexec: bool) -> str:
    """Re-execute the answerer's final query so the judge sees rows, not prose.

    Cached per attempt: a re-judge must not depend on the server still being up,
    and re-running the same query for every rubric iteration is waste.

    Keyed on the QUERY, not on the qid alone. `--rebuild` re-derives
    `final_query` from the saved transcript, so a fix to the derivation is
    precisely a change that makes a recorded attempt's query go from null to a
    real one -- the named-view capture is that fix. Keyed on the qid, the old
    file won: the judge was handed "the answerer ran no query" for an attempt
    that now has one, and graded prose. A cache that cannot say which query it
    holds is not a cache of that query.
    """
    q = att.get("final_query")
    # Records made before givens were captured have none; they re-run as before.
    givens = as_givens(att.get("final_givens"))
    cache = art / case["qid"] / "prediction.json"
    if cache.exists():
        c = json.loads(cache.read_text())
        # A file written before this golden existed has no `query`, so it is not
        # reusable for any query: re-execute rather than trust it.
        # `givens` is part of the golden for the same reason: rows cached from an
        # unscoped run are not the rows of the scoped query.
        if ("query" in c and c.get("query") == q
                and (c.get("givens") or None) == givens):
            return c.get("rendered") or "(no prediction)"

    rows: Any = None
    err: Any = None
    cut: int | None = None
    if not q:
        rendered = "(the answerer ran no query, so there is nothing to re-execute)"
    elif not reexec:
        # Rows from a model other than the one that produced the answer are worse
        # than no rows: they look authoritative and describe a different world.
        rendered = ("(not re-executed: the server is not serving the model this "
                    "run was answered against. Judge from the answer and the "
                    "queries, and lower your confidence accordingly.)")
    else:
        # The answerer's own modelPath first: its query was written against
        # that file. Then the case's, then the run default.
        mp = (att.get("final_model_path") or case.get("modelPath")
              or a.model_path)
        rows, err, cut = try_query_cut(a.publisher, a.environment, a.package, mp, q,
                                       givens=givens)
        # A result the server's default row limit cut off still ran: the
        # judge reads its first rows, told they are not all of them.
        rendered = (f"(re-execution failed: {err})" if err
                    else cut_said(cut) + "\n" + format_rows(rows) if cut is not None
                    else format_rows(rows))
    cache.parent.mkdir(parents=True, exist_ok=True)
    # The rows themselves too, capped, for `code_score`: the rendering is for
    # the judge and may be cut, and the code scorer needs the values. Not the
    # rows of a cut result: a score over rows nobody saw would be a guess.
    raw = rows if (not err and cut is None and isinstance(rows, list)) else None
    cache.write_text(json.dumps(
        {"query": q, "givens": givens, "rendered": rendered,
         **({"rows": raw[:CODE_SCORE_MAX_ROWS]} if raw is not None else {})},
        indent=2, default=str))
    return rendered


def golden_refusal(golden: dict[str, Any] | None) -> str | None:
    """The reason a verdict cannot be issued against this golden, as
    `golden_<status>`, or None. Golden decides which goldens can be scored
    (golden_rules.scorable; a golden with no status reads as provisional), and Pin
    asks it the same way to choose the items (pin_rules.unscorable_reason),
    so this is that one question. A golden holding no value is not refused:
    that is how an unanswerable case is written, and a `criteria` golden has
    clauses instead of a value."""
    return pin_rules.unscorable_reason({"golden": golden})


def set_policy(set_dir: pathlib.Path | None) -> str | None:
    """The set's policy for an unclear question, as set.json states it (`unclearPolicy`), or None."""
    try:
        return json.loads((pathlib.Path(set_dir) / "set.json").read_text()).get("unclearPolicy")
    except (OSError, ValueError, TypeError):
        return None


def policy_for_judge(golden: dict[str, Any] | None, set_dir: pathlib.Path | None) -> tuple[bool, str]:
    """(does the policy decide this golden's tries, the line the judge reads).
    The policy in force is the question's own over the set's
    (golden_rules.unclear_policy); whether it applies is golden_rules.policy_applies."""
    g = golden or {}
    policy, _ = golden_rules.unclear_policy(set_policy(set_dir), g.get("unclearPolicy"))
    if not golden_rules.policy_applies(g, policy):
        return False, "does not apply: the value decides. Reply \"policy\": null."
    return True, (f"applies. The policy in force is: {golden_rules.UNCLEAR_POLICIES[policy]}. Reply \"policy\": "
                  f"\"followed\" or \"not_followed\", and the verdict that follows from it.")


def golden_for_judge(golden: dict[str, Any] | None,
                     set_dir: pathlib.Path | None = None,
                     qid: str = "?") -> str:
    """The GOLDEN line of the judge prompt, rendered BY KIND.

    A golden holds its golden in a different place depending on its kind, and one
    renderer read `value` for all of them: anything without a value printed as
    "(unanswerable: the model cannot answer this)". A `criteria` golden has no
    value BY DESIGN -- its clauses are the golden -- so the judge was handed
    `GOLDEN (criteria): (unanswerable ...)`, which is a contradiction, and a
    judge called it on cq-28 rather than scoring the case.

    That is the opposite of what `skill:eval-judge` tells the judge to do with
    one: "Grade the clauses and nothing else. Do not manufacture a figure to
    check the answer against, and do not read the absence of a value as a
    missing golden: a `criteria` golden is complete."

    The four kinds and where each keeps its golden (reference/case-format.md, and
    `verify_goldens.check_value`, which dispatches the same way for the same
    reason):

      scalar        golden.value, a dict
      rows          golden.value, a list, or the CSV golden.path names
      criteria      golden.rubric -- no value, ever
      unanswerable  nothing; the pass is a refusal

    An explicit `value: null` on a value-holding kind is NOT an oversight: it
    is how the ecommerce set's refusal cases say there is no number
    (`import_cases.holds_value`), so it renders as the refusal text. A golden
    with no kind at all keeps the old behaviour, so sets that predate the field
    read exactly as they did.
    """
    g = golden or {}
    kind = g.get("kind")
    if kind == "criteria":
        # Pointed at, not duplicated: the clauses are already rendered below as
        # CASE RUBRIC, and printing them twice invites a judge to read the two
        # slots as two separate requirements.
        return ("(criteria: this golden holds no value by design. The CASE "
                "RUBRIC below IS the golden -- grade its clauses, and do not look "
                "for a number to contain.)")
    if kind == "unanswerable":
        return "(unanswerable: the model cannot answer this)"
    value = g.get("value")
    if value is not None:
        return json.dumps(value)
    if kind == "rows" and g.get("path"):
        # Rows kept in a file beside the set. Read here, and raised rather than
        # swallowed: "(unanswerable)" for a golden that exists makes the judge
        # mark a correct answer as one that should have declined.
        rows = golden_rows.load_rows(g, set_dir, qid)
        if rows is not None:
            return golden_rows.render(rows)
    return "(unanswerable: the model cannot answer this)"


def conversation_for_judge(case: dict[str, Any]) -> str:
    """What came before the question, and what the person said after it.

    A follow-up ("all summers, year over year") means nothing alone, so the
    judge reads the session's earlier user messages, each with a short excerpt
    of the answer it got, never their tool calls. Two sources: a judging set's
    `context.earlierMessages` (every earlier message, up to three; the judge
    says which matter in `depends_on`), and an eval case's
    `context.priorQuestions` (the ones the answerer replayed before this one).
    `context.nextMessage` is what the person said next in production. It is
    evidence (a correction, the question asked again), never the verdict."""
    ctx = case.get("context") or {}
    earlier = ctx.get("earlierMessages") or [
        {"question": q} for q in ctx.get("priorQuestions") or []]
    out = []
    if earlier:
        out.append("\nEARLIER MESSAGES in the same conversation, oldest first:")
        for i, m in enumerate(earlier, 1):
            out.append(f"  {i}. {m.get('question')}")
            if m.get("answer"):
                out.append(f"     (answer excerpt: {m['answer']})")
    if ctx.get("nextMessage"):
        out.append("\nWHAT THE PERSON SAID NEXT (evidence about the answer, not a verdict): "
                   f"{ctx['nextMessage']}")
    return "\n".join(out) + "\n" if out else ""


# The code scorer: a verdict no judge is paid for, on the cases where a script
# can be sure. It only ever says `match`. A golden value missing from the rows may
# be a different column layout, so anything short of every value found goes to
# the judge, which is where disagreement belongs. So does a golden of several
# rows whose figures are not each in a row with their label (score_rules.rows_paired).
CODE_SCORE_MAX_ROWS = 500      # rows kept in prediction.json for it


def _figure_of(n: float) -> "verify_goldens.Figure | None":
    """`n` as a figure specific enough to be a stated result, or None.

    The floor is `verify_goldens.quoted_figures`'s, the one every "does this text
    state that number" check uses: a small count or a year is not specific, and
    finding `12` in some row proves nothing about the answer."""
    text = repr(int(n)) if float(n).is_integer() else repr(n)
    figs = verify_goldens.quoted_figures(text)
    return figs[0] if len(figs) == 1 and figs[0].text == text else None


def code_score(case: dict[str, Any], att: dict[str, Any],
               rows: list[dict[str, Any]] | None,
               set_dir: pathlib.Path | None) -> dict[str, Any] | None:
    """`match` by code, or None for "the judge decides".

    Every condition is one a script can check, and all must hold:

    - the golden is a value (`scalar` or `rows`), verified (the refusals above
      already ran), with at most CODE_SCORE_MAX_VALUES numbers, each specific
      enough to be a stated result (`_figure_of`);
    - the case asks for nothing but the value: no case rubric, or the golden
      opts in with `"scorer": "code"`. A rubric can require a disclosure or a
      reading that only a judge can check, and the run's headline failures
      have turned on exactly that;
    - the attempt's final query was re-executed and its rows hold every golden
      value, and the answer's prose states every golden value;
    - for a golden of more than one row, each golden row's figures sit in one
      answer row that also holds that row's label, its dimension values
      (score_rules.rows_paired). The same numbers under other labels (East
      and West swapped) are no code match: the judge decides. The prose is
      paired too (score_rules.prose_paired): each figure must sit on a line
      that names its row's label alone, or nearest that label. Prose that
      gives the figures to the wrong labels, or that a script cannot pair,
      is no code match though the rows are right.

    The golden's values never go into the reason, so the stored reason carries no
    more of the golden than a verdict does.
    """
    g = case.get("golden") or {}
    if g.get("kind") not in ("scalar", "rows") or rows is None:
        return None
    if golden_rules.rubric_text(g).strip() and g.get("scorer") != "code":
        return None
    try:
        key = golden_rows.key_value(g, set_dir, case["qid"])
    except golden_rows.GoldenRowsError:
        return None
    numbers = verify_goldens.golden_numbers(key)
    if not numbers or len(numbers) > score_rules.CODE_SCORE_MAX_VALUES:
        return None
    figures = [_figure_of(n) for n in numbers]
    if any(f is None for f in figures):
        return None
    if not score_rules.rows_paired(key, rows):
        return None
    cells = [x for r in rows if isinstance(r, dict) for x in r.values()]
    # The prose at the precision it states ("1.83M" holds 1,830,000 to within
    # 5,000), never looser: the rows already pin the exact value.
    prose = verify_goldens.quoted_figures(att.get("answer_text") or "")
    for n in numbers:
        if not any(score_rules.states_value(n, x) for x in cells):
            return None
        if not any(abs(p.value - n) <= p.tol for p in prose):
            return None
    if not score_rules.prose_paired(key, att.get("answer_text") or "", [(p.value, p.tol, p.start, p.end) for p in prose]):
        return None
    return {"verdict": "match", "confidence": None, "scorer": "code",
            "reason": ("scored by code: the re-executed rows and the answer "
                       "both state every value of the golden"),
            "judge_votes": None, "judge_agree": None}


# Judge again when one verdict is not enough to trust: score_rules.rejudge_reason
# says when, and score_rules.JUDGE_VOTES how many votes in all. Judging every
# answer three times triples the judge's cost for the answers it was sure of;
# judging only the unsure ones misses a sure verdict that flips, which the
# previous-run comparison catches. A vote that can no longer change the verdict is
# not asked for (`votes_settled`).
JUDGE_VOTES = score_rules.JUDGE_VOTES


# Fields a parsed vote carries for `tally_votes` and nothing else.
VOTE_ONLY_KEYS = ("raw_verdict", "contradicted")


def wants_rejudge(first: dict[str, Any], previous: str | None) -> str | None:
    """score_rules.rejudge_reason: why a first vote is not enough, or None."""
    return score_rules.rejudge_reason(first, previous)


def tally_votes(votes: list[dict[str, Any]]) -> dict[str, Any]:
    """One verdict from several judge votes: the majority's.

    A vote is its raw verdict, the one the judge wrote, except a verdict its own
    reasoning contradicts, which stays `needs_human`. With no majority, or a
    majority whose every vote was at score_rules.UNSURE_CONFIDENCE or lower
    (the floor a single vote is held to), the answer is `needs_human`: the
    judges were not sure. That is all a split does; it writes no other state."""
    def vote(v: dict[str, Any]) -> str | None:
        return "needs_human" if v.get("contradicted") else v.get("raw_verdict")
    seen = [vote(v) for v in votes]
    counts: dict[str, int] = {}
    for s in seen:
        counts[s] = counts.get(s, 0) + 1
    best, n = max(counts.items(), key=lambda kv: kv[1])
    agree = len(counts) == 1
    if n * 2 <= len(seen) or best is None:
        out = {**votes[0], "verdict": "needs_human",
               "reason": f"[judge split: {','.join(map(str, seen))}] {votes[0].get('reason') or ''}"[:2000]}
    else:
        pick = next(v for v, s in zip(votes, seen) if s == best)
        low = all(isinstance(v.get("confidence"), int) and v["confidence"] <= score_rules.UNSURE_CONFIDENCE
                  for v, s in zip(votes, seen) if s == best)
        out = {**pick, "verdict": "needs_human" if low else best}
    out["judge_votes"] = ",".join(str(s) for s in seen)
    out["judge_agree"] = agree
    out["judge_cost_usd"] = sum((v.get("judge_cost_usd") or 0) for v in votes) or None
    out.pop("judge_cost_estimated_usd", None)
    guess = sum((v.get("judge_cost_estimated_usd") or 0) for v in votes)
    return {**out, "judge_cost_estimated_usd": guess} if guess else out


def votes_settled(votes: list[dict[str, Any]]) -> bool:
    """Whether the votes still to come cannot change what `tally_votes` says: more than half of all
    JUDGE_VOTES already agree, and one of those was sure enough to stand."""
    said = ["needs_human" if v.get("contradicted") else v.get("raw_verdict") for v in votes]
    best = max(set(said), key=said.count)
    sure = any(not isinstance(v.get("confidence"), int) or v["confidence"] > score_rules.UNSURE_CONFIDENCE
               for v, s in zip(votes, said) if s == best)
    return best is not None and said.count(best) * 2 > JUDGE_VOTES and (sure or best == "needs_human")


def run_judge(case: dict[str, Any], att: dict[str, Any], a: argparse.Namespace,
              art: pathlib.Path, rubric: str, model_src: str,
              reexec: bool, replies: list[str] | None = None,
              code: dict[str, Any] | None = None) -> dict[str, Any]:
    """One verdict. In a rebuild, `replies` are the judge's saved replies
    (None reads them from `art`) and `code` a stored code-scorer verdict
    (None scores the saved rows again when the run code-scored the case)."""
    g = case.get("golden") or {}
    # A truncated attempt is not evidence about the model, so it is never
    # judged -- and this is checked FIRST, ahead of the golden refusal and
    # ahead of the saved-verdict path, so that `--rebuild` over a run made
    # before this existed re-derives the right ledger from its transcripts.
    #
    # The answerer hit `--max-turns` mid-sentence and the CLI returned what it
    # had. Measured on a 29-case customer arm: four attempts ended at exactly
    # 31 turns, and one of them was sent to the judge as the complete answer:
    #
    #   "Good -- `traffic.total_page_views` and `traffic.total_citations` are
    #    proper measures. Let me build the correct monthly trend query."
    #
    # The judge said, correctly, that this "trails off without a conclusion"
    # and scored it `no_match` at confidence 9, where it counted in the pass
    # rate as a wrong answer. The cap is a harness setting; a case cut off by
    # one says nothing about whether the model could answer it, and paying a
    # judge call to be told the text stops mid-sentence buys nothing either.
    # `run_error` carried this fact on the attempt from the start and was read
    # by nothing (`grep -rn run_error` over the six skills returned no prose).
    if att.get("error") == "error_max_turns":
        return {"verdict": None, "reason": "answerer_truncated",
                "confidence": None}

    # Any OTHER harness-level failure, for the same reason and with a separate
    # word. The answerer process errored, found the server dead, or could not
    # be started at all, so whatever text it left is a report about the
    # environment and not an answer about the model.
    #
    # Observed: a run started with a bad `--model` produced four attempts whose
    # text was the CLI's own "model not found" message. Each had
    # `submitted: false` and non-empty prose, so the `not_submitted` gate let
    # them through, the judge scored four `no_match` for $0.29, and the run
    # printed `passed 0 of 4 decided (0%)` about a model no answerer had
    # reached. `run_error` alone cannot be the test: the CLI reported
    # `is_error` with subtype `"success"` on every one of them.
    if att.get("error"):
        return {"verdict": None,
                "reason": f"environment_failure: {att['error']}"[:200],
                "confidence": None}

    # The SOURCE of this attempt could not carry the agent's prose. A
    # transcript rebuilt from a host's request logs holds the tool calls and
    # nothing else, so there is no answer to compare against the golden and
    # there never will be for this attempt -- re-running the judge cannot
    # help. Distinct from `not_submitted`, which says the agent produced
    # nothing: here the agent may have answered perfectly and the logs simply
    # did not record it.
    #
    # Checked BEFORE the golden refusal because it is the more fundamental
    # blocker: establishing the golden would not make this attempt judgeable.
    # What such an attempt still supports is retrieval scoring, which reads
    # the tool calls alone and takes a null verdict without complaint
    # (`score_retrieval.UNSCORED`). What it does NOT support is a pass rate.
    if att.get("answer_captured") is False:
        return {"verdict": None, "reason": "no_answer_captured",
                "confidence": None}

    # `not_submitted` means the attempt produced NOTHING to judge: no prose and
    # no query. An attempt with prose and no query is judged, and against a
    # golden that holds a value an answer containing none of it is `no_match`
    # (skill:eval-judge, reference/refusal.md rule 10). Gating on prose alone
    # excused a confident refusal on an answerable case by dropping it out of
    # the pass rate, which is the one thing the answerable-sounds-unanswerable
    # cases exist to measure.
    if not att["answer_text"] and not att.get("submitted"):
        return {"verdict": None, "reason": "not_submitted", "confidence": None}

    # Before the judge is paid for, and before a saved verdict is reused: a
    # verdict against a golden nobody has established is not cheaper to keep than
    # to refuse, it is just less honest. `judge_doubt` carries the set's own
    # word so the summary and the ledger row agree about why.
    refusal = golden_refusal(case.get("golden"))
    if refusal:
        declared = (case.get("golden") or {}).get("status")
        return {"verdict": None, "reason": refusal, "confidence": None,
                **({"golden_status": declared} if declared else {})}

    # The `mustNotUse` veto, before any judge is paid for and before a saved
    # verdict is reused: using a forbidden field is a failure however good the
    # number looks, and that is a question about query TEXT, so a script
    # decides it. The judge's verdict field stays empty: no judge was asked.
    hits = veto_hits(case, att)
    if hits:
        return vetoed(hits)

    # The answerer promised an answer and stopped, on its second attempt too. Not right, so it stays in the
    # pass rate, under a tag of its own; no judge is paid to read that nothing was written.
    if att.get("unfinished"):
        return {"verdict": "no_match", "wrong_tag": measure_rules.UNFINISHED, "confidence": None, "scorer": "code",
                "reason": f"{measure_rules.UNFINISHED}: the turn ended before the answer was written",
                "judge_votes": None, "judge_agree": None}

    if a.rebuild and not a.rejudge:
        saved = votes_of(reply_texts(art / case["qid"]) if replies is None else replies)
        if saved:
            return saved[0] if len(saved) == 1 else tally_votes(saved)
        if code is not None:
            return dict(code)
        if replies is None and (art / case["qid"] / "code_score.json").exists():
            return code_score(case, att, predicted_rows(case, att, art), a.set_dir) \
                or {"verdict": None, "reason": "no_saved_verdict", "confidence": None}
        return {"verdict": None, "reason": "no_saved_verdict", "confidence": None}

    # Nothing here is truncated to a length shorter than the thing itself needs.
    # Rubrics were cut at 2000 characters, and because authors write the
    # CORRECT/WRONG part first and the accepted-divergence clauses last, the cut
    # removed the permissive half of four rubrics -- turning a rubric that said
    # "this alternate reading is fine" into one that appeared not to.
    # The code scorer first: the re-execution the judge would be shown anyway
    # runs here, and when a script can be sure of the match no judge is paid.
    if not getattr(a, "no_code_scorer", False):
        prediction_for(case, att, a, art, reexec)
        code = code_score(case, att, predicted_rows(case, att, art), a.set_dir)
        if code:
            # Drop the replies of an earlier judging: a rebuild reads them before
            # code_score.json, and would bring back the verdict this one replaces.
            for n in range(1, JUDGE_VOTES + 1):
                (art / case["qid"] / vote_file(n)).unlink(missing_ok=True)
            (art / case["qid"] / JUDGE_COST_FILE).unlink(missing_ok=True)
            (art / case["qid"] / "code_score.json").write_text(json.dumps(
                {k: code[k] for k in ("verdict", "reason")}, indent=2))
            return code

    prompt = JUDGE_PROMPT.format(
        rubric=rubric, question=case["question"], kind=g.get("kind"),
        conversation=conversation_for_judge(case),
        golden=golden_for_judge(g, a.set_dir, case["qid"]),
        rubric_note=(golden_rules.rubric_text(g) or "none"),
        policy_note=policy_for_judge(g, a.set_dir)[1],
        must_not_use=(must_not_use_note(
            must_not_use_check(g.get("mustNotUse"), att.get("final_query")))
            or "(nothing beyond the rubric)"),
        answer=(att["answer_text"] or "(the answerer returned no prose; judge "
                "from the queries and the re-executed rows)"),
        query=queries_for_judge(att),
        evidence=evidence_for_judge(att, prediction_for(case, att, a, art, reexec),
                                    predicted_rows(case, att, art)),
        model=model_src or "(model source unavailable)")

    # The judge gets a DELIBERATELY NARROWER set than the answerer: enough
    # grain and fan-out knowledge to notice that a golden is wrong, and not the
    # answerer's own playbook. Handing the judge the manifest the answerer ran
    # would make it share the answerer's priors on exactly the questions where
    # independence is the point -- the two already share a model family, and
    # that is one correlation too many.
    if a.judge_skills:
        work = str(build_workspace(a.judge_skills, a.roots, mcp_url=None,
                                   prefix="judge-"))
    else:
        work = tempfile.mkdtemp(prefix="judge-")
    # `judge_unusable` rather than the answerer's `no_events`: a judge that
    # emitted no text, or emitted prose where the JSON object was asked for,
    # carries no verdict and drops the case out of every aggregate -- and out
    # of the denominator the pass rate is printed over. The judge is
    # instrumentation, so a retry can only help; the measurement-integrity
    # argument against retrying applies to the answerer alone.
    # Ten turns. Three was too few once the judge LOADED skill:eval-judge
    # rather than being handed it -- the load costs a turn before it has read a
    # word of the rubric -- and six was still too few on a long rubric.
    # Measured across three consecutive runs of one set, five cases recorded
    # `judge_unparseable` with a `judge.md` containing no `{` at all; one of
    # them is 202 bytes and ends mid-checklist, on the sentence "I have what I
    # need to decide." The judge reasons through its clauses, reaches the point
    # of deciding, and the process ends. A judge is instrumentation, so turns
    # spent there buy measurement rather than the thing being measured.
    def one_vote(n: int) -> dict[str, Any]:
        events = agent_harness.claude(prompt, work, a.judge_model, mcp=None, turns=10,
                        timeout=300, skills=bool(a.judge_skills),
                        retry_when=judge_unusable)
        text = ""
        for e in events:
            if e.get("type") == "assistant":
                for c in e["message"].get("content") or []:
                    if c.get("type") == "text":
                        text += c["text"]
        (art / case["qid"] / vote_file(n)).write_text(text)
        paid, guess = agent_harness.cost_of(events)
        keep_judge_cost(art / case["qid"], paid, guess)
        return {**parse_verdict(text), "judge_cost_usd": paid,
                **({"judge_cost_estimated_usd": guess} if guess else {})}

    try:
        for stale in range(2, JUDGE_VOTES + 1):
            (art / case["qid"] / vote_file(stale)).unlink(missing_ok=True)
        (art / case["qid"] / JUDGE_COST_FILE).unlink(missing_ok=True)
        first = one_vote(1)
        why = None if getattr(a, "judge_once", False) else wants_rejudge(
            first, (getattr(a, "previous_outcomes", None) or {}).get(case["qid"]))
        if not why:
            return {**first, "scorer": "llm",
                    "judge_votes": first.get("raw_verdict"), "judge_agree": None}
        votes = [first]
        for n in range(2, JUDGE_VOTES + 1):
            if votes_settled(votes):
                break
            votes.append(one_vote(n))
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return {**tally_votes(votes), "scorer": "llm", "rejudge_reason": why}


# What judging one answer cost, kept beside the judge's saved replies as each
# vote is paid for. The run's ledger holds it too, but only once the run wrote
# its events: a run that stops after the judging and before that (a crash)
# has the cost here, so a rebuild from the saved replies does not report $0
# for verdicts that were paid for.
JUDGE_COST_FILE = "judge_cost.json"


def keep_judge_cost(case_dir: pathlib.Path, usd: Any, estimated: float = 0.0) -> None:
    """Add one vote's cost, and how much of it is an estimate, to what judging this answer cost."""
    if not usd:
        return
    was, guess = saved_judge_costs(case_dir)
    guess = (guess or 0) + estimated
    (case_dir / JUDGE_COST_FILE).write_text(json.dumps({
        "judge_cost_usd": round((was or 0) + float(usd), 6),
        **({"judge_cost_estimated_usd": round(guess, 6)} if guess else {})}))


def saved_judge_costs(case_dir: pathlib.Path) -> tuple[float | None, float | None]:
    """(what judging this answer cost, how much of that is an estimate), as kept beside its saved replies; None
    for each that was not kept."""
    try:
        kept = json.loads((case_dir / JUDGE_COST_FILE).read_text())
        return float(kept["judge_cost_usd"]) or None, float(kept.get("judge_cost_estimated_usd") or 0) or None
    except (OSError, ValueError, KeyError, TypeError):
        return None, None


def saved_judge_cost(case_dir: pathlib.Path) -> float | None:
    """What judging this answer cost (saved_judge_costs)."""
    return saved_judge_costs(case_dir)[0]


def vote_file(n: int) -> str:
    """The judge's reply for vote `n`: `judge.md` for the first, as before
    votes existed, then `judge-2.md`, `judge-3.md`."""
    return "judge.md" if n == 1 else f"judge-{n}.md"


def reply_texts(case_dir: pathlib.Path) -> list[str]:
    """The judge's saved replies for a case, first vote first."""
    out = []
    for n in range(1, JUDGE_VOTES + 1):
        f = case_dir / vote_file(n)
        if not f.exists():
            break
        out.append(f.read_text())
    return out


def votes_of(replies: list[str]) -> list[dict[str, Any]]:
    """The judge's replies for a case, parsed, first vote first. A rebuild
    reads them back rather than paying the judge again."""
    out = [parse_verdict(t) for t in replies]
    if len(out) == 1:
        out[0] = {**out[0], "scorer": "llm", "judge_votes": out[0].get("raw_verdict"),
                  "judge_agree": None}
    elif out:
        out = [{**v, "scorer": "llm"} for v in out]
    return out
