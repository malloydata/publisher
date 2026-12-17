"""Score, search instrument: a Measurement and Golden's Routes in, a Scorecard out. Stdlib only.

The only box that reads goldens. It reads the one measure of search
(score_rules, "the search outcome") off each try the Measurement holds: the
calls that try's answerer made, sent again as they were, against the
question's routes for this model version (Golden's Routes value,
golden_routes.py). The answer run's Score reads the same measure off the
calls its own agent made (`reading`, which both call), so the two cannot
disagree about what a search number means. The case's own `expectedEntities`
are not read.

Per try a verdict keeps how the try got its fields (its search outcome), the source
that held everything and its rank among the sources the call returned, the
fields still missing, and how the searches were ranked (`tries`).

STATUS of an item, best first (STATUSES), is the WORST search outcome of any of
its tries (score_rules.question_search_outcome): a question has a search outcome
when every stored try did at least that well.

  first_search   every try's first search put every field of one route on
                 one source.
  later_search   a try needed a second search, or its searches together.
  listing        a try got a field only by listing a source.
  never          a try never got every field of any route on one source.
  no_route       the question has no field to search for on this model
                 version (its routes name a definition the model lacks).
  undecided      Score cannot judge it: a request failed, the item has no
                 search to send, there are no routes for this model version
                 (the golden agent writes them; Score never guesses), or a
                 field came back only on a source where the route's query
                 could not be checked. Never a pass, never a miss, and never
                 left out of a total.

An item's `score` is the mean score of its tries' search outcomes, 1 for the
first search to 0 for never (score_rules.search_outcome_score): Compare ranks two items
on the same status by it, so a question whose worse try stayed where it was
and whose better try got worse still got worse.

THE SCORER (`scorer`) names the rule and that the needs are the routes'.

Totals: `items` (every item, undecided included), the count and share of
each status, `search_outcome_score` (the mean score of the judged items), and per try the
headline's numbers over the working questions and over every question
(`tries`, score_rules.search_counts), with how the searches were ranked.
"""
from __future__ import annotations

import pathlib
from typing import Any, Iterable

from boxes import measure_rules, score_rules, values

import ledger  # noqa: E402
import search_rows  # noqa: E402

INSTRUMENT = "search"
STATUSES = list(score_rules.SEARCH_STATUSES)
UNDECIDED = score_rules.SEARCH_UNDECIDED
STATUS_RULE = ("per try, how it got the fields of one route on one source: first_search, later_search, listing or "
               "never; no_route: the model lacks a definition the question rests on. An item has the worst "
               "search outcome of its tries")
# How many of the first fields a search returned a verdict keeps beside the search that failed.
FIRST_HITS = 3


def scorer() -> values.Scorer:
    """The search check's Scorer: its status rule, and that it reads the routes."""
    return values.Scorer(instrument=INSTRUMENT, settings={"status_rule": STATUS_RULE, "needs": "routes"})


def goldens(set_dir: pathlib.Path, workload_id: str) -> values.Golden:
    """The set's questions, by qid: Score reads each one's routes, not a golden field."""
    return values.Golden(workload_id=workload_id, items=[{"qid": c.get("qid")} for c in ledger.read_cases(set_dir)])


def calls_of(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One try's get_context calls as the measure reads them, in the order
    they were made: how each asked (search_rows.mode), what it returned in
    order, how the server ranked it, and whether its response was recorded.
    A call that errored returned nothing and is left out."""
    return [{"mode": search_rows.mode(e), "ids": list(((e.get("rankedSummary") or {}).get("entityIds")) or []),
             # The joins each source's card listed (measure_rules.card_joins).
             "joins": measure_rules.card_joins(e),
             "retrieval_mode": e.get("retrieval_mode"), "unmeasured": search_rows.unmeasured(e),
             # Who picked the fields of the answer, as the call says it (measure_rules.call_picked).
             "picked": measure_rules.call_picked(e),
             # `search` when its sources came back in search's order (measure_rules.ordered_by_search).
             "ranking": e.get("ranking"),
             "searched": "; ".join(e.get("targets") or []) or search_words(e), "scopes": e.get("scopes") or [],
             # Its place among the try's tool calls, the `seq` of its `tool_call` row.
             "seq": n,
             # The field names the descriptions that came back spell out (the response's docTokens).
             "docs": list(((e.get("rankedSummary") or {}).get("docTokens")) or [])}
            for n, e in enumerate(events, 1) if e.get("tool") == "get_context" and not e.get("error")]


def search_words(e: dict[str, Any]) -> str:
    """What a call asked for, in a few words: its targets, or the source it listed."""
    ts = search_rows.targets_of(e)
    if ts:
        return "; ".join(f"{t.get('target_type')}" + (f": {t['search_text']}" if t.get("search_text") else "")
                         for t in ts)
    src = next((x.get("source") for x in e.get("scopes") or [] if isinstance(x, dict) and x.get("source")), None)
    return f"a listing of {src}" if src else "a listing"


def reading(events: list[dict[str, Any]], routes: dict[str, Any] | None,
            guides: Iterable[str] = (), joins: dict[str, dict[str, str]] | None = None) -> dict[str, Any]:
    """ONE try's search reading, for the search check and the answer run
    alike: score_rules.search_outcome over the try's calls, with the words of
    the first search, and, when a later search or a listing was needed, the
    search that fell short just before it and the first fields it returned.
    `guides` are the field names of the guides an answerer fetched
    (measure_answer.guide_tokens): a field no call returned may be named there.
    `joins` is what the model version says each join reads (score_rules.joins_of)."""
    calls = calls_of(events)
    got = score_rules.search_outcome(calls, routes, joins)
    ranked = [(k, c) for k, c in enumerate(calls) if c["mode"] == score_rules.RANKED_CALL]
    docs = {d for c in calls for d in c["docs"]} | set(guides)
    out = {**got, "first_search": ranked[0][1]["searched"] if ranked else "", "fell_short": None,
           "hazards": hazards(got.get("first_missing") or [], calls, routes),
           # The missing fields a description that came back names, or a guide the answerer fetched: no
           # search or listing returned the field itself, and an agent that read its name could still use
           # it. A joined field is named by its whole path or by its last part.
           "named": [n for n in got.get("missing") or []
                     if {score_rules.split_id(n)[2], score_rules.split_id(n)[2].split(".")[-1]} & docs]}
    if got["search_outcome"] in ("later_search", "listing", "never") and ranked:
        # The last ranked call before the call that completed the route (for `never`, the last one made).
        before = [c for k, c in ranked if got["call"] is None or k < got["call"]] or [ranked[0][1]]
        last = before[-1]
        out["fell_short"] = {"searched": last["searched"],
                             "returned": [x for x in last["ids"] if not x.startswith("source:")][:FIRST_HITS],
                             "scope": next((x.get("source") for x in last["scopes"] if isinstance(x, dict)
                                            and x.get("source")), "") or "the package"}
    return out


def hazards(lacked: list[str], calls: list[dict[str, Any]], routes: dict[str, Any] | None) -> dict[str, str]:
    """Each field the first search lacked that came back on a HAZARD instead:
    a published source built on the route's source where the route's own
    query gives another value (a route with the origin `copy` whose state is
    `differs`, golden_rules). need -> the entity id that came back there. The
    same fields give another answer on that source, so an agent that takes
    them is wrong."""
    from boxes import golden_rules
    bad = [r for r in (routes or {}).get("routes") or []
           if golden_rules.origin_of(r) == "copy" and r.get("state") == "differs"]
    got = [x for c in calls for x in c["ids"]]
    out = {}
    for need in lacked:
        kind, src, name = score_rules.split_id(need)
        for r in bad:
            hit = next((x for x in got if r.get("from") == src
                        and score_rules.same_field(f"{kind}:{r.get('source')}:{name}", x)), None)
            if hit:
                out[need] = hit
                break
    return out


def need_rows_of(events: list[dict[str, Any]], got: dict[str, Any],
                 joins: dict[str, dict[str, str]] | None = None) -> list[dict[str, Any]]:
    """Each need of the route a try's reading names, as a `search_need` row: whether any call delivered
    it, which kind of call did first, and which card held it (score_rules.need_delivery)."""
    asked = {str(t.get("target_type") or "").lower() for e in events for t in search_rows.targets_of(e)}
    out = []
    for d in score_rules.need_delivery(calls_of(events), got.get("needs") or [], joins):
        kind = score_rules.split_id(d["need"])[0]
        missing = d["delivery"] == "no_call"
        out.append({"need": d["need"], "kind": kind, "found": not missing,
                    "delivery": "missing" if missing else d["delivery"], "found_on": d["found_on"],
                    "miss_reason": "never_asked" if missing and kind not in asked and kind != "field" else "",
                    "unmeasured": False})
    return out


def undecided(qid: str, why: str, error: str | None = None) -> dict[str, Any]:
    return {"qid": qid, "status": UNDECIDED, "score": None, "why": why, "error": error, "tries": [],
            "needs": 0, "missed": 0, "missed_needs": [], "need_rows": [], "route": None, "source": "",
            "rank": None, "ranked_by": "", "picked_by": "", "unpicked": 0}


def verdict(item: dict[str, Any], key: dict[str, Any] | None, routes: dict[str, Any] | None,
            mode: str = "", joins: dict[str, dict[str, str]] | None = None) -> dict[str, Any]:
    """`mode` is the Measurement's search mode: under one whose server picks the fields, a try an answer
    was served unpicked for is not judged (measure_rules.unpicked). `joins` is what the model version
    says each join reads (score_rules.joins_of)."""
    from boxes import measure_rules, measure_search
    qid = item["qid"]
    if measure_rules.skipped(item):
        return undecided(qid, "the question has no search targets")
    if item.get("error"):
        return undecided(qid, "the request failed", item["error"])
    if key is None:
        return undecided(qid, "no golden for this item")
    tries = [{"run": t.get("run") or "", **reading(t.get("calls") or [], routes, joins=joins),
              "events": t.get("calls") or [], **dict(zip(("try", "repeat"), measure_search.try_of(t, n)))}
             for n, t in enumerate(measure_search.tries(item))]
    for t in tries:
        if measure_rules.unpicked(mode, t.get("picked_by")):
            # One try measured another way: what its top hits returned says nothing of the mode the run
            # is measured under. It keeps what it read (`read_as`) and is not judged.
            t.update(unpicked=True, read_as=t["search_outcome"], search_outcome=UNDECIDED,
                     note=score_rules.UNPICKED_NOTE,
                     # Nothing it missed is read as a miss: no need row, no finding, comes of it.
                     needs=[], missing=[], first_missing=[], by_listing=[], by_join=[], route=None, source="",
                     rank=None,
                     fell_short=None)
    stood = stood_on(tries)
    status = score_rules.question_search_outcome([t["search_outcome"] for t in tries])
    # The try that decides the status: the first with the worst search outcome (for an item not judged, the first not judged).
    worst = next((t for t in tries if t["search_outcome"] == status), tries[0] if tries else None)
    if worst is None:
        return undecided(qid, "the question has no search targets")
    words = score_rules.SEARCH_OUTCOME_WORDS[status]
    if status == UNDECIDED:
        why = worst["note"] or words["words"]
    elif status == score_rules.NO_ROUTE:
        why = worst["note"]
    else:
        said = {"first_search": f"on {worst['source']}, source {worst['rank']} of those returned",
                "later_search": f"the first search did not put {', '.join(worst['first_missing'])} on {worst['source']}",
                "listing": f"only a listing returned {', '.join(worst['by_listing'])} on {worst['source']}",
                "never": f"no call returned {', '.join(worst['missing'])} on {worst['source']}"}[status]
        why = f"{words['label']}: {said}" + (f" (try {worst['run']})" if len(tries) > 1 and status != "first_search"
                                           else "")
        if worst.get("by_join"):
            # Which way: these fields were on the own card of a source the route joins (score_rules.found_on).
            why += ("; with " + ", ".join(score_rules.split_id(n)[2] for n in worst["by_join"])
                    + " on the card of a source it joins")
    rows = need_rows_of(worst["events"], worst, joins)
    said_by = {t["ranked_by"] for t in tries} - {""}
    picks = {t.get("picked_by") or "" for t in tries} - {""}
    unsteady = unsteady_tries(tries)
    return {"qid": qid, "status": status,
            # The mean over its stored tries of each one's worst repeat: with one repeat, of its tries.
            "score": score_rules.search_outcome_score([t["search_outcome"] for t in stood]),
            # Each stored try whose repeats did not all read the same (unsteady_tries): none when steady.
            **({"unsteady": unsteady} if unsteady else {}),
            "why": why, "error": None,
            # Each try's reading (score_rules.search_outcome), without the events it was read from.
            "tries": [{k: v for k, v in t.items() if k != "events"} for t in tries],
            "needs": len(worst["needs"]), "missed": len(worst["missing"]), "missed_needs": list(worst["missing"]),
            "need_rows": rows, "route": worst["route"], "source": worst["source"], "rank": worst["rank"],
            "ranked_by": "" if not said_by else said_by.pop() if len(said_by) == 1 else "mixed",
            # Who picked the fields of its tries' answers (score_rules.picked_by): `degraded` when they differ.
            "picked_by": "" if not picks else picks.pop() if len(picks) == 1 else "degraded",
            # How many of its tries were served unpicked: Compare sets such a question aside.
            "unpicked": sum(1 for t in tries if t.get("unpicked"))}


def stood_on(tries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One reading per stored try: the repeat it stands on, its WORST search outcome over its repeats
    (the first repeat with it), carrying `repeat_outcomes`, each repeat's in order. With one repeat, each
    try itself. The owner's ruling of 2026-12-15: the server's field picker can answer one search another
    way each time, so a question stands on the worst it got, and a loss counts only when the candidate's
    worst is below the base's."""
    groups: dict[int, list[dict[str, Any]]] = {}
    for n, t in enumerate(tries):
        groups.setdefault(int(t.get("try") or n + 1), []).append(t)
    out = []
    for k in sorted(groups):
        reps = groups[k]
        worst = score_rules.question_search_outcome([t["search_outcome"] for t in reps])
        first = next((t for t in reps if t["search_outcome"] == worst), reps[0])
        out.append({**first, "try": k, "repeat_outcomes": [t["search_outcome"] for t in reps]})
    return out


# How many fields an unsteady try names as competing with what it lacked on some repeats. Chosen by judgement:
# enough to see the field that took the slot, few enough to read on one line.
COMPETING_SHOWN = 6


def unsteady_tries(tries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each stored try whose judged repeats read different search outcomes: {"try", "run", "outcomes",
    "lacked", "competing"}. `lacked` are the route's fields some repeats got and others did not;
    `competing` the fields the repeats that lacked one returned for the search that returned it on the
    others (the hits' matched targets), which the picker served in its place. With no target to read,
    the fields some repeats returned and others did not. The fix is the model's: publish each field once,
    so the picker has one to choose (diagnose_search, `unsteady`)."""
    groups: dict[int, list[dict[str, Any]]] = {}
    for n, t in enumerate(tries):
        groups.setdefault(int(t.get("try") or n + 1), []).append(t)
    out = []
    for k in sorted(groups):
        reps = groups[k]
        judged = [t for t in reps if t["search_outcome"] in score_rules.SEARCH_OUTCOMES]
        if len(reps) < 2 or len({t["search_outcome"] for t in judged}) < 2:
            continue
        missing = [set(t.get("missing") or []) | set(t.get("first_missing") or []) for t in judged]
        lacked = sorted(set().union(*missing) - set.intersection(*missing))
        texts: set[str] = set()
        for t, miss in zip(judged, missing):
            for e in t.get("events") or []:
                for h in (e.get("rankedSummary") or {}).get("hits") or []:
                    if h.get("entity_id") in lacked and h.get("entity_id") not in miss:
                        texts |= {m.get("search_text") for m in h.get("matched_targets") or [] if m.get("search_text")}
        served: list[str] = []
        returned = []
        for t, miss in zip(judged, missing):
            ids = [str(h.get("entity_id")) for e in t.get("events") or []
                   for h in (e.get("rankedSummary") or {}).get("hits") or [] if h.get("entity_id")]
            returned.append(set(ids))
            if not miss & set(lacked):
                continue
            for e in t.get("events") or []:
                for h in (e.get("rankedSummary") or {}).get("hits") or []:
                    eid = str(h.get("entity_id") or "")
                    if eid.startswith("source:") or eid in lacked or eid in served:
                        continue
                    if any(m.get("search_text") in texts for m in h.get("matched_targets") or []):
                        served.append(eid)
        if not served:
            served = sorted(i for i in set().union(*returned) - set.intersection(*returned)
                            if not i.startswith("source:") and i not in lacked)
        out.append({"try": k, "run": reps[0].get("run") or "", "outcomes": [t["search_outcome"] for t in reps],
                    "lacked": lacked, "competing": served[:COMPETING_SHOWN]})
    return out


def try_counts(verdicts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The headline's numbers per try (score_rules.search_counts): try n of every question that has one,
    over the working questions (`working`) and over every question (`every`), with the run it came from.
    An item with no try to read counts as not judged in the first."""
    from boxes import search_loop
    none = [{"search_outcome": UNDECIDED}]
    # One reading per stored try: the repeat it stands on (stood_on).
    stood = {id(v): (stood_on(v["tries"]) if v.get("tries") else none) for v in verdicts}
    out = []
    for n in range(max((len(stood[id(v)]) for v in verdicts), default=0)):
        have = [(v, stood[id(v)][n]) for v in verdicts if len(stood[id(v)]) > n]
        runs = sorted({t.get("run") or "" for _, t in have} - {""})
        out.append({"try": n + 1, "run": runs[0] if len(runs) == 1 else "",
                    "working": score_rules.search_counts(t for v, t in have if search_loop.is_working(v)),
                    "every": score_rules.search_counts(t for _, t in have)})
    return out


# Whether Score had the model version's joins (score_rules.joins_of), as a Scorecard's `settings` total
# says it. Compare refuses a pair that differs (compare_rules.SETTING_RULES).
JOINS_KNOWN = {True: "known", False: "not_known"}


# The version of the rule below (a search Scorecard's totals), to be stored beside each fact it makes.
TOTALS_VERSION = 1


def totals(verdicts: list[dict[str, Any]], settings: dict[str, Any] | None = None) -> dict[str, Any]:
    n = len(verdicts)
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    judged = [v["score"] for v in verdicts if v["score"] is not None]
    said = {v.get("ranked_by") or "" for v in verdicts} - {""}
    picks = {v.get("picked_by") or "" for v in verdicts} - {""}
    return {"items": n, **count, **{f"{s}_share": (count[s] / n if n else None) for s in count},
            # The mean score of the judged items' search outcomes: what the keep rule reads when a change names no question.
            "search_outcome_score": sum(judged) / len(judged) if judged else None, "judged": len(judged),
            # The questions a stored try of which read different search outcomes on its repeats.
            "unsteady": sorted(v["qid"] for v in verdicts if v.get("unsteady")),
            "tries": try_counts(verdicts),
            "ranked_by": "" if not said else said.pop() if len(said) == 1 else "mixed",
            "picked_by": "" if not picks else picks.pop() if len(picks) == 1 else "degraded",
            **unpicked_totals(verdicts, sum(len(v.get("tries") or []) for v in verdicts)),
            **({"settings": dict(settings)} if settings else {})}


def unpicked_totals(verdicts: list[dict[str, Any]], tries: int) -> dict[str, Any]:
    """What a Scorecard says of the tries served unpicked (measure_rules.unpicked): how many, of how many
    tries, and their questions. The answer run's Score writes the same three."""
    return {"unpicked_tries": sum(int(v.get("unpicked") or 0) for v in verdicts),
            "unpicked": sorted(v["qid"] for v in verdicts if v.get("unpicked")), "try_count": tries,
            # Tries with an answer whose sources came back in search's order: judged like any other (their
            # fields are the model's picks), and counted so the number is said.
            "search_ordered_tries": sum(1 for v in verdicts for t in (v.get("tries") or [v.get("search") or {}])
                                        if t.get("search_ordered"))}


def model_use(m: values.Measurement) -> dict[str, Any]:
    """What the Measurement's calls cost the server's model (measure_rules.model_use_total)."""
    from boxes import measure_rules, measure_search
    return measure_rules.model_use_total(e for it in m.items for e in measure_search.events_of(it))


def score(m: values.Measurement, k: values.Golden, workload: values.Workload,
          by: values.Scorer | None = None, routes: values.Routes | None = None,
          joins: dict[str, dict[str, str]] | None = None) -> values.Scorecard:
    """One verdict per measured item, in the measurement's order: none is
    dropped. `routes` is Golden's Routes for the Measurement's Subject (None,
    or an item missing from it: no routes on this model version, undecided).
    `joins` is what the Subject's model version says each join reads
    (score_rules.joins_of over the fields Pin stored; None: not known, and
    the Scorecard says so in its `settings` total). Each verdict carries its
    item's `split`, so the totals can say the headline over the working
    questions."""
    by = by or scorer()
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the goldens ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    by_qid = {x["qid"]: x for x in k.items}
    by_route = {x["qid"]: x for x in (routes.items if routes else [])}
    split = {x["qid"]: x.get("split") for x in workload.items}
    verdicts = [{**verdict(it, by_qid.get(it["qid"]), by_route.get(it["qid"]), m.search_mode, joins),
                 "split": split.get(it["qid"])} for it in m.items]
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, golden_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=values.stamp(verdicts, workload),
        totals={**totals(verdicts, {"joins": JOINS_KNOWN[joins is not None],
                                    # How many times each stored try was sent: Compare refuses two that differ.
                                    **({"repeats": int(m.settings["repeats"])}
                                       if int((m.settings or {}).get("repeats") or 1) > 1 else {})}),
                **model_use(m)}, at=ledger.now(),
        scorer_id=by.id, items_version=workload.items_version, goldens_version=workload.goldens_version,
        routes_id=routes.id if routes else "")


# ------------------------------------------------------------ the instrument
def measure_cli(a: Any, w: values.Workload, s: values.Subject) -> values.Measurement:
    from boxes import measure_rules, measure_search
    import run_baseline as rb  # noqa: E402
    timeout = a.timeout or measure_rules.SEARCH_TIMEOUT_S
    send = lambda args: rb.mcp_call(s.mcp_url, "get_context", args, timeout=timeout,  # noqa: E731
                                    headers=measure_rules.TRACE_HEADERS)
    # The index the check runs on: refused when it is not whole, kept with the Measurement when the server
    # says (pin_rules). A server whose index cannot be read is measured as before.
    from boxes import pin_rules
    try:
        index = pin_rules.index_state(s.publisher, s.environment, s.package) if s.publisher else None
    except (OSError, ValueError):
        index = None
    why = pin_rules.index_not_whole(index, s.search_mode)
    if why:
        raise SystemExit(f"Refused: {s.package}'s search index is not whole: {why}. Nothing was measured. Fix: wait "
                         f"for its build or fix what it names, then measure again.")
    kept = pin_rules.index_record(index)
    try:
        return measure_search.measure(w.items, s, w.id, send,
                                      settings={"timeout": timeout, **({"index": kept} if kept else {})})
    except measure_search.NotReady as e:
        raise SystemExit(f"Refused: {e} Fix: {e.fix}.") from None


def workload_now(a: Any, st: Any, w: values.Workload) -> tuple[values.Workload, str]:
    from boxes import pin
    return pin.workload_now(a, st, w)


def score_cli(st: Any, m: values.Measurement, w: values.Workload, by: values.Scorer,
              ctx: dict[str, Any]) -> values.Scorecard:
    from boxes import pin
    return score(m, goldens(pathlib.Path(ctx["set"]), w.id), w, by,
                 st.routes(ctx["routes_id"]) if ctx.get("routes_id") else
                 pin.routes_for(st, ctx.get("set"), w, m.subject_id),
                 joins=score_rules.joins_of(st.fields_of_version(m.subject_id)))


def sentences(t: dict[str, Any], working: bool = True) -> list[str]:
    """The one sentence of a Scorecard's totals, per stored try (score_rules.search_sentence), over the
    working questions, or over every question: "try 1 (run-a): The first search put ...". One try is said
    with no lead."""
    tries = t.get("tries") or []
    which = "working" if working else "every"
    return [(f"try {x['try']}" + (f" ({x['run']})" if x.get("run") else "") + ": " if len(tries) > 1 else "")
            + score_rules.search_sentence(x[which]) for x in tries]


def try_readings(sc: values.Scorecard) -> list[dict[str, Any]]:
    """Every try a Scorecard read, one entry each: {"qid", "split", "try_n",
    and the reading}. A search check's Scorecard has each stored try of each
    item; an answer run's has each answer's own."""
    out = []
    for v in sc.items:
        mine = v.get("tries") if sc.instrument == INSTRUMENT else \
            ([v["search"]] if (v.get("search") or {}).get("search_outcome") else [])
        # An item with no try to read (its request failed, or it had nothing to send) is one try, not judged.
        mine = mine or [{"search_outcome": UNDECIDED, "note": v.get("why") or v.get("reason") or ""}]
        if sc.instrument == INSTRUMENT and v.get("tries"):
            # One reading per stored try, the repeat it stands on, with its repeats' search outcomes.
            unsteady = {u["try"]: u for u in v.get("unsteady") or []}
            mine = [{**t, "unsteady_of": unsteady.get(t["try"])} for t in stood_on(mine)]
        out += [{**t, "qid": v["qid"], "split": v.get("split"), "try_n": n} for n, t in enumerate(mine, 1)]
    return out


def report_lines(sc: values.Scorecard, hidden: set[str] | frozenset[str] = frozenset()) -> list[str]:
    """What a person reads of a Scorecard's search numbers, the search check's
    and the answer run's alike: the one sentence per try over the working
    questions; the questions that needed a listing, each with the search
    that fell short just before it and what only the listing returned; the
    questions that never got a field, each with the field; the questions
    that needed a second search; and the questions with no field to search
    for, apart by why (a gap in the model, or nothing in the data). A
    question in `hidden` (a held-out one) is counted, never named."""
    from boxes import search_loop
    rows = try_readings(sc)
    tries = sorted({r["try_n"] for r in rows})
    out = []
    for n in tries:
        mine = [r for r in rows if r["try_n"] == n and search_loop.is_working(r)]
        runs = sorted({r.get("run") or "" for r in mine} - {""})
        lead = f"try {n}" + (f" ({runs[0]})" if len(runs) == 1 else "") + ": " if len(tries) > 1 else ""
        out.append(lead + score_rules.search_sentence(score_rules.search_counts(mine)))

    def named(outcome: str, say) -> None:
        hit = [r for r in rows if r["search_outcome"] == outcome]
        qids = sorted({r["qid"] for r in hit})
        if not qids:
            return
        shown = [q for q in qids if q not in hidden]
        label = score_rules.SEARCH_OUTCOME_WORDS[outcome]["label"]
        out.append(f"{label} ({len(qids)} question{'s' if len(qids) != 1 else ''}"
                   + (f", {len(qids) - len(shown)} held out and not named" if len(shown) < len(qids) else "") + "):")
        for q in shown:
            # Tries that read alike share a line.
            said: dict[str, list[int]] = {}
            for r in [r for r in hit if r["qid"] == q]:
                said.setdefault(say(r), []).append(r["try_n"])
            for text, ns in said.items():
                which = "" if len(tries) == 1 else " (every try)" if len(ns) == len(tries) else \
                    f" (try {', '.join(str(n) for n in ns)})"
                out.append(f"  {q}{which}: {text}")

    def short(r: dict[str, Any]) -> str:
        f = r.get("fell_short") or {}
        return (f"the search \"{f.get('searched') or r.get('first_search')}\" over {f.get('scope') or 'the package'} "
                f"returned {', '.join(f.get('returned') or []) or 'nothing'}")
    named("listing", lambda r: f"{short(r)}; only a listing returned {', '.join(r.get('by_listing') or [])}")
    named("never", lambda r: f"no call returned {', '.join(r.get('missing') or [])} on {r.get('source')}"
                             + (f" (a description that came back names {', '.join(r['named'])})" if r.get("named") else "")
                             + f"; {short(r)}")
    named("later_search", lambda r: f"the first search lacked {', '.join(r.get('first_missing') or [])} on "
                                    f"{r.get('source')}")
    gone = [r for r in rows if r["search_outcome"] == score_rules.NO_ROUTE]
    for kind, said in (("definition", "a gap in the model, which a change that defines the term fixes"),
                       ("data", "the data has no such thing, and no change to the model fixes it")):
        qids = sorted({r["qid"] for r in gone if (r.get("lacks") or "definition") == kind})
        if qids:
            shown = [q for q in qids if q not in hidden]
            out.append(f"{score_rules.SEARCH_OUTCOME_WORDS[score_rules.NO_ROUTE]['label']}, {said} ({len(qids)}): "
                       + (", ".join(shown) or "none named")
                       + (f"; and {len(qids) - len(shown)} held out" if len(shown) < len(qids) else ""))
    return out


def line(sc: values.Scorecard) -> str:
    """What `box.py score` prints for this instrument: the sentence over every question, per try."""
    t = sc.totals
    return f"scored {sc.id}: " + (" ".join(sentences(t, working=False)) or "no try to read")


def try_row(t: dict[str, Any]) -> dict[str, Any]:
    """One try's reading (`reading`) as the columns of a `search_try` row."""
    short = t.get("fell_short") or {}
    return {"run": t.get("run") or "", "search_outcome": t["search_outcome"],
            # A try read by its own final query's fields names no stored route (score_answer.own_route).
            "route_seq": None if t.get("route") is None or t.get("own_route") else t["route"] + 1,
            "source": t.get("source") or "",
            "source_rank": t.get("rank"), "missing": ",".join(t.get("missing") or []),
            "first_missing": ",".join(t.get("first_missing") or []), "by_listing": ",".join(t.get("by_listing") or []),
            # The needs held by the own card of a source the route joins (score_rules.found_on).
            "by_join": ",".join(t.get("by_join") or []),
            "ranked_by": t.get("ranked_by") or "", "picked_by": t.get("picked_by") or "",
            "searches": t.get("searches"), "listings": t.get("listings"),
            "first_search": t.get("first_search") or "", "fell_short": short.get("searched") or "",
            "fell_short_scope": short.get("scope") or "", "fell_short_returned": ", ".join(short.get("returned") or []),
            "why": t.get("note") or "", "lacks": t.get("lacks") or "",
            "named_in_docs": ",".join(t.get("named") or []), "converted": bool(t.get("converted")),
            # How many times the try was sent, each repeat's search outcome in order, and whether they
            # differed; when they did, the fields it competes with (unsteady_tries).
            "repeats": len(t.get("repeat_outcomes") or []) or 1,
            "repeat_outcomes": ",".join(t.get("repeat_outcomes") or []) or t["search_outcome"],
            "unsteady": bool(t.get("unsteady_of")),
            "competing": ",".join((t.get("unsteady_of") or {}).get("competing") or [])}


def need_rows(sc: values.Scorecard) -> dict[str, list[dict[str, Any]]]:
    """A Scorecard's search rows, keyed by the Scorecard, so two Scorecards
    of one Measurement keep their own: each need (`search_need`), each try's
    reading (`search_try`: every stored try of a search check's item; the one
    try of an answer run's) and, for an answer, each field its final query
    read with the call that delivered it (`try_field`). The answer run's
    Scorecard writes its rows here too."""
    own = {"scorecard_id": sc.id, "measurement_id": sc.measurement_id}
    tries = [{**own, "instrument": sc.instrument, "qid": t["qid"], "try_n": t["try_n"], "split": t.get("split"),
              **try_row(t)} for t in try_readings(sc)]
    return {"search_need": [{**own, "qid": v["qid"], **n} for v in sc.items for n in v.get("need_rows") or []],
            "search_try": tries,
            "try_field": [{**own, "qid": v["qid"], **f} for v in sc.items for f in v.get("field_rows") or []]}


def verdict_columns(v: dict[str, Any]) -> dict[str, Any]:
    """A search verdict's columns beside its status (record.SCHEMA["verdict"]): the reading of the try
    that decides it."""
    return {"split": v.get("split"), "search_outcome": v.get("status"), "search_source": v.get("source") or None,
            "search_rank": v.get("rank"), "search_ranked_by": v.get("ranked_by") or None,
            "search_picked_by": v.get("picked_by") or None,
            "search_missing": ",".join(v.get("missed_needs") or []) or None}


def keep_rule(a: Any) -> dict[str, Any]:
    from boxes import decide
    return decide.SEARCH_RULE


def _spec():
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="quality", statuses=tuple(STATUSES), measure=measure_cli, live=True,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(),
        context=lambda a: {"set": str(a.set) if a.set else None},
        context_of=lambda sc, w: {"set": w.set_dir, "routes_id": sc.routes_id}, score=score_cli, line=line,
        headline=("the search outcome score", "search_outcome_score"), keep_rule=keep_rule,
        rest_totals=lambda vs, t: totals(vs, t.get("settings")), extra_rows=need_rows, columns=verdict_columns,
        diagnose="boxes.diagnose_search",
        # A question moved when its status did, or its score on the same status (compare.score_move). Two
        # statuses on which the try got no field (never, and no route) are not ranked against each other:
        # what there is to find changed with the model.
        found=score_rules.SEARCH_GOT_FIELDS,
        readings={"found": by_status(score_rules.SEARCH_FOUND,
                                     tuple(s for s in score_rules.SEARCH_OUTCOMES if s not in score_rules.SEARCH_FOUND))})


SPEC = _spec()
