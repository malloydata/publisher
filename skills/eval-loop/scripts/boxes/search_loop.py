"""The search loop's accounting and its report. Pure: values in, plain values out.

The owner's decisions (the search-first design, "Decided"):

- Stop on a number of candidates, not a target share: up to `max_candidates` candidates
  tried, and stalled when `no_gain_in_a_row` changes in a row gave no
  question a better search outcome.
- An item is found when the first search of every stored try put every
  field of one route on one source (score_rules.SEARCH_FOUND, the one
  definition). The share is over the working items that have a route: an
  item with no field to search for is in neither number (score_rules.NO_ROUTE).
- The bar: the share of working items search finds rose by at least
  `gain_points` points and at least `gain_items` items, with no item found
  on the base lost. The loop says whether it is reached; reaching it does not
  end the search phase while a finding search can test is open (the owner's
  later decision, loop_rules.search_phase).
- What is still missed is reported for a person, not chased.

The numbers and the stop rules are the loop's (boxes/loop_rules.py).

`account` reads the Decisions made on one base, in the order they were
made, and the Scorecards they compared. A candidate kept becomes the base the
next ones are compared with; the found share is always the first base's
against the latest kept one's. It decides nothing about a candidate: that
is Decide's job. An undecided Decision counts as tried and is neither a keep
nor a drop.

`report` adds the Findings of the latest kept Scorecard: what is still
missed, and which candidates were aimed at it.
"""
from __future__ import annotations

import collections
from typing import Any, Iterable

from boxes import loop_rules, score_rules, values

import ledger  # noqa: E402

SETTINGS: dict[str, Any] = dict(loop_rules.SEARCH)
NEXT_WORDS = {"go_on": "go on", "stop": "stop", "answer_check": "go to the answer check"}


def is_working(item: dict[str, Any]) -> bool:
    """A working item: one not held out (ledger.HELD_OUT_SPLITS)."""
    return item.get("split") not in ledger.HELD_OUT_SPLITS


def working(w: values.Workload) -> set[str]:
    """The workload's working items."""
    return {it["qid"] for it in w.items if is_working(it)}


def found(sc: values.Scorecard, work: set[str]) -> list[str]:
    return [v["qid"] for v in sc.items if v["qid"] in work and v["status"] in score_rules.SEARCH_FOUND]


def share(sc: values.Scorecard, work: set[str]) -> dict[str, Any]:
    """The working items the first search found, of those that have a route and were judged (an item on
    one of the four ranked search outcomes), and the Scorecard's search outcome score."""
    n = len([v for v in sc.items if v["qid"] in work and v["status"] in score_rules.SEARCH_OUTCOMES])
    f = len(found(sc, work))
    return {"scorecard_id": sc.id, "found": f, "items": n, "share": f / n if n else None,
            "search_outcome_score": sc.totals.get("search_outcome_score")}


def pct(x: float | None) -> str:
    return "-" if x is None else f"{100 * x:.1f}%"


# The version of the rule below (where the search loop stands on its base), to be stored beside each fact it
# makes.
ACCOUNT_VERSION = 1


def walk(base_id: str, steps: Iterable[tuple[str, str, str, bool]]) -> tuple[str, list[bool]]:
    """Where a loop on the Scorecard `base_id` stands after its decisions, in
    the order decided: (the Scorecard it stands on now, which steps were the
    loop's). A step is (result, the Scorecard it compared against, the
    candidate's Scorecard, made by the loop's instrument). A step is the
    loop's when it compared against the base or a candidate kept on it; a
    kept one moves the loop onto the candidate's Scorecard."""
    chain, current, on = {base_id}, base_id, []
    for result, compared_with, candidate, same_instrument in steps:
        mine = same_instrument and compared_with in chain
        on.append(mine)
        if mine and result == "kept":
            current = candidate
            chain.add(candidate)
    return current, on


# ---- Each search check of a run, as the loop's account reads it ----
# The loop's account says which check the run stands on. A check box.py added to the record later is not
# the run's (measure_rules.made_by): it has no state here and is never the current one.
CHECK_STATE_VERSION = 3  # 2: the base is the one the run's decisions compared against, else its newest; 3: no `current` (check_places')
CHECK_STATES = ("base", "before_answers", "dropped", "answer_dropped", "answer_checked", "waiting", "undecided")


def check_state(is_base: bool, decided: str | None, last_event: str | None, answer_checked: bool) -> str:
    """Where one search check of a run stands (CHECK_STATES). `decided` is the
    search rule's result for it, None when the rule never compared it (a
    check made before a change's answer check); `last_event` is its change's
    newest event; `answer_checked` says an answer check measured the change."""
    if is_base:
        return "base"
    if decided is None:
        return "before_answers"
    if decided == "dropped":
        return "dropped"
    if decided == "kept":
        return "answer_dropped" if last_event == "dropped" else "answer_checked" if answer_checked else "waiting"
    return "undecided"


def check_states(checks: Iterable[dict[str, Any]], steps: Iterable[dict[str, Any]],
                 base_scorecard_id: str | None = None) -> dict[str, dict[str, Any]]:
    """Each search check of one workflow run by its Scorecard: its `state`.
    Which check is the current one is check_places' (`current`). `checks` are the
    run's search checks in the order measured: `scorecard_id`, `candidate_id`
    ('' for the base's), `made_by`, `last_event`, `answer_checked`. `steps`
    are the search rule's decisions in the order decided: `result`,
    `base_scorecard_id`, `candidate_scorecard_id`.

    The base is `base_scorecard_id` (the account's), else the base the run's
    first decision compared against, else the run's newest check of no
    change: a base measured again (a session that takes a run over measures
    it again) replaces the earlier one. A decision is the run's when `walk`
    reaches it from that base."""
    own = [c for c in checks if c.get("made_by", "run") == "run"]
    steps = list(steps)
    base = (base_scorecard_id or next((s["base_scorecard_id"] for s in steps), None)
            or next((c["scorecard_id"] for c in reversed(own) if not c.get("candidate_id")), None))
    _, on = walk(base, [(s["result"], s["base_scorecard_id"], s["candidate_scorecard_id"], True)
                              for s in steps]) if base else (None, [])
    decided = {s["candidate_scorecard_id"]: s["result"] for s, mine in zip(steps, on) if mine}
    return {c["scorecard_id"]: {
        "state": check_state(not c.get("candidate_id"), decided.get(c["scorecard_id"]), c.get("last_event"),
                             bool(c.get("answer_checked")))} for c in own}


def account(base: values.Scorecard, steps: list[tuple[values.Decision, values.Comparison]],
            scorecards: dict[str, values.Scorecard], work: set[str],
            settings: dict[str, Any] | None = None) -> dict[str, Any]:
    """Where the loop on `base` stands. `steps` are (Decision, Comparison) in the order decided; one
    whose comparison's base is not this base or a candidate kept on it is left out."""
    cfg = {**SETTINGS, **(settings or {})}
    current_id, on = walk(base.id, [(d.result, c.base_scorecard_id, c.candidate_scorecard_id,
                                     c.instrument == base.instrument) for d, c in steps])
    current = base if current_id == base.id else scorecards[current_id]
    tried, run = [], {"kept": 0, "dropped": 0, "undecided": 0}
    for (d, c), counted in zip(steps, on):
        if not counted:
            continue
        tried.append({"candidate_id": d.candidate_id, "decision_id": d.id, "result": d.result, "reason": d.reason,
                      "aims": list(d.aims), "candidate_scorecard_id": c.candidate_scorecard_id,
                      # How many questions the change gave a better search outcome; None when it was
                      # left undecided (loop_rules.no_gain_in_a_row).
                      "better": None if d.result == "undecided" else sum(1 for i in c.items if i.get("moved") == "gained")})
        run[d.result] += 1
    streak = loop_rules.no_gain_in_a_row(s["better"] for s in tried)
    before, after = share(base, work), share(current, work)
    was, now = set(found(base, work)), set(found(current, work))
    gained, lost = sorted(now - was), sorted(was - now)
    # Rounded so 5 points read as 5.0, not 4.999...: the bar is compared on it.
    rise = None if before["share"] is None or after["share"] is None \
        else round(100 * (after["share"] - before["share"]), 9)
    reached = loop_rules.search_gain_reached(before["found"], before["items"], after["found"], after["items"],
                                             len(lost), cfg)
    codes = loop_rules.stops(tried=len(tried), max_candidates=cfg["max_candidates"],
                             gains=[s["better"] for s in tried], max_no_gain=cfg["no_gain_in_a_row"])
    ends = [{"candidates": f"{len(tried)} candidates tried, the most it may",
             "no_gain": f"stalled: {streak} changes in a row gave no question a better search outcome"}[k]
            for k in codes]
    if after["items"] and after["found"] == after["items"]:
        ends.append("the first search finds every working item that has a route")
    gain_words = (f"found share {'+' if (rise or 0) >= 0 else ''}{rise or 0:.1f} points, "
                  f"{after['found'] - before['found']:+d} items, {len(lost)} lost; the bar is "
                  f"+{cfg['gain_points']:g} points and +{cfg['gain_items']} items with none lost")
    if not ends:
        nxt = "go_on"
        why = (f"try candidate {len(tried) + 1} of up to {cfg['max_candidates']}; {streak} in a row gave no "
               f"question a better search outcome (stalled at {cfg['no_gain_in_a_row']})"
               + (f"; the gain reached the bar ({gain_words})" if reached else ""))
    elif reached:
        nxt, why = "answer_check", "; ".join([*ends, f"the gain reached the bar ({gain_words})"])
    else:
        nxt, why = "stop", "; ".join(ends) + f"; the gain did not reach the bar ({gain_words}), so report what is " \
                                             "still missed for a person"
    return {"base_scorecard_id": base.id, "current_scorecard_id": current.id, "round": len(tried) + 1, "stops": codes,
            "tried": len(tried), **run, "no_gain_in_a_row": streak, "before": before, "after": after,
            "gained": gained, "lost": lost, "rise_points": rise, "gain_reached": reached, "next": nxt, "why": why,
            "settings": cfg, "steps": tried}


def aims_tried(a: dict[str, Any] | None) -> dict[str, int]:
    """qid -> how many of the loop's decided changes aimed at it."""
    return dict(collections.Counter(q for s in (a or {}).get("steps") or [] for q in set(s["aims"])))


def go_past_stall(a: dict[str, Any], untried: list[str]) -> dict[str, Any]:
    """The account, going on past its stall while a wrong answer has a cause nobody tried (loop_rules.past_stall)."""
    if not loop_rules.past_stall(a["stops"], untried):
        return a
    return {**a, "next": "go_on", "why":
            f"try candidate {a['tried'] + 1} of up to {a['settings']['max_candidates']}; {a['no_gain_in_a_row']} in a row "
            f"gave no question a better search outcome, and the phase goes on: {', '.join(untried)} "
            f"{'is' if len(untried) == 1 else 'are'} answered wrongly, and no search change has aimed at "
            f"{'it' if len(untried) == 1 else 'them'} yet"}


def bar(a: dict[str, Any] | None, kept: bool) -> dict[str, Any]:
    """What a search decision stores of the loop's standing after it (record
    `decision` columns): for a change kept at the search check, the loop base's
    working items found and in all, the base's found items now lost, and
    whether the gain reached the bar; for any other decision, not reached."""
    if not (kept and a):
        return {"loop_base_found": None, "loop_base_items": None, "loop_lost": None, "bar_reached": False}
    return {"loop_base_found": a["before"]["found"], "loop_base_items": a["before"]["items"],
            "loop_lost": len(a["lost"]), "bar_reached": bool(a["gain_reached"])}


def account_lines(a: dict[str, Any]) -> list[str]:
    b, f = a["before"], a["after"]
    return [
        f"search loop on {a['base_scorecard_id']}: {a['tried']} candidate(s) tried of up to "
        f"{a['settings']['max_candidates']} ({a['kept']} kept, {a['dropped']} dropped, {a['undecided']} undecided); "
        f"{a['no_gain_in_a_row']} in a row gave no question a better search outcome (stalled at "
        f"{a['settings']['no_gain_in_a_row']})",
        f"found by the first search on every try: {b['found']} of {b['items']} working items that have a route "
        f"({pct(b['share'])}) before, {f['found']} of {f['items']} ({pct(f['share'])}) now on "
        f"{a['current_scorecard_id']}; gained {len(a['gained'])}"
        + (f" ({', '.join(a['gained'])})" if a["gained"] else "") + f", lost {len(a['lost'])}"
        + (f" ({', '.join(a['lost'])})" if a["lost"] else ""),
        f"gain {'reached' if a['gain_reached'] else 'not reached'}",
        f"next: {NEXT_WORDS[a['next']]}: {a['why']}"]


def report(a: dict[str, Any], final: values.Scorecard, findings: list[values.Finding],
           candidates: dict[str, values.Candidate]) -> dict[str, Any]:
    """The loop's record as one plain value: what `recommendations.json` holds. One recommendation per
    Finding of the final Scorecard; a candidate whose aims include one of its items addressed it."""
    tried = [{**s, "title": candidates[s["candidate_id"]].title if s["candidate_id"] in candidates else ""}
             for s in a["steps"]]
    recs = []
    for f in findings:
        qids = [i["qid"] for i in f.items]
        recs.append({
            "finding_id": f.id, "need": f.need, "cause": f.cause, "code": f.code, "owner": f.owner, "items": qids,
            "evidence": f.items, "model": f.model,
            "candidates": [{"candidate_id": s["candidate_id"], "title": s["title"], "decision": s["result"],
                            "decision_id": s["decision_id"]} for s in tried if set(s["aims"]) & set(qids)]})
    return {"base_scorecard_id": a["base_scorecard_id"], "final_scorecard_id": final.id,
            "subject_id": final.subject_id, "workload_id": final.workload_id, "search_mode": final.search_mode,
            "found_before": a["before"], "found_after": a["after"], "gained": a["gained"], "lost": a["lost"],
            "loop": {"next": a["next"], "why": a["why"], "settings": a["settings"]},
            "candidates": tried,
            "still_missed": [v["qid"] for v in final.items if v["status"] not in score_rules.SEARCH_FOUND],
            "recommendations": recs}


def report_lines(r: dict[str, Any]) -> list[str]:
    b, f = r["found_before"], r["found_after"]
    out = [f"Search loop report: base {r['base_scorecard_id']}, final {r['final_scorecard_id']} "
           f"(subject {r['subject_id']}, search {r['search_mode']})",
           f"Found by the first search on every try: {b['found']} of {b['items']} working items that have a route "
           f"({pct(b['share'])}) before, {f['found']} of {f['items']} ({pct(f['share'])}) after.",
           f"Candidates tried ({len(r['candidates'])}):"]
    for n, s in enumerate(r["candidates"], 1):
        out.append(f"  {n}. {s['candidate_id']} {s['title'] or ''}".rstrip()
                   + f", aimed at {', '.join(s['aims']) or 'nothing named'}")
        out.append(f"     {s['reason']}")
    out.append(f"Loop: {NEXT_WORDS[r['loop']['next']]}: {r['loop']['why']}")
    out.append(f"Not found by the first search ({len(r['still_missed'])}): {', '.join(r['still_missed']) or 'none'}")
    out.append(f"Findings on the final scorecard ({len(r['recommendations'])}):")
    for x in r["recommendations"]:
        tried = "; ".join(f"{c['candidate_id']} {c['decision']}" for c in x["candidates"])
        out.append(f"  {x['finding_id']}: {x['cause']}: {x['need']} ({len(x['items'])} item(s); "
                   + (f"{x['code']}, " if x["code"] else "") + f"owner {x['owner']})"
                   + (f"; tried by {tried}" if tried else "; no candidate aimed at it"))
        out.append(f"     items: {', '.join(x['items'])}")
    return out


# ---- Where each of a run's search checks sits among the target's checks ----
# The pages read these with the state above. A check made later by box.py (not the run's) gets none.
CHECK_PLACE_VERSION = 2  # 2: `current`, the one definition of the current search check
KEPT_EVENTS = ("kept", "pr_opened", "merged", "published")


def check_places(checks: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Each search check by its Scorecard: whether it checked the model in use (`in_use`), whether a later check
    of the same thing replaced it (`replaced`), whether it is one the search rule compares (`compared`), and
    whether it is its target's first or latest compared check, and whether it is the current check (`current`): the
    target's newest check of the model in use, the one every search page reads. The walk of the search rule's
    decisions alone cannot say that: a change the search check never decided (an answer candidate, checked before
    its answer check) and then kept by its answer check is the model in use, and only its own check measured that
    model (paid run 7: the Search page kept showing the older check). `checks` are the runs' own checks, any order:
    `scorecard_id`, `target`, `workflow_run_id`, `candidate_id` ('' for a base's), `order` (when it was
    measured, then its run label), `result` (the search rule's decision on it, None when no rule compared it)
    and `last_event` (its change's newest event).

    - In use: a base's, a change kept at search, or a check made before the answer check of a change that
      was then kept. One made for a change still open, or dropped, is not.
    - Replaced: a check no rule decided (a base's, or one before a change's answer check) that a later
      check of the same thing in the same run, also undecided, came after. A decided check is never replaced.
    - Compared: not replaced, and a base or a change kept at search. A check made before a change's answer
      check is not: no rule decided it, so it is not made the same way."""
    checks = list(checks)
    last: dict[tuple[str, str], str] = {}
    for c in checks:
        if c.get("result") is None:
            k = (c.get("workflow_run_id") or "", c.get("candidate_id") or "")
            last[k] = max(last.get(k, ""), c["order"])
    out: dict[str, dict[str, Any]] = {}
    for c in checks:
        base, result = not c.get("candidate_id"), c.get("result")
        replaced = result is None and c["order"] != last[(c.get("workflow_run_id") or "", c.get("candidate_id") or "")]
        out[c["scorecard_id"]] = {
            "in_use": base or result == "kept" or (result is None and (c.get("last_event") or "") in KEPT_EVENTS),
            "replaced": replaced, "compared": not replaced and (base or result == "kept")}
    newest: dict[str, str] = {}
    for c in checks:
        if out[c["scorecard_id"]]["in_use"]:
            newest[c.get("target") or ""] = max(newest.get(c.get("target") or "", ""), c["order"])
    for c in checks:
        out[c["scorecard_id"]]["current"] = (out[c["scorecard_id"]]["in_use"]
                                                   and c["order"] == newest.get(c.get("target") or ""))
    ends: dict[str, tuple[str, str]] = {}
    for c in checks:
        if out[c["scorecard_id"]]["compared"]:
            t = c.get("target") or ""
            lo, hi = ends.get(t, (c["order"], c["order"]))
            ends[t] = (min(lo, c["order"]), max(hi, c["order"]))
    for c in checks:
        o, (lo, hi) = out[c["scorecard_id"]], ends.get(c.get("target") or "", ("", ""))
        o["first_compared"] = o["compared"] and c["order"] == lo
        o["latest_compared"] = o["compared"] and c["order"] == hi
    return out


WORKING_FOUND_VERSION = 1


def working_found(verdicts: Iterable[dict[str, Any]], held_out: set[str]) -> dict[str, int]:
    """A search Scorecard's working items: those with one of the four ranked search outcomes (`items`), and
    of those the ones the first search found (`found`). A question the workload holds out is not working; one
    the workload does not list counts as working."""
    work = [v for v in verdicts if v["qid"] not in held_out]
    return {"items": sum(1 for v in work if v.get("status") in score_rules.SEARCH_OUTCOMES),
            "found": sum(1 for v in work if v.get("status") in score_rules.SEARCH_FOUND)}
