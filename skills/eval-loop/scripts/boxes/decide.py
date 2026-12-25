"""Decide: a Comparison and a keep rule in, a Decision out. Pure.

A keep rule is data: a name and a list of conditions. Each condition names
one of the checks below, which read only the comparison:

  all_judged    no item is judged on one side only (moved `undecided`). The
                totals of two sides are over the items each could judge, so
                they compare only when those are the same items.

  aimed_gained  every item the candidate aimed at moved `gained`. With no
                aimed items, the `otherwise` total check applies instead.
  aimed_scores  no aimed item moved `lost`, and at least one moved `gained`.
                An aimed item that stays the same (it needs a second field
                the candidate did not address) does not block a real gain.
                How an item moved is Compare's: its status first, then its
                score. With no aimed items, the `otherwise` total check
                applies instead.
  any_gained    at least one item moved `gained` (got better), as Compare moved it,
                aimed at or not. The detail names the items, says how many
                of the aimed ones are among them, and says so when none is.
  no_move       no item moved from a status in `from` to one in `to`. An
                item the candidate does not hold has the status `unjudged`
                names, when the condition names one. `said` gives the words
                for held and failed, and `why` the reason for each status an
                item moved to; the detail names each item under its reason.
  none_lost     no item moved `lost`, as Compare moved it (its status
                first, then its score). `said` gives the words for held and
                failed; the detail names each item with its two statuses.
  total         a total compared base to candidate: `rose` (higher) or
                `held` (not lower).
  answer_keep   one of accept.py's rules for the answer run, read from a
                pooled Comparison by boxes/keep_answer.py (`rule` names it),
                or `doubt` (a doubted golden decides it) or `explain` (a
                trigger needs a written reason). See answer_rule below.

An item Compare set aside (`set_aside`: its item or key changed between
the sides) is read by no check: an aimed item set aside is not aimed, and
with every aimed item set aside the `otherwise` total check applies.

Each condition holds, fails, or cannot be read (a total is missing, or an
aimed item is undecided or not in the comparison). A condition marked
`required` must be read before any other counts. The result:
  undecided  a required condition could not be read, or none failed and
             one could not be read; the reason says what is missing.
             Decide never measures to fill it.
  dropped    a condition failed. The reason names each failed condition
             and every item that moved `lost`.
  kept       every condition held.

RULES holds one rule per instrument: the search check's, the answer run's, the
replay's and the simulation's.

Three checks read what the latency instruments need:

  total_above  a candidate total above a number (`above`); unread when missing.
  no_status    no item has a candidate status in `statuses`; with
               `found: unread`, such an item makes it unread instead of failed.
  no_slower    no item judged on both sides got slower by more than `band`
               of its time and `min_delta_ms` (`speed`, the query replay's
               own test). A score is minus a time in ms. With `aimed: true`
               only the aimed items count (every item when none is aimed).

  latency_keep the one latency keep rule (boxes/decide_rules.py), over a
               replay Comparison: the replay's rule is this one condition.

A rule with `in_order: true` reads its conditions in order, and the first
that does not hold decides: failed is dropped, unread is undecided.

ONE PATH. Every caller makes its Decision here: `box.py decide`, `R decide`,
`R measure --confirm`, `R measure --search` and `eval.py optimize` (through
R). No caller reads a rule's result
its own way. When there is no Comparison to read (the base is not here, or
Compare refused the pair), `without_comparison` makes the Decision: it is
undecided, never kept, and its reason says what is missing. A candidate a
person or the conductor dropped, or the workflow left undecided, with no rule
applied (`R reject`) is a Decision too (`stated`). `reason_code` is the one
reading of a Decision's reason code.
"""
from __future__ import annotations

import dataclasses
from typing import Any

from boxes import measure_rules, score_rules, values
from boxes.compare import moves
from boxes import decide_rules, keep_answer
from boxes.decide_rules import speed  # noqa: F401  (the one speed test; query_replay used to import it here)

# The search check's keep rule. Its version is stored with each decision.
#
# 5 (2026-12-23): an edit that changes only descriptions (`search_rule`, True)
# is not dropped here for giving no question a better search outcome, or for
# a question found later but still found. A description also changes what an
# agent does with a field it already sees, and sending old searches again
# cannot show that: a run dropped two such edits here, and the same text less
# one description, once answered, fixed every question it aimed at. Such an
# edit is undecided with the code `answers_decide`: it waits for the answer
# phase, whose answer run asks every question it made later. It is never kept
# for it. It is still dropped when a question whose fields were found is now
# `never`. A question already `never` whose tries got worse waits too: it had
# no fields to lose on its worst try. Every other edit is decided as before.
#
# 4 (2026-12-15, the owner's ruling: "if it helps, keep it"): an edit is kept
# at the search check when ANY question's search outcome got better and no
# question's got worse, whether or not the questions it aimed at changed.
# When none of its aimed questions is among those that got better, the
# decision says so and stays kept. It is dropped when no question got better,
# and when any got worse. A try's search outcome is how it got the fields its
# answer reads (score_rules.SEARCH_OUTCOMES, best to worst): the first search,
# a later search, a listing, never. It is read on EVERY stored try of the
# question: the question has the worst search outcome of any of its tries,
# and between two questions with the same worst one the mean score of the
# tries decides (score_search, `status` and `score`; compare.score_move). So
# a question got better when its worst try did, or its worst try stayed and
# another got better; and worse when its worst try did, or stayed while
# another got worse.
#
# 3 (2026-12-14): at least one question it AIMED at got better, and no
# question got worse; with no question named, the mean score had to rise. A
# change that helped only questions it did not aim at was dropped.
#
# 2: a question search found before that is not found with the edit is lost,
# whatever it became.
SEARCH_RULE_VERSION = 5
SEARCH_RULE: dict[str, Any] = {
    "name": "search_check_keep",
    "instrument": "search",
    "version": SEARCH_RULE_VERSION,
    "conditions": [
        {"name": "every_item_judged", "check": "all_judged", "required": True},
        {"name": "a_question_got_better", "check": "any_gained"},
        {"name": "no_question_got_worse", "check": "none_lost",
         "said": {"held": "no question's search outcome got worse",
                  "failed": "question(s) got a worse search outcome"}},
    ],
}
RULES = {"search": SEARCH_RULE}
# The reason code of an edit only answers can decide (decide_rules.REASONS).
ANSWERS_DECIDE = "answers_decide"


def search_rule(only_descriptions: bool) -> dict[str, Any]:
    """The search check's rule for an edit: for one that changes only descriptions (propose_rules.only_describes),
    no gain and a question found later wait for answers."""
    if not only_descriptions:
        return SEARCH_RULE
    return {**SEARCH_RULE, "conditions": [c if c["check"] == "all_judged" else {**c, "else": ANSWERS_DECIDE}
                                          for c in SEARCH_RULE["conditions"]]}


OPS = {"rose": (lambda a, b: b > a, "rose", "did not rise"),
       "held": (lambda a, b: b >= a, "held", "fell")}


def fmt(x: Any) -> str:
    return "-" if x is None else f"{x:.3f}" if isinstance(x, float) else str(x)


def total_check(c: values.Comparison, total: str, op: str) -> tuple[bool | None, str]:
    a, b = c.base_totals.get(total), c.candidate_totals.get(total)
    name = total.replace("_", " ")
    if a is None or b is None:
        return None, f"{name} is missing on the {'base' if a is None else 'candidate'}"
    test, yes, no = OPS[op]
    ok = test(a, b)
    return ok, f"{name} {yes if ok else no} ({fmt(a)} -> {fmt(b)})"


def judged(c: values.Comparison) -> list[dict[str, Any]]:
    """The items a check reads: every one Compare did not set aside."""
    return [i for i in c.items if i["moved"] != "set_aside"]


def scored_move(c: values.Comparison, i: dict[str, Any]) -> str:
    """gained, lost or same for one item judged on both sides, by its status
    first and its score second (compare.score_move), in the instrument's own
    order of statuses. Refuses (ValueError) a status outside that order: nothing
    says whether the item got better or worse, so it is never "no change"."""
    from boxes import compare, instruments
    order = instruments.get(c.instrument).statuses
    for side in ("base_status", "candidate_status"):
        if i.get(side) not in order:
            raise ValueError(f"Refused: {i['qid']} has {side} {i.get(side)!r}, which the {c.instrument} instrument "
                             f"does not know (it knows {', '.join(order)}), so whether it got better or worse cannot "
                             f"be said.\nFix: score both sides again, compare them, then decide.")
    return compare.score_move({"status": i["base_status"], "score": i.get("base_score")},
                              {"status": i["candidate_status"], "score": i.get("candidate_score")}, order,
                              instruments.get(c.instrument).found)


def rerouted(c: values.Comparison, i: dict[str, Any]) -> bool:
    """An item not found on either side whose status changed (compare.score_move's `found` case): what
    there is to find changed with the model, so it is neither better nor worse."""
    from boxes import instruments
    spec = instruments.get(c.instrument)
    a, b = i.get("base_status"), i.get("candidate_status")
    return bool(spec.found) and a in spec.statuses and b in spec.statuses and a != b \
        and a not in spec.found and b not in spec.found


def no_aims(cond: dict[str, Any], c: values.Comparison, aside: list[str]) -> tuple[bool | None, str]:
    o = cond["otherwise"]
    ok, detail = total_check(c, o["total"], o["op"])
    if aside:
        return ok, f"every aimed item is set aside ({', '.join(aside)}), so {detail}"
    return ok, f"no aimed items, so {detail}"


def evaluate(cond: dict[str, Any], c: values.Comparison, aims: list[str], keep: dict[str, Any] | None = None,
             hidden: frozenset[str] | set[str] = frozenset()) -> tuple[bool | None, str] | tuple[bool | None, str, str]:
    """(held, detail), and the reason code of a condition that has its own."""
    check = cond["check"]
    aside = [q for q in aims if any(i["qid"] == q and i["moved"] == "set_aside" for i in c.items)]
    aims = [q for q in aims if q not in aside]
    if check == "total":
        return total_check(c, cond["total"], cond["op"])
    if check == "aimed_gained":
        if not aims:
            return no_aims(cond, c, aside)
        by = {i["qid"]: i["moved"] for i in c.items}
        unread = [q for q in aims if by.get(q) in (None, "undecided")]
        not_gained = [q for q in aims if by.get(q) in ("lost", "same")]
        if not_gained:
            return False, f"aimed items did not improve: {', '.join(not_gained)}"
        if unread:
            return None, f"aimed items not judged on both sides: {', '.join(unread)}"
        return True, f"every aimed item improved ({len(aims)})"
    if check == "aimed_scores":
        if not aims:
            return no_aims(cond, c, aside)
        by = {i["qid"]: i for i in c.items}
        unread = [q for q in aims if q not in by or by[q]["moved"] == "undecided"]
        # Better or worse by status first and score second (compare.score_move), not by the item's
        # `moved`: an aimed item still missed, with more of its fields returned, improved and is not gained.
        way = {q: scored_move(c, by[q]) for q in aims if q not in unread}
        fell = [f"{q} ({i['base_status']} {fmt(i['base_score'])} -> {i['candidate_status']} "
                f"{fmt(i['candidate_score'])})"
                for q in aims if q not in unread for i in [by[q]] if way[q] == "lost"]
        rose = [q for q in aims if q not in unread and way[q] == "gained"]
        changed = [f"{q} ({by[q]['base_status']} -> {by[q]['candidate_status']})"
                   for q in aims if q not in unread and rerouted(c, by[q])]
        said = (f"; not found before or with it, and what there is to find changed with the model: "
                f"{', '.join(changed)}" if changed else "")
        if fell:
            return False, f"aimed items got worse: {', '.join(fell)}"
        if unread:
            return None, f"aimed items not judged on both sides: {', '.join(unread)}"
        if not rose:
            return False, f"no aimed item improved ({len(aims)} aimed){said}"
        return True, f"no aimed item got worse, and {len(rose)} of {len(aims)} improved: {', '.join(rose)}{said}"
    if check == "any_gained":
        up = [i["qid"] for i in judged(c) if i["moved"] == "gained"]
        by = {i["qid"]: i for i in c.items}
        changed = [f"{q} ({by[q]['base_status']} -> {by[q]['candidate_status']})"
                   for q in aims if q in by and rerouted(c, by[q])]
        said = (f"; not found before or with it, and what there is to find changed with the model: "
                f"{', '.join(changed)}" if changed else "")
        if aside:
            said += f"; aimed at and set aside, so not read: {', '.join(aside)}"
        absent = [q for q in aims if q not in by]
        if absent:
            # The rule keeps on any question that got better, so an aim outside the check does not decide
            # it: the decision says the check held nothing of it.
            said += f"; aimed at and not in the check, so nothing is known of it: {', '.join(absent)}"
        if not up:
            detail = f"no question's search outcome got better{said}"
            return (None, detail, cond["else"]) if cond.get("else") else (False, detail)
        mine = [q for q in aims if q in up]
        if aims and not mine:
            # Kept all the same when nothing got worse: it helped. The decision says what it was kept on.
            return True, (f"search outcome got better on questions it did not aim at: {decide_rules.names_of(up, hidden)}; its "
                          f"aimed questions stayed the same{said}")
        return True, (f"{len(up)} question(s) got a better search outcome: {decide_rules.names_of(up, hidden)}"
                      + (f" ({len(mine)} of the {len(aims)} it aimed at)" if aims else "") + said)
    if check == "all_judged":
        one = [i["qid"] for i in c.items if i["moved"] == "undecided"]
        if one:
            return None, f"{len(one)} item(s) judged on one side only: {decide_rules.names_of(one, hidden)}; measure that side again"
        return True, "every item judged on both sides or neither"
    if check == "no_move":
        def now(i: dict[str, Any]) -> str | None:
            return i["candidate_status"] or cond.get("unjudged")
        hit = [i for i in judged(c) if i["base_status"] in cond["from"] and now(i) in cond["to"]]
        frm, to = " or ".join(cond["from"]), " or ".join(cond["to"])
        said, why = cond.get("said") or {}, cond.get("why") or {}
        if hit:
            # Each item under the reason for the status it moved to, in the order `to` gives.
            named = "; ".join(f"{why.get(s, s)}: {decide_rules.names_of([i['qid'] for i in hit if now(i) == s], hidden)}"
                              for s in cond["to"] if any(now(i) == s for i in hit))
            return False, f"{len(hit)} {said.get('failed') or f'item(s) went from {frm} to {to}'}: {named}"
        return True, said.get("held") or f"no item went from {frm} to {to}"
    if check == "none_lost":
        # No item Compare judged on both sides moved `lost`: by its status first and its score second.
        hit = [i for i in judged(c) if i["moved"] == "lost"]
        said = cond.get("said") or {}
        if hit:
            by = {i["qid"]: i for i in hit}
            which = decide_rules.names_of(list(by), hidden, lambda q: f"{q} ({by[q]['base_status']} -> {by[q]['candidate_status']})")
            detail = f"{len(hit)} {said.get('failed') or 'item(s) got worse'}: {which}"
            from boxes import instruments
            found = instruments.get(c.instrument).found
            gone = [i for i in hit if i["base_status"] in found and i["candidate_status"] not in found]
            return (None, detail, cond["else"]) if cond.get("else") and not gone else (False, detail)
        return True, said.get("held") or "no item got worse"
    if check == "total_above":
        x = c.candidate_totals.get(cond["total"])
        name = cond["total"].replace("_", " ")
        if x is None:
            return None, f"{name} is missing on the candidate"
        ok = x > cond["above"]
        return ok, f"{name} {fmt(x)}" + ("" if ok else f", not above {fmt(cond['above'])}")
    if check == "no_status":
        hit = [i["qid"] for i in judged(c) if i["candidate_status"] in cond["statuses"]]
        words = " or ".join(cond["statuses"])
        if hit:
            return (None if cond.get("found") == "unread" else False), \
                f"{len(hit)} item(s) {words} on the candidate: {decide_rules.names_of(hit, hidden)}"
        return True, f"no item {words} on the candidate"
    if check == "no_slower":
        # A score here is minus a time in ms (score_replay, score_simulation),
        # so the times are the scores negated. An item with no score on either
        # side is not timed.
        read = [i for i in judged(c) if not (cond.get("aimed") and aims) or i["qid"] in aims]
        slow = [f"{i['qid']} {fmt(-i['base_score'])} -> {fmt(-i['candidate_score'])} ms" for i in read
                if i["base_score"] is not None and i["candidate_score"] is not None
                and speed(-i["base_score"], -i["candidate_score"], cond["band"], cond["min_delta_ms"]) == "slower"]
        bound = f"{cond['band']:.0%} and {cond['min_delta_ms']:g} ms"
        what = "aimed item" if cond.get("aimed") and aims else "item"
        if slow:
            return False, f"{len(slow)} {what}(s) slower by more than {bound}: {', '.join(slow)}"
        return True, f"no {what} slower by more than {bound}"
    if check == "answer_keep":
        # A set-aside question is in no rule, as accept.check sets one aside:
        # the rule reads the comparison without it (and `aims` without it, above).
        return keep_answer.condition(cond, dataclasses.replace(c, items=judged(c)), aims, keep)
    if check == "latency_keep":
        return latency_condition(cond, c, aims)
    raise ValueError(f"Invalid keep rule condition {cond.get('name')!r}: unknown check {check!r}. "
                     f"Fix: use all_judged, any_gained, aimed_gained, aimed_scores, no_move, none_lost, total, total_above, no_status, "
                     f"no_slower, answer_keep or latency_keep.")


def decide(c: values.Comparison, rule: dict[str, Any], aims: list[str] | None = None,
           candidate_id: str = "", at: str = "", keep: dict[str, Any] | None = None,
           hidden: frozenset[str] | set[str] | tuple[str, ...] = frozenset()) -> values.Decision:
    """The Decision: `rule` applied to Comparison `c` for the items the
    candidate aimed at. `keep` is the answer keep rule's reading of this same
    Comparison when the caller already holds it (accept.py writes it into its
    result beside the Comparison): the answer conditions are then read from
    it, not worked out again (keep_answer.read). It changes nothing else.
    `hidden` are the items a reason must not name, beside the Comparison's own
    held-out questions (their split): a reason counts them. The Decision's `lost` still holds every lost item.
    Refuses (ValueError) a rule of another instrument, and a Comparison that
    is of another Candidate than `candidate_id` (decide_rules.candidate_refusal)."""
    hidden = frozenset(hidden) | {i["qid"] for i in c.items if i.get("split") in decide_rules.HELD_OUT_SPLITS}
    if rule.get("instrument") != c.instrument:
        raise ValueError(f"Refused: rule {rule.get('name')!r} is for the {rule.get('instrument')} instrument, "
                         f"and the comparison is of {c.instrument}.")
    # A Comparison that names the Candidate it is of decides that Candidate alone, whoever asks.
    other = decide_rules.candidate_refusal(c.candidate_id, candidate_id)
    if other:
        raise ValueError(other)
    aims = list(aims or [])
    conds = []
    for cond in rule["conditions"]:
        got = evaluate(cond, c, aims, keep, hidden)
        # A condition that applies a rule with its own reason codes
        # (latency_keep) adds the code R records beside its words.
        conds.append({"name": cond["name"], "held": got[0], "detail": got[1], **({"code": got[2]} if len(got) > 2 else {})})
    # Which items count as lost is the rule's: the answer rule counts only the
    # working questions its score reads (keep_answer.lost); every other rule,
    # every item that moved lost.
    answer = next((cond for cond in rule["conditions"] if cond["check"] == "answer_keep"), None)
    latency = next((cond for cond in rule["conditions"] if cond["check"] == "latency_keep"), None)
    lost = (keep_answer.lost(dataclasses.replace(c, items=judged(c)), aims, answer.get("params") or {}, keep)
            if answer else latency_lost(c, latency) if latency else moves(c, "lost"))
    unread = [x for x, cond in zip(conds, rule["conditions"]) if cond.get("required") and x["held"] is None]
    first = next((x for x in conds if x["held"] is not True), None) if rule.get("in_order") else None
    if first is not None:
        # An ordered rule: the first condition that does not hold decides.
        result = "dropped" if first["held"] is False else "undecided"
        reason = f"{result}: {first['detail']}"
        if result == "dropped" and lost:
            reason += f"; items lost ({len(lost)}): {decide_rules.names_of(lost, hidden)}"
    elif rule.get("in_order"):
        result = "kept"
        reason = "kept: " + "; ".join(x["detail"] for x in conds)
    elif unread:
        result = "undecided"
        reason = "undecided: " + "; ".join(x["detail"] for x in unread)
    elif any(x["held"] is False for x in conds):
        result = "dropped"
        reason = "dropped: " + "; ".join(x["detail"] for x in conds if x["held"] is False)
        if lost:
            reason += f"; items lost ({len(lost)}): {decide_rules.names_of(lost, hidden)}"
    elif any(x["held"] is None for x in conds):
        result = "undecided"
        reason = "undecided: " + "; ".join(x["detail"] for x in conds if x["held"] is None)
    else:
        result = "kept"
        reason = "kept: " + "; ".join(x["detail"] for x in conds)
    return values.Decision(comparison_id=c.id, candidate_id=candidate_id, result=result, rule=rule,
                           aims=aims, conditions=conds, lost=lost, reason=reason, at=at)


def without_comparison(rule: dict[str, Any], candidate_totals: dict[str, Any] | None, aims: list[str] | None,
                       candidate_id: str, why: str, at: str = "", code: str = "") -> values.Decision:
    """The Decision of a candidate that has no Comparison to read: its base
    is not here, Compare refused the pair, the keep rule could not read its
    runs, or a measurement it would be decided on is not valid. No condition
    could be read, so the result is undecided and `why` says what is missing.
    It is never kept and never dropped: an error carries no evidence. `code`
    is its reason code (decide_rules.REASONS) when the caller knows which
    (`cannot_check`, `check_invalid`).

    `candidate_totals` are the candidate Scorecard's totals when it has one.
    The latency rule reads from them what it can say with no base: the replay
    was aborted or ran under simulated materialization, or no stored table
    answered what the candidate aimed at (decide_rules.latency_keep with no
    comparison). Every other condition is unread."""
    aims = list(aims or [])
    t = candidate_totals or {}
    conds = []
    for cond in rule["conditions"]:
        if cond["check"] == "latency_keep":
            _, code = decide_rules.latency_keep(
                None, answered=t.get("answered"), aimed=aims, aborted=t.get("status") in ("aborted", "incomplete"),
                simulated=bool(t.get("simulated")))
            said = decide_rules.REASON_WORDS[code] + ("" if code != "compare_unreadable" else f": {why}")
            conds.append({"name": cond["name"], "held": None, "detail": said, "code": code})
        else:
            conds.append({"name": cond["name"], "held": None, "detail": why, **({"code": code} if code else {})})
    return values.Decision(comparison_id="", candidate_id=candidate_id, result="undecided", rule=rule, aims=aims,
                           conditions=conds, lost=[], reason="undecided: " + conds[0]["detail"], at=at)


STATED_RULE_NAME = "stated"


def stated(result: str, code: str, why: str, candidate_id: str, instrument: str, aims: list[str] | None = None,
           at: str = "") -> values.Decision:
    """A Decision no keep rule made. A person or the agent running the loop
    dropped the candidate (`R reject`), or the workflow could not go on and
    left it undecided (nobody could serve each model for its reruns; a
    held-out golden was read). There is no Comparison. It is still a decision,
    so it is stored like every other, by the one writer: its rule is one
    condition, named by the reason code (decide_rules.REASONS), which failed
    (dropped) or could not be read (undecided), with the code's own words.
    Never kept: nothing is kept without a rule that read a Comparison."""
    if result not in ("dropped", "undecided"):
        raise ValueError(f"Invalid result {result!r} on a stated decision: expected dropped or undecided. "
                         f"Fix: a candidate is kept only by a keep rule (decide.decide).")
    rule = {"name": STATED_RULE_NAME, "instrument": instrument,
            "conditions": [{"name": code, "check": "stated"}]}
    cond = {"name": code, "held": False if result == "dropped" else None, "detail": why, "code": code}
    return values.Decision(comparison_id="", candidate_id=candidate_id, result=result, rule=rule,
                           aims=list(aims or []), conditions=[cond], lost=[], reason=f"{result}: {why}", at=at)


def reason_code(d: values.Decision) -> str:
    """A Decision's reason code (decide_rules.REASONS), the one the record
    stores: the first condition that failed (dropped) or could not be read
    (undecided). Kept: the code of a rule that has its own (latency_keep's
    `latency_rule_held`), else the search rule's (decide_rules.KEPT_REASON):
    every decision ends with a reason. The answer rule's is the keep rule's
    own (keep_answer.reason_code). Every caller reads the code here."""
    if not d.comparison_id:
        # Made with no Comparison (without_comparison): the code it was given, else its first condition's name.
        first = (d.conditions or [{}])[0]
        return first.get("code") or first.get("name") or ""
    if d.rule.get("name") == ANSWER_RULE_NAME:
        final = bool(((d.rule["conditions"][0].get("params")) or {}).get("final"))
        return keep_answer.reason_code(d.conditions, final) or ""
    if d.rule.get("name") == SEARCH_RULE["name"] and d.result == "undecided":
        # A code names one result (decide_rules.REASONS). The rule's first condition is the only one whose
        # name means undecided; another left unread has a code of its own (ANSWERS_DECIDE) or the general one.
        first = SEARCH_RULE["conditions"][0]["name"]
        unread = [x for x in d.conditions if x["held"] is None]
        return first if any(x["name"] == first for x in unread) else \
            next((x["code"] for x in unread if x.get("code")), "search_undecided")
    want = {"dropped": False, "undecided": None, "kept": True}.get(d.result, "")
    coded = next((x for x in d.conditions if "code" in x and x.get("held") is want), None) if want != "" else None
    if coded is not None:
        return coded["code"] or ""  # the reason code of a rule that has its own (latency_keep)
    if want is True:
        return decide_rules.KEPT_REASON["search"] if d.rule.get("name") == SEARCH_RULE["name"] else ""
    return next((x["name"] for x in d.conditions if x.get("held") is want), "") if want != "" else ""


def replay_rule(band: float = decide_rules.LATENCY_BAND,
                min_delta_ms: float = decide_rules.MIN_DELTA_MS, changes_code: bool | None = None) -> dict[str, Any]:
    """The replay's keep rule: decide_rules.latency_keep, the one latency rule
    (record.confirm_outcome reads it too), with the run's own
    band and floor ([performance] latency_band and min_delta_ms).
    `changes_code`: the edit changes the model's code, not only its
    annotations, or None when nobody said: never kept then without a person."""
    return {"name": "replay_keep", "instrument": "replay", "version": decide_rules.LATENCY_RULE_VERSION,
            "conditions": [{"name": "latency_keep", "check": "latency_keep", "band": band,
                            "min_delta_ms": min_delta_ms, "changes_code": changes_code}]}


def latency_lost(c: values.Comparison, cond: dict[str, Any]) -> list[str]:
    """The queries the latency keep rule counted against a candidate: each
    whose rows changed, that now fails, or that got slower beyond the band,
    the floor and its noise (replay_lists). Not Compare's raw moves, which
    call a query 2 ms slower lost."""
    cmp_ = replay_lists(c, cond["band"], cond["min_delta_ms"]) or {}
    return sorted({*cmp_.get("rows_changed", []), *cmp_.get("broke", []),
                   *(s["qid"] for s in cmp_.get("slower", []))})


def noise_of(c: values.Comparison) -> dict[str, float]:
    """Each query's measured noise, from the Comparison's base totals
    (compare.with_noise); empty when none was measured."""
    return dict(((c.base_totals or {}).get("noise") or {}).get("moves") or {})


def replay_lists(c: values.Comparison, band: float, min_delta_ms: float) -> dict[str, Any] | None:
    """A replay Comparison as the lists the latency keep rule and the replay's
    printed lines read: each query by how its answer stood against the base's
    (the candidate Scorecard's `answers`), the ones set aside because their
    source's data moved, and, over the queries whose answer held and whose
    time is their own, which got faster or slower by more than `band` and
    `min_delta_ms`, with the totals and the largest move (`swing`). None when
    the base held no rows to compare with (`compared` is None). `untouched`:
    each query the change cannot have touched (decide_rules.untouched), with
    its time before and after: counted within, never faster or slower.
    `sql_unrecorded`: a query live on both sides with no SQL recorded on a
    side, which counts as any live query. `measured`: each query both replays
    ran whose answer was compared (what the keep rule asks of every aimed
    query: decide_rules.aims_not_measured). `typical`: the typical query the
    change could touch, before and after, its noise, how it moved and the
    queries it is read `over`: the ones timed on both sides that are not the
    control. `blocked`:
    a changed or failed answer, a missing or unchecked one, or none compared."""
    t = c.candidate_totals
    if t.get("compared") is None:
        return None
    from boxes.score_replay import ANSWER_HELD, COMPARED
    kinds, items = t.get("answers") or {}, {i["qid"]: i for i in c.items}
    aside = sorted(q for q, i in items.items() if i["candidate_status"] == "data_moved")

    def of(*ks: str) -> list[str]:
        return sorted(q for q, k in kinds.items() if k in ks and q not in aside)
    out: dict[str, Any] = {
        "compared": sum(1 for q, k in kinds.items() if k in COMPARED and q not in aside),
        # Each query both replays ran whose answer was compared, set aside or not: the evidence an aimed
        # query must be in.
        "measured": sorted(q for q, k in kinds.items() if k in COMPARED),
        "rows_changed": of("rows_changed"), "broke": of("broke"), "fixed": of("fixed"), "missing": of("missing"),
        "added": of("added"), "rows_unverifiable": of("rows_unverifiable", "rows_capped"),
        "query_changed": of("query_changed"), "rewritten": None if t.get("rewritten") is None else sorted(t["rewritten"]),
        "unstable": of("unstable"), "not_timed": [], "data_moved": [q for q in aside if kinds.get(q) == "data_moved"],
        "moved_sources": t.get("moved_sources") or {}, "set_aside": aside,
        "within_float_tolerance": of("within_float_tolerance"), "faster": [], "slower": [], "within_band": 0,
        "band": band, "min_delta_ms": min_delta_ms}
    for k in ("rows_capped", "rows_capped_untouched"):
        if of(k):
            out[k] = of(k)
    noise, answered = noise_of(c), t.get("answered") or {}
    # The control (decide_rules.untouched): never slower or faster.
    control = set(decide_rules.untouched_queries(t))
    out["untouched"] = []
    # Live on both sides with no SQL recorded on a side: counted as any live query (the fallback).
    out["sql_unrecorded"] = sorted(q for q, same in (t.get("sql_same") or {}).items() if same is None
                                   and answered.get(q) == "live" == (t.get("base_answered") or {}).get(q))
    if (c.base_totals or {}).get("noise"):
        out["noise_run"] = c.base_totals["noise"].get("run") or ""
    tot_a = tot_b = 0.0
    timed: dict[str, tuple[float, float]] = {}
    for q in of(*ANSWER_HELD):
        i = items[q]
        if i["base_score"] is None or i["candidate_score"] is None:
            out["not_timed"].append(q)
            continue
        a, b = -i["base_score"], -i["candidate_score"]
        tot_a, tot_b = tot_a + a, tot_b + b
        timed[q] = (a, b)
        ratio = b / a if a else None
        if abs(b - a) > min_delta_ms and ratio is not None and abs(ratio - 1) > out.get("swing", 0):
            out["swing"], out["swing_qid"] = round(abs(ratio - 1), 3), q
        if q in control:
            out["within_band"] += 1
            out["untouched"].append({"qid": q, "before_ms": a, "after_ms": b})
            continue
        way, allow = decide_rules.query_move(a, b, band, min_delta_ms, noise.get(q), answered.get(q))
        if way == "within":
            out["within_band"] += 1
            if allow and speed(a, b, band, min_delta_ms) != "within":
                # Beyond the band and the floor, but no further than this
                # query moved with nothing changed: not counted.
                out.setdefault("within_noise", []).append({"qid": q, "before_ms": a, "after_ms": b,
                                                           "noise_ms": allow})
        else:
            out[way].append({"qid": q, "before_ms": a, "after_ms": b, "noise_ms": allow,
                             "ratio": round(ratio, 3) if ratio is not None else None})
    out.update(total_before_ms=round(tot_a, 1), total_after_ms=round(tot_b, 1),
               total_ratio=round(tot_b / tot_a, 3) if tot_a else None)
    # The typical query the change could touch, and how it moved: the gain the keep rule reads when the
    # candidate names no query (decide_rules.measured_gain). It is the typical time
    # (measure_rules.weighted_percentile, each query counted as often as it runs: the candidate
    # Scorecard's `counts`) over the SAME queries on both sides: the ones timed above, less the control. A
    # query the change cannot have touched is the machine's noise and is in no number a keep reads, so it
    # never supplies the gain; a narrowed replay or a query set aside does not move it either. Its noise
    # is the range of that same typical time over the replays of the unchanged model, from each query's
    # time in each of them (compare.with_noise, `times`).
    counts = t.get("counts") or {}
    over = sorted(q for q in timed if q not in control)

    def typical_of(ms: dict[str, float | None]) -> float | None:
        if not over or any(ms.get(q) is None for q in over):
            return None  # a replay that did not time one of them says nothing of their typical time
        return measure_rules.weighted_percentile([(ms[q], counts.get(q) or 1) for q in over], 0.5)
    tb, tc = (typical_of({q: timed[q][k] for q in over}) for k in (0, 1))
    if tb is not None and tc is not None:
        per = ((c.base_totals or {}).get("noise") or {}).get("times") or {}
        replays = max((len(v) for v in per.values()), default=0)
        tn = decide_rules.spread(typical_of({q: (per.get(q) or [None] * replays)[r] for q in over})
                                 for r in range(replays)) or 0.0
        out["typical"] = {"before_ms": round(tb, 1), "after_ms": round(tc, 1), "noise_ms": round(tn, 3),
                          "move": speed(tb, tc, band, min_delta_ms, tn), "over": over}
    # A query a stored table answered whose answer was never compared (its
    # text changed with no declared rewrite, or the base query failed): the
    # table's answer is unchecked. A set-aside one has its own rule.
    out["table_unchecked"] = sorted(q for q, k in (t.get("answered") or {}).items()
                                    if k == "table" and kinds.get(q) not in COMPARED and q not in aside)
    out["blocked"] = bool(out["rows_changed"] or out["broke"] or out["missing"] or out["rows_unverifiable"]
                          or not out["compared"])
    return out


def with_moves(c: values.Comparison, base: values.Scorecard, cand: values.Scorecard, band: float,
               min_delta_ms: float) -> values.Comparison:
    """A replay Comparison with each item's `move`: `faster`, `slower` or
    `within` the noise, by the keep rule's band, floor and the query's
    measured noise (decide_rules.query_move;
    the noise is in the base totals, compare.with_noise, so attach it first)
    over the typical time each side's verdict holds. A query the change
    cannot have touched (decide_rules.untouched) is `within`: it is noise.
    An item either side did not time has no move, and neither has one the
    comparison left out of its time comparison (decide_rules.has_move: not
    deterministic, data moved, answer unchecked or not compared). It is the
    word replay_lists gives every query whose answer held; a changed or
    failed answer is worded too, so the app can show how its time moved."""
    ms = [{v["qid"]: v.get("median_ms") for v in sc.items} for sc in (base, cand)]
    noise, answered = noise_of(c), cand.totals.get("answered") or {}
    control = set(decide_rules.untouched_queries(cand.totals))

    def move(i: dict[str, Any]) -> dict[str, str]:
        q = i["qid"]
        a, b = ms[0].get(q), ms[1].get(q)
        if a is None or b is None or not decide_rules.has_move(i.get("candidate_status")):
            return {}
        if q in control:
            return {"move": "within"}
        return {"move": decide_rules.query_move(a, b, band, min_delta_ms, noise.get(q), answered.get(q))[0]}
    return dataclasses.replace(c, items=[{**i, **move(i)} for i in c.items])


def latency_condition(cond: dict[str, Any], c: values.Comparison, aims: list[str]) -> tuple[bool | None, str]:
    """decide_rules.latency_keep over a replay Comparison, read as its lists
    (replay_lists). What answered each query is the candidate Scorecard's
    `answered` total, which Compare carries."""
    cmp_ = replay_lists(c, cond["band"], cond["min_delta_ms"])
    aside = (cmp_ or {}).get("set_aside") or []
    slow = [f"{s['qid']} {fmt(s['before_ms'])} -> {fmt(s['after_ms'])} ms"
            + (f" (noise {s['noise_ms']:g} ms)" if s.get("noise_ms") else "")
            for s in (cmp_ or {}).get("slower") or []]
    t = c.candidate_totals
    result, reason = decide_rules.latency_keep(cmp_, answered=t.get("answered"), aimed=aims,
                                               aborted=t.get("status") in ("aborted", "incomplete"),
                                               simulated=bool(t.get("simulated")),
                                               changes_code=cond.get("changes_code"))
    named = {"rows_changed": cmp_ and cmp_["rows_changed"], "query_failed": cmp_ and cmp_["broke"],
             "slower": slow, "answers_unchecked": cmp_ and cmp_["missing"] + cmp_["rows_unverifiable"]
             + cmp_["table_unchecked"],
             "data_moved": [q for q in aside if q in aims],
             "no_measured_gain": no_gain_words(cmp_, aims),
             "aim_not_measured": not_measured_words(cmp_ or {}, c, aims),
             "none_from_storage": [q for q, k in (c.candidate_totals.get("answered") or {}).items()
                                   if k == "live" and (not aims or q in aims)],
             "answerer_unknown": [q for q, k in (c.candidate_totals.get("answered") or {}).items()
                                  if k is None and (not aims or q in aims)]}.get(reason or "") or []
    measured = bool(noise_of(c))
    bound = f"{cond['band']:.0%} and {cond['min_delta_ms']:g} ms" + (
        " and its noise" if measured else "; noise not measured")
    within = [f"{s['qid']} {fmt(s['before_ms'])} -> {fmt(s['after_ms'])} ms (noise {s['noise_ms']:g} ms)"
              for s in (cmp_ or {}).get("within_noise") or []]
    control = decide_rules.control_words({s["qid"]: s["after_ms"] - s["before_ms"]
                                          for s in (cmp_ or {}).get("untouched") or []})
    unrecorded = [s["qid"] for s in (cmp_ or {}).get("slower") or []
                  if reason == "slower" and s["qid"] in ((cmp_ or {}).get("sql_unrecorded") or [])]
    said = ((f"; {control}" if control else "")
            + (f"; no SQL recorded on a side, so counted as touched: {', '.join(unrecorded)}"
               if unrecorded else ""))
    if result == "kept":
        gain = decide_rules.measured_gain(cmp_ or {}, aims)
        return True, (f"no answer changed, every answer checked, faster: "
                      f"{', '.join(gain_words(cmp_ or {}, gain))}; no query slower; a move counts beyond {bound}"
                      + (f"; within their noise: {', '.join(within)}" if within else "")
                      + (f"; set aside, data moved: {', '.join(aside)}" if aside else "") + said), reason
    return ({"dropped": False, "undecided": None}[result],
            decide_rules.REASON_WORDS[reason] + (f" ({bound})" if reason == "slower" else "")
            + (f": {', '.join(named)}" if named else "") + said, reason)


def gain_words(cmp_: dict[str, Any], gained: list[str]) -> list[str]:
    """Each thing decide_rules.measured_gain named, with its time before and after."""
    by = {s["qid"]: s for s in cmp_.get("faster") or []}
    t = cmp_.get("typical") or {}
    return [f"{q} {fmt(by[q]['before_ms'])} -> {fmt(by[q]['after_ms'])} ms" if q in by else
            f"{q} {fmt(t.get('before_ms'))} -> {fmt(t.get('after_ms'))} ms" for q in gained]


def not_measured_words(cmp_: dict[str, Any], c: values.Comparison, aims: list[str]) -> list[str]:
    """Each aimed query the comparison holds no measurement of (decide_rules.aims_not_measured), with why:
    how its answer stood on the candidate's Scorecard (`answers`)."""
    kinds, left = c.candidate_totals.get("answers") or {}, decide_rules.left_out(cmp_)

    def why(q: str) -> str:
        k = kinds.get(q)
        if k == "not_run":
            return "the replay was narrowed and did not run it"
        if k == "added":
            return "the base replay did not run it"
        if q in left:
            return decide_rules.LEFT_OUT_WORDS[left[q]]
        return "neither replay holds it" if k is None else "its answer was not compared"
    return [f"{q} ({why(q)})" for q in decide_rules.aims_not_measured(cmp_, aims)]


def no_gain_words(cmp_: dict[str, Any] | None, aims: list[str]) -> list[str]:
    """What a candidate with no measured gain was read on: with queries named, how many of them were
    timed on both sides and found within the band, the floor and their noise; with none, the typical
    query the change could touch, before and after."""
    cmp_ = cmp_ or {}
    if aims:
        near = [s for s in cmp_.get("within_noise") or [] if s["qid"] in aims]
        return [f"none of {', '.join(aims)}"] + [
            f"{s['qid']} {fmt(s['before_ms'])} -> {fmt(s['after_ms'])} ms is within its noise of "
            f"{s['noise_ms']:g} ms" for s in near]
    t = cmp_.get("typical")
    if not t:
        return ["no query was named and no query the change could touch has a time on both sides"]
    return [f"no query was named and {decide_rules.TYPICAL} went {fmt(t['before_ms'])} -> {fmt(t['after_ms'])} ms"
            + (f" (noise {t['noise_ms']:g} ms)" if t.get("noise_ms") else "")]


def simulation_rule(band: float, min_delta_ms: float) -> dict[str, Any]:
    """The simulation's keep rule: the queries the candidate aimed at would be
    answered by a stored table (with none named, more queries would be), none
    of them is predicted slower than it runs today by more than the run's
    band and floor (a stored table can be slower than a quick live query),
    and its builds and cost fit the run's budget (score_simulation's totals).
    The base is the forecast with no table, which is each query's own time."""
    return {"name": "simulation_keep", "instrument": "simulation", "conditions": [
        {"name": "aimed_queries_stored", "check": "aimed_gained", "otherwise": {"total": "stored", "op": "rose"}},
        {"name": "no_aimed_query_slower", "check": "no_slower", "aimed": True, "band": band,
         "min_delta_ms": min_delta_ms},
        {"name": "builds_within_budget", "check": "total", "total": "build_within_budget", "op": "held"},
        {"name": "cost_within_budget", "check": "total", "total": "cost_within_budget", "op": "held"},
    ]}


SIMULATION_RULE = simulation_rule(decide_rules.LATENCY_BAND, decide_rules.MIN_DELTA_MS)
RULES["replay"] = replay_rule()
RULES["simulation"] = SIMULATION_RULE


ANSWER_RULE_NAME, CONFIRM_RULE_NAME = "answer_run_keep", "confirm_check"


def answer_rule(final: bool = False, explanation: str = "", earlier: dict[str, dict[str, str]] | None = None,
                covers: list[str] | None = None, extra: list[str] | None = None) -> dict[str, Any]:
    """The answer run's keep rule: accept.py's, unchanged, one condition per
    rule it checks (boxes/keep_answer.py), each read with the check
    `answer_keep`. `final` is accept's --final (no more reruns: what is short
    of tries is undecided for good). `explanation` is the written reason a
    trigger asks for (accept's `explain`); without it, a candidate that
    fired one is undecided, not kept.

    What only a workflow knows is carried as data, so the stored rule is
    whole: `earlier`, each question an earlier kept edit gained or lost and
    that edit's id ({"gained": {qid: cid}, "lost": {qid: cid}}), which the
    flip trigger reads; and `covers`, the edits kept at search that this
    candidate's answer check also measured beneath it. With `covers` the rule
    has one more condition: those edits lost no question
    (keep_answer.COVERED). A standalone `box.py decide` names neither.
    `extra` names any other rule the keep rule's reading holds
    (keep_answer.extra_rules: the replay's "rows held"), each a condition
    after accept's own, so a rule that failed is never left out."""
    params = {"final": final, "explanation": explanation, "numbers": dict(decide_rules.QUALITY_NUMBERS),
              **({"earlier": earlier} if earlier and (earlier.get("gained") or earlier.get("lost")) else {}),
              **({"covers": list(covers)} if covers else {})}
    return {"name": ANSWER_RULE_NAME, "instrument": "answer", "version": keep_answer.KEEP_RULE_VERSION,
            "conditions": [{"name": n, "check": "answer_keep", "rule": r, "params": params}
                           for n, r in keep_answer.RULE_NAMES]
            + [{"name": decide_rules.rule_code(k), "check": "answer_keep", "rule": k, "params": params}
               for k in extra or []]
            + ([{"name": keep_answer.COVERED_NAME, "check": "answer_keep", "rule": keep_answer.COVERED,
                 "params": params}] if covers else [])}


def confirm_rule(search_kept: bool, final: bool = True) -> dict[str, Any]:
    """The confirm check's rule (decide_rules.confirm_quality): the kept
    edits together, on every question, against the baseline check. One
    condition, which holds, fails or could not be read, with the rule's own
    reason code. `search_kept`: every edit it confirms was kept at its search
    check, so the check shows no harm (no question lost); otherwise it shows
    the gain (the score rises). The keep rule under it runs as final. It is
    also the rule of the edits kept at search that an answer candidate's
    check covered: there `final` is that check's own (whether its reruns
    were used up), so the rule reads the keep rule as the check read it."""
    params = {"final": bool(final), "search_kept": bool(search_kept), "numbers": dict(decide_rules.QUALITY_NUMBERS)}
    return {"name": CONFIRM_RULE_NAME, "instrument": "answer", "version": keep_answer.KEEP_RULE_VERSION,
            "conditions": [{"name": keep_answer.CONFIRM_NAME, "check": "answer_keep", "rule": keep_answer.CONFIRM,
                            "params": params}]}


RULES["answer"] = answer_rule()
