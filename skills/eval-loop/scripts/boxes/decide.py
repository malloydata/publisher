"""Decide: a Comparison and a keep rule in, a Decision out. Pure.

A keep rule is data: a name and a list of conditions. Each condition names
one of five checks, which read only the comparison:

  all_judged    no item is judged on one side only (moved `undecided`). The
                totals of two sides are over the items each could judge, so
                they compare only when those are the same items.

  aimed_gained  every item the candidate aimed at moved `gained`. With no
                aimed items, the `otherwise` total check applies instead.
  no_move       no item moved from a status in `from` to one in `to`.
  total         a total compared base to candidate: `rose` (higher) or
                `held` (not lower).
  answer_keep   one of accept.py's rules for the answer run, read from a
                pooled Comparison by boxes/keep_answer.py (`rule` names it),
                or `doubt` (a doubted key decides it) or `explain` (a
                trigger needs a written reason). See answer_rule below.

Each condition holds, fails, or cannot be read (a total is missing, or an
aimed item is undecided or not in the comparison). A condition marked
`required` must be read before any other counts. The result:
  undecided  a required condition could not be read, or none failed and
             one could not be read; the reason says what is missing.
             Decide never measures to fill it.
  dropped    a condition failed. The reason names each failed condition
             and every item that moved `lost`.
  kept       every condition held.

RULES holds one rule per instrument: the search check's and the answer run's.
"""
from __future__ import annotations

from typing import Any

from boxes import values
from boxes.compare import moves
from boxes import keep_answer

SEARCH_RULE: dict[str, Any] = {
    "name": "search_check_keep",
    "instrument": "search",
    "conditions": [
        {"name": "every_item_judged", "check": "all_judged", "required": True},
        {"name": "aimed_items_improve", "check": "aimed_gained",
         "otherwise": {"total": "recall_exact", "op": "rose"}},
        {"name": "no_found_item_lost", "check": "no_move", "from": ["ready", "shaky"], "to": ["miss"]},
        {"name": "exact_recall_holds", "check": "total", "total": "recall_exact", "op": "held"},
    ],
}
RULES = {"search": SEARCH_RULE}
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


def evaluate(cond: dict[str, Any], c: values.Comparison, aims: list[str]) -> tuple[bool | None, str]:
    check = cond["check"]
    if check == "total":
        return total_check(c, cond["total"], cond["op"])
    if check == "aimed_gained":
        if not aims:
            o = cond["otherwise"]
            ok, detail = total_check(c, o["total"], o["op"])
            return ok, f"no aimed items, so {detail}"
        by = {i["qid"]: i["moved"] for i in c.items}
        unread = [q for q in aims if by.get(q) in (None, "undecided")]
        not_gained = [q for q in aims if by.get(q) in ("lost", "same")]
        if not_gained:
            return False, f"aimed items did not improve: {', '.join(not_gained)}"
        if unread:
            return None, f"aimed items not judged on both sides: {', '.join(unread)}"
        return True, f"every aimed item improved ({len(aims)})"
    if check == "all_judged":
        one = [i["qid"] for i in c.items if i["moved"] == "undecided"]
        if one:
            return None, f"{len(one)} item(s) judged on one side only: {', '.join(one)}; measure that side again"
        return True, "every item judged on both sides or neither"
    if check == "no_move":
        hit = [i["qid"] for i in c.items
               if i["base_status"] in cond["from"] and i["candidate_status"] in cond["to"]]
        frm, to = " or ".join(cond["from"]), " or ".join(cond["to"])
        if hit:
            return False, f"{len(hit)} item(s) went from {frm} to {to}"
        return True, f"no item went from {frm} to {to}"
    if check == "answer_keep":
        return keep_answer.condition(cond, c, aims)
    raise ValueError(f"Invalid keep rule condition {cond.get('name')!r}: unknown check {check!r}. "
                     f"Fix: use all_judged, aimed_gained, no_move, total or answer_keep.")


def decide(c: values.Comparison, rule: dict[str, Any], aims: list[str] | None = None,
           candidate_id: str = "", at: str = "") -> values.Decision:
    if rule.get("instrument") != c.instrument:
        raise ValueError(f"Refused: rule {rule.get('name')!r} is for the {rule.get('instrument')} instrument, "
                         f"and the comparison is of {c.instrument}.")
    aims = list(aims or [])
    conds = []
    for cond in rule["conditions"]:
        held, detail = evaluate(cond, c, aims)
        conds.append({"name": cond["name"], "held": held, "detail": detail})
    lost = moves(c, "lost")
    unread = [x for x, cond in zip(conds, rule["conditions"]) if cond.get("required") and x["held"] is None]
    if unread:
        result = "undecided"
        reason = "undecided: " + "; ".join(x["detail"] for x in unread)
    elif any(x["held"] is False for x in conds):
        result = "dropped"
        reason = "dropped: " + "; ".join(x["detail"] for x in conds if x["held"] is False)
        if lost:
            reason += f"; items lost ({len(lost)}): {', '.join(lost)}"
    elif any(x["held"] is None for x in conds):
        result = "undecided"
        reason = "undecided: " + "; ".join(x["detail"] for x in conds if x["held"] is None)
    else:
        result = "kept"
        reason = "kept: " + "; ".join(x["detail"] for x in conds)
    return values.Decision(comparison_id=c.id, candidate_id=candidate_id, result=result, rule=rule,
                           aims=aims, conditions=conds, lost=lost, reason=reason, at=at)


def answer_rule(final: bool = False, explanation: str = "") -> dict[str, Any]:
    """The answer run's keep rule: accept.py's, unchanged, one condition per
    rule it checks (boxes/keep_answer.py), each read with the check
    `answer_keep`. `final` is accept's --final (no more reruns: what is short
    of tries is undecided for good). `explanation` is the written reason a
    trigger asks for (accept's `explain`); without it, a candidate that
    fired one is undecided, not kept."""
    params = {"final": final, "explanation": explanation, "numbers": dict(keep_answer.NUMBERS)}
    return {"name": "answer_run_keep", "instrument": "answer", "version": keep_answer.KEEP_RULE_VERSION,
            "conditions": [{"name": n, "check": "answer_keep", "rule": r, "params": params}
                           for n, r in keep_answer.RULE_NAMES]}


RULES["answer"] = answer_rule()
