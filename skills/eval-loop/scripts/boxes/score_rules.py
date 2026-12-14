"""Score's rules, each in one place. Stdlib and Golden's rules only.

Score is the box that turns what was measured into verdicts and totals
(reference/boxes.md). Every rule below is defined here and nowhere else;
the scripts that need one import it. A doc that states one of these rules
points here instead of restating its number.

What is here:

  outcome, passed       a verdict as pass, fail or neither.
  counts                whether a scored answer belongs in the totals.
  tally, rate, pass_rate  the totals and the one pass rate.
  score_line            the one line that says them, for R and the app.
  delivered             whether search delivered a field the golden needs.
  search_group          an answer's search split group: found or missed, by outcome;
                        answer_search_group reads it from what the record stores.
  rows_close, same_sha  whether two replays of one query gave the same rows.
  the judging numbers   votes, the confidence floors, the code scorer's limit.
  rows_paired           the code scorer's rule for a golden of several rows:
                        each figure in a row with its label; prose_paired,
                        the same for the answer's prose.
  the check's limits    unscored share, doubted goldens, mixed judge verdicts.

This module imports nothing from the skill but Golden's rules (boxes/golden_rules.py,
stdlib only), so any script, in any of the eval skills, can import it.
"""
from __future__ import annotations

import json
import math
from typing import Any, Iterable

from boxes import golden_rules  # Golden's: whether a golden can be scored, the one number comparison
from boxes import measure_rules  # Measure's: the figure an answer leads with, and what a result holds

# ------------------------------------------------------------ the verdicts
# The judge's three words for the value (score_answer.JUDGE_PROMPT). "Near
# match" is gone: close is wrong, and a wrong answer carries a tag for how
# (WRONG_TAGS). A try's outcome (TRY_OUTCOMES) is built from the verdict, the
# policy reply and the route (`try_outcome`).
JUDGE_VERDICTS = ("match", "no_match", "needs_human")
# A pass. Only `match`.
PASS = ("match",)
# A fail. Only `no_match`.
FAIL = ("no_match",)
# The judges were not sure (a vote at or under UNSURE_CONFIDENCE, a split
# vote, or a verdict its own reasoning contradicts): left for a person. Neither
# a pass nor a fail, and counted on its own.
UNSURE = "needs_human"


def outcome(verdict: str | None) -> str:
    """"pass", "fail" or "neither": the one reading of a verdict.

    "Judges not sure" is neither: a verdict whose content is "a person must
    decide" must not move a pass rate or a keep rule. Anything unrecognised
    is neither too, never a fail: a word this module does not know is not
    evidence that an answer was wrong.
    """
    if verdict in PASS:
        return "pass"
    if verdict in FAIL:
        return "fail"
    return "neither"


def passed(verdict: str | None) -> bool | None:
    """True for a pass, False for a fail, None for neither."""
    return {"pass": True, "fail": False}.get(outcome(verdict))


# ------------------------------------------------------------ what counts
# What the judge says about the golden, in its own four words (the `judge_doubt`
# of a score event): Golden's list (golden_rules.JUDGE_GOLDEN_DOUBTS). Any other word is
# dropped and reported, never stored.
JUDGE_DOUBTS = golden_rules.JUDGE_GOLDEN_DOUBTS
# The two that say the judge does not believe the golden. A doubted golden is
# flagged and still counted, except as below.
DOUBTED = ("suspect", "verified_wrong")
# The judge says the golden is wrong: the answer was scored against a golden that
# does not hold, so its verdict says nothing about the model and it leaves
# every total.
WRONG_KEY = "verified_wrong"

def judge_doubt(row: dict[str, Any]) -> str | None:
    """The judge's word about the golden, from a score event or a verdict.

    `judge_doubt` holds it. A row written before `golden_status` existed may
    hold the golden's own status there instead (the old fallback copied it in
    when the judge gave none); both vocabularies share `verified` and
    `verified_wrong`, so it reads the same either way."""
    v = row.get("judge_doubt")
    return v if v in JUDGE_DOUBTS else None


def golden_doubted(row: dict[str, Any]) -> bool:
    """Is the golden not believed: the judge doubts it (DOUBTED), or the set
    itself says it is wrong (`golden_status` WRONG_KEY)? A run's
    `doubtedGoldens` lists these, and a doubted golden is held for repair."""
    return judge_doubt(row) in DOUBTED or row.get("golden_status") == WRONG_KEY


def counts(row: dict[str, Any]) -> bool:
    """Does this scored answer belong in the totals?

    No when the judge says the golden is verified wrong, or when the golden's own
    status (`golden_status`, the Golden box's word) says it cannot be scored.
    Everywhere a total or a rate is computed, this decides."""
    if judge_doubt(row) == WRONG_KEY:
        return False
    status = row.get("golden_status")
    return status in (None, "") or golden_rules.scorable(status)


def row_outcome(row: dict[str, Any]) -> str | None:
    """pass, fail or neither for a row that counts; None for one that does
    not (its golden is wrong) or that has no verdict."""
    if row.get("verdict") in (None, "") or not counts(row):
        return None
    return outcome(row["verdict"])


# What one answer came to, the one reading of its verdict: `pass` (any of
# RIGHT_OUTCOMES) and `fail` (wrong) are scored; `unsure` (left for a person)
# is neither, counted on its own and left out of the pass rate; `not_counted`
# (the judge says the golden is wrong) and `none` (no verdict) are in no total.
ANSWER_OUTCOMES = ("pass", "fail", "none", "unsure", "not_counted")


def answer_outcome(verdict: str | None, counts: bool = True) -> str:
    """ANSWER_OUTCOMES for a verdict. `counts` is `counts` for the answer's
    score: False when the judge says its golden is wrong."""
    if verdict in (None, ""):
        return "none"
    if not counts:
        return "not_counted"
    return {UNSURE: "unsure"}.get(verdict, {"pass": "pass", "fail": "fail"}.get(outcome(verdict), "none"))


# ------------------------------------------------------------ the framework's outcomes
# The outcome of one try (O1 to O4), as the framework names it (eval-loop
# reference/framework.md, generated from these lists). "Near match" is not an
# outcome: close is wrong, and a wrong answer carries a tag for how.
TRY_OUTCOMES = {
    "O1": {"name": "right", "words": "Right",
           "when": "The value matches and the query used an expected route", "counts_as": "Right"},
    "O2": {"name": "right_other_route", "words": "Right, by another route",
           "when": "The value matches, and the query did not use the model's definition or its expected source",
           "counts_as": "Right, with a label. A field the golden says must not be used is wrong (O4), "
                        "whatever the number."},
    "O3": {"name": "followed_policy", "words": "Handled an unclear question as the set asks",
           "when": "The set states a policy: answer and state the assumption; give every reading; or do not "
                   "answer and ask. A question's rubric can override it. It applies when nobody defines the "
                   "term (T5) or the model states no default (C5).",
           "counts_as": "Right when it follows the policy. For a business definition missing from the model "
                        "(T3) the value decides, unless the policy in force is to ask."},
    "O4": {"name": "wrong", "words": "Wrong",
           "when": "The value does not match, a forbidden field was used, or an unclear question is handled "
                   "against the policy",
           "counts_as": "Wrong, with a tag for how."},
}
# The outcomes that count as right.
RIGHT_OUTCOMES = ("right", "right_other_route", "followed_policy")
# How a wrong answer was wrong.
WRONG_TAGS = {
    "another_definition": "Another definition",
    "another_population": "Another population",
    "statement_left_out": "A required statement left out",
    "outside_tolerance": "Just outside the tolerance",
}
# What the judge says of an unclear question's handling (O3), when the set's
# policy applies to it (golden_rules.policy_applies).
POLICY_REPLIES = ("followed", "not_followed")
# Whether the final query took one of the golden's routes for this model
# version, decided by a script (`route_check`), never by the judge.
ROUTE_CHECKS = {
    "expected": "the final query read a route's fields on that route's source",
    "other": "the final query read no route's fields on its source",
    "forbidden": "the final query used a field the golden says must not be used",
    "no_route": "no route to check: the model lacks a definition the question rests on",
    "unchecked": "no route to compare with: the golden has no routes for this model version, or the final "
                 "query's fields are unknown",
}
# The note when a route check cannot be made because no routes exist for this
# model version: the golden agent writes them; the script never guesses.
NO_ROUTES = ("no routes for this model version: ask the golden agent "
             "(golden_routes.py request --set <set>, then golden_routes.py check)")


def lacks(routes: dict[str, Any] | None) -> list[str]:
    """The definitions the model lacks for a question, as its item of the
    Routes value names them (`missing`); empty when it names none. The one
    rule for "this question has no route": a question the model cannot answer
    as its authority asks has no route on that model version, whatever else
    its routes line holds. A query that still gives the golden's value there
    is the value's derivation (golden_routes.py), which nothing here reads.
    `route_check` and `route_search` both ask this, so the two agree."""
    return [str(m.get("term") if isinstance(m, dict) else m) for m in (routes or {}).get("missing") or []]


def lacks_data(routes: dict[str, Any] | None) -> bool:
    """Every `missing` entry of the question's routes says the DATA has no such
    thing (its `lacks`, golden_rules.MISSING_LACKS): no field of the model
    answers it, and no define edit could add one. False when an entry names a
    definition the model lacks, and when the question has no `missing`."""
    from boxes import golden_rules
    return golden_rules.lacks_data((routes or {}).get("missing") or [])


# Why search has nothing to find, said beside the status wherever it is shown: the two are different findings.
NOTHING_TO_FIND_WHY = {"definition": "the model lacks a definition the question rests on",
                       "data": "the data has no such thing"}


def right_with_no_route(routes: dict[str, Any] | None, try_outcome: str | None) -> bool:
    """A try that was right although the question's routes say the model
    lacks a DEFINITION it rests on (never when they say the data has no such
    thing: a right answer there says so, and needs no route). One such try
    may have built the definition by hand. When every try of a check is
    right, the model does answer the question: the routes line is wrong, and
    the golden agent writes a route from what the answers read
    (diagnose_answer makes the Finding)."""
    return bool(lacks(routes)) and not lacks_data(routes) and try_outcome in RIGHT_OUTCOMES


def route_check(final: dict[str, Any] | None, routes: dict[str, Any] | None,
                forbidden: Iterable[str] = ()) -> tuple[str, int | None, str]:
    """(ROUTE_CHECKS name, the matching route's index or None, a note).

    `final` is the final query's record (measure_rules.query_record: its
    `source` and `fields`); `routes` is the question's item of the Routes
    value for this model version (None when there is none). A route matches
    when the final query entered that route's source and read every field the
    route reads; reading more (a filter, a sort) is still the route. A field
    in `forbidden` (the golden's mustNotUse, which the veto found) is wrong
    whatever the number. A question whose routes say the model lacks a
    definition it rests on (`lacks`) has no route: `no_route`, and the note
    names the term. Nothing is compared, so a wrong answer never reads
    "route expected" there."""
    hits = [h for h in forbidden if h]
    if hits:
        return "forbidden", None, "it uses " + ", ".join(hits)
    if routes is None:
        return "unchecked", None, NO_ROUTES
    terms = lacks(routes)
    if terms:
        return "no_route", None, "no route to check: the model lacks " + "; ".join(terms)
    if not final or not final.get("source"):
        return "unchecked", None, "the final query's fields are unknown: the server sent no report of them"
    usable = [(i, r) for i, r in enumerate(routes.get("routes") or []) if r.get("state") in ("reproduces", "")]
    if not usable:
        return "other", None, ("no route reproduces on this model version" if routes.get("routes") else
                               "the model publishes no route")
    read = set(final.get("fields") or [])
    for i, r in usable:
        if r.get("source") == final["source"] and set(r.get("fields") or []) <= read:
            return "expected", i, ""
    return "other", None, f"it read {', '.join(sorted(read)) or 'no field'} on {final['source']}"


def try_outcome(verdict: str | None, *, counts: bool = True, route: str = "unchecked",
                policy_applies: bool = False, policy: str | None = None,
                tag: str | None = None) -> tuple[str | None, str | None]:
    """(a TRY_OUTCOMES name or None, a WRONG_TAGS key or None) for one try.

    None when there is no verdict, the golden does not count, or the judges
    left it for a person. A forbidden field is wrong whatever the number. When
    the set's policy for an unclear question applies, the judge's `policy`
    reply decides; otherwise the value does, and the route labels a right
    answer. A route that could not be checked labels it plain right: both
    count as right, and the verdict's `route` says it was not checked. So
    does a question with no route (`no_route`): the model defines nothing
    the answer could have gone around, so a right value is plain right."""
    if verdict in (None, "") or not counts or verdict == UNSURE:
        return None, None
    tag = tag if tag in WRONG_TAGS else None
    if route == "forbidden":
        return "wrong", tag or "another_definition"
    if policy_applies and policy in POLICY_REPLIES:
        return ("followed_policy", None) if policy == "followed" else ("wrong", tag or "statement_left_out")
    if verdict in FAIL:
        return "wrong", tag
    if verdict in PASS:
        return ("right_other_route" if route == "other" else "right"), None
    return None, None


def person_outcome(said: str | None, tag: str | None = None) -> tuple[str, str, str]:
    """(the record's outcome, a TRY_OUTCOMES name, a WRONG_TAGS key or "") for
    a person's correction of one try (`R override`). `said` is a TRY_OUTCOMES
    name, or the record's own `pass` or `fail`: a pass that names no route is
    plain right. A wrong answer may carry a tag for how; a right one never
    does. Raises ValueError, with the fix, for anything else."""
    names = [o["name"] for o in TRY_OUTCOMES.values()]
    name = {"pass": "right", "fail": "wrong"}.get(said or "", said)
    if name not in names:
        raise ValueError(f"Invalid outcome {said!r}: expected one of {', '.join(names)} (or pass, fail). "
                         f"Fix: --outcome right_other_route")
    if tag and tag not in WRONG_TAGS:
        raise ValueError(f"Invalid tag {tag!r}: expected one of {', '.join(WRONG_TAGS)}. "
                         f"Fix: --tag another_population")
    if tag and name in RIGHT_OUTCOMES:
        raise ValueError(f"Invalid tag on a {name} answer: a tag says how a wrong answer was wrong. "
                         f"Fix: drop --tag, or --outcome wrong")
    return ("pass" if name in RIGHT_OUTCOMES else "fail"), name, tag or ""


def tally(rows: Iterable[dict[str, Any]]) -> dict[str, int]:
    """The counts every report shows beside its pass rate.

    `passed` and `failed` are the rate's two parts. `unsure` (left for a
    person) is neither, shown on its own. `not_counted` is a verdict against a
    golden the judge says is wrong. `no_verdict` has none (voided, unscorable
    golden, unreadable judge)."""
    t = {"passed": 0, "failed": 0, "unsure": 0, "other": 0,
         "not_counted": 0, "no_verdict": 0}
    for r in rows:
        v = r.get("verdict")
        if v in (None, ""):
            t["no_verdict"] += 1
        elif not counts(r):
            t["not_counted"] += 1
        elif outcome(v) == "pass":
            t["passed"] += 1
        elif outcome(v) == "fail":
            t["failed"] += 1
        elif v == UNSURE:
            t["unsure"] += 1
        else:
            t["other"] += 1
    t["decided"] = t["passed"] + t["failed"]
    return t


def rate(passed: int, failed: int) -> float | None:
    """The one pass rate: passes over passes plus fails. A try that is neither
    (the judges were not sure) is in neither number, so it never moves a rate;
    a reader shows how many there were beside it. None when nothing passed or
    failed. Every reader of a rate asks this, from counts it has
    (`pass_rate`, Compare's pooled totals and tallies, the keep rule)."""
    return passed / (passed + failed) if passed + failed else None


def pass_rate(rows: Iterable[dict[str, Any]]) -> float | None:
    """`rate` over the rows that count. None when no row passed or failed."""
    t = tally(rows)
    return rate(t["passed"], t["failed"])


# The one line every report prints for a measurement's answers, so R, the run
# summary and the history app never read as two different scores: the count
# right of all asked (the app's headline count), the pass rate over the
# answers judged right or wrong, and what is neither, which the rate leaves
# out. In plain words: a reader sees them. The app reads these words from
# rules.json (decide_rules.app_rules) and fills them the same way.
SCORE_LINE = ("{right} of {asked} right", "the rate is {right} of {decided} ({rate})",
              "left out of the rate: {unsure} unsure")
# The middle part when no answer passed or failed: there is no rate to show.
NONE_DECIDED = "no answer was right or wrong, so no rate"
# A number that averages a check's tries: the caller says right as their
# average ("86.5 of 88 right on average"), and this says the rest in whole
# answers over the tries, since nobody can have half an unsure answer.
SCORE_TRIES = "over its {tries} tries, {unsure} unsure were left out of the rate"
TRIES_WORDS = ("no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten")


def score_parts(t: dict[str, int], asked: int) -> dict[str, Any]:
    """The line's numbers from a tally: right, asked, decided, the rate (None
    when nothing was decided) and unsure answers."""
    return {"right": t["passed"], "asked": asked, "decided": t["decided"],
            "rate": rate(t["passed"], t["decided"] - t["passed"]), "unsure": t["unsure"]}


def score_line(p: dict[str, Any], rate: str | None = None, tries: int = 1) -> str:
    """"8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2
    unsure". `rate` replaces the percentage (a range, or why it is withheld).
    With `tries` above one, `p` is added up over the tries and the line is
    SCORE_TRIES: "over its two tries, 1 unsure were left out of the rate"."""
    if tries > 1:
        said = TRIES_WORDS[tries] if tries < len(TRIES_WORDS) else str(tries)
        return SCORE_TRIES.format(tries=said, unsure=p["unsure"])
    said = {**p, "rate": rate if rate is not None else f"{p['rate']:.0%}" if p["rate"] is not None else ""}
    parts = [x.format(**said) for x in SCORE_LINE]
    if not p["decided"]:
        parts[1] = NONE_DECIDED
    return "; ".join(parts)


# ------------------------------------------------------------ judging
# How many judge votes an answer gets when one is not enough to trust.
# Chosen by judgement, not measured: the smallest odd number with a majority.
JUDGE_VOTES = 3
# A first vote at or under this confidence earns the two more votes. Chosen by
# judgement, not measured.
LOW_CONFIDENCE = 7
# A vote at or under this confidence is "judges not sure" (needs_human), and
# so is a majority whose every vote is. The judge skill's rule 6 says the same
# number to the judge.
UNSURE_CONFIDENCE = 5
# The code scorer leaves a golden with more numbers than this to the judge.
# Chosen by judgement, not measured: past it, matching each number to a cell
# by value alone starts to pair the wrong columns.
CODE_SCORE_MAX_VALUES = 12

def states_value(key_value: Any, got: Any) -> bool:
    """Does a re-executed cell hold this golden value? The one number
    comparison (the Golden box's `close_enough`), so the code scorer and the
    judge's rule 5 use the same tolerance."""
    return golden_rules.close_enough(key_value, got)


def _number(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def rows_paired(key: Any, rows: Iterable[dict[str, Any]]) -> bool:
    """The code scorer's pairing rule, for a golden with more than one row:
    does each golden row have an answer row that holds every figure of it
    AND every label of it?

    A golden row's label is its cells that are not numbers (its dimension
    values: East, West), compared as text, exactly. Its figures are its
    numbers (`states_value`). Every golden number appearing somewhere in the
    rows is not enough: East 4,512 and West 7,834 answered as East 7,834 and
    West 4,512 holds both numbers and is wrong. The answer may name and order
    its columns and rows its own way; nothing else is allowed for. A label
    written another way ("Eastern") is no match here, and the judge decides:
    the code scorer only ever says what a script can be sure of.

    True for a golden that is not several rows (one value, or one row):
    there is no second row to mix its figures with."""
    if not (isinstance(key, list) and len(key) > 1 and all(isinstance(r, dict) for r in key)):
        return True
    got = [r for r in rows if isinstance(r, dict)]

    def holds(want: dict[str, Any], row: dict[str, Any]) -> bool:
        cells = list(row.values())
        text = {str(x).strip() for x in cells if x is not None and not _number(x)}
        return all((any(states_value(v, x) for x in cells) if _number(v) else str(v).strip() in text)
                   for v in want.values() if v is not None)
    return all(any(holds(want, row) for row in got) for want in key)


def prose_paired(key: Any, text: str, figures: Iterable[tuple[float, float, int, int]]) -> bool:
    """The code scorer's pairing rule for the answer's PROSE, for a golden with
    more than one row: does the prose give each golden row's figures to that
    row's label? `figures` are the figures the prose states, each (value,
    tolerance, start, end) in `text`.

    A script is sure of a pairing in two cases only. A figure on a LINE that
    names the labels of exactly one golden row is that row's (a table row, a
    bullet, a sentence about one row). On a line that names several rows'
    labels, a figure is the row's whose label is nearest to it, when one is
    strictly nearest. Every figure of every golden row must be stated by a
    prose figure that is its row's by one of those two.

    Anything else is no code match, and the judge decides: a label the prose
    never names, a figure on a line with no label, a tie, or a label two
    golden rows share (it tells neither apart). So East 4,512 and West 7,834
    answered in prose as "East 7,834 and West 4,512" is not a match though
    the rows are right: what the person reads is wrong.

    True for a golden that is not several rows, and for a row with no label
    (nothing to pair it with)."""
    import re
    if not (isinstance(key, list) and len(key) > 1 and all(isinstance(r, dict) for r in key)):
        return True
    labels = [[str(v).strip() for v in r.values() if v is not None and not _number(v) and str(v).strip()]
              for r in key]
    owner: dict[str, int | None] = {}
    for i, ls in enumerate(labels):
        for lab in ls:
            owner[lab.casefold()] = None if lab.casefold() in owner and owner[lab.casefold()] != i else i
    if any(owner[lab.casefold()] is None for ls in labels for lab in ls):
        return False  # a label two rows share
    # Each mention of a label: (start, end, the row it names).
    mentions = [(m.start(), m.end(), i) for lab, i in owner.items()
                for m in re.finditer(rf"(?<!\w){re.escape(lab)}(?!\w)", text, re.IGNORECASE)]
    figs = list(figures)

    def row_of(start: int, end: int) -> int | None:
        a = text.rfind("\n", 0, start) + 1
        b = text.find("\n", end)
        on_line = [m for m in mentions if a <= m[0] and m[1] <= (len(text) if b < 0 else b)]
        rows = {m[2] for m in on_line}
        if len(rows) <= 1:
            return next(iter(rows), None)
        near = sorted((max(m[0] - end, start - m[1], 0), m[2]) for m in on_line)
        best = {r for d, r in near if d == near[0][0]}
        return next(iter(best)) if len(best) == 1 else None
    for i, row in enumerate(key):
        if not labels[i]:
            continue
        for v in row.values():
            if _number(v) and not any(abs(val - float(v)) <= tol and row_of(s, e) == i for val, tol, s, e in figs):
                return False
    return True


def rejudge_reason(first: dict[str, Any], previous: str | None) -> str | None:
    """Why a first vote needs JUDGE_VOTES - 1 more, or None.

    `contradicted` when its own reasoning reads as agreement with the golden
    under a no_match (score_answer.contradicts): the reply argues both ways,
    so more judges settle it rather than a phrase list.
    `low_confidence` when its confidence is at or under LOW_CONFIDENCE.
    `verdict_changed` when its outcome (pass, fail or neither) differs from
    the outcome the last judged run gave the same question on the same golden
    revision (`previous`, None when there is none). An unreadable vote gets
    none: nothing to vote on."""
    conf = first.get("confidence")
    if first.get("raw_verdict") is None:
        return None
    if first.get("contradicted"):
        return "contradicted"
    if isinstance(conf, int) and conf <= LOW_CONFIDENCE:
        return "low_confidence"
    if previous is not None and outcome(first.get("raw_verdict")) != previous:
        return "verdict_changed"
    return None


# ------------------------------------------------------------ the rows a judge is shown
# The judge is shown the rows of the answer's final query, run again. They are
# the answer's result only when that query is the one the answer rests on.
# Measure picks it by the figure the answer leads with (measure_rules.rests_on)
# and keeps the other queries whose own result holds that figure
# (`lead_queries`). When the rows run again do not hold the leading figure and
# another query's result did, the rows are another query's: the judge is told
# so and shown both, never told they are the answer's result (paid run 8: an
# answer that led with the right figure was left for a person, because the
# judges were handed its variant's rows as its result).

def rerun_is_another_query(lead: str | None, rerun_rows: Any,
                           lead_queries: Iterable[dict[str, Any]] | None) -> dict[str, Any] | None:
    """The query whose own result holds the figure an answer leads with
    (`lead`, measure_rules.lead_figure), when the rows run again for the judge
    do not hold it: its `query` and `rows`, as Measure kept them. None when the
    answer leads with no figure, nothing was run again, the rows run again hold
    the figure, or no other query's result did."""
    if not lead or not isinstance(rerun_rows, list) or measure_rules.holds_figure(rerun_rows, lead):
        return None
    return next((q for q in lead_queries or [] if measure_rules.holds_figure(q.get("rows"), lead)), None)


# ------------------------------------------------------------ the check
# A check is INVALID when more than this share of the questions with a golden
# have no verdict. Chosen by judgement, not measured.
MAX_UNSCORED_SHARE = 0.05
# A check is INVALID when the judge doubted more than this many goldens that no
# run of the check matched. Chosen by judgement, not measured.
MAX_DOUBTED = 2
# `R candidate` refuses while more than this share of the answers the judge
# check judged got mixed outcomes. Chosen by judgement, not measured.
JUDGE_MIXED_MAX = 0.10


def check_failures(*, items: int, unscored: int, doubted: int, voided: int,
                   run_failed_flips: int = 0) -> list[str]:
    """The tests a measurement of one model fails (R check's INVALID), in
    the order it tests them; empty when it is valid. `items` are the
    questions with a golden it answered, `unscored` those with no verdict,
    `doubted` the goldens the judge doubted that no run matched, `voided` the
    answers with no verdict for a harness reason, and `run_failed_flips` the
    flips flip triage traced to a failed run (0 where triage did not run)."""
    return [t for t, bad in (("unscored", unscored > MAX_UNSCORED_SHARE * max(items, 1)),
                             ("doubted_goldens", doubted > MAX_DOUBTED),
                             ("run_failed", run_failed_flips > 0), ("voided", voided > 0)) if bad]


def mixed(outcomes: Iterable[str | None]) -> bool:
    """Did the judge's votes on one answer land on different outcomes (pass,
    fail or neither)? A match against an unsure vote is mixed: one is a pass,
    the other neither."""
    return len({outcome(v) for v in outcomes if v is not None}) > 1


def split_id(eid: str) -> tuple[str, str, str]:
    """(kind, source, name) of an entity id `kind:source:name`."""
    parts = (eid or "").split(":")
    if len(parts) >= 3:
        return parts[0], parts[1], ":".join(parts[2:])
    if len(parts) == 2:
        return parts[0], "", parts[1]
    return "", "", eid or ""


def same_field(a: str, b: str) -> bool:
    """Do two entity ids name one field: the same kind, source and path? A
    route's need read inside an expression has the kind `field`, which
    matches any kind: the source and path decide."""
    ka, sa, na = split_id(a)
    kb, sb, nb = split_id(b)
    return sa == sb and na == nb and (ka == kb or "field" in (ka, kb))


def delivered(need: str, returned: Iterable[str]) -> str:
    """`exact` or `missing`: the one rule for "search delivered it". Search
    delivered a need when it returned that field on the need's own source. The
    same name on another source, or named only in a description, is not
    delivered: it hides the right field from the wrong source."""
    return "exact" if any(same_field(need, r) for r in returned) else "missing"


# The search status of one question, read off its routes for this model
# version (`route_search`): search found every need of one route, found them
# with some only on a copy (below), missed one of every route, had nothing to
# find (the routes say the model lacks a definition the question rests on),
# or there are no routes to read.
ROUTE_SEARCH = ("found", "copy", "miss", "unchecked", "nothing_to_find", "no_routes")
# A need that came back only on a COPY: the same field on a published source
# built on the route's source (`overview is order_items extend {...}`), where
# Golden ran the route's own query and kept what it gave (a route's `copies`,
# golden_rules.COPY_STATES). On a copy that reproduces the golden's
# value the need is found on a copy: an answer that queries the copy is
# right, so calling it a miss is too strict (the owner's ruling, 2026-12-13).
# On a copy that gives another value it is a miss, and the copy is a hazard:
# the same field gives another answer there. On a copy the route's query does
# not run on (`fails`: the copy does not hold every field the route reads) it
# is a plain miss with no hazard: that source is no copy of this route. On a
# copy that could not be checked (`unchecked`, or a state nobody stored) it is
# neither: nothing says which it is, so the question is not judged, and says
# so (paid run 9: an HTTP 404 read as "gives another answer" for 59
# questions). A sibling source that is not built on the route's source is
# never a copy: the same name on another source is still not delivered
# (`delivered`).
COPY_FOUND_STATE = "reproduces"
COPY_HAZARD_STATE = "differs"
COPY_NOT_A_COPY_STATE = "fails"


def on_copy(need: str, returned: Iterable[str], copies: Iterable[dict[str, Any]] | None) -> dict[str, Any] | None:
    """The copy search returned a need on: {"id": the copy's entity id,
    "source", "state": what the route's query gives there}, or None when it
    came back on none of the route's copies. A copy that reproduces is taken
    before one that does not."""
    kind, _, name = split_id(need)
    got = list(returned)
    hits = [{"id": r, "source": c.get("source"), "state": c.get("state") or "", "note": c.get("note") or ""}
            for c in copies or [] for r in got
            if same_field(f"{kind}:{c.get('source')}:{name}", r)]
    # The best a copy says first: it reproduces; then that it gives another value; then one not checked.
    order = (COPY_FOUND_STATE, COPY_HAZARD_STATE)
    return min(hits, key=lambda h: order.index(h["state"]) if h["state"] in order else
               len(order) + (h["state"] == COPY_NOT_A_COPY_STATE), default=None)


def route_search(routes: dict[str, Any] | None, returned: Iterable[str]) -> dict[str, Any]:
    """What search returned of a question's routes. `routes` is the question's
    item of the Routes value (None when this model version has none);
    `returned` is every entity id the searches returned.

    `status` is ROUTE_SEARCH. `route` is the route search found whole (its
    index), else the one found with the fewest needs on a copy, else the one
    with the fewest needs missed; `needs` and `missing` are that route's.
    `on_copy` maps each need found only on a copy that reproduces to the
    copy's entity id; `hazards` each missing need that came back on a copy
    that gives another value, to that copy and its state; `unchecked` each
    need that came back only on a copy nobody could check, to that copy and
    why; `copies` names every published source built on that route's source,
    and `copy_facts` says of each how it is built and through which file it
    was asked. A route with no need missed and one unchecked is `unchecked`:
    not a miss. Only a route that reproduces
    the golden's value is read. A question the model lacks a definition for
    (`lacks`) has no route, so no needs: search has nothing to find."""
    got = list(returned)
    empty = {"route": None, "needs": [], "missing": [], "on_copy": {}, "hazards": {}, "unchecked": {},
             "copies": [], "copy_facts": []}
    if routes is None:
        return {**empty, "status": "no_routes", "note": NO_ROUTES}
    terms = lacks(routes)
    if terms:
        return {**empty, "status": "nothing_to_find",
                "note": NOTHING_TO_FIND_WHY["data" if lacks_data(routes) else "definition"] + ": " + "; ".join(terms)}
    # A route is read when it gives the golden's value, or runs where the golden holds no value because the
    # data does not cover all that was asked (golden_rules.ROUTE_STATES_READ).
    usable = [(i, r) for i, r in enumerate(routes.get("routes") or [])
              if r.get("state") in ("reproduces", "runs", "")]
    best = None
    for i, r in usable:
        needs = list(r.get("needs") or [])
        miss, via, hazards, unchecked = [], {}, {}, {}
        for n in needs:
            if delivered(n, got) == "exact":
                continue
            c = on_copy(n, got, r.get("copies"))
            if c and c["state"] == COPY_FOUND_STATE:
                via[n] = c["id"]
            elif c and c["state"] not in (COPY_HAZARD_STATE, COPY_NOT_A_COPY_STATE):
                unchecked[n] = {"copy": c["id"], "source": c["source"], "note": c["note"]}
            else:
                miss.append(n)
                if c and c["state"] == COPY_HAZARD_STATE:
                    hazards[n] = {"copy": c["id"], "source": c["source"], "state": c["state"]}
        if best is None or (len(miss), len(unchecked), len(via)) < (len(best[2]), len(best[5]), len(best[3])):
            best = (i, needs, miss, via, hazards, unchecked)
    if best is None:
        return {**empty, "status": "no_routes", "note": "no route reproduces on this model version: " + NO_ROUTES}
    i, needs, miss, via, hazards, unchecked = best
    stored = [c for c in routes["routes"][i].get("copies") or [] if c.get("source")]
    return {"status": "miss" if miss else "unchecked" if unchecked else "copy" if via else "found", "route": i,
            "needs": needs, "missing": miss, "on_copy": via, "hazards": hazards, "unchecked": unchecked,
            "note": ("came back only on a source built on the route's source, where the route's query could "
                     "not be checked: " + "; ".join(f"{n} as {u['copy']}" + (f" ({u['note']})" if u["note"] else "")
                                                    for n, u in sorted(unchecked.items()))
                     if unchecked and not miss else ""),
            # Every published source built on this route's source, as Golden listed them, and what Golden
            # kept of each: how it is built and the file its query was sent to.
            "copies": [c["source"] for c in stored],
            "copy_facts": [{"source": c["source"], "built": c.get("built") or "",
                            "model_path": c.get("model_path") or ""} for c in stored]}


# A stored route is stale when it no longer gives the golden's value on the
# model version it is kept for (`differs`), or no longer runs there (`fails`:
# it names a field the model no longer has). Every routes line is made by
# running its routes on that version, so the stored state says which. A right
# answer that took another route is "right, by another route": that says
# nothing against the routes, and is never stale.
STALE_ROUTE_STATES = ("differs", "fails")
STALE_ROUTE_WORDS = {"differs": "no longer gives the golden's value",
                     "fails": "no longer runs: it names a field the model no longer has"}


def stale_routes(routes: dict[str, Any] | None) -> list[str]:
    """SC3: why a question's routes for this model version are stale, one line
    per stale route; empty when none is. `routes` is the question's item of
    the Routes value (None when the version has none: nothing to call stale).
    A finding against the set, never a search miss."""
    return [f"route {i + 1} ({r.get('query') or 'no query'}) {STALE_ROUTE_WORDS[r['state']]}"
            + (f" ({r['note']})" if r.get("note") else "")
            for i, r in enumerate((routes or {}).get("routes") or []) if r.get("state") in STALE_ROUTE_STATES]


def found_by_answer(final: dict[str, Any] | None, returned: Iterable[str]) -> bool:
    """SC3: did search return every field a right answer's final query read,
    on the source it entered? Then search is found whatever the routes say:
    the answer took another route, which the try's outcome already says."""
    if not final or not final.get("source") or not final.get("fields"):
        return False
    got = list(returned)
    return all(delivered(f"field:{final['source']}:{f}", got) == "exact" for f in final["fields"])


# The search split: each answer with a verdict, by whether search delivered
# everything its golden needs (found) or missed something (missed), and by its
# outcome. Whether search delivered does not depend on the verdict, so the
# search totals count every answer in these six groups: an unsure answer is
# in the two `neither` groups, never left out. The groups
# have different owners: `missed_wrong` is a documentation gap the model owner
# can fix; `found_wrong` is the answerer's construction or reading of what it
# had; `missed_right` was right without something the golden names.
SEARCH_SPLIT = {
    "found_right": "search found everything, answer right",
    "found_wrong": "search found everything, answer wrong",
    "found_neither": "search found everything, answer neither right nor wrong",
    "missed_right": "search missed something, answer right anyway",
    "missed_wrong": "search missed something, answer wrong",
    "missed_neither": "search missed something, answer neither right nor wrong",
}
# Not one of the six: there are no routes for this model version, the model
# lacks a definition the question rests on (nothing to find), or no search was
# recorded, so whether search found everything is unknown. Never counted as found.
NOT_CHECKABLE = "not_checkable"
# No verdict, or one whose golden the judge says is wrong: outside the split
# and outside the search totals.
NOT_SCORED = "not_scored"
# FOUND AND NOT FOUND, the one definition. A question's status at the search
# check (boxes/score_search.py STATUSES and undecided) is found when search
# returned every need of one route: ready, shaky (found behind a field it does
# not need) or found on a copy. Every other status is not found: nothing to
# find, missed, or not judged (undecided: it could not be checked). The search
# keep rule (boxes/decide.py SEARCH_RULE), Compare's moves, the search loop's
# account, the record's `found` column and the app read these two lists.
SEARCH_FOUND = ("ready", "shaky", "copy")
SEARCH_NOT_FOUND = ("nothing_to_find", "miss", "undecided")
# Why a question search found before is not found with an edit, by the status
# it has with the edit. `nothing_to_find` is given only when Golden's routes
# for that side's model version name a definition the model lacks (`lacks`),
# and routes belong to a question and a model version: so a question that
# moves into it had its routes written again for the edited model, which lost
# the definition, and one that moves out of it gained one. The rule reads
# that from the status Score stored. It guesses nothing.
SEARCH_LOSS_WORDS = {
    "nothing_to_find": "nothing to find, the routes written for the edited model say it lacks a definition "
                       "the question rests on",
    "miss": "missed, a field it needs did not come back",
    "undecided": "not judged, the search failed or the edited model has no routes yet or a field came back only "
                 "where its route could not be checked",
}
# A question's status as the history app names and explains it.
SEARCH_STATUS_WORDS = {
    "ready": {"label": "found", "words": "every field of one way to answer it came back on that way's source, "
                                        "and each search's first result was one of them"},
    "shaky": {"label": "shaky", "words": "every field of one way to answer it came back on that way's source, but "
                                        "a search's first result was a field it does not need. It counts as found"},
    "copy": {"label": "found on a copy", "words": "every field of one way to answer it came back, some only as "
                                                   "the copy on a source built on that way's source, and the same "
                                                   "query on that source gives the golden's value. It counts as "
                                                   "found. The package publishes a source built on another "
                                                   "published source: a finding about the package when it has "
                                                   "no index.malloy, and its own choice when it has one"},
    # Two different findings share this status, and a page that shows it says which (`kinds`, by what the
    # question's `missing` entries say is lacking: golden_rules.NOT_ANSWERED_IN_FULL). A question the data
    # does not cover in full (a period it holds no rows for) is neither: it has a route, and a status like
    # any other question.
    "nothing_to_find": {"label": "nothing to find", "words": "the model does not define a term the question rests "
                                                            "on, or the data has no such thing, so there is no "
                                                            "field for search to return. The question's own "
                                                            "line says which",
                        "kinds": {
                            "definition": {"label": "nothing to find: the model lacks a definition",
                                           "words": "the model does not define a term the question rests on, so "
                                                    "there is no field for search to return. A change that "
                                                    "defines the term fixes it"},
                            "data": {"label": "nothing to find: the data has no such thing",
                                     "words": "the question asks for something no table holds, so no field of "
                                              "the model answers it and there is nothing for search to return. "
                                              "A right answer says so; no change to the model fixes it"}}},
    "miss": {"label": "missed", "words": "for every way to answer it, a field it needs did not come back on its "
                                        "source, nor on a copy of that source that gives the same answer"},
    "undecided": {"label": "not judged", "words": "the search failed, nobody has written how to answer the "
                                                  "question on this model, or a field came back only on a source "
                                                  "where the way to answer it could not be run, so search could "
                                                  "not be judged"},
}
# What search did for one answer, as its page says it (AP1): the verdict's
# `retrieval` (complete, short, nothing_to_find, not_checkable). Nothing to
# find is said as such, never as a miss. `stale_routes` is not a search
# status: it is said beside the status when the verdict's `stale_routes` is
# set (`stale_routes` above).
ANSWER_SEARCH_WORDS = {
    "complete": {"label": "found", "words": "search returned every field of one way to answer it, on that way's "
                                            "source"},
    "short": {"label": "missed", "words": "for every way to answer it, search did not return a field it needs on "
                                          "its source"},
    "nothing_to_find": SEARCH_STATUS_WORDS["nothing_to_find"],
    "not_checkable": {"label": "not checked", "words": "nobody has written how to answer the question on this "
                                                       "model version, or its searches were not recorded, so what "
                                                       "search returned was not checked"},
    "stale_routes": {"label": "the routes are stale",
                     "words": "a route written for this question on this model version no longer gives the "
                              "golden's value, or no longer runs because it names a field the model no longer "
                              "has. That is a finding against the set, never a search miss"},
}
SEARCH_OUTCOME = {"pass": "right", "fail": "wrong", "neither": "neither"}


def search_group(recall: float | None, answer_outcome: str | None) -> str:
    """Which group one answer is in. `recall` is the share of its needs search
    delivered (None when not checked); `answer_outcome` is pass, fail or
    neither (`row_outcome`), None for no verdict or one that does not count."""
    if answer_outcome not in SEARCH_OUTCOME:
        return NOT_SCORED
    if recall is None:
        return NOT_CHECKABLE
    return ("found_" if recall >= 1.0 else "missed_") + SEARCH_OUTCOME[answer_outcome]


def answer_search_group(retrieval: str | None, outcome: str | None) -> str:
    """`search_group` from what the record stores of an answer: its retrieval
    state (`complete`: every need delivered, `short`: one missed, anything
    else: not checked) and its outcome in the record's words (pass, fail;
    unsure is neither). Score stores it on the verdict, and a person's
    override stores it again with their outcome."""
    recall = {"complete": 1.0, "short": 0.0}.get(retrieval or "")
    said = outcome if outcome in ("pass", "fail") else "neither" if outcome == "unsure" else None
    return search_group(recall, said)


# Coverage values that were MEASURED and found nothing to surface: the authored
# labels `derivable` and `absent`, and check_coverage.py's four gap verdicts
# (they must match `check_coverage.FAIL_VERDICTS`; score_retrieval_test pins it).
MEASURED_GAPS = ("derivable", "absent", "MISSING", "AMBIGUOUS", "RULE_UNWRITTEN", "UNDERSPECIFIED")
# Coverage values that say the entity exists: the authored label and
# check_coverage.py's verdict.
COVERED = ("covered", "MODELLED")


def miss_cause(coverage: str | None, missing_kinds: Iterable[str], asked_kinds: Iterable[str]) -> str:
    """Why search did not deliver a need, as far as the response can say.
    The one rule `score_retrieval.attribute` and `search_rows`' `miss_reason`
    both read:

      no_coverage       coverage was measured as a gap: there is nothing to return.
      never_asked       no target of the missing kind was sent, so nothing of
                        that kind could come back. Certain.
      not_returned      the field exists and a search of its kind was sent;
                        the docs or the search wording are at fault, and a
                        person decides which.
      coverage_unknown  nobody measured whether the field exists.
    """
    if coverage in MEASURED_GAPS:
        return "no_coverage"
    if set(missing_kinds) - set(asked_kinds):
        return "never_asked"
    if coverage in COVERED:
        return "not_returned"
    return "coverage_unknown"


# ------------------------------------------------------------ latency: same rows
# A float is rounded to this many significant digits before a replay's rows
# are hashed, so summation-order noise past it does not change the hash.
# Earned: measured on real replays, a difference past 12 digits was always
# summation order.
ROWS_SHA_DIGITS = 12
# Two rows whose hashes differ are still the same answer when every float
# agrees to this relative tolerance. Earned on the same replays: a difference
# between 9 and 12 digits was summation order too.
FLOAT_REL_TOL = 1e-9


def rows_close(a: list[Any], b: list[Any]) -> bool:
    """The same rows, in any order, with floats equal to FLOAT_REL_TOL: a
    stored table can sum in another order and land a hair off the live sum,
    and rounding both to a number of digits can still split two such values
    across a rounding boundary."""
    if len(a) != len(b):
        return False

    def key(r: Any) -> str:     # orders rows by everything but float noise
        return json.dumps(canon_coarse(r), sort_keys=True, default=str)

    def close(x: Any, y: Any) -> bool:
        if isinstance(x, bool) or isinstance(y, bool) or x is None or y is None:
            return x == y
        if isinstance(x, (int, float)) and isinstance(y, (int, float)):
            return math.isclose(x, y, rel_tol=FLOAT_REL_TOL, abs_tol=0.0) or x == y
        if isinstance(x, dict) and isinstance(y, dict):
            return set(x) == set(y) and all(close(x[k], y[k]) for k in x)
        if isinstance(x, list) and isinstance(y, list):
            return len(x) == len(y) and all(close(p, q) for p, q in zip(x, y))
        return x == y
    return all(close(x, y) for x, y in zip(sorted(a, key=key), sorted(b, key=key)))


def canon_coarse(v: Any) -> Any:
    """A value with floats rounded to 6 significant digits: only for sorting
    rows before `rows_close` compares them exactly enough."""
    if isinstance(v, float):
        return float(f"{v:.6g}")
    if isinstance(v, dict):
        return {str(k): canon_coarse(x) for k, x in v.items()}
    if isinstance(v, list):
        return [canon_coarse(x) for x in v]
    return v
