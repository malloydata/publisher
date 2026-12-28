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

import datetime
import json
import math
import re
from typing import Any, Iterable

from boxes import collect_rules  # Collect's: the groups whose goldens are held out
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
    # A script's, never the judge's: the answerer stopped before it wrote the answer, twice
    # (measure_rules.unfinished). Not right, and not a failure of the model.
    measure_rules.UNFINISHED: "No answer was written",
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
NO_ROUTES = ("no routes for this model version: R measure has the golden agent write them before a baseline "
             "check; by hand, golden_routes.py ask --set <set> --qid <qid> (one paid call)")


def lacks(routes: dict[str, Any] | None) -> list[str]:
    """The definitions the model lacks for a question, as its item of the
    Routes value names them (`missing`); empty when it names none. The one
    rule for "the golden agent wrote no route": a question the model cannot
    answer as its authority asks has no route of the golden agent's on that
    model version. A query that still gives the golden's value there is the
    value's derivation (golden_routes.py), which nothing here reads.
    `route_check` asks this. `search_outcome` asks `no_route`, which also reads
    the routes right answers gave."""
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
    # Only the golden agent's routes say how the question is meant to be answered (golden_rules.own_routes):
    # a copy, or the source and fields another right answer read, is a way to the value and not the
    # expected one, so an answer that took it is "right, by another route".
    usable = [(i, r) for i, r in enumerate(routes.get("routes") or [])
              if r.get("state") in ("reproduces", "") and golden_rules.origin_of(r) == golden_rules.DEFAULT_ORIGIN]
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
# A check of several tries: the caller says its questions right on every try
# ("86 of 88 right on every try", compare_rules.series_line), and this says
# what the tries left out of the rate, in whole answers over the tries.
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
# The most judge votes an answer gets when one is not enough to trust. The
# last is not asked for once the others settle it (score_answer.votes_settled).
# Chosen by judgement, not measured: the smallest odd number with a majority.
JUDGE_VOTES = 3
# A first vote at or under this confidence is not enough alone. Chosen by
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


# A route the golden agent wrote is stale when it no longer gives the golden's value on the
# model version it is kept for (`differs`), or no longer runs there (`fails`:
# it names a field the model no longer has). Every routes line is made by
# running its routes on that version, so the stored state says which. A right
# answer that took another route is "right, by another route": that says
# nothing against the routes, and is never stale. A copy that gives another
# value is a hazard (golden_rules), and a route taken from an answer that no
# longer gives the value is dropped: neither is stale.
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
            for i, r in enumerate((routes or {}).get("routes") or [])
            if r.get("state") in STALE_ROUTE_STATES and golden_rules.origin_of(r) == golden_rules.DEFAULT_ORIGIN]


# ------------------------------------------------------------ the search outcome
# THE ONE MEASURE OF SEARCH (the owner's ruling, 2026-12-14). It is read off the
# `get_context` calls one try of one question made, each under the scope it
# was sent with, and the question's routes for the model version. The search
# check (boxes/score_search.py) reads it from the calls it sent again; the
# answer run (boxes/score_answer.py) reads it from the calls its agent made.
# `search_outcome` computes both, and nothing else computes a search number.
#
# A ROUTE is a source and the fields read on it (a field reached through a
# join by its dotted path). A question may have several: the golden agent's,
# a published source built on another (a copy), and the source and fields a
# right answer's final query read (golden_routes.py). A route counts only
# when its query gives the golden's value on this model version (`usable_routes`).
#
# get_context returns a ranked list of sources, each with the fields that
# matched, and a query reads one source. So a try has what it needs when ONE
# source's card holds every field of ONE route. A scoped second call usually
# returns only the field that was missing, so a card is the fields one source
# returned over the calls read so far, never one response alone.
#
# A FIELD ON A JOINED SOURCE'S OWN CARD (the owner's follow-up, 2026-12-16). A
# route reads `species.common_name` on `observations`. The field also counts
# as found when three things hold: the `observations` card lists the join
# `species`; the served model says that join reads the source `species`
# (`joins`, from the fields Pin stored: `joins_of`); and the `species` source's
# own card holds `common_name`. The answerer then has the field and the way to
# reach it. The model's word decides which source a join reads, never a name:
# a join renamed (`bird is species`) is found the same way, and a source that
# only shares the join's name is not the field. With no `joins` (a model
# version Pin stored no fields for) nothing is found this way. A reading says
# which needs were found so (`by_join`), and each need which card held it
# (`found_on`: FOUND_ON).
#
# HOW THE TRY GOT ITS FIELDS, best first (SEARCH_OUTCOMES):
SEARCH_OUTCOMES = ("first_search", "later_search", "listing", "never")
# The question has no route on this model version: its routes line names
# something lacking (`lacks`) and no right answer has given it a route
# (`no_route`), so there is no field to search for. It is left out of the
# count the headline is over.
NO_ROUTE = "no_route"
# The try could not be read: no routes for this model version, no search
# sent, a call whose response was not recorded, or a field that came back
# only on a source where the route's query could not be checked.
SEARCH_UNDECIDED = "undecided"
# A search status, best first, as a Scorecard orders them.
SEARCH_STATUSES = (*SEARCH_OUTCOMES, NO_ROUTE)
# The search outcomes with which the try did get every field, by some call.
SEARCH_GOT_FIELDS = ("first_search", "later_search", "listing")
SEARCH_OUTCOME_WORDS = {
    "first_search": {"label": "found by the first search",
                     "words": "the first search put every field of one way to answer it on one source"},
    "later_search": {"label": "needed a second search",
                     "words": "the first search did not put every field of one way to answer it on one source. "
                              "A later search did, or the searches together did"},
    "listing": {"label": "needed a listing",
                "words": "no search returned a field it needs. The agent got it only by listing a source's "
                         "fields. Listing does not scale to a large package, so this is a search failure worth "
                         "fixing"},
    "never": {"label": "never returned",
              "words": "no search and no listing returned every field of any way to answer it on one source"},
    # Two different findings share this status, and a page that shows it says which (`kinds`, by what the
    # question's `missing` entries say is lacking: golden_rules.NOT_ANSWERED_IN_FULL). A question the data
    # does not cover in full (a period it holds no rows for) is neither: it has a route, and a status like
    # any other question.
    NO_ROUTE: {"label": "no field to search for",
               "words": "the model does not define a term the question rests on, or the data has no such thing, "
                        "so there is no field for search to return. It is left out of the count",
               "kinds": {
                   "definition": {"label": "no field to search for: the model lacks a definition",
                                  "words": "the model does not define a term the question rests on, so there is "
                                           "no field for search to return. This is a gap in the model: a change "
                                           "that defines the term fixes it"},
                   "data": {"label": "no field to search for: the data has no such thing",
                            "words": "the question asks for something no table holds, so no field of the model "
                                     "answers it. A right answer says so; no change to the model fixes it"}}},
    SEARCH_UNDECIDED: {"label": "not judged",
                       "words": "the search failed, its response was not recorded, nobody has written how to "
                                "answer the question on this model, or a field came back only on a source where "
                                "the way to answer it could not be run"},
}
# How the searches were ranked, as a get_context response says it (`retrieval`).
# Two numbers ranked differently are never compared (boxes/compare.py refuses the pair).
SEARCH_RANKED_WORDS = {"lexical": "lexical", "semantic": "embeddings",
                       "mixed": "mixed (some lexical, some embeddings)", "": "not recorded"}
# How a get_context call asked (search_rows.mode). A ranked call carries search text. The other two
# return fields without ranking them against words: both give the search outcome `listing`.
RANKED_CALL = "ranked"
# The one sentence every search number is said in, in questions. `of` leaves out the questions with no route.
# `{never_said}` is SEARCH_SENTENCE_NEVER, or SEARCH_SENTENCE_NEVER_NAMED when a try that never got a field
# read its name in a description that came back, or in a guide the answerer fetched (a package's own
# skill): no search or listing returned the field, and the agent could still use it.
SEARCH_SENTENCE = ("The first search put everything a right answer reads on one source for {first_search} of {of} "
                   "question{s} ({rank1} on the first source returned). {later_search} more needed a second "
                   "search, {listing} a listing, {never_said}. {no_route} question{s_no} "
                   "{have} no field to search for.")
SEARCH_SENTENCE_NEVER = "{never} never got it"
SEARCH_SENTENCE_NEVER_NAMED = ("{never} never got it from a search or a listing ({named} of them read the "
                               "field's name in a description or a package guide that came back)")
SEARCH_SENTENCE_UNDECIDED = " {undecided} could not be judged."
# Said only when some question was found so (`found_on`): the field was on the own card of a joined source.
SEARCH_SENTENCE_BY_JOIN = (" For {by_join} of the {first_search}, a field was on the card of a source the route "
                           "joins, and the route's own source listed the join.")
# Said beside the sentence of a check an older loop's converter made from one stored before this measure.
SEARCH_SENTENCE_RANKED = " Searches were ranked by: {ranked}{picked}."
# Who picked the fields of the answers, after the ranking (measure_rules.PICKED): the server's chat model,
# or nobody (the server then serves each target's top 3 measures and top 5 dimensions). The two give
# different answers to the same search, so the sentence says which, from what the answers reported.
SEARCH_PICKED_WORDS = {"model": "fields picked by the server's model",
                       "none": "top hits only (no model picked the fields)",
                       "degraded": "the server's model picked the fields of some answers and not of others",
                       "": ""}


def no_route(routes: dict[str, Any] | None) -> str:
    """What a question with no field to search for lacks: `data`, `definition`, or "" when it has a route.

    Its routes line names something lacking (`lacks`), and either the data has no such thing (no field
    answers it, whatever an answer read on the way to saying so), or the model lacks a definition and no
    right answer has given the question a route. The owner's ruling: a question is not "no field to
    search for" when the model's fields answer it. So once a right answer's source and fields are a route
    of it (golden_rules origin `answer`), it gets a search outcome like any other question, and its
    `missing` entry stays as a finding about the model (a definition to add: `right_with_no_route`)."""
    from boxes import golden_rules
    if not lacks(routes):
        return ""
    if lacks_data(routes):
        return "data"
    answered = any(golden_rules.origin_of(r) == "answer" for _, r in usable_routes(routes))
    return "" if answered else "definition"


def usable_routes(routes: dict[str, Any] | None, unchecked: bool = False) -> list[tuple[int, dict[str, Any]]]:
    """(index, route) for each route of a question's routes item that counts:
    its query gives the golden's value on this model version (`reproduces`),
    or runs where the golden holds no value because the data does not cover
    all that was asked (`runs`; golden_rules.ROUTE_STATES_READ).
    With `unchecked`, also the ones whose query nobody could run (a copy the
    server did not answer for): `search_outcome` reads them only to say that a
    try cannot be judged."""
    ok = (*golden_rules.ROUTE_STATES_READ, "", *(("unchecked",) if unchecked else ()))
    # A route's source is the one its needs are on (a route kept with no `source` says it there).
    return [(i, {**r, "source": r.get("source") or split_id(r["needs"][0])[1]})
            for i, r in enumerate((routes or {}).get("routes") or []) if r.get("state") in ok and r.get("needs")]


def source_cards(ids: Iterable[str]) -> dict[str, list[str]]:
    """What one response returned, as its source cards: {source: the entity
    ids on it}, the sources in the order they came back. A source's place in
    that order is its rank (1 is first)."""
    out: dict[str, list[str]] = {}
    for x in ids or []:
        out.setdefault(split_id(x)[1], []).append(x)
    return out


# Which card held a need (a `search_need` row's `found_on`): the route's own source's, or the own card of
# a source the route's source joins.
FOUND_ON = ("route_source", "joined_source")


def joins_of(fields: Iterable[dict[str, Any]] | None) -> dict[str, dict[str, str]] | None:
    """What the served model says each join reads, from the fields Pin stored for a model version
    (check_findable.field_facts): {source: {join name: the source it reads}}. A field reached through a
    join carries the source its first join reads (`joined_source`); a join that reads no named source (a
    table, a source declared inside the join) says none and is left out. None when nothing is known of the
    model's joins, which is not the same as "it has none": no fields are stored, or no stored field says
    the joins were read (`joins_read`; Pin could not read the entities route, or the rows were stored
    before a row said) and none names a joined source."""
    fields = list(fields or [])
    if not any(f.get("joins_read") or f.get("joined_source") for f in fields):
        return None
    out: dict[str, dict[str, str]] = {}
    for f in fields:
        if f.get("joined_source") and "." in str(f.get("name") or ""):
            out.setdefault(f["source"], {})[str(f["name"]).split(".", 1)[0]] = f["joined_source"]
    return out


def _seen(calls: Iterable[dict[str, Any]]) -> tuple[dict[str, list[str]], dict[str, set[str]]]:
    """What a list of calls returned, pooled: each source's card ({source: entity ids}), and the joins each
    source's card listed ({source: join names}; a call says them in `joins`)."""
    cards: dict[str, list[str]] = {}
    listed: dict[str, set[str]] = {}
    for c in calls:
        for src, ids in source_cards(c.get("ids")).items():
            cards.setdefault(src, []).extend(ids)
        for src, names in (c.get("joins") or {}).items():
            listed.setdefault(src, set()).update(names or [])
    return cards, listed


def found_on(need: str, source: str, seen: tuple[dict[str, list[str]], dict[str, set[str]]],
             joins: dict[str, dict[str, str]] | None = None) -> str:
    """Which card holds a need of a route on `source` (FOUND_ON), or "" when none does. `route_source`: the
    source's own card holds it. `joined_source`: the need is read through a join the source's card lists,
    the model says which source that join reads (`joins`), and that source's own card holds the rest of
    the path."""
    cards, listed = seen
    if any(same_field(need, x) for x in cards.get(source) or []):
        return FOUND_ON[0]
    kind, _, path = split_id(need)
    if "." not in path:
        return ""
    join, rest = path.split(".", 1)
    home = ((joins or {}).get(source) or {}).get(join)
    if home and join in (listed.get(source) or ()) \
            and any(same_field(f"{kind}:{home}:{rest}", x) for x in cards.get(home) or []):
        return FOUND_ON[1]
    return ""


def _lacking(route: dict[str, Any], seen: tuple[dict[str, list[str]], dict[str, set[str]]],
             joins: dict[str, dict[str, str]] | None = None) -> list[str]:
    """The needs of a route no card holds (`found_on`)."""
    return [n for n in route.get("needs") or [] if not found_on(n, route.get("source") or "", seen, joins)]


def _by_join(route: dict[str, Any], seen: tuple[dict[str, list[str]], dict[str, set[str]]],
             joins: dict[str, dict[str, str]] | None = None) -> list[str]:
    """The needs of a route held only by the own card of a source it joins."""
    return [n for n in route.get("needs") or []
            if found_on(n, route.get("source") or "", seen, joins) == FOUND_ON[1]]


def _complete(calls: list[tuple[int, dict[str, Any]]], routes: list[tuple[int, dict[str, Any]]],
              joins: dict[str, dict[str, str]] | None = None) -> tuple[int, int, int] | None:
    """(position of the completing call, the source's rank in it, the route's
    index) for the first of `calls`, read in order with each source's fields
    pooled, after which the cards hold every need of one route. Among routes
    completed by the same call: one whose needs are all on its own source's
    card before one that reads a joined source's card, then the highest-ranked
    source, then the first route. None when no route is ever complete."""
    read: list[dict[str, Any]] = []
    for at, c in calls:
        read.append(c)
        seen = _seen(read)
        order = list(source_cards(c.get("ids")))
        done = [(bool(_by_join(r, seen, joins)), order.index(r["source"]) + 1 if r["source"] in order else len(order) + 1, i)
                for i, r in routes if not _lacking(r, seen, joins)]
        if done:
            _, rank, i = min(done)
            return at, rank, i
    return None


# What a try reads as when the server's picking step did not answer for it (measure_rules.unpicked): it was
# measured another way than every other try of the run, so it is not judged. Never a worse search outcome.
UNPICKED_NOTE = ("the server's picking step did not answer for this try, so its fields were served unpicked: it "
                 "was measured another way, and is not judged")


def ranked_by(calls: Iterable[dict[str, Any]]) -> str:
    """How a try's searches were ranked (SEARCH_RANKED_WORDS): what its ranked calls' responses said."""
    said = {str(c.get("retrieval_mode") or "") for c in calls if c.get("mode") == RANKED_CALL} - {""}
    return "" if not said else said.pop() if len(said) == 1 else "mixed"


def picked_by(calls: Iterable[dict[str, Any]]) -> str:
    """Who picked the fields of a try's ranked answers (SEARCH_PICKED_WORDS): `model` or `none` when every
    one says the same, `degraded` when they differ or one says its ranking step did not answer, "" when
    none says."""
    said = {str(c.get("picked") or "") for c in calls if c.get("mode") == RANKED_CALL} - {""}
    return "" if not said else said.pop() if len(said) == 1 else "degraded"


def _read(calls: list[dict[str, Any]], routes: list[tuple[int, dict[str, Any]]],
          joins: dict[str, dict[str, str]] | None = None) -> dict[str, Any]:
    """`search_outcome` over one list of routes."""
    numbered = list(enumerate(calls))
    ranked = [(k, c) for k, c in numbered if c.get("mode") == RANKED_CALL]
    first = _seen([ranked[0][1]]) if ranked else None
    by = dict(routes)
    for outcome, subset in (("first_search", ranked[:1]), ("later_search", ranked), ("listing", numbered)):
        got = _complete(subset, routes, joins)
        if got is None:
            continue
        at, rank, i = got
        lacked = _lacking(by[i], first, joins) if first else list(by[i].get("needs") or [])
        every = _seen(c for _, c in ranked)
        return {"search_outcome": outcome, "route": i, "source": by[i]["source"], "rank": rank, "call": at,
                "needs": list(by[i].get("needs") or []), "missing": [], "first_missing": lacked,
                "by_listing": _lacking(by[i], every, joins) if outcome == "listing" else [],
                # The needs held by the own card of a source the route joins, over the calls up to the one
                # that completed the route.
                "by_join": _by_join(by[i], _seen(c for k, c in subset if k <= at), joins)}
    # Never: the route the calls came closest to, and what it still lacks.
    every = _seen(calls)
    i, r = min(routes, key=lambda ir: (len(_lacking(ir[1], every, joins)), ir[0]))
    return {"search_outcome": "never", "route": i, "source": r["source"], "rank": None, "call": None,
            "needs": list(r.get("needs") or []), "missing": _lacking(r, every, joins),
            "first_missing": _lacking(r, first, joins) if first else list(r.get("needs") or []),
            "by_listing": [], "by_join": _by_join(r, every, joins)}


def search_outcome(calls: Iterable[dict[str, Any]], routes: dict[str, Any] | None,
                   joins: dict[str, dict[str, str]] | None = None) -> dict[str, Any]:
    """How one try of one question got the fields a right answer reads.

    `calls` are the try's get_context calls in the order it made them, each
    {"mode": how it asked (search_rows.mode: ranked, enumerated or listing),
    "ids": the entity ids it returned, in order, "joins": the joins each
    source's card listed ({source: [join names]}), "retrieval_mode": how the
    server ranked it, "unmeasured": its response was not recorded}. `routes`
    is the question's item of the Routes value for the model version the
    calls were answered on (None: it has none). `joins` is what that model
    version says each join reads (`joins_of`; None: not known, so no field
    is found on a joined source's card).

    `search_outcome` is one of SEARCH_OUTCOMES, NO_ROUTE or SEARCH_UNDECIDED:

      first_search  the first ranked call returned, on one source, every
                    need of one route.
      later_search  it took a later ranked call, or one source's fields
                    pooled over several ranked calls.
      listing       only a listing or an enumeration delivered a field.
      never         no call delivered every need of any route on one source.
      no_route      the question has no field to search for (`no_route`).

    `route` is the index of the route that was completed (for `never`, the
    one the calls came closest to), `source` its source, `rank` that
    source's place among the sources the completing call returned (1 is
    first), `needs` its needs, `missing` the needs no call returned on it,
    `first_missing` the needs the first search did not put on it,
    `by_listing` the needs only a listing returned, `by_join` the needs
    held by the own card of a source the route joins, `ranked_by` how the
    searches were ranked, `searches` and `listings` how many calls of each
    kind the try made, and, for `no_route`, `lacks`: `definition` (a gap in
    the model, which a define edit fixes) or `data` (no table holds it)."""
    calls = list(calls)
    kinds = {"searches": sum(1 for c in calls if c.get("mode") == RANKED_CALL),
             "listings": sum(1 for c in calls if c.get("mode") != RANKED_CALL)}
    base = {"route": None, "source": "", "rank": None, "call": None, "needs": [], "missing": [],
            "first_missing": [], "by_listing": [], "by_join": [], "ranked_by": ranked_by(calls),
            "picked_by": picked_by(calls),
            # A ranked answer of the try came back with its sources in search's order.
            "search_ordered": any(c.get("ranking") == "search" for c in calls if c.get("mode") == RANKED_CALL),
            **kinds, "note": "",
            # For a question with no route: what it lacks, a definition the model could have or data nobody holds.
            "lacks": ""}
    if routes is None:
        return {**base, "search_outcome": SEARCH_UNDECIDED, "note": NO_ROUTES}
    what = no_route(routes)
    if what:
        return {**base, "search_outcome": NO_ROUTE, "lacks": what,
                "note": NOTHING_TO_FIND_WHY[what] + ": " + "; ".join(lacks(routes))}
    usable = usable_routes(routes)
    if not usable:
        return {**base, "search_outcome": SEARCH_UNDECIDED,
                "note": "no route gives the golden's value on this model version: " + NO_ROUTES}
    if not calls:
        return {**base, "search_outcome": SEARCH_UNDECIDED, "note": "the try sent no search"}
    got = _read(calls, usable, joins)
    if got["search_outcome"] != "first_search" and any(c.get("unmeasured") for c in calls):
        return {**base, "search_outcome": SEARCH_UNDECIDED,
                "note": "a search's response was not recorded, so what it returned is unknown"}
    wider = usable_routes(routes, unchecked=True)
    if len(wider) > len(usable):
        other = _read(calls, wider, joins)
        if SEARCH_OUTCOMES.index(other["search_outcome"]) < SEARCH_OUTCOMES.index(got["search_outcome"]):
            return {**base, "search_outcome": SEARCH_UNDECIDED,
                    "note": f"its fields came back on {other['source']}, where the route's query could not be "
                            f"checked, so nothing says whether that source answers it"}
    return {**base, **got}


# THE FIRST CALL. `first_search` means the first RANKED call held a whole route, so a try that listed a source
# first and searched second is credited with it. This second reading asks more: was the try's first actual
# get_context call a ranked search, and did that one response hold a whole route? It is reported beside the
# search outcome. Compare, Decide and the loop's rules never read it.
FIRST_CALL_READINGS = ("passed", "failed", "unknown")


def first_call_complete(calls: Iterable[dict[str, Any]], routes: dict[str, Any] | None,
                        joins: dict[str, dict[str, str]] | None = None, trace_complete: bool = False) -> str | None:
    """One of FIRST_CALL_READINGS for one try, or None for a question with no usable route or no field to
    search for, which is left out of the count.

    `calls`, `routes` and `joins` are `search_outcome`'s, with the calls that errored kept in (`error`): the
    first call is the first one made. `trace_complete` says the try's record is known to hold every call it
    made, so a try with no call made none.

      passed   the first call was a ranked search, and its own response held every need of one route.
      failed   it was a ranked search that did not; or it was a listing or an enumeration, whatever came
               back and whatever a later call found; or the try is known to have made no call. An opening
               listing of the packages is a listing like any other: the harness names the environment and
               the package in the answerer's prompt, so no call is needed to find them.
      unknown  what the first call returned is not known (its response was not recorded, or it errored); or
               its fields came back only where the route's query could not be checked; or no call is
               recorded and the record may not be whole."""
    usable = usable_routes(routes)
    if not usable or no_route(routes):
        return None
    first = next(iter(calls), None)
    if first is None:
        return "failed" if trace_complete else "unknown"
    if first.get("mode") != RANKED_CALL:
        return "failed"
    if first.get("unmeasured") or first.get("error"):
        return "unknown"
    if _complete([(0, first)], usable, joins):
        return "passed"
    return "unknown" if _complete([(0, first)], usable_routes(routes, unchecked=True), joins) else "failed"


# THE STORED VALUES. A search outcome is about fields. A right answer may also filter on a stored value
# (`team_code = 'GB'`), and search can return the field with another value, or with none. This third reading
# says how many of those values came back on the field that holds them. What the values are is read off the
# route's own query, which was run on the served model, never off the question's words. It is reported beside
# the search outcome and changes none of it. Compare, Decide and the loop's rules never read it.
#
# Where one value stands in a try:
#   returned     a call returned it on the field that holds it.
#   missed       the field came back for a search that carried a value to look for, and this value did not.
#   not_asked    the field came back, and no search of the try carried a value to look for on it.
#   no_field     the field itself never came back: the search outcome's business.
VALUE_STATES = ("returned", "missed", "not_asked", "no_field")
# Why a try's count of values cannot be given ("" when it can).
VALUES_UNKNOWN = ("filter_not_read", "not_recorded", "not_judged")

_QUERY_TOKEN = re.compile(
    r"""(?P<skip>\s+|--[^\n]*|//[^\n]*|\#[^\n]*|/\*.*?\*/)"""
    r"""|(?P<block>\"\"\".*?\"\"\"|\'\'\'.*?\'\'\'|[A-Za-z](?:'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"))"""
    r"""|(?P<text>'(?:[^'\\\n]|\\.)*'|"(?:[^"\\\n]|\\.)*")"""
    r"""|(?P<date>@[\w:.-]*\w)"""
    r"""|(?P<path>(?:`[^`]+`|[A-Za-z_]\w*)(?:\.(?:`[^`]+`|[A-Za-z_]\w*))*)"""
    r"""|(?P<mark>->|::|!=|!~|>=|<=|\d[\w.]*|.)""", re.S)


def _names_a_value(text: str) -> bool:
    """Is a string of a filter a value people name: it holds a letter. Digits and marks alone are a number, a
    date or a period code ('2023-24')."""
    return any(ch.isalpha() for ch in text)


_ESCAPE = re.compile(r"\\(?:u([0-9A-Fa-f]{4})|(.))", re.S)
_ESCAPED = {"b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t"}


def text_literal(token: str) -> str | None:
    """The text a quoted Malloy string stands for, as the server reads it: `\\uXXXX`, the five letters JSON
    escapes, and any other escaped character as itself. None for an escape that is not whole (`\\u00`), which
    the server drops in silence: what was meant is not known. A test asks a real server the same."""
    inner = token[1:-1]
    if re.search(r"\\u(?![0-9A-Fa-f]{4})", re.sub(r"\\[^u]", "", inner, flags=re.S)):
        return None
    out = _ESCAPE.sub(lambda m: chr(int(m[1], 16)) if m[1] else _ESCAPED.get(m[2], m[2]), inner)
    try:     # two escapes can be the halves of one character
        return out.encode("utf-16", "surrogatepass").decode("utf-16")
    except UnicodeDecodeError:
        return None


def _filter_terms(tokens: list[tuple[str, str]], at: int) -> tuple[list[list[tuple[str, str]]], int]:
    """The terms of the `where:` whose first token is `at`, split at each comma, `and` and `or`, and where it
    ends. A bracket that only groups is dropped; a function call is one `call` token holding its own text."""
    terms: list[list[tuple[str, str]]] = [[]]
    depth = 0
    while at < len(tokens):
        kind, text = tokens[at]
        if text in ("{", "}", ";") or (not depth and kind == "path" and tokens[at + 1:at + 2] == [("mark", ":")]):
            break
        before = tokens[at - 1]
        if text == "(" and before[0] == "path" and before[1].lower() not in ("and", "or", "not"):
            nested, inside = 1, []
            while nested and at + 1 < len(tokens):
                at += 1
                nested += {"(": 1, ")": -1}.get(tokens[at][1], 0) if tokens[at][0] == "mark" else 0
                inside.append(tokens[at])
            # What the call was made of stays readable: a text in it is a text of the term.
            terms[-1].append(("call", " ".join(x for k, x in inside if k in ("text", "block"))))
        elif text == "(" and kind == "mark":
            depth += 1
        elif text == ")" and kind == "mark":
            depth -= 1
        elif text == "," or kind == "path" and text.lower() in ("and", "or"):
            terms.append([])
        elif not (kind == "path" and text.lower() == "not" and not terms[-1]):
            terms[-1].append((kind, text))
        at += 1
    return terms, at


def groups_by(query: str | None, path: str) -> bool:
    """Does a route's query group by the field at `path` (its name as the route's source reads it), as itself, renamed,
    or by a part of it (`order_date.month`)? Not by a value worked out from it (`big is order_id > 5`, or a `pick`), nor
    in a later step of the query, which reads the step before it and not the source. False with no query to read."""
    tokens = [(m.lastgroup or "", m.group().replace("`", "")) for m in _QUERY_TOKEN.finditer(str(query or ""))
              if m.lastgroup != "skip"]
    # `stepped`: this statement had its first `->`, whose step reads the source. `later`: the depth of the later step
    # this is in, -1 before its `{`.
    inside, stepped, later, depth = False, False, 0, 0
    words = ("is", "and", "or", "not", "pick", "when", "else")
    for before, (kind, text), after in zip([("", ""), *tokens], tokens, [*tokens[1:], ("", "")]):
        if after == ("mark", ":"):
            stepped, later = stepped and depth > 0, max(later, 0)
        if text == "->":
            stepped, later = True, later or (-1 if stepped else 0)
        elif text == "{":
            depth += 1
            later = depth if later == -1 else later
        elif text == "}":
            depth, later = depth - 1, 0 if later == depth else later
        if later:
            continue
        if text in ("{", "}", ";") or after == ("mark", ":"):
            inside = text.lower() == "group_by"
        elif inside and kind == "path" and (text == path or text.startswith(f"{path}.")) \
                and (before[0] == "path" and before[1].lower() not in words[1:] or before[1] in (":", ",")) \
                and (after[0] == "path" and after[1].lower() not in words or after[1] in (",", "}", ";", "")):
            return True
    return False


def filter_values(route: dict[str, Any]) -> list[dict[str, str]] | None:
    """The stored values a route's query filters on: [{"field": the entity id of the field, as the route's
    needs name it, "value"}], each once. Empty when its query filters on none. None when the query holds a
    text filter this cannot read for certain: nothing is then said of the route's values.

    It reads one form: a field, `=`, `!=` or `?`, and one or more quoted texts with `|` between them, in a
    `where:` of the query's first stage. The server's own report checks it: the field must be one the
    route's needs name, which is what the query read when it ran. Not read: a pattern (`~`, a regular
    expression, a filter string), a text inside a function call, a filter of a later stage (its names are
    the earlier stage's), a text compared in `having:`, and any text in a query that builds fields of its own
    (`extend`, `dimension:`, `measure:`) or does not start with `run:`. A text with no letter in it is a
    number, a date or a period code, never a named value. A filter written in the model (in a view, a measure or the source) is
    not the query's: an answerer does not write it, so it has no value to find."""
    tokens = [(m.lastgroup or "", m.group()) for m in _QUERY_TOKEN.finditer(str(route.get("query") or ""))
              if m.lastgroup != "skip"]
    texts = lambda ts: [x for k, x in ts if k in ("text", "block", "call") and _names_a_value(x)]  # noqa: E731
    if not texts(tokens):
        return []
    heads = {x.lower() for (_, x), after in zip(tokens, tokens[1:]) if after == ("mark", ":")}
    if tokens[0][1].lower() != "run" or heads & {"dimension", "measure"} or ("path", "extend") in tokens:
        return None
    names = {split_id(n)[2]: n for n in route.get("needs") or []}
    out: list[dict[str, str]] = []
    depth = arrows = at = 0
    while at < len(tokens):
        kind, text = tokens[at]
        depth += {"{": 1, "}": -1}.get(text, 0) if kind == "mark" else 0
        arrows += text == "->" and not depth
        at += 1
        if text.lower() not in ("where", "having") or tokens[at:at + 1] != [("mark", ":")]:
            continue
        terms, at = _filter_terms(tokens, at + 1)
        for term in terms:
            if not texts(term):
                continue
            form = " ".join(x if k == "mark" else k for k, x in term)
            need = names.get(term[0][1].replace("`", ""))
            if text.lower() == "having" or arrows > 1 or need is None \
                    or not re.fullmatch(r"path (=|!=|\?) text( \| text)*", form):
                return None
            for k, x in term[1:]:
                if k != "text":
                    continue
                read = text_literal(x)
                if read is None:
                    return None
                value = {"field": need, "value": read}
                if _names_a_value(read) and value not in out:
                    out.append(value)
    return out


def _value_state(field: str, value: str, route: dict[str, Any], calls: list[dict[str, Any]],
                 joins: dict[str, dict[str, str]] | None) -> dict[str, Any]:
    """Where one value of a route stands in a try's calls (VALUE_STATES; "" when a call that could have
    returned it did not record its values), with `call`, the position of the call that shows it, `got`, what
    came back on the field instead ([[stored value, the example it matched]]), `looked_for`, the values the
    searches that returned the field carried, and `not_checked`, whether the server said it did not check
    the field's values (a note: no state is read from it)."""
    cut = lambda x: x[:measure_rules.MAX_VALUE_CHARS]  # noqa: E731
    state, call, unknown, not_checked = "no_field", None, False, False
    got: list[Any] = []
    looked: list[str] = []
    # Pooled over the whole try, as `search_outcome` pools them: a join that a later call lists still says
    # where a value from an earlier call belongs.
    seen = _seen(calls)
    for k, c in enumerate(calls):
        if c.get("unmeasured"):
            unknown = True
        ids = [x for x in c.get("ids") or [] if found_on(field, route["source"], (source_cards([x]), seen[1]), joins)]
        if not ids:
            continue
        if c.get("values") is None or c.get("values_cut"):
            unknown = True
        here = [pair for x in ids for pair in (c.get("values") or {}).get(x) or []]
        if any(v == cut(value) for v, _ in here):
            if value != cut(value) or len(value) == measure_rules.MAX_VALUE_CHARS \
                    and any(x in (c.get("values_clipped") or ()) for x in ids):
                # The record keeps a value's first MAX_VALUE_CHARS characters, so two long values can look alike,
                # and a kept one that was clipped may only start as this value does.
                unknown = True
                continue
            return {"state": "returned", "call": k, "got": [], "looked_for": [], "not_checked": False}
        got += [p for p in here if p not in got]
        carried = [w for x in ids for w in (c.get("asked_values") or {}).get(x) or []]
        looked += [w for w in dict.fromkeys(carried) if w not in looked]
        not_checked = not_checked or any(x in (c.get("values_not_checked") or ()) for x in ids)
        if (here or carried) and state != "missed":
            state, call = "missed", k
        elif state == "no_field":
            state, call = "not_asked", k
    return {"state": "" if unknown else state, "call": call, "got": got, "looked_for": looked,
            "not_checked": not_checked}


def value_reading(calls: Iterable[dict[str, Any]], routes: dict[str, Any] | None,
                  joins: dict[str, dict[str, str]] | None = None) -> dict[str, Any] | None:
    """How many of the stored values a right answer filters on one try's searches returned, on the field
    that holds each. None for a question outside the count: it has no usable route, or its route filters on no
    stored value.

    `calls`, `routes` and `joins` are `search_outcome`'s; a call also says the values it returned per field
    (`values`, None when its record was made before they were kept; `values_cut`, `values_clipped`, `values_not_checked`) and,
    per field, the values the searches it came back for were looking for (`asked_values`).

    A question with several routes is read by one: of the routes the calls came closest to (the fewest
    fields lacking), the one with the fewest values lacking, so a try is not marked down for the code when
    it got the name another right query filters on. A route whose filter cannot be read stands
    between: it counts before a route known to lack a value, because it may lack none.

    Returns {"route": its index, "values": [{"field", "value"} and `_value_state`], "unknown": one of
    VALUES_UNKNOWN or ""}."""
    calls, usable = list(calls), usable_routes(routes)
    if not usable or no_route(routes):
        return None
    seen, best = _seen(calls), None
    for i, r in usable:
        wanted = filter_values(r)
        found = [{**w, **_value_state(w["field"], w["value"], r, calls, joins)} for w in wanted or []]
        short = sum(1 for v in found if v["state"] != "returned")
        order = (len(_lacking(r, seen, joins)), 1 if wanted is None else 2 if short else 0, short, i)
        if best is None or order < best[0]:
            best = (order, wanted, {"route": i, "values": found, "unknown": "filter_not_read" if wanted is None else
                                    "not_recorded" if any(not v["state"] for v in found) else ""})
    return None if best[1] == [] else best[2]


VALUE_SENTENCE = ("Right answers to {of} question{s} filter on {needed} stored value{s_n}: search returned "
                  "{returned} on the field that holds it ({missed} looked for and not returned, {not_asked} never looked for, "
                  "{no_field} on a field that did not come back)")


def value_sentence(readings: Iterable[dict[str, Any]]) -> str:
    """The stored-value count over one reading per question (each with `stored_values`, a `value_reading`),
    with the questions it cannot be given for beside it. "" when none is in the count, which is also how
    a record stored before this reading reads."""
    got = [r["stored_values"] for r in readings if r.get("stored_values")]
    if not got:
        return ""
    known = [r for r in got if not r["unknown"]]
    said = [v["state"] for r in known for v in r["values"]]
    unknown = {k: sum(1 for r in got if r["unknown"] == k) for k in VALUES_UNKNOWN}
    return (VALUE_SENTENCE.format(of=len(known), s="" if len(known) == 1 else "s", needed=len(said),
                                  s_n="" if len(said) == 1 else "s", **{k: said.count(k) for k in VALUE_STATES})
            + (f"; {len(got) - len(known)} more not known ("
               + ", ".join(f"{k} {n}" for k, n in unknown.items() if n) + ")" if len(known) < len(got) else "") + ".")


def question_first_call(readings: Iterable[str | None]) -> str | None:
    """A question's first-call reading over its tries: `failed` when any try failed, else `unknown` when any
    is, else `passed`. None when no try is in the count."""
    got = set(readings)
    return next((k for k in ("failed", "unknown", "passed") if k in got), None)


FIRST_CALL_SENTENCE = ("The first get_context call was a search that put everything a right answer reads on one "
                       "source for {passed} of {of} question{s} (no call, or a listing made first, is a miss); "
                       "{unknown} unknown, {left_out} not counted (no field to search for, no route, or nothing sent).")


def first_call_sentence(readings: Iterable[dict[str, Any]]) -> str:
    """The first-call count over one reading per question (each with `first_call_complete`): how many passed,
    of those that passed or failed, with the unknown and the left out beside it. "" when no question is in
    the count, which is also how a record stored before this reading reads."""
    said = [r.get("first_call_complete") or None for r in readings]
    n = {k: said.count(k) for k in FIRST_CALL_READINGS}
    if not any(n.values()):
        return ""
    of = n["passed"] + n["failed"]
    return FIRST_CALL_SENTENCE.format(**n, of=of, s="" if of == 1 else "s", left_out=said.count(None))


# The version of the rule below (a question's search outcome over its tries), to be stored beside each fact
# it makes.
SEARCH_OUTCOME_VERSION = 1


def question_search_outcome(outcomes: Iterable[str]) -> str:
    """A question's status over its tries: the worst search outcome of any try,
    so a question has a search outcome when every try did at least that well. Not
    judged when a try was not; no route when it has none."""
    got = list(outcomes)
    if not got or SEARCH_UNDECIDED in got:
        return SEARCH_UNDECIDED
    if NO_ROUTE in got:
        return NO_ROUTE
    return max(got, key=SEARCH_OUTCOMES.index)


def search_outcome_score(outcomes: Iterable[str]) -> float | None:
    """A question's score over its tries: the mean score of its tries' search
    outcomes, 1 for `first_search` to 0 for `never`. Compare ranks two questions
    with the same worst search outcome by it. None with none to read."""
    top = len(SEARCH_OUTCOMES) - 1
    on = [(top - SEARCH_OUTCOMES.index(x)) / top for x in outcomes if x in SEARCH_OUTCOMES]
    return sum(on) / len(on) if on else None


# The version of the rule below (the counts of the one sentence search is said in), to be stored beside each
# fact it makes.
SEARCH_COUNTS_VERSION = 1


def search_counts(readings: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """The headline's numbers over one reading per question (`search_outcome`,
    or a stored row with `search_outcome`, `rank` and `ranked_by`): how many questions
    had each search outcome, `rank1` (found by the first search on the first source
    returned), `of` (the questions with a route that could be judged, which
    the first number is over), and how the searches were ranked."""
    rows = list(readings)
    n = {k: sum(1 for r in rows if r.get("search_outcome") == k) for k in (*SEARCH_STATUSES, SEARCH_UNDECIDED)}
    said = {r.get("ranked_by") or "" for r in rows if r.get("search_outcome") in SEARCH_OUTCOMES} - {""}
    picks = {r.get("picked_by") or "" for r in rows if r.get("search_outcome") in SEARCH_OUTCOMES} - {""}
    return {**n, "of": sum(n[k] for k in SEARCH_OUTCOMES),
            # Of the `never`: the tries a description that came back named the missing field to.
            "named": sum(1 for r in rows if r.get("search_outcome") == "never" and (r.get("named") or r.get("named_in_docs"))),
            "rank1": sum(1 for r in rows if r.get("search_outcome") == "first_search" and r.get("rank") == 1),
            # Of the `first_search`: those with a field on the own card of a source the route joins (`by_join`).
            "by_join": sum(1 for r in rows if r.get("search_outcome") == "first_search" and r.get("by_join")),
            "ranked_by": "" if not said else said.pop() if len(said) == 1 else "mixed",
            "picked_by": "" if not picks else picks.pop() if len(picks) == 1 else "degraded"}


def search_sentence(counts: dict[str, Any]) -> str:
    """The one sentence a search number is said in (SEARCH_SENTENCE), from `search_counts`."""
    c = counts
    never = (SEARCH_SENTENCE_NEVER_NAMED if c.get("named") else SEARCH_SENTENCE_NEVER).format(**c)
    out = SEARCH_SENTENCE.format(**c, s="" if c["of"] == 1 else "s", s_no="" if c[NO_ROUTE] == 1 else "s",
                                 have="has" if c[NO_ROUTE] == 1 else "have", never_said=never)
    if c.get("by_join"):
        out += SEARCH_SENTENCE_BY_JOIN.format(**c)
    if c.get(SEARCH_UNDECIDED):
        out += SEARCH_SENTENCE_UNDECIDED.format(**c)
    who = SEARCH_PICKED_WORDS.get(c.get("picked_by") or "", "")
    out += SEARCH_SENTENCE_RANKED.format(ranked=SEARCH_RANKED_WORDS.get(c.get("ranked_by") or "", c.get("ranked_by")),
                                         picked=f", {who}" if who else "")
    return out


def need_delivery(calls: Iterable[dict[str, Any]], needs: Iterable[str],
                  joins: dict[str, dict[str, str]] | None = None) -> list[dict[str, Any]]:
    """Which call first delivered each need (an entity id, `kind:source:path`,
    on the source its query enters): per need {"need", "delivery":
    first_search, later_search, listing or no_call, "call": the call's
    position or None, "found_on": which card held it (FOUND_ON), or ""}. The
    same reading as the search outcome, one field at a time: a need is
    delivered by the first call after which the cards read so far hold it
    (`found_on`)."""
    calls = list(calls)
    first = next((k for k, c in enumerate(calls) if c.get("mode") == RANKED_CALL), None)
    out = []
    for need in needs:
        src = split_id(need)[1]
        hit = next(((k, how) for k in range(len(calls))
                    for how in [found_on(need, src, _seen(calls[:k + 1]), joins)] if how), None)
        how = "no_call" if hit is None else "listing" if calls[hit[0]].get("mode") != RANKED_CALL else \
            "first_search" if hit[0] == first else "later_search"
        out.append({"need": need, "delivery": how, "call": hit[0] if hit else None,
                    "found_on": hit[1] if hit else ""})
    return out


def field_delivery(calls: Iterable[dict[str, Any]], source: str, fields: Iterable[str],
                   joins: dict[str, dict[str, str]] | None = None) -> list[dict[str, Any]]:
    """`need_delivery` for the fields a query read on `source`: per field
    {"field", "delivery", "call", "found_on"}."""
    fields = list(fields)
    got = need_delivery(calls, [f"field:{source}:{f}" for f in fields], joins)
    return [{"field": f, "delivery": g["delivery"], "call": g["call"], "found_on": g["found_on"]}
            for f, g in zip(fields, got)]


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
# FOUND AND NOT FOUND, the one definition, for the search loop's account, the
# record's `found` column and the app: a question is found at the search check
# (boxes/score_search.py STATUSES and undecided) when the first search of
# every stored try put every field of one route on one source. Every other
# status is not found: a try needed a later search or a listing, never got
# its fields, the question has no route, or it was not judged.
SEARCH_FOUND = ("first_search",)
SEARCH_NOT_FOUND = tuple(k for k in (*SEARCH_STATUSES, SEARCH_UNDECIDED) if k not in SEARCH_FOUND)
# A question's status as the history app names and explains it: the search outcome's words.
SEARCH_STATUS_WORDS = SEARCH_OUTCOME_WORDS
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
    "nothing_to_find": SEARCH_OUTCOME_WORDS[NO_ROUTE],
    "not_checkable": {"label": "not checked", "words": "nobody has written how to answer the question on this "
                                                       "model version, or its searches were not recorded, so what "
                                                       "search returned was not checked"},
    "stale_routes": {"label": "the routes are stale",
                     "words": "a route written for this question on this model version no longer gives the "
                              "golden's value, or no longer runs because it names a field the model no longer "
                              "has. That is a finding against the set, never a search miss"},
}
SEARCH_GROUP_ANSWER = {"pass": "right", "fail": "wrong", "neither": "neither"}


def search_group(recall: float | None, answer_outcome: str | None) -> str:
    """Which group one answer is in. `recall` is the share of its needs search
    delivered (None when not checked); `answer_outcome` is pass, fail or
    neither (`row_outcome`), None for no verdict or one that does not count."""
    if answer_outcome not in SEARCH_GROUP_ANSWER:
        return NOT_SCORED
    if recall is None:
        return NOT_CHECKABLE
    return ("found_" if recall >= 1.0 else "missed_") + SEARCH_GROUP_ANSWER[answer_outcome]


# The version of the rule below (an answer's search group), to be stored beside each fact it makes.
SEARCH_GROUP_VERSION = 1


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


# ---- An answer run's passed and scored, by split ----
SPLIT_COUNTS_VERSION = 1


def split_counts(rows: list[dict]) -> dict[str, dict[str, int]]:
    """passed and scored per split, and `all` for the whole set. Scored is
    the pass rate's denominator (score_rules.pass_rate): passed plus failed,
    over the answers that count, so "judges not sure" and an
    answer whose golden the judge says is wrong are in neither. `passed` on a
    row is already None for those. A case with no split is counted under
    `none`."""
    out: dict[str, dict[str, int]] = {}
    for r in rows:
        for k in ("all", r.get("split") or "none"):
            c = out.setdefault(k, {"passed": 0, "scored": 0})
            c["scored"] += r.get("passed") is not None
            c["passed"] += r.get("passed") is True
    return out


# ---- An answer after a person's override ----
OUTCOME_NOW_VERSION = 1
OVERRIDE_SCORER = "person"


def outcome_now(answer: dict[str, Any], override: dict[str, Any] | None = None) -> dict[str, Any]:
    """One stored answer as every count reads it. A person's override
    (record.py's `answer_override` row: its `outcome`, `search_group`,
    `reviewer` and `reason`) replaces the judges' outcome and search group,
    and its scorer reads OVERRIDE_SCORER; the judges' own outcome stays
    beside it as `judge_outcome`. With no override the answer is as stored,
    and an answer whose golden does not count (`counts` False) has not passed
    or failed."""
    said = (override or {}).get("outcome") or None
    outcome = said or answer.get("outcome")
    passed = (said == "pass") if said else None if answer.get("counts") is False else \
        {"pass": True, "fail": False}.get(answer.get("outcome"))
    return {"outcome": outcome, "passed": passed, "scorer": OVERRIDE_SCORER if said else answer.get("scorer"),
            "search_group": ((override or {}).get("search_group") if said else None) or answer.get("search_group"),
            "judge_outcome": answer.get("outcome"),
            "overridden_by": (override or {}).get("reviewer") if said else None,
            "override_reason": (override or {}).get("reason") if said else None}


# ---- The search split of one try ----
SEARCH_SPLIT_VERSION = 1
SEARCH_SPLIT_GROUPS = ("found_right", "found_wrong", "found_neither", "missed_right", "missed_wrong",
                       "missed_neither")
NOTHING_TO_FIND = "nothing_to_find"


def search_split(answers: Iterable[dict[str, Any]]) -> dict[str, int]:
    """One try's answers counted by search group (`search_group`, stored on
    the verdict): each of the six groups; `checked` (the six) and `found` (the
    three found); `not_checkable` and `not_scored`; and, of the answers not
    checkable because their golden needs nothing from search (`retrieval` is
    NOTHING_TO_FIND), how many were right, wrong and neither. Each answer:
    its `outcome` now (`outcome_now`), `search_group` and `retrieval`."""
    rows = list(answers)
    n = {g: sum(1 for a in rows if a.get("search_group") == g) for g in (*SEARCH_SPLIT_GROUPS, NOT_CHECKABLE, NOT_SCORED)}
    nothing = [a for a in rows if a.get("search_group") == NOT_CHECKABLE and a.get("retrieval") == NOTHING_TO_FIND]
    return {**n, "checked": sum(n[g] for g in SEARCH_SPLIT_GROUPS),
            "found": sum(n[g] for g in SEARCH_SPLIT_GROUPS if g.startswith("found_")),
            "nothing_right": sum(1 for a in nothing if a.get("outcome") == "pass"),
            "nothing_wrong": sum(1 for a in nothing if a.get("outcome") == "fail"),
            "nothing_neither": sum(1 for a in nothing if a.get("outcome") == "unsure"),
            "answers": len(rows), "passed": sum(1 for a in rows if a.get("outcome") == "pass"),
            "scored": sum(1 for a in rows if a.get("outcome") in ("pass", "fail")),
            "unsure": sum(1 for a in rows if a.get("outcome") == "unsure")}


# ---- The range a pass rate is consistent with ----
WILSON_VERSION = 1
# 95%, two sided. A caller that wants another level passes its own z (a prediction's 90% is 1.645).
WILSON_Z = 1.959963984540054


def wilson(passed: int, n: int, z: float = WILSON_Z) -> tuple[float, float] | None:
    """The Wilson score interval for `passed` of `n`, as fractions: 95% unless
    `z` says otherwise.

    None when nothing was scored: there is no rate to put a range around.
    Wilson, not the plain normal range, because a small split is often all
    pass, where the normal range shrinks to a single point."""
    if n <= 0:
        return None
    p, z2 = passed / n, z ** 2
    centre = (p + z2 / (2 * n)) / (1 + z2 / n)
    half = z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / (1 + z2 / n)
    # At 0 of n and n of n the bound is exactly 0 or 1; say so, not 0.9999999999999999.
    low = 0.0 if passed == 0 else max(0.0, centre - half)
    high = 1.0 if passed == n else min(1.0, centre + half)
    return low, high


# ---- Recently asked ----
RECENTLY_ASKED_VERSION = 1
RECENT_DAYS = 7


def recently_asked(at: str, asks: Iterable[dict[str, Any]], results: dict[str, dict[str, Any]],
                   samples: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """One check on the questions people asked in the RECENT_DAYS before it
    (`at`, when the check was made).

    `asks`: the target's stored `case_ask` rows (`qid`, `first_seen`,
    `last_seen`, `asks`, `users`); one is in the window when it was last seen
    in it and first seen by `at`. `results`: each question the check scored,
    with its `split` and its `fails` (scored tries that did not pass): a
    question passed when every try passed. `samples`: the target's
    `log_sample` rows; the reads of the logs for questions that overlap the
    window give `window_asks`.

    The headline (`n`, `passed`, and its 95% range `low` to `high`) is over
    collect_rules.HELD_OUT only, the questions no edit was chosen from. Beside it:
    the same over every split (`all_`) and over test (`test_`), the asks the
    headline's questions hold and their share of the window's, and
    `users_rate`, a pass rate weighted by how many people asked each
    question (a point estimate, no range)."""
    end = measure_rules.instant(at)
    start = end - datetime.timedelta(days=RECENT_DAYS)
    asked: dict[str, dict[str, int]] = {}
    for a in asks:
        # An ask that stored no first or last time is in no window.
        if (a.get("qid") and a.get("last_seen") and a.get("first_seen")
                and measure_rules.instant(a["last_seen"]) >= start and measure_rules.instant(a["first_seen"]) <= end):
            x = asked.setdefault(str(a["qid"]), {"asks": 0, "users": 0})
            x["asks"] += int(a.get("asks") or 0)
            x["users"] = max(x["users"], int(a.get("users") or 0))
    rows = [{**asked[q], **r, "passed": not r.get("fails")} for q, r in results.items() if q in asked]
    held = [r for r in rows if r.get("split") in collect_rules.HELD_OUT]
    test = [r for r in rows if r.get("split") == "test"]
    windows = [s for s in samples if s.get("log_kind") == "questions" and s.get("window_end") and s.get("window_start")
               and measure_rules.instant(s["window_end"]) >= start and measure_rules.instant(s["window_start"]) <= end]
    out: dict[str, Any] = {}
    for name, part in (("", held), ("all_", rows), ("test_", test)):
        n, passed = len(part), sum(1 for r in part if r["passed"])
        low, high = wilson(passed, n) or (None, None)
        out.update({f"{name}n": n, f"{name}passed": passed, f"{name}low": low, f"{name}high": high})
    covered = sum(r["asks"] for r in held) if held else None
    window_asks = sum(int(s.get("asks") or 0) for s in windows) if windows else None
    users = sum(r["users"] for r in held)
    return {**out, "asks_covered": covered, "window_asks": window_asks,
            "share_of_window_asks": covered / window_asks if covered is not None and window_asks else None,
            "users_rate": sum(r["users"] for r in held if r["passed"]) / users if users else None}
