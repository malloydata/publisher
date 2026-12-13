"""Score's rules, each in one place. Stdlib and Golden's rules only.

Score is the box that turns what was measured into verdicts and totals
(reference/boxes.md). Every rule below is defined here and nowhere else;
the scripts that need one import it. A doc that states one of these rules
points here instead of restating its number.

What is here:

  outcome, passed       a verdict as pass, fail or neither.
  counts                whether a scored answer belongs in the totals.
  tally, pass_rate      the totals and the one pass rate.
  score_line            the one line that says them, for R and the app.
  delivered             whether search delivered a field the golden needs.
  search_group          an answer's search split group: found or missed, by outcome;
                        answer_search_group reads it from what the record stores.
  rows_close, same_sha  whether two replays of one query gave the same rows.
  the judging numbers   votes, the confidence floors, the code scorer's limit.
  the check's limits    unscored share, doubted goldens, mixed judge verdicts.

This module imports nothing from the skill but Golden's rules (boxes/golden_rules.py,
stdlib only), so any script, in any of the eval skills, can import it.
"""
from __future__ import annotations

import json
import math
from typing import Any, Iterable

from boxes import golden_rules  # Golden's: whether a golden can be scored, the one number comparison

# ------------------------------------------------------------ the verdicts
# The four verdicts the judge's prompt allows (score_answer.JUDGE_PROMPT).
JUDGE_VERDICTS = ("match", "near_match", "no_match", "needs_human")
# A pass. Only `match`.
PASS = ("match",)
# A fail. Only `no_match`.
FAIL = ("no_match",)
# A near match: the answer took a reading the rubric allows but did not
# prefer. Neither a pass nor a fail, and counted on its own.
NEAR = "near_match"
# The judges were not sure (a vote at or under UNSURE_CONFIDENCE, a split
# vote, or a verdict its own reasoning contradicts). Neither a pass nor a
# fail, and counted on its own.
UNSURE = "needs_human"
NEITHER = (NEAR, UNSURE)


def outcome(verdict: str | None) -> str:
    """"pass", "fail" or "neither": the one reading of a verdict.

    A near match and "judges not sure" are neither: a verdict whose content
    is "this is arguable" must not move a pass rate or a keep rule. Anything
    unrecognised is neither too, never a fail: a word this module does not
    know is not evidence that an answer was wrong.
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


# What one answer came to, the one reading of its verdict: `pass` and `fail`
# are scored; `near` and `unsure` are neither, counted on their own and left
# out of the pass rate; `not_counted` (the judge says the golden is wrong) and
# `none` (no verdict) are in no total.
ANSWER_OUTCOMES = ("pass", "fail", "near", "none", "unsure", "not_counted")


def answer_outcome(verdict: str | None, counts: bool = True) -> str:
    """ANSWER_OUTCOMES for a verdict. `counts` is `counts` for the answer's
    score: False when the judge says its golden is wrong."""
    if verdict in (None, ""):
        return "none"
    if not counts:
        return "not_counted"
    return {UNSURE: "unsure", NEAR: "near"}.get(verdict, {"pass": "pass", "fail": "fail"}.get(outcome(verdict), "none"))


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
# Today's judge verdicts (JUDGE_VERDICTS) read as a try outcome and a tag.
# The judge does not yet tell O1 from O2 or O3, so a match reads as right.
# Round F3 must switch Score to the outcomes: the judge's prompt names them,
# a near match becomes wrong with the tag "Just outside the tolerance" and
# leaves the "neither" count, and then JUDGE_VERDICTS, NEAR, NEITHER and
# ANSWER_OUTCOMES' `near` go. `needs_human` stays outside the outcomes: the
# judges were not sure, and a person decides.
VERDICT_TRY_OUTCOME = {"match": ("right", None), "no_match": ("wrong", None),
                       "near_match": ("wrong", "outside_tolerance"), "needs_human": (None, None)}


def tally(rows: Iterable[dict[str, Any]]) -> dict[str, int]:
    """The counts every report shows beside its pass rate.

    `passed` and `failed` are the rate's two parts. `near` and `unsure` are
    neither, each shown on its own. `not_counted` is a verdict against a golden
    the judge says is wrong. `no_verdict` has none (voided, unscorable golden,
    unreadable judge)."""
    t = {"passed": 0, "failed": 0, "near": 0, "unsure": 0, "other": 0,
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
        elif v == NEAR:
            t["near"] += 1
        elif v == UNSURE:
            t["unsure"] += 1
        else:
            t["other"] += 1
    t["decided"] = t["passed"] + t["failed"]
    return t


def pass_rate(rows: Iterable[dict[str, Any]]) -> float | None:
    """Passes over passes plus fails, over the rows that count. None when
    no row passed or failed. The one pass rate."""
    t = tally(rows)
    return t["passed"] / t["decided"] if t["decided"] else None


# The one line every report prints for a measurement's answers, so R, the run
# summary and the history app never read as two different scores: the count
# right of all asked (the app's headline count), the pass rate over the
# answers judged right or wrong, and what is neither, which the rate leaves
# out. In plain words: a reader sees them. The app reads these words from
# rules.json (decide_rules.app_rules) and fills them the same way.
SCORE_LINE = ("{right} of {asked} right", "the rate is {right} of {decided} ({rate})",
              "left out of the rate: {near} near match, {unsure} unsure")
# The middle part when no answer passed or failed: there is no rate to show.
NONE_DECIDED = "no answer was right or wrong, so no rate"
# A number that averages a check's tries: the caller says right as their
# average ("86.5 of 88 right on average"), and this says the rest in whole
# answers over the tries, since nobody can have half a near match.
SCORE_TRIES = "over its {tries} tries, {near} near match and {unsure} unsure were left out of the rate"
TRIES_WORDS = ("no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten")


def score_parts(t: dict[str, int], asked: int) -> dict[str, Any]:
    """The line's numbers from a tally: right, asked, decided, the rate (None
    when nothing was decided), near matches and unsure answers."""
    return {"right": t["passed"], "asked": asked, "decided": t["decided"],
            "rate": t["passed"] / t["decided"] if t["decided"] else None,
            "near": t["near"], "unsure": t["unsure"]}


def score_line(p: dict[str, Any], rate: str | None = None, tries: int = 1) -> str:
    """"8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2
    near match, 0 unsure". `rate` replaces the percentage (a range, or why it is withheld).
    With `tries` above one, `p` is added up over the tries and the line is
    SCORE_TRIES: "over its two tries, 1 near match and 0 unsure were left out
    of the rate"."""
    if tries > 1:
        said = TRIES_WORDS[tries] if tries < len(TRIES_WORDS) else str(tries)
        return SCORE_TRIES.format(tries=said, near=p["near"], unsure=p["unsure"])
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
    fail or neither)? A match against a near match is mixed: one is a pass,
    the other neither. Two different neither verdicts are not."""
    return len({outcome(v) for v in outcomes if v is not None}) > 1


CREDITED = ("exact", "alias", "in_docs")


def split_id(eid: str) -> tuple[str, str, str]:
    """(kind, source, name) of an entity id `kind:source:name`."""
    parts = (eid or "").split(":")
    if len(parts) >= 3:
        return parts[0], parts[1], ":".join(parts[2:])
    if len(parts) == 2:
        return parts[0], "", parts[1]
    return "", "", eid or ""


def delivered(need: str, returned: Iterable[str], docs: Iterable[str] = ()) -> str:
    """exact, alias, in_docs or missing: the one rule for "search delivered it"."""
    returned = set(returned)
    if need in returned:
        return "exact"
    kind, _, name = split_id(need)
    for r in returned:
        rk, _, rn = split_id(r)
        if rk == kind and rn == name:
            return "alias"
    if name and name in set(docs):
        return "in_docs"
    return "missing"


def best_route(routes: Iterable[str]) -> str:
    """The best route among a group's members (a group of alternatives is one need)."""
    routes = list(routes)
    return next((r for r in CREDITED if r in routes), "missing")


# The search split: each answer with a verdict, by whether search delivered
# everything its golden needs (found) or missed something (missed), and by its
# outcome. Whether search delivered does not depend on the verdict, so the
# search totals count every answer in these six groups: a near match and an
# unsure answer are in the two `neither` groups, never left out. The groups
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
# Not one of the six: the golden names nothing in the model, or no search was
# recorded, so whether search found everything is unknown. Never counted as found.
NOT_CHECKABLE = "not_checkable"
# No verdict, or one whose golden the judge says is wrong: outside the split
# and outside the search totals.
NOT_SCORED = "not_scored"
# A question's status at the search check (boxes/score_search.py STATUSES and
# undecided), as the history app names and explains it. Found is ready or
# shaky (boxes/search_loop.FOUND).
SEARCH_STATUS_WORDS = {
    "ready": {"label": "found", "words": "every field the question needs came back under its own name, and each "
                                        "search's first result was a field it needs"},
    "shaky": {"label": "shaky", "words": "every field it needs came back, but some only under another source or "
                                        "named in a description, or a search's first result was a field it does "
                                        "not need. It counts as found"},
    "miss": {"label": "missed", "words": "a field it needs did not come back"},
    "undecided": {"label": "not judged", "words": "the search failed, or its golden names no field, so search "
                                                  "could not be judged"},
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
    else: not checked) and its outcome in the record's words (pass, fail; near
    and unsure are neither). Score stores it on the verdict, and a person's
    override stores it again with their outcome."""
    recall = {"complete": 1.0, "short": 0.0}.get(retrieval or "")
    said = outcome if outcome in ("pass", "fail") else "neither" if outcome in ("near", "unsure") else None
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
