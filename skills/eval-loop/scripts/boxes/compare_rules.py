"""Compare's rules: how two sides of one item are paired, as one home. Stdlib only.

Every other file asks these functions; none keeps a copy. They say how an
item moved between a base and a candidate, which items are set aside, and
what a stable pass and a regression are. They decide nothing about keeping
a candidate: that is Decide's (boxes/decide_rules.py).

A TALLY is one item's tries on one side, pooled over that side's runs:
(passes, fails, tries). `tries` counts every try that got a verdict, so
tries - passes - fails is the count of NEITHER (a near match, or judges that
were not sure: Score's `outcome`). Neither is not a pass and not a fail, so
it is in no rate and makes no regression.
"""
from __future__ import annotations

from typing import Iterable

from boxes.score_rules import RIGHT_OUTCOMES, outcome  # noqa: F401  (Score owns pass, fail or neither)

Tally = tuple[int, int, int]

# A stable pass passed every one of at least this many base tries. Three, so
# one lucky pass, or two, is not taken for a question the base always gets
# right. Chosen by judgement, not measured.
STABLE_BASE_TRIES = 3
# A stable pass regresses when it fails at least this many candidate tries:
# one fail in a few is the noise every answer run has, two is not.
REGRESSION_FAILS = 2
# A stable pass that failed once is tried again on the candidate until it has
# this many candidate tries; one fail in six is noise. Chosen by judgement,
# not measured.
REGRESSION_TRIES = 6


def tally(outcomes: Iterable[str | None]) -> Tally:
    """A tally of outcomes ('pass', 'fail', 'neither'; None is a try with no
    verdict, which is not a try)."""
    xs = [o for o in outcomes if o is not None]
    return sum(o == "pass" for o in xs), sum(o == "fail" for o in xs), len(xs)


def neither(t: Tally) -> int:
    return t[2] - t[0] - t[1]


def share(t: Tally) -> float | None:
    """Passes over passes and fails; None with neither."""
    p, f, _ = t
    return p / (p + f) if p + f else None


def moved(base: Tally, cand: Tally) -> str:
    """How one item moved: `gained` (a larger share of passes with the
    candidate), `lost` (a smaller one), `same`, or `` when either side has
    no pass or fail to compare."""
    a, b = share(base), share(cand)
    if a is None or b is None:
        return ""
    return "gained" if b > a else "lost" if b < a else "same"


def unstable_at_base(base: Tally) -> bool:
    """It passed some base tries and not every one: the base itself flips on it."""
    p, _, n = base
    return 0 < p < n


def counted(base: Tally, cand: Tally, fails: int = REGRESSION_FAILS) -> str:
    """How one question counts in the keep rule's score, after the rule's reruns:

      lost       it passed every base try and failed `fails` (REGRESSION_FAILS)
                 or more candidate tries (one fail is noise);
      gained     it never passed at the base and passes a larger share with the
                 candidate, or it was unstable at the base and passes every
                 candidate try;
      unstable   it was unstable at the base and does not pass every candidate
                 try: the base already flipped on it, so it is set aside,
                 neither gained nor lost;
      same       otherwise; `` when either side has no pass or fail.
    """
    if share(base) is None or share(cand) is None:
        return ""
    if unstable_at_base(base):
        return "gained" if cand[0] == cand[2] else "unstable"
    if passed_every_try(base):
        return "lost" if cand[1] >= fails else "same"
    return "gained" if share(cand) > share(base) else "same"


def stable_pass(base: Tally) -> bool:
    """It passed every base try, and had at least STABLE_BASE_TRIES of them."""
    p, _, n = base
    return n >= STABLE_BASE_TRIES and p == n


def passed_every_try(base: Tally) -> bool:
    """It passed every base try it had (perhaps too few to be a stable pass)."""
    p, _, n = base
    return n > 0 and p == n


def regression(base: Tally, cand: Tally) -> bool:
    """A stable pass that fails REGRESSION_FAILS or more candidate tries. A
    try that is neither is not a fail."""
    return stable_pass(base) and cand[1] >= REGRESSION_FAILS


def went_neither(base: Tally, cand: Tally) -> bool:
    """A stable pass that is neither on REGRESSION_FAILS or more candidate
    tries, and is not a regression: not a loss, but the edit made a sure
    answer unsure, which asks for a written reason."""
    return stable_pass(base) and not regression(base, cand) and neither(cand) >= REGRESSION_FAILS


def set_aside(sources: dict[str, str | None], moved_sources: Iterable[str]) -> list[str]:
    """The latency items set aside because their source's data moved: each
    item (qid -> its source) whose source's row count differs between the two
    sides. Their rows and times are compared on different data, so neither
    is evidence. The quality loop's set-aside (a question or key that changed
    since the base) is `flip_table.incomparable`."""
    moved_ = set(moved_sources)
    return sorted(q for q, s in sources.items() if s in moved_)


# ------------------------------------------------------------ a question's series of tries
# The reading of a question's tries, in order (O5): Compare is the first box
# that sees several tries of one question. Each try is an outcome of Score's
# (score_rules.TRY_OUTCOMES, by name); None is a try with no outcome, which is
# not a try. Steady right by another route is watched, not a failure;
# right every time by changing routes is a warning.
SERIES_READINGS = {
    "steady_right": {"words": "Steady right", "failure": False,
                     "when": "Every try right by an expected route, or as the set's policy asks"},
    "steady_other_route": {"words": "Steady right by another route", "failure": False,
                           "when": "Every try right by the same other route"},
    "changing_routes": {"words": "Right every time by changing routes", "failure": False,
                        "when": "Every try right, by more than one route. A warning."},
    "some_tries": {"words": "Right on some tries", "failure": True,
                   "when": "Some tries right and some wrong"},
    "steady_wrong": {"words": "Steady wrong", "failure": True, "when": "No try right"},
}
# The overfit note on a kept define or structure edit (O6): a report line, never a rule.
OVERFIT_WORDS = {"overfit": "overfit: a sibling question failed at the final check",
                 "held": "a sibling question was right at the final check",
                 "not_checked": "not checked for overfit"}


def series_reading(outcomes: Iterable[str | None]) -> str | None:
    """SERIES_READINGS for one question's tries (Score's outcome names, in
    order); None with no try. A route is told apart by the outcome alone, so
    O1 then O2 is changing routes and O2 on every try is steady."""
    xs = [o for o in outcomes if o is not None]
    if not xs:
        return None
    right = [o for o in xs if o in RIGHT_OUTCOMES]
    if not right:
        return "steady_wrong"
    if len(right) < len(xs):
        return "some_tries"
    other = {o == "right_other_route" for o in right}
    if other == {True}:
        return "steady_other_route"
    return "changing_routes" if len(other) > 1 else "steady_right"


# Where a question stands on the newest check of the current model: the loop's
# "all right" stop and every summary count these. They read SERIES_READINGS
# over today's verdicts (pass, fail, neither): a pass is right, and a fail or
# a neither is not. A question is "right" only when every try was; an unstable
# one is never rounded into a half. Round F3 counts the readings themselves.
QUESTION_STANDINGS = ("right", "unstable", "wrong", "unscored")
QUESTION_STANDING_WORDS = {"right": "right on every try", "unstable": "unstable", "wrong": "right on no try",
                           "unscored": "with no verdict"}
_STANDING_OF_READING = {None: "unscored", "steady_right": "right", "steady_other_route": "right",
                        "changing_routes": "right", "some_tries": "unstable", "steady_wrong": "wrong"}


def question_standing(outcomes: Iterable[str | None]) -> str:
    """One question's standing from its tries' outcomes (pass, fail, neither;
    None, a try with no verdict, is not a try)."""
    tries = [None if o is None else "right" if o == "pass" else "wrong" for o in outcomes]
    return _STANDING_OF_READING[series_reading(tries)]


def standings_line(standings: dict[str, str]) -> str:
    """"9 of 15 right on every try; 3 unstable; 3 right on no try": every
    question counted whole, in QUESTION_STANDINGS order, a standing no
    question holds left out (right always said)."""
    n = list(standings.values())
    parts = [f"{n.count('right')} of {len(n)} {QUESTION_STANDING_WORDS['right']}"]
    parts += [f"{n.count(s)} {QUESTION_STANDING_WORDS[s]}" for s in QUESTION_STANDINGS[1:] if n.count(s)]
    return "; ".join(parts)


# How a question changed with a candidate, as the change's page shows it: over
# passes and fails pooled on each side (a near match or judges not sure is a
# try that is neither).
CHANGES = ("regressed", "fixed", "unstable", "same")


def question_change(role: str | None, base: Tally | None, cand: Tally | None) -> str:
    """`regressed` for the keep rule's regression; `fixed` when it failed and
    never passed before, and passed and never failed with the candidate, or
    when the base was unstable on it and the candidate passed at least
    REGRESSION_TRIES tries and failed none; `unstable` when it passed some
    tries and failed others on either side; else `same`. A side with no
    tally (the question is not in the Comparison) says nothing."""
    bp, bf, _ = base or (None, None, None)
    cp, cf, _ = cand or (None, None, None)
    known = lambda *xs: all(x is not None for x in xs)  # noqa: E731
    if role == "regression":
        return "regressed"
    if known(bp, bf, cp, cf) and bf > 0 and bp == 0 and cf == 0 and cp > 0:
        return "fixed"
    if role == "unstable" and known(cp, cf) and cf == 0 and cp >= REGRESSION_TRIES:
        return "fixed"
    if (known(bp, bf) and bf > 0 and bp > 0) or (known(cp, cf) and cf > 0 and cp > 0):
        return "unstable"
    return "same"
