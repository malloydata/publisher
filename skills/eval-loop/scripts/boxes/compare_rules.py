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

from boxes.score_rules import outcome  # noqa: F401  (Score owns pass, fail or neither)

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
