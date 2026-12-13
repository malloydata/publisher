"""When a loop stops: the one home for its limits and its stop rules. Stdlib only.

The loop is not a box: it decides nothing about a candidate (that is
Decide's, boxes/decide_rules.py). It counts what was decided and says when
to stop trying. Every loop asks here: the search loop (boxes/search_loop.py),
the attended improve run under optimize.py and R candidate, and the nightly
routine's improve mode (improve_mode.py).

A loop stops at the first of these that holds (`stops`):

  candidates   the most candidates it may try (its budget of tries)
  dropped      this many candidates dropped in a row
  cost         the money spent reached its cap
  nothing_left no open finding the model owns is left to aim at
  gain         the gain the paid answer check needs was reached (the
               search loop does not stop on it: it says whether the bar is
               reached, and its phase runs on while a finding is open)

A kept candidate resets "dropped in a row". An undecided one counts as tried
and neither resets nor adds to it: it is not a drop.
"""
from __future__ import annotations

from typing import Any, Iterable

from boxes import compare_rules, decide_rules
from boxes.propose_rules import ACTIONABLE_OWNERS

# Candidates that cost an answer check one attended improve run
# (optimize.py, R candidate) tries before it stops; R candidate asks for
# --why past it. A candidate decided at the free search check is not
# counted: the search loop has its own limits (SEARCH). Chosen by judgement:
# three edits cover the largest clusters a run usually finds.
MAX_CANDIDATES = 3
# The nightly routine: edits a night tries (each costs two answer runs and
# the reruns), and the drops in a row after which it stops.
ROUTINE_MAX_EDITS = 1
ROUTINE_MAX_DROPPED_IN_A_ROW = 3
# The search loop (the search-first design, "Decided"): up to ten candidates,
# stop early after three dropped in a row. The bar: the share of working
# items search finds rose by at least five points and two items with no found
# item lost. It is reported; it does not end the search phase (search_phase).
SEARCH = {"max_candidates": 10, "dropped_in_a_row": 3, "gain_points": 5.0, "gain_items": 2}



def search_gain_reached(before_found: int, before_items: int, after_found: int, after_items: int, lost: int,
                        settings: dict[str, Any] | None = None) -> bool:
    """Whether the search loop's gain reached the bar (SEARCH, or `settings`): the found share of working
    items rose by gain_points and found items by gain_items, with no found item lost. Rounded so 5 points
    read as 5.0, not 4.999..."""
    cfg = {**SEARCH, **(settings or {})}
    if not before_items or not after_items:
        return False
    rise = round(100 * (after_found / after_items - before_found / before_items), 9)
    return rise >= cfg["gain_points"] and after_found - before_found >= cfg["gain_items"] and not lost


def search_gain_sql(before_found: str, before_items: str, after_found: str, after_items: str, lost: str) -> str:
    """search_gain_reached in DuckDB SQL over five column expressions, for the history model."""
    return (f"(coalesce({before_items}, 0) > 0 and coalesce({after_items}, 0) > 0 "
            f"and round(100 * ({after_found} * 1.0 / {after_items} - {before_found} * 1.0 / {before_items}), 9) "
            f">= {SEARCH['gain_points']} and {after_found} - {before_found} >= {SEARCH['gain_items']} "
            f"and coalesce({lost}, 0) = 0)")


# The order of an improve-quality run with a search check (the owner's
# decision): edits search can test first, each checked by search for free;
# then one answer check of the edits kept there; then the edits that need an
# answer run, each with its own. "" when the run has no search check.
PHASES = ("search", "confirm", "answer")
PHASE_WORDS = {"search": "the search phase: edits search can test, each checked by search for free",
               "confirm": "the answer check of the edits kept at search",
               "answer": "the answer phase: edits that need an answer run, each with its own answer check"}


def search_phase(*, open_loop: bool, next_step: str, next_why: str, open_findings: int, ended: str,
                 waiting: int) -> tuple[str, str]:
    """(phase, why the search phase ended; "" while it is open).

    The search phase stays open while a finding search can test is open,
    whatever the gain: the bar only says whether the gain is reached. It
    ends at the search loop's stop rule, when no such finding is left open,
    or when the conductor ends it with a reason.

      open_loop      the search loop still stands on its base: no answer check of its kept edits was decided
      next_step      the loop's next (boxes/search_loop.account): go_on while its stop rule does not hold
      next_why       its words
      open_findings  search findings search can test that no kept edit was aimed at
      ended          why the conductor ended the search phase itself ("" when it did not)
      waiting        candidates kept at search that wait for their answer check

    Once that answer check is decided, an edit it dropped with others and the
    conductor reopened (R candidate --reopen) waits for its own: confirm."""
    if not open_loop:
        if waiting:
            return "confirm", "edits reopened after their answer check dropped them with others wait for their own"
        return "answer", "the answer check of the edits kept at search was decided"
    if next_step == "go_on" and open_findings and not ended:
        return "search", ""
    why = next_why if next_step != "go_on" else (ended or "no search finding search can test is left open")
    return ("confirm" if waiting else "answer"), why


STOP_WORDS = {"all_right": "every working question was right on every try of the newest check",
              "candidates": "the most candidates it may try were tried",
              "dropped": "too many candidates were dropped in a row",
              "cost": "the money spent reached its cap",
              "nothing_left": "no open finding the model owns is left",
              "gain": "the gain the answer check needs was reached"}


def dropped_in_a_row(results: Iterable[str | None]) -> int:
    """Candidates dropped in a row at the end of `results` (kept, dropped,
    undecided, oldest first). Kept resets the count; undecided is skipped."""
    n = 0
    for r in results:
        if r == "kept":
            n = 0
        elif r == "dropped":
            n += 1
    return n


def open_owned(findings: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The findings an edit to the model's repository can close: open, and
    owned by an owner Propose may act on (propose_rules.ACTIONABLE_OWNERS)."""
    return [f for f in findings if f.get("owner") in ACTIONABLE_OWNERS and f.get("status", "open") == "open"]


def stops(*, tried: int, results: Iterable[str | None] = (), max_candidates: int | None = None,
          max_dropped: int | None = None, spent: float | None = None, cap: float | None = None,
          findings: Iterable[dict[str, Any]] | None = None, gain_reached: bool = False) -> list[str]:
    """Every stop that holds now, as codes (STOP_WORDS), in the order above.
    A limit given as None (or 0 for `max_dropped`) is not checked; with
    `findings` None the findings are not readable here and not checked."""
    out = []
    if max_candidates is not None and tried >= max_candidates:
        out.append("candidates")
    if max_dropped and dropped_in_a_row(results) >= max_dropped:
        out.append("dropped")
    if cap is not None and spent is not None and spent >= cap:
        out.append("cost")
    if findings is not None and not open_owned(findings):
        out.append("nothing_left")
    if gain_reached:
        out.append("gain")
    return out


# Where a question stands on the newest check of the current model, over every
# try of it: right on every try, unstable (right on some, not on others: a
# failure, with a finding), right on no try, or no verdict on any try. A
# question is "right" only when every try was; an unstable one is never
# rounded into a half. The loop's "all right" stop and every summary count these.
QUESTION_STANDINGS = ("right", "unstable", "wrong", "unscored")
QUESTION_STANDING_WORDS = {"right": "right on every try", "unstable": "unstable", "wrong": "right on no try",
                           "unscored": "with no verdict"}


def question_standing(outcomes: Iterable[str | None]) -> str:
    """One question's standing from its tries' outcomes (pass, fail, neither;
    None, a try with no verdict, is not a try)."""
    t = compare_rules.tally(outcomes)
    if not t[2]:
        return "unscored"
    if compare_rules.passed_every_try(t):
        return "right"
    return "unstable" if compare_rules.unstable_at_base(t) else "wrong"


def standings_line(standings: dict[str, str]) -> str:
    """"9 of 15 right on every try; 3 unstable; 3 right on no try": every
    question counted whole, in QUESTION_STANDINGS order, a standing no
    question holds left out (right always said)."""
    n = list(standings.values())
    parts = [f"{n.count('right')} of {len(n)} {QUESTION_STANDING_WORDS['right']}"]
    parts += [f"{n.count(s)} {QUESTION_STANDING_WORDS[s]}" for s in QUESTION_STANDINGS[1:] if n.count(s)]
    return "; ".join(parts)


def all_right(standings: dict[str, str]) -> bool:
    """Every question right on every try (the `all_right` stop); False with none."""
    return bool(standings) and all(s == "right" for s in standings.values())
