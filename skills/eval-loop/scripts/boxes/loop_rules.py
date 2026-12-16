"""When a loop stops: the one home for its limits and its stop rules. Stdlib only.

The loop is not a box: it decides nothing about a candidate (that is
Decide's, boxes/decide_rules.py). It counts what was decided and says when
to stop trying. Every loop asks here: the search loop (boxes/search_loop.py),
the attended improve run under optimize.py and R candidate, and the nightly
routine's improve mode (improve_mode.py).

A loop stops at the first of these that holds (`stops`):

  candidates   the most candidates it may try (its budget of tries)
  dropped      this many candidates dropped in a row
  no_gain      this many changes in a row gave no question a better search
               outcome (the search loop's: it is stalled)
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
# --why past it. A candidate decided at the search check is not
# counted: the search loop has its own limits (SEARCH). Chosen by judgement:
# three edits cover the largest clusters a run usually finds.
MAX_CANDIDATES = 3
# The nightly routine: edits a night tries (each costs two answer runs and
# the reruns), and the drops in a row after which it stops.
ROUTINE_MAX_EDITS = 1
ROUTINE_MAX_DROPPED_IN_A_ROW = 3
# The search loop (the search-first design, "Decided"; the owner's goal of 2026-12-15): up to ten
# candidates, and stalled after two changes in a row that gave no question a better search outcome. The
# bar: the share of working items search finds rose by at least five points and two items with no found
# item lost. It is reported; it does not end the search phase (search_phase).
SEARCH = {"max_candidates": 10, "no_gain_in_a_row": 2, "gain_points": 5.0, "gain_items": 2}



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


# The order of an improve-quality run with a search check (the owner's
# decision): edits search can test first, each checked by search with no answer run paid for;
# then the edits that need an answer run, stacked on the ones kept at search,
# with one answer check that covers them all. With no answer edit wanted, the
# edits kept at search get that answer check alone. `confirm` is only the
# search for an edit at fault: edits reopened after a check dropped them
# together wait for their own. "" when the run has no search check.
PHASES = ("search", "answer", "confirm")
PHASE_WORDS = {"search": "the search phase: edits search can test, each checked by search with no answer run paid for",
               "answer": "the answer phase: edits that need an answer run, stacked on the edits kept at search; "
                         "one answer check covers them all",
               "confirm": "edits reopened after a check dropped them together, each part with its own answer check"}

# The parts of an improve-quality run as the history app names them, on How it
# works and on a run's timeline: a label and one line each. `start` is what a
# run does before the search phase opens: it is not a phase of the loop. The
# app shows no `confirm` part: the record does not say which edits were
# reopened, so their checks read as the answer phase.
APP_PHASES = {"start": {"label": "Before any change",
                        "words": "an agent reads the model as it is, then every question is asked and scored"},
              "search": {"label": "Search phase",
                         "words": "changes search can test, each checked by search with no answer run paid for"},
              "answer": {"label": "Answer phase",
                         "words": "changes that need an answer run, on top of the ones kept at search, each "
                                  "paid for by an answer check"}}


# ------------------------------------------------------------ the questions the first search did not find
# THE SEARCH PHASE'S WORK (the owner's goal, 2026-12-15): the phase keeps going while a working question
# is not found by the first search. One try's search outcome is how that try got the fields its answer
# reads (score_rules.search_outcome); a question stands on the worst search outcome of its stored
# tries. The work is every working question that has a route and whose worst search outcome is not
# "found by the first search", on the newest search check of the model as it stands (`not_found_first`).
# Each is in one of three states:
# "Aimed at" holds only while the change that aims at it is not decided yet. Once it is decided, kept or
# dropped, a question still not found is open again: a kept change that helped another question did not
# settle this one, and it holds the search phase's gate shut like any open question.
NOT_FOUND_FIRST_STATES = {
    "aimed": "a change not decided yet aims at it",
    "left": "left: no cause of it is one a search change can act on, or the search phase was ended with a "
            "written reason",
    "open": "open: no change still to be decided aims at it, and nothing says why it is left",
}


def not_found_first(verdicts: Iterable[dict[str, Any]], working: Iterable[str]) -> list[dict[str, Any]]:
    """The working questions the first search did not find, in the Scorecard's order: each has a route (its
    status is a search outcome, not "no field to search for" and not "not judged") and its worst search
    outcome over its stored tries is not found by the first search. `verdicts` are the items of the
    newest search check of the model as it stands; a verdict's status is that worst outcome."""
    from boxes import score_rules
    work = set(working)
    return [v for v in verdicts if v.get("qid") in work and v.get("status") in score_rules.SEARCH_OUTCOMES
            and v.get("status") not in score_rules.SEARCH_FOUND]


def not_found_first_state(*, aimed_by: Iterable[str], cannot: Iterable[str], reason: str = "") -> tuple[str, str]:
    """(a NOT_FOUND_FIRST_STATES key, why) for one question the first search did not find.

      aimed_by  the changes not decided yet that aim at it (a change decided, kept or dropped, is not one)
      cannot    for each cause Diagnose named for it, why no search change acts on it
                (diagnose_rules.search_fixable; "" when one can)
      reason    the written reason the search phase was ended with ("" while it was not)

    Aimed when a change not decided yet aims at it. Left when it has a cause and none is one a search change can act on
    (the rule's own words say why), or a reason was written. Open otherwise: a question nobody named a
    cause for is open, never left by default."""
    aimed, cannot = list(aimed_by), list(cannot)
    if aimed:
        return "aimed", f"{', '.join(aimed)} aim{'s' if len(aimed) == 1 else ''} at it"
    if cannot and all(cannot):
        return "left", "; ".join(dict.fromkeys(cannot))
    if reason:
        return "left", reason
    return "open", ""


def no_gain_in_a_row(gains: Iterable[int | None]) -> int:
    """The changes in a row, at the end of `gains`, that gave no question a better search outcome. `gains`
    holds, per change in the order decided, how many questions it gave one; None for a change left
    undecided, which is tried and neither adds to the count nor resets it."""
    n = 0
    for g in gains:
        if g is None:
            continue
        n = 0 if g else n + 1
    return n


def search_phase(*, open_loop: bool, next_step: str, next_why: str, not_found: int, not_left: int, ended: str,
                 reconfirm: int) -> tuple[str, str]:
    """(phase, why the search phase ended; "" while it is open).

    The search phase stays open while a question the first search did not find is not left, whatever
    the gain: the bar only says whether the gain is reached. It ends when the first search finds every
    working question that has a route, when it is stalled (the search loop's stop rule holds, or every
    question still not found is left), or when the conductor ends it with a reason. Then the answer
    phase: edits kept at search wait in it for the answer check that covers them, never in a phase of
    their own.

      open_loop  the search loop still stands on its base: no answer check covered its kept edits
      next_step  the loop's next (boxes/search_loop.account): go_on while its stop rule does not hold
      next_why   its words
      not_found  the working questions the first search did not find (not_found_first)
      not_left   those of them not in the state `left` (not_found_first_state): open, or aimed at by a
                 change not decided yet
      ended      why the conductor ended the search phase itself ("" when it did not)
      reconfirm  edits reopened after a check dropped them with others, waiting for their own check"""
    if reconfirm:
        return "confirm", "edits reopened after a check dropped them with others wait for their own answer check"
    if not open_loop:
        return "answer", "an answer check covered the edits kept at search"
    if next_step == "go_on" and not_left and not ended:
        return "search", ""
    if next_step != "go_on":
        return "answer", next_why
    if ended:
        return "answer", ended
    if not not_found:
        return "answer", "the first search finds every working question that has a route"
    return "answer", (f"stalled: each of the {not_found} question{'s' if not_found != 1 else ''} the first search "
                      f"did not find is left, with a cause no search change can act on")


STOP_WORDS = {"all_right": "every working question was right on every try of the newest check",
              "candidates": "the most candidates it may try were tried",
              "dropped": "too many candidates were dropped in a row",
              "no_gain": "too many changes in a row gave no question a better search outcome",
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
          findings: Iterable[dict[str, Any]] | None = None, gain_reached: bool = False,
          gains: Iterable[int | None] = (), max_no_gain: int | None = None) -> list[str]:
    """Every stop that holds now, as codes (STOP_WORDS), in the order above.
    A limit given as None (or 0 for `max_dropped` and `max_no_gain`) is not
    checked; with `findings` None the findings are not readable here and not
    checked. `gains` is no_gain_in_a_row's."""
    out = []
    if max_candidates is not None and tried >= max_candidates:
        out.append("candidates")
    if max_dropped and dropped_in_a_row(results) >= max_dropped:
        out.append("dropped")
    if max_no_gain and no_gain_in_a_row(gains) >= max_no_gain:
        out.append("no_gain")
    if cap is not None and spent is not None and spent >= cap:
        out.append("cost")
    if findings is not None and not open_owned(findings):
        out.append("nothing_left")
    if gain_reached:
        out.append("gain")
    return out


# Where a question stands (its series reading), and the line that counts the
# readings, are Compare's (compare_rules.series_reading, series_line).


def all_right(readings: dict[str, str | None]) -> bool:
    """Every question right on every try (the `all_right` stop): every series
    reading is one that is no failure (compare_rules.right_every_try). False
    with none."""
    return bool(readings) and all(compare_rules.right_every_try(r) for r in readings.values())
