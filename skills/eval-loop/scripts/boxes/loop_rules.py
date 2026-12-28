"""When a loop stops: the one home for its limits and its stop rules. Stdlib only.

The loop is not a box: it decides nothing about a candidate (that is
Decide's, boxes/decide_rules.py). It counts what was decided and says when
to stop trying. Every loop asks here: the search loop (boxes/search_loop.py),
and the improve run under optimize.py and R candidate.

A loop stops at the first of these that holds (`stops`):

  candidates   the most candidates it may try (its budget of tries)
  no_gain      this many changes in a row gave no question a better search
               outcome (the search loop's: it is stalled)
  nothing_left no open finding the model owns is left to aim at
  gain         the gain the paid answer check needs was reached (the
               search loop does not stop on it: it says whether the bar is
               reached, and its phase runs on while a finding is open)
"""
from __future__ import annotations

import datetime
import re
from typing import Any, Iterable

from boxes import compare_rules, decide_rules, measure_rules
from boxes.propose_rules import ACTIONABLE_OWNERS

# Candidates that cost an answer check one improve run
# (optimize.py, R candidate) tries before it stops; R candidate asks for
# --why past it. A candidate decided at the search check is not
# counted: the search loop has its own limits (SEARCH). Chosen by judgement:
# three edits cover the largest clusters a run usually finds.
MAX_CANDIDATES = 3
# The search loop (the search-first design, "Decided"; the owner's goal of 2026-12-15): up to ten
# candidates, and stalled after two changes in a row that gave no question a better search outcome. The
# bar: the share of working items search finds rose by at least five points and two items with no found
# item lost. It is reported; it does not end the search phase (search_phase).
SEARCH = {"max_candidates": 10, "no_gain_in_a_row": 2, "gain_points": 5.0, "gain_items": 2}
# An unattended run stops once R refused to open this many edits running, whatever each refusal said (optimize.py).
MAX_REFUSED_RUNNING = 4



# The version of the rule below (whether the search loop reached its bar), to be stored beside each fact it
# makes.
SEARCH_GAIN_VERSION = 1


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
    "left": "left: no cause of it is one a search change can act on, an edit that aims at it waits for its answer "
            "check, or the search phase was ended with a written reason",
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


def not_found_first_state(*, aimed_by: Iterable[str], cannot: Iterable[str], reason: str = "",
                          held: Iterable[str] = ()) -> tuple[str, str]:
    """(a NOT_FOUND_FIRST_STATES key, why) for one question the first search did not find.

      aimed_by  the changes not decided yet that aim at it (a change decided, kept or dropped, is not one)
      cannot    for each cause Diagnose named for it, why no search change acts on it
                (diagnose_rules.search_fixable; "" when one can)
      reason    the written reason the search phase was ended with ("" while it was not)
      held      the changes that aim at it and wait for the answer phase (decide.ANSWERS_DECIDE)

    Left when a held change aims at it, or when it has a cause and none is one a search change can act on (the
    rule's own words say why): also while an open change aims at it, since only answers decide that change, and the
    search phase must not open again under it. Else aimed when a change not decided yet aims at it, and left when a
    reason was written. Open otherwise: a question nobody named a
    cause for is open, never left by default."""
    aimed, cannot, held = list(aimed_by), list(cannot), list(held)
    if held:
        one = len(held) == 1
        return "left", (f"{', '.join(held)}, which aim{'s' if one else ''} at it, wait{'s' if one else ''} for "
                        f"{'its' if one else 'their'} answer check")
    if cannot and all(cannot):
        return "left", "; ".join(dict.fromkeys(cannot))
    if aimed:
        return "aimed", f"{', '.join(aimed)} aim{'s' if len(aimed) == 1 else ''} at it"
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


# ---- Which question the search phase aims at next, and what keeps it going past a stall ----
# An answer needs its fields first, so a question answered wrongly comes before one answered right. A
# question already aimed at waits behind those nobody tried: two dropped edits on one question must not use up
# the phase while a wrong answer's missing field was never aimed at.
def aim_order(*, wrong: bool, tried: int) -> tuple[bool, bool, int]:
    """Where a question the first search did not find stands in the order to aim at, smallest first: never
    aimed at, then answered wrongly, then aimed at the fewest times. `wrong` says the newest answer check
    did not have it right on every try; `tried` how many decided search changes aimed at it."""
    return tried > 0, not wrong, tried


def untried_wrong(questions: Iterable[dict[str, Any]], wrong: Iterable[str], tried: dict[str, int]) -> list[str]:
    """The questions the search phase must still try, in order: not left (not_found_first_state), answered wrongly,
    with a cause a search change can act on, and aimed at by no decided search change. One an open change aims
    at is still listed until that change is decided, so opening it does not end the phase. `questions` are
    {"qid", "state", "causes": [{"cannot"}]}; `tried` is qid -> decided search changes that aimed at it."""
    bad = set(wrong)
    return [x["qid"] for x in questions if x["state"] != "left" and x["qid"] in bad and not tried.get(x["qid"])
            and any(not c["cannot"] for c in x["causes"])]


def past_stall(codes: Iterable[str], untried: Iterable[str]) -> bool:
    """Whether the search phase goes on though too many changes in a row gave no gain: that is the only stop
    that holds, and a wrong answer has a cause nobody tried (untried_wrong). The phase still ends: each change
    takes the questions it aims at off that list, and `max_candidates` and the budget hold whatever is on it."""
    return list(codes) == ["no_gain"] and bool(list(untried))


# The version of the rule below (which phase a quality run is in, and why the search phase ended), to be
# stored beside each fact it makes.
SEARCH_PHASE_VERSION = 1


def search_phase(*, open_loop: bool, next_step: str, next_why: str, not_found: int, not_left: int, ended: str,
                 reconfirm: int, held: int = 0) -> tuple[str, str]:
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
      reconfirm  edits reopened after a check dropped them with others, waiting for their own check
      held       those not found that an edit held for the answer phase aims at"""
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
                      f"did not find is left, with a cause no search change can act on"
                      + (f" or, for {held}, an edit that waits for its answer check" if held else ""))


STOP_WORDS = {"all_right": "every working question was right on every try of the newest check",
              "candidates": "the most candidates it may try were tried",
              "no_gain": "too many changes in a row gave no question a better search outcome",
              "nothing_left": "no open finding the model owns is left",
              "gain": "the gain the answer check needs was reached"}


def open_owned(findings: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The findings an edit to the model's repository can close: open, and
    owned by an owner Propose may act on (propose_rules.ACTIONABLE_OWNERS)."""
    return [f for f in findings if f.get("owner") in ACTIONABLE_OWNERS and f.get("status", "open") == "open"]


def stops(*, tried: int, max_candidates: int | None = None,
          findings: Iterable[dict[str, Any]] | None = None, gain_reached: bool = False,
          gains: Iterable[int | None] = (), max_no_gain: int | None = None) -> list[str]:
    """Every stop that holds now, as codes (STOP_WORDS), in the order above.
    A limit given as None (or 0 for `max_no_gain`) is not
    checked; with `findings` None the findings are not readable here and not
    checked. `gains` is no_gain_in_a_row's."""
    out = []
    if max_candidates is not None and tried >= max_candidates:
        out.append("candidates")
    if max_no_gain and no_gain_in_a_row(gains) >= max_no_gain:
        out.append("no_gain")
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


# A set nearly every question of which passes leaves the loop nothing to fix. Chosen by judgement, not
# measured: at least 9 of 10 right, over at least 10 questions.
TOO_EASY_SHARE = 0.9
TOO_EASY_FROM = 10


def too_easy_words(right: int, of: int) -> str:
    """What to say beside a score nearly every question passed; empty for any other."""
    if of < TOO_EASY_FROM or right < TOO_EASY_SHARE * of:
        return ""
    return (f"{right} of {of} pass, so this set is too easy to drive improvement: it can catch a regression, and "
            f"shows few failures to fix. Add harder questions, or questions people asked, from the logs "
            f"(the sample-logs workflow)")


# ---- What an improve-quality run works for ----
# Set once, when the run begins, by a person or by the workflow's inputs (R begin --objective, eval.py
# optimize --objective), and kept on the run's row. A new run that names none works for DEFAULT_OBJECTIVE; a run
# whose row holds none reads as UNSTORED_OBJECTIVE, what every run worked for before the default changed.
RUN_OBJECTIVES = {
    "answer_quality": "right answers: the run may stop once every working question is right on every try",
    "first_search": "right answers, and the first search: once every answer is right, the run still goes on while "
                    "the search phase is open",
}
DEFAULT_OBJECTIVE = "first_search"
UNSTORED_OBJECTIVE = "answer_quality"
RIGHT_ANSWERS_NEXT = ("go_on", "answer_check", "end")


def objective_words(objective: str, questions: int, answer_usd: float, budget_usd: float | None) -> str:
    """What R begin says of an improve-quality run before anything is paid for: what it works for, whether it goes on
    once every answer is right, about what that can cost, and how to choose otherwise."""
    other = "To choose otherwise, begin the run with --objective"
    if objective != "first_search":
        return f"right answers: it stops once every answer is right. {other} first_search"
    usd = 2 * questions * answer_usd
    return (f"the first search before right answers: it goes on with search when every answer is already right, for at "
            f"most {SEARCH['max_candidates']} search changes. A search check pays for no answer; each change costs the "
            f"agent that writes it, and one answer check covers those kept, about ${usd:.2f} (two runs of {questions} "
            f"questions). The base check, about the same again, and each answer edit cost extra"
            + (f". The run's budget is ${budget_usd:.2f}" if budget_usd else "") + f". {other} answer_quality")


def right_answers_next(*, all_right: bool, phase: str, objective: str, waiting: Iterable[str]) -> str:
    """What right answers do to an improve-quality run now (RIGHT_ANSWERS_NEXT). The one answer for both ways
    a run is conducted: optimize.py and R show (record.phase_steps).

      go_on         they end nothing: not every working question is right (`all_right`), or the objective is
                    `first_search` and the search phase is open. What closes that phase is search_phase's: the
                    first search finds every question, the loop's limits, no cause left a search change can act
                    on, or the conductor's written reason. The budget stops the run on its own
      answer_check  nothing is left to fix, and the edits kept at search (`waiting`) still need their answer
                    check before the run ends
      end           nothing is left to do"""
    if not all_right or (objective == "first_search" and phase == "search"):
        return "go_on"
    return "answer_check" if list(waiting) else "end"


# ---- The stack of kept edits a run's checks stand on ----
# A run's state (record.py keeps it in state.json and a resume rebuilds it from the stored rows) holds its
# candidates, its checks and the check of every question it started from (`origin`). These rules read that
# state: which check is the base the next candidate is compared with, which check "answers right" is counted
# on, which kept edits a candidate's base already holds, and which kept edits still wait for a check of
# every question. One answer for every caller: R show, R candidate, R decide, the search loop and a resume.
RUN_STACK_VERSION = 1


def _cands(st: dict[str, Any]) -> dict[str, dict]:
    return st.setdefault("candidates", {})


def cand_n(cid: str) -> int | None:
    m = re.search(r"_c(\d+)$", cid or "")
    return int(m[1]) if m else None


def kept_quality(st: dict[str, Any]) -> list[tuple[int, dict]]:
    """This run's quality candidates the keep rule kept, oldest first."""
    return sorted(((int(k), c) for k, c in _cands(st).items()
                   if c.get("kind") == "quality" and c.get("last") == "kept"), key=lambda x: x[0])


# How a kept candidate may have been screened before every question was
# answered on it: a focus check, or the search check. Its edit then
# waits for the confirm check.
SCREENS = ("focus", "search")


def base_check(st: dict[str, Any]) -> tuple[int, list[str]]:
    """The newest valid check of the current base model, and its runs: what
    the next quality candidate is compared with, and the runs to diagnose
    (improve-quality.md, 2.1). A kept candidate screened on focus or at
    search answered only some questions, so the base is then the check of
    every question it stands on (concepts.md, "Selection")."""
    kept = kept_quality(st)
    if kept and kept[-1][1].get("selection") in SCREENS and st.get("origin"):
        o = st["origin"]
        return int(o["check"]), list(o["a"]) + list(o["b"])
    n = int(st["baseline_check"])
    ck = st["checks"][str(n)]
    return n, list(st.get("base_labels") or ck["a"] + ck["b"])


def current_check(st: dict[str, Any]) -> tuple[int, list[str]]:
    """The newest check of the current model, and its runs: the confirm check
    once it kept the edits it measured, else the base's (base_check). What
    "right" is counted on: every try of it (compare_rules.series_reading)."""
    cf = st.get("confirm") or {}
    if cf.get("decided") == "kept" and cf.get("a") and cf.get("b"):
        return int(cf["check"]), list(cf["a"]) + list(cf["b"])
    return base_check(st)


def confirm_due(st: dict[str, Any]) -> list[str]:
    """The kept candidates a confirm check must still measure: every kept
    edit no confirm check decided yet, once any candidate of this run was
    screened (on `focus`, which left most dev questions unanswered, or by
    the search check, which answered none). Empty when none was screened:
    no confirm check. Empty too when the newest kept edit was kept on a check
    of every question: that check measured every kept edit beneath it against
    the baseline check of every question (base_is_origin), so it is their
    confirm check."""
    if not (st.get("focus_used") or st.get("search_screened")):
        return []
    cf = st.get("confirm") or {}
    done = set(st.get("confirmed") or []) | (set(cf.get("cids") or []) if cf.get("decided") else set())
    due = [c for _, c in kept_quality(st) if c["id"] not in done]
    return [c["id"] for c in due] if due and due[-1].get("selection") in SCREENS else []


def covered_edits(st: dict[str, Any], n: int | None) -> list[str]:
    """The edits kept at search that open candidate `n` stands on and no
    answer check covered yet: its check of every question covers them too,
    so they need no check of their own. Empty for an edit reopened to be
    confirmed again, which gets its own."""
    if n is None or str(n) not in _cands(st) or not base_is_origin(st, n):
        return []
    due = set(confirm_due(st))
    return [c["id"] for k, c in kept_quality(st) if k < n and c["id"] in due and c.get("selection") == "search"
            and not c.get("reconfirm")]


def base_is_origin(st: dict[str, Any], n: int) -> bool:
    """Whether candidate `n`'s keep rule compares with the baseline check of
    every question: true for the first candidate, and for one built on a
    kept candidate screened on `focus`. False for one built on a candidate
    kept on `all`, whose runs are its base, as before selections existed."""
    c, origin = _cands(st)[str(n)], st.get("origin")
    if not origin:
        return False
    if c.get("base_labels"):
        return sorted(c["base_labels"]) == sorted(origin["a"] + origin["b"])
    kept = [k for k, x in _cands(st).items() if int(k) < n and x.get("kind") == "quality"
            and x.get("last") in decide_rules.KEPT_STATES]
    return not kept or _cands(st)[max(kept, key=int)].get("selection") in SCREENS


def origin_candidate(st: dict[str, Any]) -> dict | None:
    """The kept candidate whose model the baseline check of every question
    (st["origin"]) measured: after a confirm check kept the search edits, the
    origin is that check's runs, which measured the newest of them with every
    edit beneath it. None when the origin measured the model before any edit
    of this workflow run."""
    cid = (st.get("origin") or {}).get("candidate")
    return next((c for c in _cands(st).values() if c["id"] == cid and c.get("last") in decide_rules.KEPT_STATES), None)


def base_candidate_of(st: dict[str, Any], c: dict) -> dict | None:
    """The kept candidate whose model candidate c's base runs measured: its
    base holds that edit and every kept edit beneath it. None when the base
    is the model before any edit of this workflow run. One answer for every
    place that serves or names c's base."""
    n = cand_n(c.get("id") or "")
    if n is not None and str(n) in _cands(st) and base_is_origin(st, n):
        return origin_candidate(st)
    return next((x for x in _cands(st).values() if x["id"] == c.get("base_candidate")
                 and x.get("last") in decide_rules.KEPT_STATES), None)


def edit_stands_on(st: dict[str, Any], base, cand: dict | None) -> list[dict]:
    """The model versions an edit stands on, nearest first: each quality edit this run kept whose model
    version was measured (newest first), then the base. Each is {"model": its content hash, "subject":
    its Subject's id}. The edit's routes start from the nearest that holds routes for a question."""
    kept = [c for _, c in sorted(kept_quality(st), key=lambda x: -x[0])
            if c is not cand and c.get("model") and c.get("subject")]
    return [*({"model": c["model"], "subject": c["subject"]} for c in kept),
            {"model": base.content_hash, "subject": base.id}]


# ---- A step's status when it ends ----
# What R stores on a step's `ended` row. A command ends done when it exited 0, else stopped with its exit
# code. A workflow step ends as the conductor says, except: a held-out golden read, or an audit that could
# not be made, stops it whatever was asked; and an end whose reason is a normal one is never a stop.
STEP_STATUS_VERSION = 1
# The reasons that end a run normally, never a stop: a latency run whose
# fastest option is the model as it is ends with nothing_to_do (step 3.2).
# R end stores such an end done, whatever --status says, so no page counts
# it as a run that stopped early.
NORMAL_END_REASONS = ("nothing_to_do",)


def command_status(exit_code: int) -> tuple[str, str]:
    """(status, reason) of a command's step from its exit code."""
    return ("done", "") if exit_code == 0 else ("stopped", f"exit {exit_code}")


def step_end(asked_status: str, asked_reason: str, held: bool, golden_read: bool, unaudited: bool,
             audit_skipped: bool) -> tuple[str, str]:
    """(status, reason) a workflow step ends with. `asked_status` and `asked_reason` are the conductor's;
    `held` says a golden waits for a person; `golden_read` that the audit found a held-out golden read;
    `unaudited` that the audit could not be made; `audit_skipped` that it was skipped on purpose."""
    reason = asked_reason or ("needs_person" if held else "")
    status = "stopped" if golden_read or unaudited else asked_status
    reason = ("golden_read" if golden_read else "golden_audit_failed" if unaudited
              else reason or ("golden_audit_skipped" if audit_skipped else ""))
    if status == "stopped" and reason in NORMAL_END_REASONS:
        status = "done"
    return status, reason


# ---- A step as a reader takes it ----
# A stored step row says what happened: it started, and it ended done, stopped or skipped. How a reader
# takes the step is this rule: a step with no end that the run went on past is done, one nobody ended is
# running and then lost, and a command that stopped and was then done again is "retried" (the page's
# "failed once, then passed when it was run again"). A step nobody ended, in which an R command failed with an
# error of its own (CRASHED) that no later command got past, is "blocked": it waits for a person, however long
# ago that was. The stored status is never changed by it.
STEP_READING_VERSION = 2  # 2: `blocked`; a workflow step's clock runs from its run's last row, not its own start
# The reason code of the command step R stores when one of its own commands ends with a Python error.
CRASHED = "crashed"
LOST_AFTER_S = 2 * 60 * 60
STEP_READINGS = ("done", "stopped", "skipped", "retried", "running", "blocked", "lost", "voided")


def _step_last(rows: Iterable[dict[str, Any]]) -> dict[int, str]:
    """When each step last did anything, by its `seq`: a command, its own newest row; a workflow step, the newest
    row of it and of every later step, so a run whose commands go on is not lost for having started long ago."""
    rows = list(rows)
    commands = {int(r["seq"]) for r in rows if r.get("command") in (True, "true", "True", "1")}
    return {q: max(str(r.get("at") or "") for r in rows
                   if int(r["seq"]) == q or (q not in commands and int(r["seq"]) > q))
            for q in {int(r["seq"]) for r in rows}}


def step_readings(rows: Iterable[dict[str, Any]], now: str | None = None) -> dict[int, str]:
    """Each step of one workflow run as a reader takes it (STEP_READINGS), by
    its `seq`, from the run's stored `step` rows. `now` is the time to read
    at (ISO, UTC): a step with no end and nothing after it is `lost` once its
    last row is LOST_AFTER_S old, and `running` before that or with no `now`.
    A workflow step's last row is the newest of its own and its commands'.

    - `voided`: a person voided it.
    - `retried`: a command that ended stopped, when a later command that was
      not voided did the same thing and was done: the same label, or with no
      label the same measurement.
    - `blocked`: a workflow step with no end, in which a command ended
      CRASHED and was not retried or voided.
    - else the status it ended with; with no end, `done` when the run went on
      past it (a command with any later step; a step when a later step began
      a different task)."""
    rows = list(rows)
    steps: dict[int, dict[str, Any]] = {}
    for r in rows:
        s = steps.setdefault(int(r["seq"]), {"task": None, "command": False, "ended": None, "label": None,
                                             "run_id": None, "voided": False, "crashed": False})
        s["task"] = max(filter(None, [s["task"], r.get("task") or None]), default=None)
        s["command"] = s["command"] or r.get("command") in (True, "true", "True", "1")
        s["label"] = max(filter(None, [s["label"], r.get("label") or None]), default=None)
        s["run_id"] = max(filter(None, [s["run_id"], r.get("run_id") or None]), default=None)
        if r.get("event") == "ended":
            s["crashed"] = s["crashed"] or r.get("reason") == CRASHED
            s["ended"] = max(s["ended"] or "", r.get("status") or "")
        s["voided"] = s["voided"] or r.get("event") == "voided"
    if not steps:
        return {}
    tasked = sorted(q for q, s in steps.items() if s["task"])
    last_task = steps[tasked[-1]]["task"] if tasked else None
    other = max((q for q in tasked if steps[q]["task"] != last_task), default=-1)
    last_seq = max(steps)
    last = _step_last(rows)
    first: dict[int, str] = {}
    for q, s in steps.items():
        went_on = bool(s["task"]) and last_task is not None and (s["task"] != last_task or other > q)
        if s["ended"] is not None:
            first[q] = s["ended"]
        elif (s["command"] and last_seq > q) or went_on:
            first[q] = "done"
        else:
            first[q] = "lost" if now and _seconds_between(last[q], now) > LOST_AFTER_S else "running"
    done_label: dict[str, int] = {}
    done_run: dict[str, int] = {}
    for q, s in steps.items():
        if s["command"] and first[q] == "done" and not s["voided"]:
            if s["label"]:
                done_label[s["label"]] = max(done_label.get(s["label"], -1), q)
            if s["run_id"]:
                done_run[s["run_id"]] = max(done_run.get(s["run_id"], -1), q)
    out: dict[int, str] = {}
    for q, s in steps.items():
        again = (done_label.get(s["label"], -1) > q) if s["label"] else \
            (bool(s["run_id"]) and done_run.get(s["run_id"], -1) > q)
        out[q] = "voided" if s["voided"] else "retried" if s["command"] and first[q] == "stopped" and again \
            else first[q]
    crashed = max((q for q, s in steps.items() if s["command"] and s["crashed"] and out[q] == "stopped"), default=-1)
    for q, s in steps.items():
        if not s["command"] and out[q] in ("running", "lost") and crashed > q:
            out[q] = "blocked"
    return out


STEP_DEADLINE_VERSION = 2  # 2: from the run's last row for a workflow step (_step_last)


def step_deadlines(rows: Iterable[dict[str, Any]]) -> dict[int, str]:
    """When each step that reads `running` with no clock (step_readings) reads `lost` if nothing more is
    stored for it: its last row's time plus LOST_AFTER_S, by its `seq`. Stored beside the reading, so a reader
    can tell a step that was cut off without another write and without a second copy of LOST_AFTER_S."""
    rows = list(rows)
    last = _step_last(rows)
    return {q: (measure_rules.instant(last[q]) + datetime.timedelta(seconds=LOST_AFTER_S)).isoformat()
            for q, x in step_readings(rows).items() if x == "running" and last.get(q)}


def running_until(rows: Iterable[dict[str, Any]], now: str | None = None) -> str | None:
    """When a workflow run stops having a step that reads `running`: the latest deadline (step_deadlines) of
    the steps that read `running` at `now`. None when none does."""
    rows = list(rows)
    read = step_readings(rows, now)
    return max((at for q, at in step_deadlines(rows).items() if read.get(q) == "running"), default=None)


RUN_LAST_ACTIVITY_VERSION = 1


def run_last_activity(rows: Iterable[dict[str, Any]]) -> str | None:
    """When a workflow run last did anything, from its stored `step` rows: the newest start or end of any of
    its steps. Unlike run_ended_at it is there while the run is unfinished. None with no step."""
    return max((str(r.get("at") or "") for r in rows if r.get("event") in ("started", "ended")), default="") or None


def _seconds_between(a: str, b: str) -> float:
    return (measure_rules.instant(b) - measure_rules.instant(a)).total_seconds() if a and b else 0.0


RUN_ENDED_VERSION = 2  # 2: a run whose own task step has not ended is still going, and has no end


def run_ended_at(rows: Iterable[dict[str, Any]]) -> str | None:
    """When a workflow run's last step ended, from its stored `step` rows: the
    newest end, or start for a step that recorded no end. None with no step,
    and None while the run is still going: a step of the run's own task (not a
    command) started and has not ended. A command step ends many times in a
    run; only `R end` ends the run's own."""
    rows = list(rows)
    own = {int(r["seq"]) for r in rows if str(r.get("command")).lower() in ("false", "", "none", "0")}
    if any(not any(int(x["seq"]) == n and x.get("event") == "ended" for x in rows) for n in own):
        return None
    ends: dict[int, tuple[str, str]] = {}
    for r in rows:
        started, ended = ends.get(int(r["seq"]), ("", ""))
        at = str(r.get("at") or "")
        ends[int(r["seq"])] = (max(started, at) if r.get("event") == "started" else started,
                               max(ended, at) if r.get("event") == "ended" else ended)
    return max((e or s for s, e in ends.values()), default=None) or None


# ---- A run's numbers ----
RUN_STOP_VERSION = 1


def run_stop_reason(steps: Iterable[dict[str, Any]]) -> str | None:
    """Why a workflow run stopped: the reason code its last workflow step (not a command) was ended with
    (`R end --reason`). A command's own exit is not that. None when that step stored no reason. `steps`: the
    run's stored `step` rows (started, ended and voided rows of each step)."""
    rows = list(steps)
    command = {int(r["seq"]) for r in rows if r.get("command") in (True, "true", "True", "1")}
    own = sorted({int(r["seq"]) for r in rows} - command)
    if not own:
        return None
    reasons = [str(r.get("reason") or "") for r in rows if int(r["seq"]) == own[-1] and r.get("event") == "ended"]
    return max(reasons, default="") or None


RUN_NUMBERS_VERSION = 3  # 3: a question with no golden to score it by is in no total; 2: a blocked step is stopped


def run_numbers(checks: Iterable[dict[str, Any]], replays: Iterable[dict[str, Any]],
                steps: Iterable[dict[str, Any]], now: str | None = None) -> dict[str, Any]:
    """The numbers of one workflow run that the list of runs shows, from what
    the run stored.

    `checks`: its checks that have no voided run, each with its `verdict`
    (VALID, INVALID, unverified), `role`, `selection` (of its first run),
    `cases`, `no_golden`, `passed_a`, `passed_b`, and its questions right on every try
    and on some (`right_every`, `right_some`). A quality number counts only
    from a VALID check of every question; a focus check answered fewer. The
    baseline check is carried whatever its verdict.
    `replays`: its usable replays (measure_rules.usable_replay); its latency
    is the newest.
    `steps`: its stored `step` rows, read at `now` as step_readings reads them
    (the step facts are read at the same time). A workflow step that stopped, is
    blocked or was lost counts as stopped; a command that failed inside a step that went
    on does not."""
    # A check's `cases` counts every question of it; its tries answered only those a golden can score.
    checks = [c if c.get("cases") in (None, "") else {**c, "cases": int(c["cases"]) - int(c.get("no_golden") or 0)}
              for c in checks]
    counted = [c for c in checks if c.get("verdict") == "VALID" and (c.get("selection") or "all") == "all"]
    base = [c for c in checks if c.get("role") == "baseline"]

    def passes(rows: list[dict[str, Any]], pick: Any) -> int | None:
        got = [pick(int(c["passed_a"]), int(c["passed_b"])) for c in rows
               if c.get("passed_a") not in (None, "") and c.get("passed_b") not in (None, "")]
        return pick(got) if got else None

    def number(rows: list[dict[str, Any]], key: str, pick: Any) -> int | None:
        got = [int(c[key]) for c in rows if c.get(key) not in (None, "")]
        return pick(got) if got else None
    rows = list(steps)
    read = step_readings(rows, now)
    command = {int(r["seq"]) for r in rows if r.get("command") in (True, "true", "True", "1")}
    # The newest replay by its start; one that stored no start is never the newest (as the model ordered it).
    timed = [r for r in replays if r.get("started_at")]
    newest = max(timed, key=lambda r: measure_rules.instant(r["started_at"]), default=None)
    return {
        "quality_right_every": number(counted, "right_every", min), "quality_right_some": number(counted, "right_some", max),
        "quality_low": passes(counted, min), "quality_high": passes(counted, max),
        "quality_out_of": number(counted, "cases", max),
        "baseline_right_every": number(base, "right_every", min), "baseline_right_some": number(base, "right_some", max),
        "baseline_low": passes(base, min), "baseline_high": passes(base, max), "baseline_out_of": number(base, "cases", max),
        "baseline_valid": sum(1 for c in base if c.get("verdict") == "VALID"), "baseline_checks": len(base),
        "checks_valid": sum(1 for c in checks if c.get("verdict") == "VALID"),
        "checks_invalid": sum(1 for c in checks if c.get("verdict") == "INVALID"),
        "checks_unverified": sum(1 for c in checks if c.get("verdict") == "unverified"), "checks_total": len(checks),
        "latency_run_id": newest and newest["run_id"], "latency_p50_ms": newest and newest.get("p50_ms"),
        "latency_p95_ms": newest and newest.get("p95_ms"), "latency_total_ms": newest and newest.get("total_ms"),
        "steps_stopped": sum(1 for q, s in read.items() if q not in command and s in ("stopped", "blocked", "lost")),
        "steps_running": sum(1 for s in read.values() if s == "running"),
        "workflows_done": sum(1 for q, s in read.items() if q not in command and s == "done")}


CHECK_VERDICTS = {"valid": "VALID", "invalid": "INVALID"}


def check_verdict(result: str | None) -> str | None:
    """A stored check's `result` as every reader says it: VALID, INVALID, or the result itself."""
    return CHECK_VERDICTS.get(result or "", result)


# ---- When each loop last ran on a target ----
TARGET_LOOPS_VERSION = 1
LOOP_STEP_KINDS = {"quality": ("measure_quality", "improve_quality"), "latency": ("measure_latency", "improve_latency")}


def target_loops(steps: Iterable[dict[str, Any]]) -> dict[str, str | None]:
    """When the quality loop and the latency loop last ran on one target,
    from the stored `step` rows of every workflow run on it: the newest
    start of a workflow step of that loop's kind (LOOP_STEP_KINDS). A command
    inside a step is not a run of the loop. `last_run_at` is the later of the
    two; None for a loop that never ran."""
    started: dict[tuple[str, int], dict[str, Any]] = {}
    for r in steps:
        s = started.setdefault((str(r.get("workflow_run_id") or ""), int(r["seq"])), {"at": "", "kind": "", "command": False})
        if r.get("event") == "started":
            s["at"] = max(s["at"], str(r.get("at") or ""))
        s["kind"] = max(s["kind"], str(r.get("kind") or ""))
        s["command"] = s["command"] or r.get("command") in (True, "true", "True", "1")
    out: dict[str, str | None] = {}
    for loop, kinds in LOOP_STEP_KINDS.items():
        ats = [s["at"] for s in started.values() if s["at"] and not s["command"] and s["kind"] in kinds]
        out[f"last_{loop}_run_at"] = max(ats, key=measure_rules.instant) if ats else None
    both = [v for v in out.values() if v]
    return {**out, "last_run_at": max(both, key=measure_rules.instant) if both else None}
