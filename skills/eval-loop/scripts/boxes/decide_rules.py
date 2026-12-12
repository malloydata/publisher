"""Decide's rules: the keep rule per instrument, its numbers, and its words. Stdlib only.

The one home for what a decision is. Every caller (R decide and R measure
--confirm in record.py, improve mode, the routine, optimize.py, the boxes'
Decide, the flip table, the query replay and the history app) asks this
module and keeps no copy. The history app is JavaScript and cannot import
it: `app_rules()` writes the numbers and words it shows as data
(templates/history-package/public/rules.json), and the app reads them.

THREE RESULTS. A decision is kept, dropped or undecided, with a reason.
Undecided is the one word for "no decision yet": more tries are needed, a
measurement could not be trusted, or a person must act first. The values the
record already stores (rejected, inconclusive, confirmed, slower and the
rest) stay as they are and map onto the three (`STORED`).

THE QUALITY KEEP RULE (the answer run) is boxes/keep_answer.py's `keep`, over
Compare's tallies (boxes/compare_rules.py). `decide_quality` applies it the
same way for every caller, attended or not: both measurements valid, no
held-out key read, the rule, the triggers that ask for a written reason, and
the flip trigger. With nobody there to write the reason, a trigger makes the
result undecided, never kept.

THE LATENCY KEEP RULE (the replay) is `latency_keep`: kept only when its
aimed queries were answered by a stored table, no query got slower by more
than the band, and every answer was checked. Nothing has to get faster.
"""
from __future__ import annotations

from typing import Any, Iterable

import config  # eval-answer/scripts, on the path through boxes/__init__.py
from boxes import compare_rules

OUTCOMES = ("kept", "dropped", "undecided")

# ------------------------------------------------------------------ numbers
# The latency band: a query moved only when its time changed by more than
# this share. The default lives in the set's config (eval.toml [performance]
# latency_band) and is read from there.
LATENCY_BAND: float = config.BUILTIN[("performance", "latency_band")]
# The latency floor: and by more than this many ms ([performance]
# min_delta_ms). Below it a 2 ms query doubling is jitter.
MIN_DELTA_MS: float = config.BUILTIN[("performance", "min_delta_ms")]

# Tries of each target on each side before the targets' rate is read, and
# the same when the edit has a single target. Chosen by judgement.
MIN_TRIES = 3
MIN_TRIES_ONE_TARGET = 5
# A ton of movement: lost is at least this many times net. At 1, +200/-199
# fires and +100/-2 and +12/-4 do not.
CHURN_LOST_PER_NET = 1
# The flip trigger: an earlier kept edit gained the question and this one
# fails it this many tries or more. The same bar as a regression.
FLIP_FAILS = compare_rules.REGRESSION_FAILS
# Reruns: each round runs the asked questions at most this many times on each
# side it names, and a candidate gets at most this many rounds before it is
# decided on what is there (then the rule runs as final).
RERUNS = 3
MAX_RERUN_ROUNDS = 2
# A written reason a trigger asks for is a sentence, not a word.
EXPLANATION_MIN_CHARS = 20

# The numbers keep_answer.keep reads, as one value a rule written as data
# carries (boxes/decide.py answer_rule).
QUALITY_NUMBERS = {"min_attempts": MIN_TRIES, "min_attempts_one_target": MIN_TRIES_ONE_TARGET,
                   "stable_base_tries": compare_rules.STABLE_BASE_TRIES,
                   "regression_fails": compare_rules.REGRESSION_FAILS,
                   "regression_attempts": compare_rules.REGRESSION_TRIES,
                   "churn_lost_per_net": CHURN_LOST_PER_NET}


def rerun_plan(want: dict[str, int]) -> list[list[str]]:
    """One round of reruns on one side, the same for R decide and improve
    mode: `want` is the keep rule's `rerunTries` for that side (each
    question and how many more tries it needs). Run i reruns the questions
    that need i or more, for at most RERUNS runs."""
    return [[q for q, n in want.items() if n >= i]
            for i in range(1, min(max(want.values(), default=0), RERUNS) + 1)]


def latency_numbers(cfg: Any = None) -> tuple[float, float]:
    """The band and the floor a set's config sets, else the defaults."""
    if cfg is None or not getattr(cfg, "path", None):
        return LATENCY_BAND, MIN_DELTA_MS
    return (float(cfg.get("performance", "latency_band") or LATENCY_BAND),
            float(cfg.get("performance", "min_delta_ms") or MIN_DELTA_MS))


def speed(before_ms: float, after_ms: float, band: float = LATENCY_BAND,
          min_delta_ms: float = MIN_DELTA_MS) -> str:
    """`faster`, `slower` or `within`: a query's typical time moved by more
    than `band` of the old time AND more than `min_delta_ms`. A zero old
    time cannot be compared and is within."""
    delta = after_ms - before_ms
    ratio = after_ms / before_ms if before_ms else None
    if abs(delta) <= min_delta_ms or ratio is None or abs(ratio - 1) <= band:
        return "within"
    return "faster" if delta < 0 else "slower"


# ------------------------------------------------------------------ words
# Why a candidate ended as it did: one code per reason, its words, and which
# of the three results it is. The record stores the code (candidate_event
# reason, decision failed_rules); the app shows the words. No comma in a
# label: the history model reads a comma as the gap between two codes. No
# "query" either: a managed database refuses that word in SQL text, so a
# workload query is a "call" here.
REASONS: dict[str, tuple[str, str]] = {
    # quality, dropped: accept.py's rules
    "score_rises": ("dropped", "the working questions did not pass more often with it: net was 0 or less"),
    "holdout_held": ("dropped", "a holdout question that passed every try before failed with it"),
    "twice": ("dropped", "fewer than two runs of the candidate"),
    "both_splits": ("dropped", "the runs did not answer both working and holdout questions"),
    "one_change": ("dropped", "something besides the model changed between the runs"),
    "rows_held": ("dropped", "the replay returned different rows"),
    "trade": ("dropped", "the agent running the loop judged that it only traded which questions pass"),
    # kept for rows stored before the score decided
    "no_regression": ("dropped", "a question that passed on the base failed on the candidate"),
    "targets_fixed": ("dropped", "its targets did not pass more often with it"),
    # quality, undecided
    "more_runs": ("undecided", "more tries are needed before the keep rule can say"),
    "targets_tried": ("undecided", "its targets had too few tries"),
    "regressions": ("undecided", "a question that passed every try before was not measured enough to tell"),
    "doubted_key": ("undecided", "the judge doubted the answer key of a question the decision hinges on: a person must check that key before the candidate can be decided"),
    "doubted_golden": ("undecided", "the judge doubted the answer key of a question the decision hinges on: a person must check that key before the candidate can be decided"),
    "needs_reason": ("undecided", "a trigger asked for a written reason and nobody was there to write it"),
    "check_invalid": ("undecided", "a measurement it was decided on was not valid"),
    "cannot_check": ("undecided", "the acceptance check could not read its runs"),
    "key_read": ("undecided", "not measured: an agent of the run read a held-out answer key"),
    "reruns_not_served": ("undecided", "nobody could serve each model for its reruns: set [optimize] serve or [model] repo in eval.toml"),
    # latency, dropped
    "rows_changed": ("dropped", "a call returned other rows with its tables"),
    "query_failed": ("dropped", "a call that answered before failed with its tables"),
    "slower": ("dropped", "a call was slower with its tables by more than the band"),
    "no_table_serves": ("dropped", "no table serves the calls"),
    "worse_than_predicted": ("dropped", "the replay was slower than predicted"),
    "serving_rule": ("dropped", "it stores a table where the [performance] serving setting does not allow"),
    "constraint": ("dropped", "it broke a constraint"),
    # latency, undecided
    "answers_unchecked": ("undecided", "an answer could not be checked: a call was missing or cut off or hashed at another precision"),
    "nothing_compared": ("undecided", "no call ran in both replays with the same text"),
    "data_moved": ("undecided", "the data under a call it was aimed at moved since the baseline"),
    "aborted": ("undecided", "most calls of its After replay failed"),
    "none_from_storage": ("undecided", "no stored table answered the calls it was aimed at"),
    "answerer_unknown": ("undecided", "the server did not say what answered the calls it was aimed at"),
    "simulated": ("undecided", "its After replay ran under simulated materialization which builds no table"),
    "compare_unreadable": ("undecided", "its comparison with the baseline (summary.json) could not be read"),
    "other": ("dropped", "another reason (see the pull request or notes)"),
}
REASON_WORDS = {k: w for k, (_, w) in REASONS.items()}

# The triggers that ask for a written reason before a quality candidate is
# kept (record.py EXPLAIN_TRIGGERS stores their codes), in words.
TRIGGER_WORDS = {"movement": "a lot of movement: it lost at least as many questions as its net",
                 "easy_lost": "it lost a question that passed every try before",
                 "easy_neither": "a question that passed every try before was neither right nor wrong on two "
                                 "or more tries with it",
                 "critical_lost": "it lost a question tagged critical",
                 "flip": "it undoes an earlier kept change"}

# The keep rule's own four-way answer (accept.py's `decision`) as a result.
RULE_RESULT = {"kept": "kept", "rejected": "dropped", "inconclusive": "undecided", "more_runs": "undecided"}

# The values R writes today into the stored candidate_event and decision
# columns, and the result each one is. The record's schema still names them;
# the go-forward schema (one pass after this change) stores the result and
# the reason instead, and this map goes with it.
STORED: dict[str, str] = {
    "kept": "kept", "pr_opened": "kept", "merged": "kept", "published": "kept", "confirmed": "kept",
    "rejected": "dropped", "answers_changed": "dropped", "slower": "dropped",
    "inconclusive": "undecided", "more_runs": "undecided", "undecided": "undecided", "key_read": "undecided",
    "dropped": "dropped",
}

# Each result, in the words a person reads.
OUTCOME_WORDS = {"kept": "kept", "dropped": "tried, not kept", "undecided": "undecided"}


def result_of(stored: str | None) -> str | None:
    """The result a value R writes means, or None when it is not a decision."""
    return STORED.get(stored or "")


def words(result: str, reason: str | None = None) -> str:
    """"kept", "tried, not kept: <why>", "undecided: <why>"."""
    head = OUTCOME_WORDS[result]
    why = REASON_WORDS.get(reason or "")
    return f"{head}: {why}" if why else head


# ------------------------------------------------------------------ quality
def decide_quality(r: dict[str, Any], *, checks: Iterable[tuple[str, str | None]] = (),
                   key_read: Iterable[str] = (), flips: dict[str, str] | None = None,
                   explanation: str | None = None) -> dict[str, Any]:
    """One quality candidate decided, the same way for every caller.

    `r` is the keep rule's result (accept.check / keep_answer.keep). `checks`
    names each measurement and its check verdict ("VALID", or why not);
    `key_read` the refusals of the key-read check (Propose's); `flips` the
    questions on which it undoes an earlier kept edit (keep_answer.flips);
    `explanation` the written reason, None when nobody is there to write it.

    Returns {"result", "reason", "stored", "explain", "detail"}: the result,
    its reason code, the value the record stores (kept, rejected,
    inconclusive, more_runs), every trigger that fired, and words."""
    explain = {**(r.get("explain") or {}), **({"flip": sorted(flips)} if flips else {})}

    def out(result: str, reason: str | None, stored: str, detail: str) -> dict[str, Any]:
        return {"result": result, "reason": reason, "stored": stored, "explain": explain, "detail": detail}
    read = list(key_read)
    if read:
        return out("undecided", "key_read", "inconclusive", "; ".join(read))
    bad = [f"{name}: {v or 'none'}" for name, v in checks if v != "VALID"]
    if bad:
        return out("undecided", "check_invalid", "inconclusive", "; ".join(bad))
    decision = r.get("decision")
    rules = r.get("rules") or {}
    if decision == "rejected":
        failed = [k for k, v in rules.items() if isinstance(v, dict) and v.get("ok") is False]
        return out("dropped", rule_code(failed[0]) if failed else "other", "rejected",
                   "; ".join(f"{k}: {rules[k]['detail']}" for k in failed) or "rejected")
    if r.get("doubtedGoldens"):
        return out("undecided", "doubted_key", "inconclusive",
                   f"{', '.join(r['doubtedGoldens'])}: {r.get('haltWhy') or 'the decision hinges on it'}")
    if decision in ("more_runs", "inconclusive"):
        unread = [k for k, v in rules.items() if isinstance(v, dict) and v.get("ok") is None]
        return out("undecided", "more_runs" if decision == "more_runs" or not unread else rule_code(unread[0]),
                   decision, "; ".join(f"{k}: {rules[k]['detail']}" for k in unread) or "more runs needed")
    if explain and len((explanation or "").strip()) < EXPLANATION_MIN_CHARS:
        fired = "; ".join(f"{k}: {', '.join(v)}" for k, v in explain.items())
        return out("undecided", "needs_reason", "inconclusive",
                   f"needs a written reason of at least {EXPLANATION_MIN_CHARS} characters before it is "
                   f"kept ({fired})")
    return out("kept", None, "kept", "every rule holds" + (f"; explained: {explanation.strip()}"
                                                           if explain and explanation else ""))


def rule_code(name: str) -> str:
    """accept.py's rule name as a reason code: "score rises" -> score_rises."""
    return "_".join(name.lower().split())


# ------------------------------------------------------------------ latency
UNCHECKED = ("missing", "rows_unverifiable")


def latency_keep(cmp_: dict[str, Any] | None, *, answered: dict[str, str | None] | None = None,
                 aimed: Iterable[str] = (), aborted: bool = False, simulated: bool = False) -> tuple[str, str | None]:
    """The latency keep rule over one replay's comparison with its baseline
    (query_replay.compare). Returns (result, reason code).

    `answered` maps each query that ran without error to what answered it:
    "table", "live", or None when the server did not say. `aimed` are the
    queries the candidate was made for. A stored table must answer at least
    one of them (with none named, at least one query), and the server must
    say what answered every aimed query. Read in this order; the first that
    applies decides:

      undecided  aborted (too many calls failed: measure_rules.run_status),
                 simulated (no table exists),
                 the server says every aimed query was answered live
                 (`none_from_storage`), no comparison (`compare_unreadable`)
      dropped    a query's rows changed (`rows_changed`), a query that
                 answered before now fails (`query_failed`), a query got
                 slower by more than the band (`slower`)
      undecided  an answer could not be checked: missing, cut off by the row
                 limit, or hashed at another precision (`answers_unchecked`);
                 an aimed query was set aside because its data moved
                 (`data_moved`); nothing was left to compare
                 (`nothing_compared`); the server did not say what answered
                 (`answerer_unknown`)
      kept       otherwise. Nothing has to get faster.
    """
    if aborted:
        return "undecided", "aborted"
    if simulated:
        return "undecided", "simulated"
    aimed_ = set(aimed)
    pool = {q: k for q, k in (answered or {}).items() if not aimed_ or q in aimed_}
    if answered is not None and pool and all(k == "live" for k in pool.values()):
        return "undecided", "none_from_storage"
    if not cmp_:
        return "undecided", "compare_unreadable"
    if cmp_.get("rows_changed"):
        return "dropped", "rows_changed"
    if cmp_.get("broke"):
        return "dropped", "query_failed"
    if cmp_.get("slower"):
        return "dropped", "slower"
    if any(cmp_.get(k) for k in UNCHECKED) or cmp_.get("rows_capped"):
        return "undecided", "answers_unchecked"
    if aimed_ & set(cmp_.get("set_aside") or []):
        return "undecided", "data_moved"
    if not cmp_.get("compared"):
        return "undecided", "nothing_compared"
    if answered is not None:
        shown = "table" in pool.values() and not (aimed_ and None in pool.values())
        if not shown:
            return "undecided", "answerer_unknown"
    return "kept", None


# The stored event for each latency result and reason (record.py EVENTS).
LATENCY_EVENT = {"kept": "confirmed", "dropped": "answers_changed", "undecided": "undecided"}


def latency_event(result: str, reason: str | None) -> str:
    """The candidate event R stores for a latency result: `slower` keeps its
    own event, so a row stored before reasons still reads."""
    return "slower" if reason == "slower" else LATENCY_EVENT[result]


# ------------------------------------------------------------------ the app
def _other_numbers() -> dict[str, Any]:
    """Numbers other boxes own that the app shows, read from their homes."""
    from boxes import measure_rules, score_rules
    return {"timed_repeats": measure_rules.repeats(), "void_share_limit": measure_rules.VOID_SHARE_LIMIT,
            "judge_mixed_max": score_rules.JUDGE_MIXED_MAX}


def _key_rules() -> dict[str, Any]:
    """Key's rules the app shows: the statuses a run scores, and why a key
    needs a review, in words (boxes/key_rules.py)."""
    from boxes import key_rules
    return {"scored": list(key_rules.SCORED), "needs_review_because": dict(key_rules.NEEDS_REVIEW_BECAUSE)}


def _owner_words() -> dict[str, str]:
    """Who fixes a finding, in words, for each of Diagnose's owners."""
    from boxes import diagnose_rules
    return {k: diagnose_rules.OWNER_WORDS[k] for k in diagnose_rules.OWNERS}


def _gate_words() -> dict[str, str]:
    """Each gate R candidate or R repair goes past with a reason, in words
    (record.py GATE_WORDS, where the gates are)."""
    import record  # here: record imports this module
    return dict(record.GATE_WORDS)


def _loop_numbers() -> dict[str, Any]:
    from boxes import loop_rules  # here: loop_rules imports this module
    return {"max_candidates": loop_rules.MAX_CANDIDATES}


APP_RULES_FILE = "rules.json"


def app_rules() -> dict[str, Any]:
    """What the history app shows of the rules, as data: rules.json beside
    the app (history_model.place_app writes it; the template keeps a copy
    that a test holds equal to this). The app reads it and retypes no
    number or word. A number another box owns is added in _other_numbers."""
    return {
        "outcomes": {k: OUTCOME_WORDS[k] for k in OUTCOMES},
        "stored": dict(STORED),
        "reasons": {k: {"result": r, "words": w} for k, (r, w) in REASONS.items()},
        "triggers": dict(TRIGGER_WORDS),
        "keys": _key_rules(),
        "owners": _owner_words(),
        "gates": _gate_words(),
        "numbers": {"latency_band": LATENCY_BAND, "min_delta_ms": MIN_DELTA_MS,
                    "min_tries": MIN_TRIES, "min_tries_one_target": MIN_TRIES_ONE_TARGET,
                    "stable_base_tries": compare_rules.STABLE_BASE_TRIES,
                    "regression_fails": compare_rules.REGRESSION_FAILS,
                    "regression_tries": compare_rules.REGRESSION_TRIES,
                    "churn_lost_per_net": CHURN_LOST_PER_NET, "reruns": RERUNS,
                    "max_rerun_rounds": MAX_RERUN_ROUNDS,
                    "explanation_min_chars": EXPLANATION_MIN_CHARS, **_other_numbers(),
                    **_loop_numbers()},
    }


def app_rules_text() -> str:
    import json
    return json.dumps(app_rules(), indent=1, sort_keys=True) + "\n"
