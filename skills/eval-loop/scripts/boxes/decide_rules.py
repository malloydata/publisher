"""Decide's rules: the keep rule per instrument, its numbers, and its words. Stdlib only.

The one home for what a decision is. Every caller (R decide and R measure
--confirm in record.py, optimize.py, the boxes'
Decide, the flip table, the query replay and the history app) asks this
module and keeps no copy. The rules here are applied in one place, the Decide
box (boxes/decide.py), and every decision is stored by one writer
(boxes/store.Store.write_decision). The history app is JavaScript and cannot import
it: `app_rules()` writes the numbers and words it shows as data
(templates/history-package/public/rules.json), and the app reads them.

THREE RESULTS. A decision is kept, dropped or undecided, with a reason.
Undecided is the one word for "no decision yet": more tries are needed, a
measurement could not be trusted, or a person must act first. The record
stores the three words and the reason code (decision.result and reason,
candidate_event.event and reason), and nothing else.

THE QUALITY KEEP RULE (the answer run) is boxes/keep_answer.py's `keep`, over
Compare's tallies (boxes/compare_rules.py). Every caller, attended or not,
makes its decision the same way: boxes/decide.decide over the pooled
Comparison with decide.answer_rule (the rule, the triggers that ask for a
written reason, and the flip trigger). With nobody there to write the reason,
a trigger makes the result undecided, never kept. A measurement that is not
valid, or a held-out golden read, is settled before the rule runs: R refuses.

THE CONFIRM CHECK (`confirm_quality`): the kept edits together, on every
question. Edits kept at search are kept when it loses no question; any
other edit when the score rises. Each condition it reads holds, fails or
could not be read, and one that could not be read is never read as held:
the result is then undecided, with what evidence is missing.

THE LATENCY KEEP RULE (the replay) is `latency_keep`: kept only when its
aimed queries were answered by a stored table, every answer was checked, no
query got slower by more than the band, the floor and its measured noise,
every query it was aimed at was measured in both replays, and one of them
got faster by more than the band, the floor and its measured noise
(`measured_gain`; with none named, the typical query the change could
touch). With no measured gain it is undecided, never kept. A query the
change cannot have touched (`untouched`) is never slower or faster, and is in
no number the rule reads: its move is the confirm's noise.
"""
from __future__ import annotations

import math
from typing import Any, Iterable

import config  # eval-answer/scripts, on the path through boxes/__init__.py
from boxes import compare_rules, measure_rules

OUTCOMES = ("kept", "dropped", "undecided")

# ------------------------------------------------------------------ numbers
# The latency band: a query moved only when its time changed by more than
# this share. The default lives in the set's config (eval.toml [performance]
# latency_band) and is read from there.
LATENCY_BAND: float = config.BUILTIN[("performance", "latency_band")]
# The latency floor: and by more than this many ms ([performance]
# min_delta_ms). Below it a fast query's timed runs differ by noise alone.
MIN_DELTA_MS: float = config.BUILTIN[("performance", "min_delta_ms")]

# The latency keep rule's version, stored with each latency decision (the
# replay rule's `version`, boxes/decide.py replay_rule). 2: a live query whose
# SQL did not change is noise, never slower (the owner's ruling L5). 3: kept
# only with a measured gain where it aimed; the same answers from a stored
# table with nothing slower and nothing faster is undecided
# (`no_measured_gain`). And a query counts as faster only beyond its measured
# noise, whatever answered it (`query_move`). The owner's choice of 2026-12-14.
# 4 (the second review, 2026-12-15): kept only when every query it aimed at
# was measured in both replays (`aim_not_measured` otherwise: a replay
# narrowed past an aimed query used to keep it on the rest). And a query the
# change cannot have touched is in no number the rule reads: the typical
# query, and its noise, are read over the queries the change could touch.
# 5: an edit that changes the model's code, not only its annotations, is never kept
# by the rule. When every condition holds it is undecided for a person (`needs_approval`).
# The same holds when a caller's query was rewritten: real callers still send the old text.
LATENCY_RULE_VERSION = 5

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


def band_of(cfg: Any = None) -> float:
    """The latency band a set uses: its eval.toml [performance] latency_band,
    else LATENCY_BAND."""
    value = cfg.get("performance", "latency_band") if cfg is not None else None
    return float(LATENCY_BAND if value is None else value)


def min_delta_of(cfg: Any = None) -> float:
    """The latency floor a set uses: [performance] min_delta_ms, else MIN_DELTA_MS."""
    value = cfg.get("performance", "min_delta_ms") if cfg is not None else None
    return float(MIN_DELTA_MS if value is None else value)


def bounds_of(meta: dict[str, Any] | None, cfg: Any = None) -> tuple[float, float]:
    """The band and floor a replay is decided by: the ones it compared times
    by (its run.json `latencyBand` and `minDeltaMs`), else the set's
    (band_of, min_delta_of)."""
    band, floor = (meta or {}).get("latencyBand"), (meta or {}).get("minDeltaMs")
    return (float(band) if band is not None else band_of(cfg),
            float(floor) if floor is not None else min_delta_of(cfg))


# How a query's typical time moved (speed).
MOVES = ("faster", "slower", "within")


def speed(before_ms: float, after_ms: float, band: float = LATENCY_BAND,
          min_delta_ms: float = MIN_DELTA_MS, noise_ms: float = 0.0) -> str:
    """`faster`, `slower` or `within`: a query's typical time moved by more
    than `band` of the old time AND more than `min_delta_ms` AND more than
    `noise_ms`, the query's measured noise (query_noise, noise_allowance). An old time of 0 has no share to move by, so the
    floor and the noise decide alone."""
    delta = after_ms - before_ms
    if abs(delta) <= max(min_delta_ms, noise_ms or 0.0) or (
            before_ms and abs(after_ms / before_ms - 1) <= band):
        return "within"
    return "faster" if delta < 0 else "slower"


def spread(times: Iterable[float | None]) -> float | None:
    """The range of a query's times (largest minus smallest), the statistic
    every part of its noise uses; None with fewer than two times. A range,
    not a robust statistic: a replay times each query two or three times and
    a run replays the unchanged model two or three times, and a median
    absolute deviation or a quartile of three values is not more stable than
    their range. The noise is meant as the largest move seen with nothing
    changed, which is what a range is."""
    xs = [float(x) for x in times if x is not None]
    return max(xs) - min(xs) if len(xs) > 1 else None


# Timed calls of one query that range over more than this share of its typical time are too noisy to rank by.
NOISY_SPREAD = 0.5
MAX_REPEATS = 15


def repeats_for(spread_ms: float, typical: float, repeats: int, band: float = LATENCY_BAND) -> int:
    """How many repeats bring a noisy query's typical time within the band: the spread of a typical time falls
    with the square root of the repeats. At most MAX_REPEATS, since past it the noise is the server's own."""
    need = repeats * (spread_ms / 2 / (band * typical)) ** 2 if typical and band else MAX_REPEATS
    return min(MAX_REPEATS, max(2 * repeats, math.ceil(need)))


def query_noise(across: float | None, base_calls: float | None, confirm_calls: float | None) -> float:
    """A query's noise: the largest of three spreads (each `spread`), all
    measured with nothing changed. `across`: of its typical time over every
    replay of the unchanged model in the run. `base_calls` and
    `confirm_calls`: of its timed calls within the base replay and within the
    confirm replay; one replay holds one model, so its calls differ by noise
    alone. A part with nothing measured (one timed call, or one replay) is
    None and adds nothing; with nothing measured at all the noise is 0."""
    return max((float(x) for x in (across, base_calls, confirm_calls) if x is not None), default=0.0)


def noise_allowance(noise_ms: float | None, answered: str | None) -> float:
    """The measured noise a query's move must pass (speed's `noise_ms`): its
    query_noise (compare.noise), for a query answered live. A query a stored table answered, or one the
    server did not say, gets none: that noise was measured on the live path
    and says nothing of the table's, so the guard against a table making an
    answered query slower reads the band and the floor alone."""
    return float(noise_ms or 0.0) if answered == "live" else 0.0


def query_move(before_ms: float, after_ms: float, band: float, min_delta_ms: float,
               noise_ms: float | None, answered: str | None) -> tuple[str, float]:
    """A timed query's move as the keep rule counts it (MOVES), and the noise
    it was held to.

      slower  beyond the band, the floor and, when it was answered live, its
              measured noise (`noise_allowance`: a stored table gets no
              allowance for being slower).
      faster  beyond the band, the floor and its measured noise, whatever
              answered it. A gain is a claim about the change, and a query
              whose time moves that far with nothing changed has not shown
              one.
      within  otherwise.

    The one place a replay's query is called faster or slower: the keep
    rule's lists and the word each item stores both ask this."""
    allow = noise_allowance(noise_ms, answered)
    way = speed(before_ms, after_ms, band, min_delta_ms, allow)
    if way != "faster":
        return way, allow
    full = float(noise_ms or 0.0)
    return speed(before_ms, after_ms, band, min_delta_ms, full), full


def measured_gain(cmp_: dict[str, Any], aimed: Iterable[str] = ()) -> list[str]:
    """What got measurably faster where the change aimed, from a replay's
    comparison (decide.replay_lists): the aimed queries in its `faster` list
    (each beyond the band, the floor and its measured noise: `query_move`).
    With no query named, the typical query the change could touch when it
    got faster by more than the band, the floor and its own noise (the
    comparison's `typical`, read over the timed queries that are not the
    control: `untouched`), named TYPICAL. Empty when nothing did: the keep
    rule then keeps nothing."""
    aimed_ = set(aimed)
    if aimed_:
        return [s["qid"] for s in cmp_.get("faster") or [] if s.get("qid") in aimed_]
    return [TYPICAL] if (cmp_.get("typical") or {}).get("move") == "faster" else []


# What measured_gain names when the candidate named no query.
TYPICAL = "the typical query the change could touch"


def aims_not_measured(cmp_: dict[str, Any], aimed: Iterable[str]) -> list[str]:
    """The aimed queries a replay's comparison holds no measurement of (decide.replay_lists' `measured`:
    each query both replays ran whose answer was compared). A replay narrowed past one, a base that did
    not run it, a text that changed, or an aim that names no query of the workload. Such a query is
    unknown, and the keep rule never keeps a change on what it does not know. A comparison that does not
    say what was measured measured nothing."""
    have = set(cmp_.get("measured") or [])
    return sorted(q for q in set(aimed) if q not in have)


def untouched(base_answered: str | None, answered: str | None, sql_same: bool | None) -> bool:
    """A query the change cannot have touched: answered live before and with
    the change, and compiled to the same SQL on both sides (`sql_same`,
    score_replay). It is the confirm's control: its move is the machine's
    noise, so it is never counted slower or faster and cannot drop a
    candidate (the owner's ruling L5). A side with no SQL recorded
    (`sql_same` None) is not assumed unchanged: the query counts as any live
    query does. Its root source being unedited is not enough, since an edit
    to a joined source, an imported file or a dimension it reads changes its
    SQL, and a replay row names only the root source."""
    return base_answered == "live" and answered == "live" and sql_same is True


def untouched_queries(totals: dict[str, Any]) -> list[str]:
    """The queries `untouched` holds for, from a candidate replay Scorecard's
    totals (score_replay: `base_answered`, `answered`, `sql_same`)."""
    before, now = totals.get("base_answered") or {}, totals.get("answered") or {}
    return sorted(q for q, same in (totals.get("sql_same") or {}).items()
                  if untouched(before.get(q), now.get(q), same))


def control_words(moves: dict[str, float]) -> str | None:
    """The control in one sentence: how far the queries the change cannot have
    touched moved (each its time with the change minus before, ms). None
    with none."""
    if not moves:
        return None
    n, top = len(moves), max(abs(float(x)) for x in moves.values())
    return (f"{n} {'query' if n == 1 else 'queries'} the change cannot have touched moved by up to "
            f"{top:,.0f} ms: the machine's noise")



# Why a confirm left a query out of the time comparison: neither faster,
# slower nor within. Keyed by the status its Comparison item stores
# (score_replay.STATUS_OF), and `not_timed` for an answer that held with no
# time on a side. The decision line and the app's change page say these.
LEFT_OUT_WORDS = {
    "unstable": "its rows differ from call to call: the query is not deterministic",
    "data_moved": "its source's data moved between the replays",
    "unverifiable": "its answer could not be checked",
    "undecided": "its text changed, or it failed before the change, so its answer was not compared",
    "not_timed": "it has no time on one side",
}
# The lists a replay comparison (decide.replay_lists) holds them in.
LEFT_OUT_LISTS = {"unstable": "unstable", "set_aside": "data_moved", "rows_unverifiable": "unverifiable",
                  "rows_capped_untouched": "unverifiable", "query_changed": "undecided", "fixed": "undecided",
                  "not_timed": "not_timed"}


def left_out(cmp_: dict[str, Any]) -> dict[str, str]:
    """Each query a replay comparison left out of the time comparison, with
    its LEFT_OUT_WORDS key."""
    out: dict[str, str] = {}
    for k, status in LEFT_OUT_LISTS.items():
        for q in cmp_.get(k) or []:
            out.setdefault(q, status)
    return out


def left_out_words(by: dict[str, str]) -> str | None:
    """Every query left out, grouped by why, in one clause; None with none."""
    if not by:
        return None
    groups: dict[str, list[str]] = {}
    for q, status in sorted(by.items()):
        groups.setdefault(status, []).append(q)
    n = len(by)
    return (f"{n} {'query' if n == 1 else 'queries'} left out of the comparison: "
            + "; ".join(f"{', '.join(qs)} ({LEFT_OUT_WORDS[k]})" for k, qs in
                        sorted(groups.items(), key=lambda g: list(LEFT_OUT_WORDS).index(g[0]))))

def has_move(status: str | None) -> bool:
    """Whether a replay Comparison item gets a move (faster, slower or
    within). A query the comparison left out of its time comparison
    (LEFT_OUT_WORDS: its rows differ from call to call, its source's data
    moved, its answer could not be checked or was not compared) gets none:
    its time was not compared, so no word may say how it moved."""
    return status not in LEFT_OUT_WORDS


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
    "no_held_out_question_broke": ("dropped", "a held-out question that passed every try before failed with it"),
    "twice": ("dropped", "fewer than two runs of the candidate"),
    "both_splits": ("dropped", "the runs did not answer both working and holdout questions"),
    "one_change": ("dropped", "something besides the model changed between the runs"),
    "rows_held": ("dropped", "the replay returned different rows"),
    "trade": ("dropped", "the agent running the loop judged that it only traded which questions pass"),
    # quality, kept: every decision ends with a reason, a kept one too (KEPT_REASON)
    "keep_rule_held": ("kept", "its targets passed and the working questions passed more often with it and no "
                               "rule failed"),
    "search_rule_held": ("kept", "kept at the search check: at least one question got a better search outcome "
                                 "and none got a worse one"),
    "confirm_held": ("kept", "with every kept edit the score rose on every question and no held-out question "
                             "broke"),
    # the confirm check of edits kept at search (confirm_quality)
    "lost_at_confirm": ("dropped", "kept at search but its answer check lost a question that passed before"),
    "search_gain_held": ("kept", "kept at search for what search gained and its answer check lost no question"),
    "lost_with_search_edits": ("dropped", "its answer check also measured edits kept at search and lost a question "
                                          "that passed before: nothing tells which edit lost it"),
    # the confirm check, undecided: a condition it reads could not be read (confirm_quality)
    "held_out_short": ("undecided", "a held-out question that passed every try before failed with the edits and "
                                    "had too few tries before to say it always passed"),
    "held_out_unmeasured": ("undecided", "a held-out question that passed every try before got no verdict on "
                                         "any try with the edits"),
    "score_unread": ("undecided", "the confirm check could not read whether the score rose"),
    # quality, undecided
    "more_runs": ("undecided", "more tries are needed before the keep rule can say"),
    "targets_tried": ("undecided", "its targets had too few tries"),
    "aimed_not_compared": ("undecided", "nothing it aimed at could be compared: each was set aside or held for "
                                        "repair and no other rule failed"),
    "aimed_unmeasured": ("undecided", "an aimed-at question could not be measured: it had no verdict on any try "
                                      "with the edit so more runs were not asked and an agent reads why each was void"),
    "regressions": ("undecided", "a question that passed every try before was not measured enough to tell"),
    "doubted_golden": ("undecided", "the judge doubted the golden of a question the decision hinges on: a person must check that golden before the candidate can be decided"),
    "needs_reason": ("undecided", "a trigger asked for a written reason and nobody was there to write it"),
    "check_invalid": ("undecided", "a measurement it was decided on was not valid"),
    "cannot_check": ("undecided", "the acceptance check could not read its runs"),
    "golden_read": ("undecided", "not measured: the golden audit found a call that names a place a held-out golden is kept"),
    "reruns_not_served": ("undecided", "nobody could serve each model for its reruns: set [optimize] serve or [model] repo in eval.toml"),
    "run_ended": ("undecided", "the run ended before it was decided"),
    # quality, the search check: the search rule's conditions (boxes/decide.py SEARCH_RULE)
    "every_item_judged": ("undecided", "search could not judge a question on both sides"),
    "a_question_got_better": ("dropped", "no question got a better search outcome"),
    # The search rule before version 4 dropped on this: a stored decision of an older run still carries it.
    "aimed_items_improve": ("dropped", "search did not get better for the questions it was aimed at"),
    "no_question_got_worse": ("dropped", "a question got its fields from search later than before or not at all"),
    "search_undecided": ("undecided", "the search check could not decide it"),
    "answers_decide": ("undecided", "it changes only descriptions and the replay of old searches cannot say whether "
                                    "it helps an answer: it waits for the answer phase"),
    # latency, dropped
    "rows_changed": ("dropped", "a call returned other rows with its tables"),
    "query_failed": ("dropped", "a call that answered before failed with its tables"),
    "slower": ("dropped", "a call the change could touch was slower with its tables by more than the band and "
                          "the floor and its own measured noise"),
    "no_table_serves": ("dropped", "no table serves the calls"),
    "worse_than_predicted": ("dropped", "the replay was slower than predicted"),
    "serving_rule": ("dropped", "it stores a table where the [performance] serving setting does not allow"),
    "constraint": ("dropped", "it broke a constraint"),
    # latency, undecided
    "answers_unchecked": ("undecided", "an answer could not be checked: a call was missing or cut off or hashed at another precision or answered by a stored table and never compared"),
    "nothing_compared": ("undecided", "no call ran in both replays with the same text"),
    "data_moved": ("undecided", "the data under a call it was aimed at moved since the baseline"),
    "aborted": ("undecided", "most calls of its After replay failed"),
    "none_from_storage": ("undecided", "no stored table answered the calls it was aimed at"),
    "answerer_unknown": ("undecided", "the server did not say what answered the calls it was aimed at"),
    "aim_not_measured": ("undecided", "a call it was aimed at was not measured in both replays so nothing shows "
                                      "how it answered or moved"),
    "simulated": ("undecided", "its After replay ran under simulated materialization which builds no table"),
    "compare_unreadable": ("undecided", "there was no comparison with its baseline replay to read"),
    "no_measured_gain": ("undecided", "a stored table answered the calls it was aimed at and every answer held "
                                      "and nothing got slower but no call it was aimed at got faster beyond the "
                                      "band and the floor and its own measured noise"),
    "needs_approval": ("undecided", "every rule held and a person must approve it: the edit changes the model's "
                                    "code and not only its annotations (or that could not be read) or its gain "
                                    "needs callers to change"),
    # latency, kept: latency_keep's conditions, each held
    "latency_rule_held": ("kept", "a stored table answered the calls it was aimed at and every answer held and a "
                                  "call it was aimed at got faster and no call the change could touch got slower: "
                                  "each beyond the band and the floor and its own measured noise"),
    "other": ("dropped", "another reason (see the pull request or notes)"),
}
REASON_WORDS = {k: w for k, (_, w) in REASONS.items()}
# The reason code a kept decision stores, by what kept it: the keep rule at an
# answer check, the search rule at the search check, the confirm check of
# every kept edit. (An edit kept at search and then covered by an answer check
# is `search_gain_held`; a latency edit is `latency_rule_held`.)
KEPT_REASON = {"answer": "keep_rule_held", "search": "search_rule_held", "confirm": "confirm_held"}

# The reason codes the search check settles a quality candidate with:
# kept there (and later covered by an answer check that lost no question),
# dropped there, or left undecided there. Any other reason of a quality
# candidate was reached at an answer check. The app says the two apart: a
# candidate settled at search cost no answer run.
SETTLED_AT_SEARCH = ("search_rule_held", "search_gain_held", "every_item_judged", "a_question_got_better", "aimed_items_improve",
                     "no_question_got_worse", "search_undecided", "answers_decide")
SETTLED_WORDS = {"search": "at the search check, with no answer run paid for", "answer": "at its answer check"}

# The triggers that ask for a written reason before a quality candidate is
# kept (record_schema.EXPLAIN_TRIGGERS stores their codes), in words.
TRIGGER_WORDS = {"movement": "a lot of movement: it lost at least as many questions as its net, so the reason "
                             "defends each lost question by its id",
                 "easy_lost": "it lost a question that passed every try before",
                 "easy_neither": "a question that passed every try before was neither right nor wrong on two "
                                 "or more tries with it",
                 "critical_lost": "it lost a question tagged critical",
                 "flip": "it undoes an earlier kept change"}

# A question the base already passed only sometimes (compare_rules.counted):
# the keep rule's score sets it aside, and the decision names it in these words.
UNSTABLE_WORDS = ("unstable before the edit: the base passed it on some tries and not others, so it counts "
                  "as neither gained nor lost unless it passes every try with the edit")

# Each result, in the words a person reads.
OUTCOME_WORDS = {"kept": "kept", "dropped": "tried, not kept", "undecided": "undecided"}
# A latency change kept from a replay a stored table answered: its tables were
# really built and the replay really run, as against a change kept on a forecast.
KEPT_REPLAYED_WORDS = "kept, built and checked"
# What a kept change was kept for, in the keep rule's words (the app's label
# for it). A latency change: latency_keep, which keeps only a measured gain.
KEPT_WORDS = {"latency": "a stored table answered the queries it was aimed at, every answer held, a query it "
                         "was aimed at got faster, and no query the change could touch got slower: each beyond "
                         "the band, the floor and its own measured noise"}
# The reason code of a latency candidate kept by latency_keep.
LATENCY_HELD = "latency_rule_held"


# The splits whose questions the agent conducting a run is never told by name, only how many.
HELD_OUT_SPLITS = ("holdout", "test")


def names_of(qids: list[str], hidden: frozenset[str] | set[str] = frozenset(), each=str) -> str:
    """Items by name, for a reason a person or the agent running the loop reads: one in `hidden` (a held-out
    question) is counted and never named. `each` says one shown item (its id, or its id and what it moved
    between)."""
    shown = [each(q) for q in qids if q not in hidden]
    n = len(qids) - len(shown)
    held = f"{n} held out" if n else ""
    return ", ".join(shown) + (f" and {held}" if shown and held else held)


def reason_missing(explain: dict[str, list[str]], explanation: str | None) -> str | None:
    """What a written reason still lacks before a candidate a trigger fired on
    is kept; None when it is enough. Every trigger asks for a sentence of
    EXPLANATION_MIN_CHARS or more. A lot of movement (lost at least net) asks
    for judgement, not a number: the reason defends each lost question,
    named by its id (the owner's ruling Q1)."""
    import re
    text = (explanation or "").strip()
    if len(text) < EXPLANATION_MIN_CHARS:
        return f"a written reason of at least {EXPLANATION_MIN_CHARS} characters"
    moved = list(explain.get("movement") or [])
    unnamed = [q for q in moved if not re.search(rf"(?<![\w-]){re.escape(q)}(?![\w-])", text)]
    if unnamed:
        return (f"a reason that defends each question it lost (it lost at least as many as its net): name each "
                f"lost question by its id: {', '.join(moved)}; not named: {', '.join(unnamed)}")
    return None


def words(result: str, reason: str | None = None) -> str:
    """"kept", "tried, not kept: <why>", "undecided: <why>"."""
    head = OUTCOME_WORDS[result]
    why = REASON_WORDS.get(reason or "")
    return f"{head}: {why}" if why else head


def candidate_refusal(of: str, deciding: str) -> str | None:
    """Why a Comparison that names the Candidate it is of (`of`: the one its candidate Scorecard was scored
    for, or the one the workflow stored it for) does not decide candidate `deciding`; None when it names
    none, or that one. Evidence made for one candidate says nothing of another: decided by it, a candidate
    is kept or dropped on tables or an edit that are not its own."""
    if not of or not deciding or of == deciding:
        return None
    return (f"Refused: this comparison is of candidate {of}, so it does not decide candidate {deciding}. Fix: "
            f"compare the scorecard made for {deciding} (box.py score --instrument simulation --candidate "
            f"{deciding}), then decide that comparison.")


# ------------------------------------------------------------------ quality
# The reasons confirm_quality drops the edits a confirm check measured.
CONFIRM_DROPS = ("no_held_out_question_broke", "lost_at_confirm", "lost_with_search_edits", "score_rises")
# The keep rule's rules a confirm check reads, by the name the rule gives each.
CONFIRM_HOLDOUT, CONFIRM_SCORE, CONFIRM_REGRESSIONS = "no held-out question broke", "score rises", "regressions"


def confirm_quality(r: dict[str, Any], *, search_kept: bool, aims: Iterable[str] = ()) -> dict[str, Any]:
    """The confirm check of the kept edits, decided, attended or not.

    `r` is the keep rule's result (keep_answer.keep, run with --final) on
    every question against the baseline check. `search_kept` is True when
    every edit it confirms was kept at its search check. `aims` are the
    questions those edits aimed at.

    An edit kept at search already showed its gain there: search found more
    and lost nothing. Its answer check shows no harm, so it is kept when no
    question was lost (score lost) and no held-out question broke. Every
    other edit shows its gain here: the score rises (net above 0) and no
    held-out question broke.

    THREE VALUES. Each rule it reads holds (`ok` True), fails (False) or
    could not be read (None, or the rule is not in the result). A rule that
    failed drops the edits. One that could not be read never counts as held:
    with none failed, the result is undecided, and the reason says what
    evidence is missing:

      held_out_short  a held-out question passed every try before and failed
                      with the edits, with too few tries before to call it a
                      stable pass. `rerun` names those questions and how many
                      more tries of each on the model before the edits would
                      settle it (the keep rule's `heldOutShort`): R decide
                      runs them, inside the limit on rerun rounds.
      aimed_unmeasured  a question the edits aimed at got no verdict on any
                      try with them: every try was void, or the selection
                      left it out. The evidence must hold what the edits
                      aimed at, so nothing is confirmed without it. An aimed
                      question set aside or held for repair is not aimed.
      held_out_unmeasured  a held-out question passed every try before and
                      got no verdict on any try with the edits (the keep
                      rule's `heldOutUnmeasured`). The holdout rule reads
                      fails, so it says "none failed": nothing says the
                      question held. More of the same tries measure nothing,
                      so none is asked: an agent reads why each was void.
      doubted_golden  the holdout or the score hinges on a golden the judge
                      doubted with the edits: a person repairs it first.
      regressions     (edits kept at search) a question that passed every try
                      before got no verdict with the edits, so whether it was
                      lost is unknown.
      score_unread    (any other edit) whether the score rose could not be
                      read.

    Returns {"result", "reason", "detail"}, and `rerun` when more tries would
    settle it: {"baseline": {qid: tries}}."""
    rules, score = r.get("rules") or {}, r.get("score") or {}
    lost = list(score.get("lost") or [])

    def read(name: str) -> tuple[bool | None, str]:
        rule = rules.get(name)
        if not isinstance(rule, dict):
            return None, f"the keep rule's result holds no \"{name}\" rule"
        return rule.get("ok"), str(rule.get("detail") or "")
    (held, held_why), (rises, rises_why) = read(CONFIRM_HOLDOUT), read(CONFIRM_SCORE)
    # A failed condition first: nothing unread can undo it.
    if held is False:
        return {"result": "dropped", "reason": "no_held_out_question_broke", "detail": held_why}
    if search_kept and lost:
        return {"result": "dropped", "reason": "lost_at_confirm", "detail": f"lost {', '.join(lost)}"}
    if not search_kept and rises is False:
        return {"result": "dropped", "reason": "score_rises", "detail": f"score rises: {rises_why}"}
    # Then a condition that could not be read: undecided, with what is missing.
    tried = {q.get("qid"): int(q.get("candidateAttempts") or 0) for q in r.get("questions") or []}
    not_aimed = {*(r.get("setAside") or []), *(r.get("heldForRepair") or []), *(r.get("notDevTargets") or [])}
    blind = sorted(q for q in set(aims) if q not in not_aimed and not tried.get(q))
    if blind:
        n = len(blind)
        return {"result": "undecided", "reason": "aimed_unmeasured",
                "detail": (f"{n} question{'' if n == 1 else 's'} the edits aimed at got no verdict on any try with "
                           f"them, so nothing says how they answer {'it' if n == 1 else 'them'} "
                           f"({', '.join(blind)}): an agent reads why each try was void or left out, then the "
                           f"confirm check is measured again")}
    doubted = bool(r.get("doubtedGoldens"))
    void = sorted(r.get("heldOutUnmeasured") or [])
    if void:
        n = len(void)
        return {"result": "undecided", "reason": "held_out_unmeasured",
                "detail": (f"{n} held-out question{'' if n == 1 else 's'} passed every try before and got no verdict "
                           f"on any try with the edits, so nothing says {'it' if n == 1 else 'they'} held: "
                           f"an agent reads why each try was void, then the confirm check is "
                           f"measured again")}
    if held is not True:
        short = {q: int(n) for q, n in (r.get("heldOutShort") or {}).items()}
        if doubted and not short:
            return {"result": "undecided", "reason": "doubted_golden", "detail": r.get("haltWhy") or held_why}
        n, tries = len(short), sum(short.values())
        said = (f"{n} held-out question{'' if n == 1 else 's'} passed every try before and failed with the edits, "
                f"and had too few tries before to say {'it' if n == 1 else 'they'} always passed: {tries} more "
                f"{'try' if tries == 1 else 'tries'} of {'it' if n == 1 else 'them'} on the model before the edits "
                f"would settle it" if short else held_why)
        return {"result": "undecided", "reason": "held_out_short", "detail": said,
                **({"rerun": {"baseline": short}} if short else {})}
    if search_kept:
        gone, gone_why = read(CONFIRM_REGRESSIONS)
        if gone is None and CONFIRM_REGRESSIONS in rules:
            return {"result": "undecided", "reason": "regressions", "detail": gone_why}
        return {"result": "kept", "reason": "search_gain_held", "detail": "lost no question"}
    if rises is not True:
        return {"result": "undecided", "reason": "doubted_golden" if doubted else "score_unread",
                "detail": (r.get("haltWhy") if doubted else "") or rises_why}
    return {"result": "kept", "reason": KEPT_REASON["confirm"],
            "detail": "the score rises and no held-out question broke"}


def rule_code(name: str) -> str:
    """accept.py's rule name as a reason code: "score rises" -> score_rises,
    "no held-out question broke" -> no_held_out_question_broke."""
    return "_".join(name.lower().replace("-", " ").split())


# ------------------------------------------------------------------ latency
# An answer that could not be checked: missing, hashed at another precision,
# or answered by a stored table and never compared (decide.replay_lists).
UNCHECKED = ("missing", "rows_unverifiable", "table_unchecked")


def latency_keep(cmp_: dict[str, Any] | None, *, answered: dict[str, str | None] | None = None,
                 aimed: Iterable[str] = (), aborted: bool = False, simulated: bool = False,
                 changes_code: bool | None = None) -> tuple[str, str | None]:
    """The latency keep rule over one replay's comparison with its baseline
    (decide.replay_lists). Returns (result, reason code).

    `answered` maps each query that ran without error to what answered it:
    "table", "live", or None when the server did not say. `aimed` are the
    queries the candidate was made for. A stored table must answer at least
    one of them (with none named, at least one query), and the server must
    say what answered every aimed query. Read in this order; the first that
    applies decides:

      undecided  aborted (too many calls failed: measure_rules.run_status),
                 simulated (no table exists)
      dropped    a query's rows changed (`rows_changed`), a query that
                 answered before now fails (`query_failed`), whatever answered
                 it and whatever its data did: a wrong or broken answer is
                 wrong however it was served
      undecided  the server says every aimed query was answered live
                 (`none_from_storage`), no comparison (`compare_unreadable`)
      dropped    a query got slower by more than the band (`slower`)
      undecided  an answer could not be checked: missing, cut off by the row
                 limit, hashed at another precision, or answered by a stored
                 table and never compared (`answers_unchecked`);
                 an aimed query was set aside because its data moved
                 (`data_moved`); nothing was left to compare
                 (`nothing_compared`); a query it was aimed at is not in the
                 evidence (`aim_not_measured`, `aims_not_measured`: one
                 replay did not run it, or its answer was not compared); the
                 server did not say what answered (`answerer_unknown`)
      undecided  nothing got measurably faster where it aimed
                 (`no_measured_gain`, `measured_gain`): the same answers from
                 a stored table, with nothing slower, show no harm and no
                 gain, and a change is kept for a gain
      undecided  the edit changes the model's code, not only its annotations
                 (`changes_code`), or that is not known (None): a source added,
                 or one written another way. Or a query was compared across
                 a rewrite (`rewritten`): the gain needs callers to change, and
                 the text they send now was not run on the edited model. A
                 comparison that does not say which were rewritten reads so. A
                 person approves it, however good its numbers (`needs_approval`)
      kept       otherwise (`latency_rule_held`): every query it was aimed at
                 was measured, and one got faster beyond the band, the floor
                 and its measured noise (with none named, the typical query
                 the change could touch did).

    `slower` and `faster` are replay_lists': a query whose answer held and
    whose time moved beyond the band, the floor and its measured noise
    (`query_move`). A query the change cannot have touched (`untouched`) is
    never in either, and never in the typical query.
    """
    if aborted:
        return "undecided", "aborted"
    if simulated:
        return "undecided", "simulated"
    if cmp_ and cmp_.get("rows_changed"):
        return "dropped", "rows_changed"
    if cmp_ and cmp_.get("broke"):
        return "dropped", "query_failed"
    aimed_ = set(aimed)
    pool = {q: k for q, k in (answered or {}).items() if not aimed_ or q in aimed_}
    if answered is not None and pool and all(k == "live" for k in pool.values()):
        return "undecided", "none_from_storage"
    if not cmp_:
        return "undecided", "compare_unreadable"
    if cmp_.get("slower"):
        return "dropped", "slower"
    if any(cmp_.get(k) for k in UNCHECKED) or cmp_.get("rows_capped"):
        return "undecided", "answers_unchecked"
    if aimed_ & set(cmp_.get("set_aside") or []):
        return "undecided", "data_moved"
    if not cmp_.get("compared"):
        return "undecided", "nothing_compared"
    if aims_not_measured(cmp_, aimed_):
        return "undecided", "aim_not_measured"
    if answered is not None:
        shown = "table" in pool.values() and not (aimed_ and None in pool.values())
        if not shown:
            return "undecided", "answerer_unknown"
    if not measured_gain(cmp_, aimed_):
        return "undecided", "no_measured_gain"
    if changes_code is not False or cmp_.get("rewritten") != []:
        return "undecided", "needs_approval"
    return "kept", LATENCY_HELD


# ------------------------------------------------------------------ the app
def _other_numbers(cfg: Any = None) -> dict[str, Any]:
    """Numbers other boxes own that the app shows, read from their homes."""
    from boxes import measure_rules, score_rules
    return {"timed_repeats": measure_rules.repeats(cfg), "void_share_limit": measure_rules.VOID_SHARE_LIMIT,
            "judge_mixed_max": score_rules.JUDGE_MIXED_MAX}


def _latency_objective(cfg: Any = None) -> dict[str, Any]:
    """What the simulator's `latency` objective lowers, in order, and the
    time a run counts as slow over (simulate.py LATENCY_AIMS, where the
    objective is)."""
    import simulate  # here: simulate imports this module
    slow = (cfg.get("performance", "slow_query_ms") if cfg is not None else None) or simulate.SLOW_QUERY_MS
    return {"aims": list(simulate.LATENCY_AIMS), "slow_query_ms": slow}


def _key_rules() -> dict[str, Any]:
    """Golden's rules the app shows: the statuses a run scores, and why a golden
    needs a review, in words (boxes/golden_rules.py)."""
    from boxes import golden_rules
    return {"scored": list(golden_rules.SCORED), "needs_review_because": dict(golden_rules.NEEDS_REVIEW_BECAUSE)}


def _owner_words() -> dict[str, str]:
    """Who fixes a finding, in words, for each of Diagnose's owners."""
    from boxes import diagnose_rules
    return {k: diagnose_rules.OWNER_WORDS[k] for k in diagnose_rules.OWNERS}


def _gate_words() -> dict[str, str]:
    """Each gate R candidate or R repair goes past with a reason, in words
    (refusals.GATE_WORDS, where the gates are)."""
    import refusals  # here: refusals imports the boxes
    return dict(refusals.GATE_WORDS)


def _record_words(name: str) -> dict[str, str]:
    """A code's words record_schema.py keeps: why a check is not a quality number
    (TEST_LABEL), a flip's class (FLIP_LABEL), a status, why a step stopped,
    a workflow's task, a measurement's selection and why it fell back."""
    import record_schema  # here: record_schema imports this module
    return dict(getattr(record_schema, name))


def _kinds() -> list[dict[str, Any]]:
    """The kinds of work a run does, in the runs table's column order, with
    their words and whether the runs table gives each a column (record_schema.KINDS,
    KIND_LABEL, KINDS_NO_COLUMN)."""
    import record_schema  # here: record_schema imports this module
    return [{"kind": k, "kind_label": record_schema.KIND_LABEL[k], "ord": i, "is_column": k not in
             record_schema.KINDS_NO_COLUMN} for i, k in enumerate(record_schema.KINDS)]


def _loop_numbers() -> dict[str, Any]:
    from boxes import loop_rules  # here: loop_rules imports this module
    return {"max_candidates": loop_rules.MAX_CANDIDATES}


def _search_rules() -> dict[str, Any]:
    """The search check's rules the app shows: the bar, a gain big enough to be worth an answer check (the
    search phase goes on while a search finding is open), its limits, which statuses count as found, and
    each status in words; the parts of a run the app names; and which reason codes the search check settles a
    candidate with, with the words for where a candidate was settled."""
    from boxes import diagnose_rules, golden_rules, loop_rules, measure_rules, score_rules  # here: loop_rules imports this module
    return {"bar": {k: loop_rules.SEARCH[k] for k in ("gain_points", "gain_items")},
            # Why a first search fell short (diagnose_rules.SEARCH_CAUSES): each cause in words, who owns it,
            # and its generic fix.
            "causes": {k: {"words": v["words"], "owner": v["owner"], "fix": v["fix"]}
                       for k, v in diagnose_rules.SEARCH_CAUSES.items()},
            "max_candidates": loop_rules.SEARCH["max_candidates"],
            "no_gain_in_a_row": loop_rules.SEARCH["no_gain_in_a_row"],
            # Where a question the first search did not find stands (loop_rules.NOT_FOUND_FIRST_STATES).
            "not_found_first_states": dict(loop_rules.NOT_FOUND_FIRST_STATES),
            "found": list(score_rules.SEARCH_FOUND), "statuses": dict(score_rules.SEARCH_STATUS_WORDS),
            # The one measure of search (score_rules, "the search outcome"): each search outcome in words, best first,
            # the sentence a search number is said in, and how the searches were ranked.
            "outcome_words": {k: dict(v) for k, v in score_rules.SEARCH_OUTCOME_WORDS.items()},
            "outcome_order": list(score_rules.SEARCH_STATUSES),
            "sentence": {"main": score_rules.SEARCH_SENTENCE, "undecided": score_rules.SEARCH_SENTENCE_UNDECIDED,
                         "ranked": score_rules.SEARCH_SENTENCE_RANKED, "never": score_rules.SEARCH_SENTENCE_NEVER,
                         "never_named": score_rules.SEARCH_SENTENCE_NEVER_NAMED},
            # Who picked the fields of the answers, said after how they were ranked.
            "picked": dict(score_rules.SEARCH_PICKED_WORDS),
            # Why a candidate of the server's trace was not served (measure_rules.CUT_WORDS).
            "cut": dict(measure_rules.CUT_WORDS),
            "attested": golden_rules.ATTESTED_LABEL,
            "ranked": dict(score_rules.SEARCH_RANKED_WORDS),
            "phases": {k: dict(v) for k, v in loop_rules.APP_PHASES.items()},
            "settled_at_search": list(SETTLED_AT_SEARCH), "settled": dict(SETTLED_WORDS)}


def _framework_words() -> dict[str, Any]:
    """The framework's lists in the words a reader sees (reference/framework.md), each from its box's home."""
    import itertools
    from boxes import compare_rules, diagnose_rules, golden_rules, propose_rules, score_rules
    named = lambda d: {v["name"]: v["words"] for v in d.values()}  # noqa: E731
    return {"authorities": named(golden_rules.AUTHORITIES),
            "unclear_policies": dict(golden_rules.UNCLEAR_POLICIES),
            "default_unclear_policy": golden_rules.DEFAULT_UNCLEAR_POLICY,
            "signers": dict(golden_rules.SIGNERS),
            "try_outcomes": named(score_rules.TRY_OUTCOMES), "right_outcomes": list(score_rules.RIGHT_OUTCOMES),
            "wrong_tags": dict(score_rules.WRONG_TAGS),
            "series": {k: v["words"] for k, v in compare_rules.SERIES_READINGS.items()},
            "series_failures": [k for k, v in compare_rules.SERIES_READINGS.items() if v["failure"]],
            "overfit": dict(compare_rules.OVERFIT_WORDS),
            "awaiting_signoff": compare_rules.AWAITING_SIGNOFF,
            # The reading of a question's tries, by the outcomes they had (their names sorted, joined by "+"):
            # compare_rules.series_reading for every set of outcomes, so the app looks a reading up and holds
            # no copy of the rule. The reading depends only on which outcomes occurred (a test holds that).
            # A try the judges left for a person is a try too (compare_rules.UNSURE_TRY).
            "series_of": {"+".join(sorted(c)): compare_rules.series_reading(c)
                          for n in range(1, len(score_rules.TRY_OUTCOMES) + 2)
                          for c in itertools.combinations(
                              [o["name"] for o in score_rules.TRY_OUTCOMES.values()] + [compare_rules.UNSURE_TRY], n)
                          if compare_rules.series_reading(c) is not None},
            "unsure_try": compare_rules.UNSURE_TRY,
            "route_checks": dict(score_rules.ROUTE_CHECKS),
            "route_states": dict(golden_rules.ROUTE_STATES),
            "route_state_order": list(golden_rules.ROUTE_STATE_ORDER),
            "answer_search": {k: dict(v) for k, v in score_rules.ANSWER_SEARCH_WORDS.items()},
            "rests_on": dict(golden_rules.RESTS_ON_WORDS),
            "confirmed": dict(golden_rules.VERIFIED_BY_CONFIRMED),
            "failure_groups": {k: diagnose_rules.FAILURE_GROUPS[k]["words"] for k in diagnose_rules.GROUP_ORDER},
            "kinds_of_edit": named(propose_rules.KINDS_OF_EDIT),
            # A define edit that names no attested source: the gate on its row, and what a reader is told.
            "unattested": {"gate": propose_rules.UNATTESTED_GATE, "words": propose_rules.UNATTESTED_WORDS}}


def _score_line() -> dict[str, Any]:
    from boxes import score_rules
    return {"parts": list(score_rules.SCORE_LINE), "none_decided": score_rules.NONE_DECIDED,
            "tries": score_rules.SCORE_TRIES}


APP_RULES_FILE = "rules.json"


def app_rules(cfg: Any = None) -> dict[str, Any]:
    """What the history app shows of the rules, as data: rules.json beside
    the app (history_model.place_app writes it; the template keeps a copy
    that a test holds equal to this with no set). The app reads it and
    retypes no number or word. A number another box owns is added in
    _other_numbers. `cfg` is the set's config (config.load): a number a set
    may change (the band, the floor, the timed repeats) is written as that
    set uses it, else the built-in."""
    return {
        "outcomes": {k: OUTCOME_WORDS[k] for k in OUTCOMES},
        "kept_words": dict(KEPT_WORDS),
        "kept_replayed": KEPT_REPLAYED_WORDS,
        "reasons": {k: {"result": r, "words": w} for k, (r, w) in REASONS.items()},
        "triggers": dict(TRIGGER_WORDS),
        "unstable_at_base": UNSTABLE_WORDS,
        "left_out": dict(LEFT_OUT_WORDS),
        "latency_objective": _latency_objective(cfg),
        "keys": _key_rules(),
        "owners": _owner_words(),
        "gates": _gate_words(),
        "check_tests": _record_words("TEST_LABEL"),
        "flip_classes": _record_words("FLIP_LABEL"),
        "status_words": _record_words("STATUS_LABEL"),
        "stop_reasons": _record_words("STEP_REASON_LABEL"),
        "tasks": _record_words("TASK_LABEL"),
        "selections": _record_words("SELECTION_LABEL"),
        "fallbacks": _record_words("FALLBACK_LABEL"),
        "kinds": _kinds(),
        "score_line": _score_line(),
        "search": _search_rules(),
        "framework": _framework_words(),
        "numbers": {"latency_band": band_of(cfg), "min_delta_ms": min_delta_of(cfg),
                    "min_tries": MIN_TRIES, "min_tries_one_target": MIN_TRIES_ONE_TARGET,
                    "stable_base_tries": compare_rules.STABLE_BASE_TRIES,
                    "regression_fails": compare_rules.REGRESSION_FAILS,
                    "regression_tries": compare_rules.REGRESSION_TRIES,
                    "churn_lost_per_net": CHURN_LOST_PER_NET, "reruns": RERUNS,
                    "max_rerun_rounds": MAX_RERUN_ROUNDS,
                    "explanation_min_chars": EXPLANATION_MIN_CHARS, **_other_numbers(cfg),
                    **_loop_numbers()},
    }


def app_rules_text(cfg: Any = None) -> str:
    import json
    return json.dumps(app_rules(cfg), indent=1, sort_keys=True) + "\n"


# ---- Where a change stands ----
# A change's events, in the order they happened, say where it stands: `open`, `predicted`, one of Decide's
# three results, or a release step after a keep. The app, a resume and the next candidate's base all read
# this one answer.
RELEASE_EVENTS = ("pr_opened", "merged", "published")
KEPT_STATES = ("kept", *RELEASE_EVENTS)  # a candidate whose edit the next one is built on
CANDIDATE_EVENTS = ("open", "predicted", *OUTCOMES, *RELEASE_EVENTS, "reopened")
# Stored as candidate events but not steps of a change's life: R could not serve a model the run goes on
# from, and later served it (record.py owe_model). Where a change stands never reads them.
SERVE_EVENTS = ("serve_owed", "owed_served")
CANDIDATE_STANDING_VERSION = 1


def standing_after(standing: str, event: str) -> str:
    """Where a change stands once `event` follows the standing it had. A reopening makes it open again. An
    outcome (kept, dropped, undecided) is read by time, so the latest one is the change's. Any other event
    moves it only forward: a `predicted` stored after a keep does not undo the keep."""
    if event == "reopened":
        return "open"
    if event in OUTCOMES or (
            event in CANDIDATE_EVENTS and CANDIDATE_EVENTS.index(event) >= CANDIDATE_EVENTS.index(standing)):
        return event
    return standing


NEWEST_EVENT_VERSION = 1


def event_order(e: dict[str, Any]) -> tuple[str, bool, bool]:
    """A change's events in the order they happened, the one order every reader sorts them by: by `at`. A change
    kept at search may be dropped at its answer check; when both are stored in the same second, the drop came
    after the keep. An `open` stored in the same second as another event came before it: a change is opened
    first."""
    return (str(e.get("at") or ""), e.get("event") == "dropped", e.get("event") != "open")


def newest_event(events: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
    """A change's newest event, with its reason: the last in event_order."""
    return max(events, key=event_order, default=None)


def standing(events: Iterable[str]) -> str:
    """Where a change stands after its events, oldest first (event_order); `open` with none."""
    now = "open"
    for e in events:
        now = standing_after(now, e)
    return now


CANDIDATE_LIFE_VERSION = 1


def candidate_life(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """What a change's events say beside where it stands, read from the events that still stand: every event
    since its last reopening, and its `open`. `outcome_reason`: the reason code of its newest outcome that names
    one. `predicted_*`: its newest prediction (metric, before, after, basis). `pr_number` and `pr_url`: its pull
    request. `version`: its newest event that names one. `last_event_at`: when it last moved (its newest event,
    a reopening included). Events, any order: `event`, `at`, and the event's own columns."""
    es = sorted(events, key=event_order)
    reopened = max((str(e.get("at") or "") for e in es if e.get("event") == "reopened"), default="")
    stand = [e for e in es if e.get("event") != "reopened"
             and (not reopened or str(e.get("at") or "") >= reopened or e.get("event") == "open")]
    newest = lambda keep: next((e for e in reversed(stand) if keep(e)), None)  # noqa: E731
    out = newest(lambda e: e.get("event") in OUTCOMES and (e.get("reason") or "") != "")
    said = newest(lambda e: e.get("event") == "predicted")
    ver = newest(lambda e: (e.get("version") or "") != "")
    prs = [int(e["pr_number"]) for e in stand if e.get("pr_number") not in (None, "")]
    urls = [str(e["pr_url"]) for e in stand if (e.get("pr_url") or "") != ""]
    num = lambda v: None if v in (None, "") else float(v)  # noqa: E731
    last = max([str(e.get("at") or "") for e in stand] + ([reopened] if reopened else []), default="")
    return {"outcome_reason": out["reason"] if out else None,
            "predicted_metric": said.get("metric") if said else None,
            "predicted_before": num(said.get("before")) if said else None,
            "predicted_after": num(said.get("after")) if said else None,
            "predicted_basis": said.get("basis") if said else None,
            "pr_number": max(prs) if prs else None, "pr_url": max(urls) if urls else None,
            "version": ver["version"] if ver else None, "last_event_at": last or None}


def left_undecided(status: str | None, running_steps: int) -> bool:
    """A change still open though its run is no longer running: the run stopped before the keep rule decided
    it. `running_steps`: how many of its run's steps read as running (loop_rules.step_readings)."""
    return status == "open" and not running_steps


KIND_NUMBER_VERSION = 1


def candidate_order(cid: str) -> tuple[str, int, str]:
    """A candidate id in the order its changes were tried: its run (the id starts with the run's start time),
    then its number in the run as a number (`..._c10` after `..._c2`)."""
    run, sep, n = cid.rpartition("_c")
    return (run, int(n), "") if sep and n.isdigit() else (cid, 0, cid)


def kind_numbers(candidates: Iterable[dict[str, Any]]) -> dict[str, int]:
    """Each change's place among its target's changes of its kind, in the order they were tried (a candidate id
    starts with its run's start time): the 2 of "Quality change 2". Numbered within the target, so two runs'
    first changes have different numbers. The caller passes only the changes the history shows. Each:
    `candidate_id`, `target`, `kind`."""
    out: dict[str, int] = {}
    seen: dict[tuple[str, str], int] = {}
    for c in sorted(candidates, key=lambda c: candidate_order(str(c["candidate_id"]))):
        k = (str(c.get("target") or ""), str(c.get("kind") or ""))
        seen[k] = seen.get(k, 0) + 1
        out[c["candidate_id"]] = seen[k]
    return out


# ---- A latency change's confirm: which base it was compared with ----
# A confirm replay is compared with the package replayed beside it, with a replay of the same workflow
# run, or with a baseline of another run. The newest replay of the unchanged model is the base, and the
# ones before it measure its noise: one replay cannot measure its own.
BASE_KINDS = ("beside", "same_run", "baseline")
CONFIRM_BASE_VERSION = 1


def base_kind(beside: bool, same_run: bool) -> str:
    """Which base a confirm replay was compared with (BASE_KINDS)."""
    return "beside" if beside else "same_run" if same_run else "baseline"


def noise_and_base(replays: list[str]) -> tuple[list[str], str] | None:
    """(the replays that measure the base's noise, the base) from the replays of the unchanged model, oldest
    first. None with fewer than two: a first replay is never a decision's base alone."""
    return (list(replays[:-1]), replays[-1]) if len(replays) >= 2 else None


# ---- What a stored decision read of each question ----
EVIDENCE_VERSION = 1


def not_passed(tries: int | None, passes: int | None) -> int | None:
    """How many of one side's tries did not pass: a decision's `base_failed` and `candidate_failed`. None
    when the tries are not known."""
    return None if tries is None else tries - (passes or 0)


def repaired_after(read: Iterable[str], goldens: Iterable[dict[str, Any]], decided_at: Any,
                   when: Any) -> set[str]:
    """The questions a decision read (`read`) whose golden an agent repaired after the decision was made
    (`decided_at`). `when` reads a stored row's `at`; a row with none is taken as later."""
    read = set(read)
    return {g["qid"] for g in goldens if g.get("status") == "repaired" and g.get("qid") in read
            and (when(g.get("at")) or decided_at) > decided_at}


# ---- The changes a record kept, numbered ----
KEPT_CHANGES_VERSION = 1


def kept_changes(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The changes of one target that stand kept (KEPT_STATES, by `standing`),
    numbered across the record in the order they were tried: `change_n` 1 is
    the first tried, whatever its kind. `events` are the target's stored
    `candidate_event` rows. `tried_at` is a change's first event and
    `kept_at` its first event that kept it or released it."""
    by: dict[str, list[dict[str, Any]]] = {}
    for e in sorted(events, key=event_order):
        by.setdefault(str(e["candidate_id"]), []).append(e)
    kept = []
    for cid, es in by.items():
        state = standing(e["event"] for e in es)
        at = [str(e["at"]) for e in es if e["event"] in KEPT_STATES]
        if state in KEPT_STATES and at:
            kept.append({"candidate_id": cid, "status": state, "tried_at": str(es[0]["at"]), "kept_at": at[0]})
    kept.sort(key=lambda c: (c["tried_at"], c["candidate_id"]))
    return [{**c, "change_n": n} for n, c in enumerate(kept, 1)]


# ---- A change's effect ----
# One number before and one after, read the same way as every other count of answers right: the questions
# right on every try (compare_rules.series_reading). One try's passes are never shown as an effect.
EFFECT_VERSION = 2  # 2: a confirm check is read against the base on every question; a change nothing measured shows its newest prediction (predicted_effect)


def right_on_every_try(tries: list[dict[str, tuple[str, str] | list[str]]],
                       questions: Iterable[str] | None = None) -> tuple[int, int]:
    """(questions right on every try, questions with a try) over the tries of
    one side. Each try maps a question to its stored (try outcome, answer
    outcome); a question a try did not answer has no try there. `questions`
    narrows the count (a change screened on its focus questions)."""
    asked = sorted({q for t in tries for q in t} if questions is None else set(questions))
    right = out_of = 0
    for q in asked:
        series = [compare_rules.series_try(*t[q]) if q in t else None for t in tries]
        if any(o is not None for o in series):
            out_of += 1
            right += compare_rules.right_every_try(compare_rules.series_reading(series))
    return right, out_of


def quality_effect(base: list[dict[str, Any]], candidate: list[dict[str, Any]],
                   questions: Iterable[str] | None = None) -> dict[str, Any] | None:
    """A quality change's measured effect: the questions right on every try on
    the base (`before`) and with the change (`after`), each out of the
    questions that side answered. None until the change has a try of its own."""
    if not candidate:
        return None
    qs = None if questions is None else list(questions)
    before, before_of = right_on_every_try(base, qs)
    after, after_of = right_on_every_try(candidate, qs)
    return {"kind": "measured", "unit": "questions", "before": before if base else None,
            "before_of": before_of if base else None, "after": after, "after_of": after_of}


def predicted_effect(events: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
    """A change's effect while nothing has measured it: its newest prediction
    (a `predicted` event) since it was last reopened, as `before` and `after`
    in the prediction's own metric. None with no prediction. Events, any
    order: `event`, `at`, `before`, `after`."""
    es = sorted(events, key=lambda e: str(e.get("at") or ""))
    reopened = max((str(e.get("at") or "") for e in es if e.get("event") == "reopened"), default="")
    said = [e for e in es if e.get("event") == "predicted" and str(e.get("at") or "") >= reopened]
    if not said:
        return None
    e = said[-1]
    num = lambda v: None if v in (None, "") else float(v)  # noqa: E731
    return {"kind": "predicted", "before": num(e.get("before")), "after": num(e.get("after"))}


# ---- A latency change's confirm ----
LATEST_CONFIRM_VERSION = 1
SIDE_BASES = ("beside", "same_run")


def latest_confirm(confirms: Iterable[dict[str, Any]]) -> str | None:
    """The confirm replay a latency change's effect is read from: its newest
    that is usable (measure_rules.usable_replay) and that a stored table
    answered some of. One no table answered measured the model as it was.
    Each confirm: `run_id`, `started_at`, `usable`, `from_storage`."""
    ok = [c for c in confirms if c.get("usable") and (c.get("from_storage") or 0) > 0]
    return max(ok, key=lambda c: str(c.get("started_at") or ""))["run_id"] if ok else None


def own_baseline(baselines: Iterable[dict[str, Any]]) -> str | None:
    """The base a latency change's effect is read against when its confirm was compared with none beside it or in
    its run (side_baseline): its own baseline replay, the newest by its start that is usable
    (measure_rules.usable_replay, so never a voided one), as the keep rule's base is the newest replay of the
    unchanged model (noise_and_base). Each baseline: `run_id`, `started_at`, `usable`. None with none usable."""
    ok = [b for b in baselines if b.get("usable") and b.get("started_at")]
    return max(ok, key=lambda b: (measure_rules.instant(str(b["started_at"])), str(b["run_id"])))["run_id"] if ok else None


def side_baseline(comparisons: Iterable[dict[str, Any]], confirm_run_id: str | None) -> tuple[str | None, str | None]:
    """(the base replay, how it was chosen) for a confirm, from its newest
    stored replay Comparison: a base replayed beside it or earlier in its own
    run (SIDE_BASES). (None, None) when it was compared with the change's own
    baseline."""
    mine = [c for c in comparisons if c.get("instrument") == "replay" and confirm_run_id
            and c.get("candidate_run_id") == confirm_run_id]
    if not mine:
        return None, None
    c = max(mine, key=lambda c: (str(c.get("at") or ""), str(c.get("comparison_id") or "")))
    return (c.get("base_run_id"), c.get("base_kind")) if c.get("base_kind") in SIDE_BASES else (None, None)


# ---- Which model a check or a replay measured ----
MEASURED_CHANGE_VERSION = 2  # 2: in_use is stored on every measurement row, voided or not the run's own included


def measures_model_in_use(role: str | None, candidate_id: str | None, candidate_kept: bool) -> bool:
    """Did this measurement measure the model people use? A baseline or a
    plain measure did. A candidate's own did when its change was kept. Any
    other (a confirm) did when it names no change or a kept one."""
    if role == "candidate":
        return bool(candidate_kept)
    if not role or role == "baseline":
        return True
    return not candidate_id or bool(candidate_kept)


def measured_change(point: dict[str, Any], kept: Iterable[dict[str, Any]],
                    kept_models: Iterable[dict[str, Any]]) -> int | None:
    """The number of the kept change whose model a check or a replay
    measured (`kept_changes` numbers them); None for the model before any
    change, and for one that did not measure the model in use.

    `point`: `in_use`, `candidate_id`, `package`, `content_hash`, `model_sha`,
    `started_at`. `kept`: the kept changes. `kept_models`: the model each
    kept change was measured on (`change_n`, `package`, `content_hash`,
    `model_sha`).

    In order: its own change, when that was kept; the newest kept change
    measured on the same package and content hash; the newest measured on
    the same package and model file hash, where one side recorded no content
    hash (the hash of one model file does not change when another file of
    the package does); the newest change kept before it started."""
    if not point.get("in_use"):
        return None
    kept = list(kept)
    own = [k["change_n"] for k in kept if point.get("candidate_id") and k["candidate_id"] == point["candidate_id"]]
    if own:
        return max(own)
    same = [m for m in kept_models if m.get("package") == point.get("package")]
    by_content = [m["change_n"] for m in same if point.get("content_hash") and m.get("content_hash") == point["content_hash"]]
    by_file = [m["change_n"] for m in same if point.get("model_sha") and m.get("model_sha") == point["model_sha"]
               and not (point.get("content_hash") and m.get("content_hash"))]
    before = [k["change_n"] for k in kept if point.get("started_at") and
              measure_rules.instant(k["kept_at"]) <= measure_rules.instant(point["started_at"])]
    return max(by_content) if by_content else max(by_file) if by_file else max(before) if before else None


def first_and_latest(points: Iterable[dict[str, Any]], before: str | None = None) -> dict[str, dict[str, bool]]:
    """Of one target's points on the line of the model in use (each: `key`,
    `started_at`, `in_use`, `change_n`), which is the first ("before"), which
    the latest ("after"), and which measured the same model as the point
    before it (`measured_again`). `before` names the point to call first when
    it is on the line: a latency target's first kept change's base."""
    line = sorted((p for p in points if p.get("in_use")),
                  key=lambda p: (measure_rules.instant(p["started_at"]), p["key"]))
    first = before if before in {p["key"] for p in line} else line[0]["key"] if line else None
    out = {p["key"]: {"is_first": False, "is_latest": False, "measured_again": False} for p in points}
    for n, p in enumerate(line):
        out[p["key"]] = {"is_first": p["key"] == first, "is_latest": n == len(line) - 1,
                         "measured_again": n > 0 and p.get("change_n") == line[n - 1].get("change_n")}
    return out


# ---- The kept change that defined what a question rests on ----
DEFINED_BY_VERSION = 1


def defined_by(measurements: Iterable[dict[str, Any]], routes: Iterable[dict[str, Any]],
               kept: Iterable[str]) -> dict[str, str]:
    """For each question of one target, the first kept change whose model
    version has a route for it that lacks no term: the change that defined
    what the question rests on. A kept change made after it stands on it, so
    its model version has those routes too, and is not the one.

    `measurements`: the target's stored measurements (`candidate_id`, `role`,
    `subject_id`, `started_at`); a change's baseline measured the model
    before it and is left out. `routes`: each route written for a model
    version (`subject_id`, `qid`, whether it has a `query`, whether it has
    `missing` entries). `kept`: the changes that stand kept. The first is by
    when the change was first measured, then by candidate id."""
    kept = set(kept)
    whole: dict[str, set[str]] = {}
    for r in routes:
        if r.get("qid") and r.get("query") and not r.get("missing"):
            whole.setdefault(str(r["subject_id"]), set()).add(str(r["qid"]))
    first: dict[tuple[str, str], Any] = {}
    for m in measurements:
        cid = m.get("candidate_id")
        if not cid or cid not in kept or m.get("role") == "baseline" or not m.get("started_at"):
            continue
        at = measure_rules.instant(str(m["started_at"])) if len(str(m["started_at"])) > 4 else str(m["started_at"])
        for q in whole.get(str(m.get("subject_id") or ""), ()):
            first[(q, cid)] = min(first.get((q, cid), at), at)
    out: dict[str, tuple[Any, str]] = {}
    for (q, cid), at in first.items():
        if q not in out or (at, cid) < out[q]:
            out[q] = (at, cid)
    return {q: cid for q, (_, cid) in sorted(out.items())}
# ---- A change's tries side by side ----
# What the Changes page shows of a change beside its effect: each try's answers right on the base and with it,
# the questions right on every try of a side, and what an answer took in tokens. Stored on the candidate.
SIDE_BY_SIDE_VERSION = 1
SIDE_BY_SIDE = ("base_a", "base_b", "cand_a", "cand_b", "baseline_passed", "baseline_out_of", "candidate_passed",
                "candidate_out_of", "confirm_passed", "confirm_out_of", "kept_confirms", "screened_on_focus",
                "base_right_every", "base_right_some", "cand_right_every", "cand_right_some",
                "baseline_tokens_per_answer", "candidate_tokens_per_answer")


def question_reading(outcomes: Iterable[str | None]) -> str:
    """One question over a side's tries: `none` when no try was decided (pass or fail), `every` when every try
    with an outcome was right, `no_try` when none was, else `some`. An unsure try counts as a try that was not
    right."""
    return compare_rules.check_reading(outcomes)["reading"]


def tries_side_by_side(runs: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """A change's tries side by side, from its runs (each: `role` baseline, candidate or confirm; `side`; `draft`;
    `selection`; `answers` {qid: {"outcome": pass|fail|unsure|..., "tokens": int|None}}). Only its counted runs: not
    voided, not a rerun of chosen questions. A try measured in parts is its parts added up. A change screened on
    `focus` (its candidate runs answered its focus questions) has its baseline and candidate tries counted on those
    questions alone, so both sides are the same questions. The confirm check of the kept edits (a draft confirm) is
    a `kept_confirm`."""
    runs = list(runs)
    focus = {q for r in runs if r["role"] == "candidate" and r.get("selection") == "focus" for q in r["answers"]}
    tries: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in runs:
        role = "kept_confirm" if r["role"] == "confirm" and r.get("draft") else r["role"]
        tries.setdefault((role, r.get("side") or "a"), []).append(r)

    def counted(role: str, parts: list[dict[str, Any]]) -> dict[str, Any]:
        on = [a for r in parts for q, a in r["answers"].items() if not (focus and role in ("baseline", "candidate")) or q in focus]
        with_tokens = [a["tokens"] for a in on if a.get("tokens") is not None]
        return {"passed": sum(1 for a in on if a["outcome"] == "pass") if on else None, "out_of": len(on) if on else None,
                "tokens": sum(with_tokens), "token_answers": len(with_tokens)}
    t = {k: counted(k[0], v) for k, v in tries.items()}

    def pick(role: str, side: str) -> Any:
        return (t.get((role, side)) or {}).get("passed")

    def of(roles: tuple[str, ...], what: str, how: Any) -> Any:
        got = [v[what] for (role, _), v in t.items() if role in roles and v[what] is not None]
        return how(got) if got else None

    def reading(role: str) -> dict[str, int] | None:
        by_q: dict[str, list[str]] = {}
        for r in tries.get((role, "a"), []) + tries.get((role, "b"), []) + [x for (ro, s), v in tries.items()
                                                                              if ro == role and s not in ("a", "b") for x in v]:
            for q, a in r["answers"].items():
                if not focus or q in focus:
                    by_q.setdefault(q, []).append(a["outcome"])
        if not by_q:
            return None
        got = [question_reading(o) for o in by_q.values()]
        return {"every": got.count("every"), "some": got.count("some")}
    base, cand = reading("baseline"), reading("candidate")

    def per_answer(role: str) -> float | None:
        n = sum(v["token_answers"] for (ro, _), v in t.items() if ro == role)
        return sum(v["tokens"] for (ro, _), v in t.items() if ro == role) / n if n else None
    return {"base_a": pick("baseline", "a"), "base_b": pick("baseline", "b"), "cand_a": pick("candidate", "a"),
            "cand_b": pick("candidate", "b"),
            "baseline_passed": of(("baseline",), "passed", min), "baseline_out_of": of(("baseline",), "out_of", max),
            "candidate_passed": of(("candidate",), "passed", min), "candidate_out_of": of(("candidate",), "out_of", max),
            "confirm_passed": of(("confirm", "kept_confirm"), "passed", min),
            "confirm_out_of": of(("confirm", "kept_confirm"), "out_of", max),
            "kept_confirms": sum(1 for (role, _) in t if role == "kept_confirm"), "screened_on_focus": bool(focus),
            "base_right_every": base and base["every"], "base_right_some": base and base["some"],
            "cand_right_every": cand and cand["every"], "cand_right_some": cand and cand["some"],
            "baseline_tokens_per_answer": per_answer("baseline"), "candidate_tokens_per_answer": per_answer("candidate")}


# ---------------------------------------------------------------- which options help

# How the name of a simulation of tables an agent wrote by hand ends (`simulate --tables`, simulate.sim_label). Its
# options are not the run's to choose from. templates/history-package/latency.malloy reads the same ending (hand_written).
HAND_TABLES = "-hand-tables"


def hand_written(simulation: str | None) -> bool:
    """Whether a simulation scored tables an agent wrote by hand, by its name."""
    return str(simulation or "").endswith(HAND_TABLES)


def option_help(options: Iterable[dict[str, Any]]) -> dict[str, list[str]]:
    """Which of these options help, by name: `faster`, the ones within every limit whose tables are forecast to make a
    query faster by more than the noise band; `unknown`, the ones within every limit whose tables answer a query and
    have no forecast that says so. `options` are simulate.py's or the stored rows. Read before any sentence says that
    no table helps: an option can help and not be the simulation's pick."""
    out: dict[str, list[str]] = {"faster": [], "unknown": []}
    for o in options:
        if not has_tables(o) or str(o.get("feasible")).lower() in ("false", "no") or str(o.get("covered")) in ("0", "0.0"):
            continue
        n = o.get("faster_queries")
        if n in (None, ""):
            out["unknown"].append(str(o["option"]))
        elif float(n) > 0:
            out["faster"].append(str(o["option"]))
    return out


def has_tables(option: dict[str, Any] | None) -> bool:
    """Whether an option builds any table: false for the model as it is, and for a search that picked none."""
    return bool(option) and (option.get("kind") or "none") != "none"


def option_help_words(found: dict[str, list[str]]) -> str:
    """option_help in words, the first few options named. Empty when none helps."""
    def named(xs: list[str]) -> str:
        return ", ".join(xs[:3]) + (f" and {len(xs) - 3} more" if len(xs) > 3 else "")
    return "; ".join(filter(None, (
        found["faster"] and f"forecast to make a query faster within the limits: {named(found['faster'])}",
        found["unknown"] and f"answers a query, how fast is not known: {named(found['unknown'])}")))
