"""Compare's rules: how two sides of one item are paired, as one home. Stdlib only.

Every other file asks these functions; none keeps a copy. They say how an
item moved between a base and a candidate, which items are set aside, and
what a stable pass and a regression are. They decide nothing about keeping
a candidate: that is Decide's (boxes/decide_rules.py).

A TALLY is one item's tries on one side, pooled over that side's runs:
(passes, fails, tries). `tries` counts every try that got a verdict, so
tries - passes - fails is the count of NEITHER (judges that
were not sure: Score's `outcome`). Neither is not a pass and not a fail, so
it is in no rate and makes no regression.
"""
from __future__ import annotations

from typing import Any, Iterable

from boxes import score_rules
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
    """A tally's pass rate (score_rules.rate): passes over passes and fails;
    None with neither."""
    p, f, _ = t
    return score_rules.rate(p, f)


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


# Why a question of a check is in none of its counts: both runs answered it, and by the check its golden could no
# longer be scored (it was sent to review, say). The Comparison sets it aside with these words.
GOLDEN_GONE = "its golden can no longer be scored"


def left_out(items: Iterable[dict[str, Any]]) -> set[str]:
    """The questions a stored Comparison's items set aside for GOLDEN_GONE."""
    return {i["qid"] for i in items if i.get("why") == GOLDEN_GONE}


def set_aside(sources: dict[str, str | None], moved_sources: Iterable[str]) -> list[str]:
    """The latency items set aside because their source's data moved: each
    item (qid -> its source) whose source's row count differs between the two
    sides. Their rows and times are compared on different data, so neither
    is evidence. The quality loop's set-aside (a question or key that changed
    since the base) is `flip_table.incomparable`."""
    moved_ = set(moved_sources)
    return sorted(q for q, s in sources.items() if s in moved_)


# ------------------------------------------------------------ goldens that are another measurement's rows
def goldens_refusal(base_measurement: str, base_from: object, cand_measurement: str, cand_from: object) -> str | None:
    """Why a baseline and a candidate Scorecard cannot be paired, when their
    goldens are a Measurement's rows; None when they can.

    A replay has no golden of its own: each answer is checked against the
    rows another Measurement recorded, and the Scorecard names that
    Measurement in its totals (`goldens_from`). A changed answer shows only
    when the candidate was checked against the BASELINE's rows. So the
    candidate's goldens must be the baseline's measurement, and the
    baseline's must be its own rows. A candidate checked against its own rows
    agrees with itself, and its changed answers would read as unchanged.

    A side with no goldens (the base could not be read: `goldens_from` empty)
    checked nothing, so there is nothing to mislead: the pair is compared and
    the keep rule says no answer was compared."""
    def ids(x: object) -> list[str]:
        return [str(i) for i in (x if isinstance(x, (list, tuple)) else [x]) if i]
    b, c = ids(base_from), ids(cand_from)
    if b and b != [base_measurement]:
        return (f"Refused: the baseline's answers were checked against the rows of measurement {', '.join(b)}, "
                f"not its own ({base_measurement}), so it is no baseline to compare with. Fix: score the "
                f"baseline against its own rows (box.py score --measurement {base_measurement} --goldens-from "
                f"{base_measurement}), then compare.")
    if c and c != [base_measurement]:
        return (f"Refused: the candidate's answers were checked against the rows of measurement {', '.join(c)}, "
                f"not the baseline's ({base_measurement}), so a changed answer would not show. Fix: score the "
                f"candidate against the baseline's rows (box.py score --measurement {cand_measurement} "
                f"--goldens-from {base_measurement}), then compare.")
    return None


def forecast_refusal(base_measurement: str, cand_measurement: str, base_scorer: str = "",
                     cand_scorer: str = "") -> str | None:
    """Why a baseline and a candidate Scorecard of an instrument with no
    Measure of its own (the simulation) cannot be paired; None when they can.
    Both are forecasts read off one Measurement, the base replay's: the
    baseline is the forecast with no table, the candidate the forecast with
    its tables. Read off two replays, the difference between them would be
    the two replays' as much as the tables'. Made by two Scorers (another
    method, or other constants: the stored-read speed, the budgets), it would
    be the constants' as much as the tables'. A Scorecard stored before it
    named its Scorer says nothing of it, and is not counted as different."""
    if base_measurement != cand_measurement:
        return (f"Refused: the two forecasts read different base replays (baseline {base_measurement}, candidate "
                f"{cand_measurement}), so their difference is not the candidate's tables alone. Fix: score both "
                f"from one base replay's measurement (box.py score --instrument simulation --measurement <base>, "
                f"once with --candidate and once without).")
    if base_scorer and cand_scorer and base_scorer != cand_scorer:
        return (f"Refused: the two forecasts were made with different constants or another method (Scorer "
                f"{base_scorer} for the baseline, {cand_scorer} for the candidate), so their difference is not the "
                f"candidate's tables alone. Fix: score both under one eval.toml [performance] (box.py score "
                f"--instrument simulation, once with --candidate and once without).")
    return None


# ------------------------------------------------------------ settings two sides must share
# What a difference in one setting of a Measurement means when two Scorecards are paired: a baseline and a
# candidate, or two measurements of one model whose spread is the noise. Per instrument and setting: `refuse`
# (the difference would read as the edit's, so the pair is not compared) or `allow` (another box reads the
# setting and says so, item by item or in the keep rule), and why. A setting not named is not gated here.
# A setting a side never recorded says nothing, and is not counted as different (a run recorded before the
# setting was kept still compares). This is the one home of these refusals: Compare asks it for every
# caller (compare.same_way), and query_replay.py asks it before it spends a replay (unlike_baseline).
#
# The search check's settings (how the server ranked and who picked the fields) are its `search_mode`, and
# its workload is its items: Compare matches both itself (compare.MATCHED, VERSIONED). The answer run's
# settings (the answerer, its turns and effort, the judge and its prompts) reach the keep rule, whose "one
# change" fails when anything but the model moved (keep_answer.settings_moved).
SETTING_RULES: dict[str, dict[str, tuple[str, str]]] = {
    # How the answer Scorer read the saved judge replies (score_answer.FREE_SETTINGS). Either can be changed
    # at score time with no judge call, so one side can be scored with another reading than its pair.
    "answer": {
        "tally": ("refuse", "a verdict read off the first judge reply and one read off the majority are two "
                            "ways of scoring the same replies"),
        "serverRelease": ("refuse", "another release of the server may search and rank differently, so the difference "
                                    "is not the model's alone"),
        "veto": ("refuse", "with the `mustNotUse` veto off, an answer the veto fails on the other side passes"),
    },
    "search": {
        "serverRelease": ("refuse", "another release of the server may search and rank differently, so the difference "
                                    "is not the model's alone"),
        "joins": ("refuse", "Score counts a field on a joined source's own card only when it has the model's "
                            "joins, so the side read without them would show a gain or a loss no edit made"),
    },
    "replay": {
        "cold": ("refuse", "a cold replay times the warehouse and a warm one may time its cache"),
        "as_of": ("refuse", "two replays cut off at different times read different rows"),
        "repeats": ("refuse", "a typical time over another number of timed calls is another statistic, and its "
                              "noise another noise"),
        "timeout": ("allow", "a call past its limit fails, and a call that answered before and fails now drops "
                             "the candidate"),
        "rows_kept": ("allow", "Score says of each answer whether it could be checked: one that cannot be is "
                               "unverifiable, which leaves the candidate undecided"),
        "rows_sha_digits": ("allow", "Score hashes the kept rows again at the other precision, or says the "
                                     "answer is unverifiable"),
        "materialization_mode": ("allow", "the keep rule reads it: a replay under simulated materialization is "
                                          "undecided"),
        "narrowed": ("allow", "a query a narrowed replay left out is not run, and an aimed one leaves the "
                              "candidate undecided"),
    },
}
# The settings above that are the Scorer's, not the Measurement's: a pair that differs in one is fixed by
# scoring again (box.py redo), with nothing measured again.
SCORER_SETTINGS = ("tally", "veto", "joins")
# A setting whose recorded value may be None ("no cut-off"): recorded is then "the key is there".
NONE_IS_A_VALUE = ("as_of",)
# What a side that never recorded a setting is read as, where that is known. A search Scorecard stored
# before Score counted a field on a joined source's own card was scored without the model's joins.
UNRECORDED = {("search", "joins"): "not_known"}


def two_releases(said: object) -> bool:
    """Was a measurement's `serverRelease` two releases ("A then B", pin_rules.release_said)? Which of its answers came
    from which is not known, so it matches nothing: not one that says the same, nor one that does not say."""
    return " then " in str(said or "")


def setting_differences(instrument: str, base: dict | None, cand: dict | None) -> list[tuple[str, object, object, str]]:
    """Each setting SETTING_RULES refuses that both sides recorded with another value: (name, the base's,
    the candidate's, why it matters). A side that never recorded a setting says nothing of it, except
    where what it ran with is known (UNRECORDED). A side measured on two releases differs from any (two_releases)."""
    base, cand, out = dict(base or {}), dict(cand or {}), []

    def recorded(side: dict, k: str) -> bool:
        return k in side and (side[k] is not None or k in NONE_IS_A_VALUE)
    for (of, name), value in UNRECORDED.items():
        for side in (base, cand):
            if of == instrument and not recorded(side, name):
                side[name] = value
    for name, (way, why) in (SETTING_RULES.get(instrument) or {}).items():
        if way == "refuse" and (recorded(base, name) and recorded(cand, name) and base[name] != cand[name]
                                or name == "serverRelease" and any(two_releases(x.get(name)) for x in (base, cand))):
            out.append((name, base.get(name), cand.get(name), why))
    return out


# ---------------------------------------------------------------- which engine answered, when a side does not say
# A search mode that says nothing: the answers named no retriever (a hosted answer today), or the run predates
# the record of it.
UNREPORTED_MODES = (None, "", "unreported")


def unreported_provenance(mode: object, pins: dict | None = None) -> list[str]:
    """What one side does not say about the retriever that answered it: `mode` when its search mode is
    unreported, and each of `pins` (the models get_context named, by name) that is None."""
    return (["mode"] if mode in UNREPORTED_MODES else []) + [k for k, v in (pins or {}).items() if v is None]


def provenance_refusal(base: dict, cand: dict) -> str | None:
    """Why a pair is not compared, or None. Each side is {"label", "engine": which server or target answered
    (None when not recorded), "unreported": unreported_provenance(...)}. Refused when the two engines are both
    recorded and differ and either side does not say which retriever answered it: a difference between them
    is then the engine's or the retriever's, and nothing shows which. On one engine an unreported side still
    compares; the caller says so (provenance_warning)."""
    eb, ec = base.get("engine"), cand.get("engine")
    if eb is None or ec is None or eb == ec or not (base.get("unreported") or cand.get("unreported")):
        return None
    said = "; ".join(f"{s['label']} reported no {', '.join(s['unreported'])}" for s in (base, cand)
                     if s.get("unreported"))
    return (f"Refused: the two sides ran on different engines ({base['label']} {eb!r}, {cand['label']} {ec!r}) "
            f"and {said}, so a difference between them cannot be told from a change of retriever. Fix: measure "
            f"both on a server whose answers name their retriever (`retrieval`, `retrieval_model`, `judge_model`), "
            f"or compare runs from one engine.")


def provenance_warning(base: dict, cand: dict) -> str | None:
    """The note for a pair on one engine where a side does not say which retriever answered it, else None."""
    if provenance_refusal(base, cand) or not (base.get("unreported") or cand.get("unreported")):
        return None
    said = "; ".join(f"{s['label']} reported no {', '.join(s['unreported'])}" for s in (base, cand)
                     if s.get("unreported"))
    return (f"{said}. Both ran on one engine, so they are compared, but a change of retriever inside it "
            f"would not show.")


# A replay's status when too many of its calls failed (measure_rules.run_status): it timed the harness.
UNFINISHED = ("aborted", "incomplete")


def unfinished_refusal(status: object) -> str | None:
    """Why a Scorecard whose run did not finish is no baseline; None when it finished, or does not say."""
    if status not in UNFINISHED:
        return None
    return (f"Refused: the baseline replay is {status}: too many of its queries errored, so some were never "
            f"timed or checked, and it is no baseline to compare with. Fix: replay the baseline again and "
            f"compare with a complete one.")


# ------------------------------------------------------------ a try measured another way than its pair
# A question one of whose tries had its fields served unpicked, in a run whose server picks them
# (measure_rules.unpicked, marked by Score as `unpicked` on the verdict): set aside from the comparison,
# whichever side the try is on. The try was measured another way, so it is evidence that cannot be compared:
# never a wrong answer, a lost question or a worse search outcome.
UNPICKED_TRY = "a try of it had its fields served unpicked: the server's picking step did not answer for it"


def unpicked_aside(sides: dict[str, int]) -> str | None:
    """Why a question is set aside for tries served unpicked: `sides` is how many such tries each side
    holds ("base", "candidate"). None with none."""
    said = [f"{n} of the {side}'s tries" for side, n in sides.items() if n]
    return f"{UNPICKED_TRY} ({' and '.join(said)})" if said else None


def unpicked_refusal(n: object, tries: object, mode: str, which: str) -> str | None:
    """Why a Scorecard with too many tries served unpicked is no measurement under its mode
    (measure_rules.too_unpicked), or None: it is refused before anything is compared. `which` names its
    side. A Scorecard that does not say how many (made before the count was kept) is not refused."""
    from boxes import measure_rules
    if not isinstance(n, int) or not isinstance(tries, int) or not measure_rules.too_unpicked(n, tries):
        return None
    return (f"Refused: {n} of the {which}'s {tries} tries had their fields served unpicked: the server's picking "
            f"step did not answer for them. That is more than {measure_rules.UNPICKED_SHARE_LIMIT:.0%} and more "
            f"than {measure_rules.UNPICKED_ALWAYS_ALLOWED} tries, so it is no measurement under {mode}. Fix: "
            f"check the model's key and the server's log, then measure it again.")


# ------------------------------------------------------------ a golden that changed during the run
# A question whose golden's fixed part changed since the run's first pin is set
# aside for the rest of the run, whichever way the change went, and waits for
# sign-off (CO2). The change may favour an edit (paid run 5 rewrote orders per
# customer to the edit's reading and reported "lost 0"), so nothing asks which way.
AWAITING_SIGNOFF = "awaiting sign-off: its golden's fixed part changed since the run began"


def changed_since_first_pin(first: dict[str, str], now: dict[str, str]) -> dict[str, str]:
    """{qid: why} for each question whose golden_sha now differs from the run's
    first pin. A question with no first pin (added since) is not set aside here."""
    return {q: f"{AWAITING_SIGNOFF} ({str(first[q])[:12]} then, {str(sha)[:12]} now)"
            for q, sha in now.items() if q in first and first[q] and sha and sha != first[q]}


# ------------------------------------------------------------ a question's series of tries
# The reading of a question's tries, in order (O5): Compare is the first box
# that sees several tries of one question. Each try is an outcome of Score's
# (score_rules.TRY_OUTCOMES, by name), or UNSURE_TRY; None is a try with no
# outcome, which is not a try. Steady right by another route is watched, not a
# failure; right every time by changing routes is a warning.
#
# A try the judges left for a person (Score's `unsure`) is a try, and it is
# neither right nor wrong. So a question with one is not right on every try:
# beside a right try it reads "right on some tries", a failure to fix like any
# other question the tries disagree on (paid run 8: one line said "steady
# right" and the next "unstable, a failure to fix"). With no right try and a
# wrong one it is right on no try. With no try right or wrong it has no reading.
# This is the one reading of a question: `unstable_series` asks it, and so does every
# count of questions right on every try.
UNSURE_TRY = "unsure"


def series_try(try_outcome: str | None, answer_outcome: str | None) -> str | None:
    """One stored answer as a series reads it: its try outcome (Score's
    TRY_OUTCOMES name); UNSURE_TRY when it has none because the judges left it
    for a person (Score's answer outcome `unsure`); None when it is no try (no
    verdict, or a golden that does not count)."""
    return try_outcome or (UNSURE_TRY if answer_outcome == UNSURE_TRY else None)


SERIES_READINGS = {
    "steady_right": {"words": "Steady right", "failure": False,
                     "when": "Every try right by an expected route, or as the set's policy asks"},
    "steady_other_route": {"words": "Steady right by another route", "failure": False,
                           "when": "Every try right by the same other route"},
    "changing_routes": {"words": "Right every time by changing routes", "failure": False,
                        "when": "Every try right, by more than one route. A warning."},
    "some_tries": {"words": "Right on some tries", "failure": True,
                   "when": "Some tries right and some not: wrong, or left for a person by judges that were "
                           "not sure"},
    "no_try": {"words": "Right on no try", "failure": True, "when": "No try right"},
}
# The overfit note on a kept edit (O6): a report line, never a rule.
#   overfit      a sibling question failed at the final check
#   held         every sibling asked at the final check was right
#   not_checked  a define or structure edit with no sibling asked: nothing says it holds beyond its questions
#   no_check     an edit of another kind kept for what search gained: it gets no overfit check
OVERFIT_WORDS = {"overfit": "overfit: a sibling question failed at the final check",
                 "held": "a sibling question was right at the final check",
                 "not_checked": "not checked for overfit",
                 "no_check": "no overfit check: this kind of edit adds no definition and builds no field"}

# The kinds of edit (propose_rules.KINDS_OF_EDIT, by name) the note covers
# whatever kept them: a define or structure edit can fit only the question it
# was aimed at. An edit of another kind is covered too when it was aimed at a
# question's answer and kept at an answer check (`KEPT_AT`): words written
# beside the question they had just failed are the easiest edit to overfit
# (paid run 7's third edit, a guide). Kept only for what search gained, it
# gets no check: it adds no definition and builds no field.
OVERFIT_KINDS = ("define", "structure")
KEPT_AT = ("search", "answer")


def edit_touched(added_fields: Iterable[tuple[str, str]], targets: Iterable[str],
                 cases: Iterable[dict], attested: Iterable[str]) -> dict[str, set]:
    """What an edit changed that another question can rest on:
      fields       the fields it added to the model, as (source, name): those
                   in its model version and not in the one it stands on;
      conventions  the set's conventions the edit itself attests (`attested`:
                   the convention ids it named with --attested-by,
                   propose_rules.attested_conventions) that one of its
                   targets rests on by attestation (a `definitions` entry
                   with `source: attested`): the business definitions the
                   edit puts into the model.
    A source the edit added is its fields.

    Only what the edit attests counts, not every convention its targets rest
    on. A target usually rests on several (the FeederWatch run: an edit about
    species, attested by the `species` convention, had targets that also rest
    on `season`, which 82 questions rest on, and the note named all 82 as
    siblings). An edit that attests no convention of the set changed none: a
    question rests on it only by a field it added."""
    targets, attested = set(targets), {str(x) for x in attested}
    return {"fields": {(str(s), str(n)) for s, n in added_fields},
            "conventions": {d.get("convention") for c in cases if c.get("qid") in targets
                            for d in (c.get("golden") or {}).get("definitions") or []
                            if isinstance(d, dict) and d.get("source") == "attested" and d.get("convention")
                            and str(d["convention"]) in attested}}


def rests_on_edit(case: dict, routes: dict | None, touched: dict[str, set]) -> list[str]:
    """What a question rests on that an edit changed (`edit_touched`), in
    words; empty when nothing. The test, the only one:
      - one of its routes for the final check's model version reads a field
        the edit added, on that field's source (`routes` is the question's
        item of the Routes value, None when it has none); or
      - its golden names, as a model definition, a field the edit added; or
      - its golden rests by attestation on a convention the edit's targets
        rest on.
    Sharing a pattern name, a source, or a field the edit only described does
    not count: a sibling that never reads what the edit added says nothing
    about whether the edit holds beyond its questions."""
    fields, conventions = touched.get("fields") or set(), touched.get("conventions") or set()
    out: list[str] = []
    for r in (routes or {}).get("routes") or []:
        for f in r.get("fields") or []:
            if (str(r.get("source")), str(f)) in fields and f"the field {f}" not in out:
                out.append(f"the field {f}")
    for d in (case.get("golden") or {}).get("definitions") or []:
        if not isinstance(d, dict):
            continue
        parts = str(d.get("field") or "").split(":")
        if d.get("source") == "model" and len(parts) >= 3 and (parts[1], ":".join(parts[2:])) in fields:
            name = f"the field {':'.join(parts[2:])}"
            out += [name] if name not in out else []
        if d.get("source") == "attested" and d.get("convention") in conventions:
            out.append(f"the definition {d['convention']}")
    return out


def siblings_of(targets: Iterable[str], cases: Iterable[dict], touched: dict[str, set] | None = None,
                routes: dict[str, dict] | None = None) -> list[str]:
    """The sibling questions of an edit's targets (O6): a question that
    shares a `patterns` name with a target, sits in another `family`, and
    rests on something the edit changed (`rests_on_edit`; `routes` is each
    question's routes item for the final check's model version). With no
    `touched` the last test is not applied: the questions that share a
    pattern, which is where a set's author looks for a sibling to write."""
    targets = list(targets)
    by = {c.get("qid"): c for c in cases}
    out: list[str] = []
    for t in targets:
        tc = by.get(t) or {}
        pats, fam = set(tc.get("patterns") or []), tc.get("family")
        for q, c in by.items():
            if q in targets or q in out or not pats & set(c.get("patterns") or []):
                continue
            if (c.get("family") != fam or not fam) and (
                    touched is None or rests_on_edit(c, (routes or {}).get(q), touched)):
                out.append(q)
    return sorted(out)


def overfit_note(kind: str | None, targets: Iterable[str], cases: Iterable[dict],
                 readings: dict[str, str | None], touched: dict[str, set],
                 routes: dict[str, dict] | None = None, kept_at: str = "answer") -> tuple[str, list[str]]:
    """(an OVERFIT_WORDS key, the siblings it rests on) for a kept edit:
    `readings` are the final check's series readings. `kept_at` is KEPT_AT:
    `search` for an edit the search rule kept, whose answer check only showed
    it lost no question; `answer` for one aimed at a question's answer and
    kept by the keep rule. An edit of a kind outside OVERFIT_KINDS kept at
    search gets no check (`no_check`); every other edit is checked, one whose
    kind was never stated too. A report line, never a rule: with no sibling
    that rests on what the edit changed and was asked at the final check, the
    edit is not checked for overfit, and `overfit_reason` says why."""
    if kind and kind not in OVERFIT_KINDS and kept_at == "search":
        return "no_check", []
    asked = [q for q in siblings_of(targets, cases, touched, routes) if readings.get(q) is not None]
    if not asked:
        return "not_checked", []
    bad = [q for q in asked if SERIES_READINGS[readings[q]]["failure"]]
    return ("overfit", bad) if bad else ("held", asked)


def overfit_reason(note: str, kind: str | None, kept_at: str, touched: Iterable[str]) -> str:
    """Why an overfit note reads as it does, in a sentence kept with the note
    (the candidate's `overfit_why`), so the change's page says more than "not
    checked". `touched` is what the edit changed that a question can rest on,
    in words. Only `not_checked` and `no_check` need one: the other two name
    their sibling questions."""
    if note == "no_check":
        return "it was kept for what search gained, and adds no definition and builds no field"
    if note != "not_checked":
        return ""
    what = ", ".join(touched) or "no field it added and no definition of the set"
    why = f"no question asked at the final check rests on what it changed ({what})"
    if kind and kind not in OVERFIT_KINDS and kept_at == "answer":
        return (f"a {kind} edit aimed at a question's answer and kept at its answer check, which is the "
                f"easiest edit to fit to one question; {why}")
    return why


# The version of the rule below (a question's reading across a check's tries, and so answers right), to be
# stored beside each fact it makes.
SERIES_READING_VERSION = 1


def series_reading(outcomes: Iterable[str | None]) -> str | None:
    """SERIES_READINGS for one question's tries (`series_try`, in order);
    None with no try, or when no try was right or wrong (every one was left
    for a person). A route is told apart by the outcome alone, so O1 then O2
    is changing routes and O2 on every try is steady."""
    xs = [o for o in outcomes if o is not None]
    if all(o == UNSURE_TRY for o in xs):
        return None
    right = [o for o in xs if o in RIGHT_OUTCOMES]
    if not right:
        return "no_try"
    if len(right) < len(xs):
        return "some_tries"
    other = {o == "right_other_route" for o in right}
    if other == {True}:
        return "steady_other_route"
    return "changing_routes" if len(other) > 1 else "steady_right"


# Where each question stands on the newest check of the current model: its
# SERIES_READINGS reading over the check's tries, counted whole. The loop's
# "all right" stop and every summary read these. A question with no outcome
# on any try has no reading (None) and is counted as having no verdict.
NO_READING_WORDS = "with no verdict"


def series_line(readings: dict[str, str | None]) -> str:
    """"9 of 15 right on every try (8 steady right, 1 steady right by another
    route); 3 right on some tries; 3 right on no try": every question counted
    whole, a reading no question holds left out (right always said)."""
    n = list(readings.values())
    right = [r for r in n if r is not None and not SERIES_READINGS[r]["failure"]]
    kinds = [f"{n.count(r)} {SERIES_READINGS[r]['words'].lower()}" for r in SERIES_READINGS
             if not SERIES_READINGS[r]["failure"] and n.count(r)]
    parts = [f"{len(right)} of {len(n)} right on every try" + (f" ({', '.join(kinds)})" if kinds else "")]
    parts += [f"{n.count(r)} {SERIES_READINGS[r]['words'].lower()}" for r in SERIES_READINGS
              if SERIES_READINGS[r]["failure"] and n.count(r)]
    if n.count(None):
        parts.append(f"{n.count(None)} {NO_READING_WORDS}")
    return "; ".join(parts)


# How a question changed with a candidate, as the change's page shows it: over
# passes and fails pooled on each side (judges not sure is a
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


def unstable_series(outcomes: Iterable[str | None]) -> bool:
    """Is this question unstable over these tries (`series_try`): right on
    some and not on others, which is the one reading `some_tries`."""
    return series_reading(outcomes) == "some_tries"


def right_every_try(reading: str | None) -> bool:
    """Is this reading right on every try (a reading that is no failure)?"""
    return reading is not None and not SERIES_READINGS[reading]["failure"]


# ---- An answer run's numbers, as a check reads them ----
RUN_SUMMARY_VERSION = 1


def stored_summary(rows: list[dict]) -> dict:
    """quality_summary's numbers from a run's stored answers (stored_answers)."""
    return {"rows": rows, "verdicts": {r["qid"]: r["verdict"] for r in rows},
            # Each answer as Compare's series reads it (series_try): its try outcome as Score
            # stored it (score_rules.TRY_OUTCOMES), or "unsure" for a try the judges left for a person.
            "outcomes": {r["qid"]: series_try(r.get("try_outcome"), r.get("outcome")) for r in rows},
            "no_golden": sorted(r["qid"] for r in rows if r["no_golden"]),
            "scored": sum(r["verdict"] is not None for r in rows),
            "passed": sum(r["passed"] is True for r in rows),
            "splits": score_rules.split_counts(rows), "doubted": sorted(r["qid"] for r in rows if r["doubted"])}


# ---- A question's answers on one model version ----
ANSWERS_ON_MODEL_VERSION = 1


def model_key(content_hash: str | None, base_version: str | None) -> str:
    """The model version a measurement read: its package's content hash, else
    its version; '' when it recorded neither, which names no model version."""
    return content_hash or base_version or ""


def answers_on_model(outcomes: Iterable[str | None]) -> dict[str, Any]:
    """One question's answers over the full answer measurements of one model
    version (never a rerun of chosen questions, never a voided one), from
    each answer's outcome now: `tries` had an outcome (pass, fail or unsure),
    `right_tries` passed, and `answers_right` is every, some or none of its
    tries; None with no try. `some` is a failure to fix, never half a point."""
    tried = [o for o in outcomes if o in ("pass", "fail", UNSURE_TRY)]
    right = sum(1 for o in tried if o == "pass")
    return {"tries": len(tried), "right_tries": right,
            "answers_right": None if not tried else "every" if right == len(tried) else "none" if not right else "some"}


# ---- One question across the tries of a check ----
CHECK_READING_VERSION = 1
CHECK_READINGS = ("every", "some", "no_try", "none")


def check_reading(outcomes: Iterable[str | None]) -> dict[str, Any]:
    """One question over the tries of one check, from each try's outcome now
    (pass, fail, unsure; None where a try has no answer): `tries` had an
    outcome, `right_tries` passed, and `reading` (CHECK_READINGS) is `none`
    when no try was right or wrong (every one was left for a person),
    `every` when every try was right, `no_try` when none was, else `some`.
    A check's answers right are its questions that read `every`."""
    outcomes = list(outcomes)   # read twice below: a generator would be empty the second time
    got = answers_on_model(outcomes)
    decided = sum(1 for o in outcomes if o in ("pass", "fail"))
    reading = "none" if not decided else "every" if got["right_tries"] == got["tries"] else \
        "no_try" if not got["right_tries"] else "some"
    return {"tries": got["tries"], "right_tries": got["right_tries"], "reading": reading}
