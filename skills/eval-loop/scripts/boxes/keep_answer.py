"""The answer run's keep rule: accept.py's rules, over tallies. Stdlib only.

This is the body of `accept.check`, lifted here so the one rule has one
copy. `accept.check` reads run folders, turns them into tallies and calls
`keep`; Decide turns a pooled Comparison into the same tallies and calls it
too (`from_comparison`). reference/keep-rule.md states the rule as one table.

A tally is Compare's (boxes/compare_rules.py): (passes, fails, tries) for
one question on one side, pooled over that side's runs. A try that is
neither (judges not sure) is not a pass and not a fail: it
is in no rate and makes no regression. The numbers are Decide's
(boxes/decide_rules.py).
"""
from __future__ import annotations

from typing import Any, Iterable

from boxes import compare_rules as cr
from boxes import decide_rules as dr

# The keep rule's version. Bump it when a change can decide a recorded
# candidate differently: R candidate --reopen allows a candidate decided by an
# older version to be decided again. 2: a golden doubted only with the edit
# counts as its loss and halts only when the decision hinges on it. 3: a
# near match or an unsure judge is neither pass nor fail; a doubted golden the
# decision hinges on leaves it undecided, not dropped; an edit that has
# already lost is dropped without more runs. 4: a question is lost only when it
# passed every base try and fails twice with the edit; one the base passed only
# sometimes is set aside unless the edit passes it every try
# (compare_rules.counted). 5: an aimed-at question with no verdict on any try
# with the edit leaves it undecided with no more runs asked (aimed_unmeasured);
# so does every aimed-at question set aside or held for repair, unless another
# rule fails on its own (aimed_not_compared); and a lot of movement is kept
# only with a reason that names each lost question (decide_rules.reason_missing);
# and a target never judged before the edit, with nothing lost, leaves it
# undecided after the last round, not dropped. 6: a golden doubted only with
# the edit is never rerun as a target short of tries; a working question that
# passed every base try and fails with the edit on a doubted golden is an
# easy loss the conductor explains; and one with no verdict on any try with
# the edit halts the decision until the golden is repaired.
KEEP_RULE_VERSION = 6

# A case is critical when its `tags` hold this: a loss on it makes the
# conductor explain the edit.
CRITICAL_TAG = "critical"

# A set of one group (every question working, sizing-a-set.md) is a normal
# case: its holdout rules are not applicable, and the decision carries a note
# that nothing checked for overfitting. The note does not block.
NO_HOLDOUT = "not applicable: this set has no holdout"
NO_HOLDOUT_NOTE = "nothing checked for overfitting: this set has no holdout"

Tally = cr.Tally

# The rule that a held-out question that passed every try before did not
# fail with the edit, by the name a person reads.
HOLDOUT_RULE = "no held-out question broke"


def keep(split: dict[str, str | None], base: dict[str, Tally], cand: dict[str, Tally],
         answered: list[str], targets: list[str] | None, *, candidates: int,
         set_aside: Iterable[str] = (), doubted: Iterable[str] = (), doubted_base: Iterable[str] = (),
         matched: dict[str, list[str]] | None = None, critical: Iterable[str] = (),
         other_pins: Iterable[str] = (), extra_rules: dict[str, dict[str, Any]] | None = None,
         final: bool = False, numbers: dict[str, int] | None = None,
         measured: dict[str, int] | None = None) -> dict[str, Any]:
    """accept.py's rules over tallies.

    `split` is every case's split; `base` and `cand` each question's tally on
    each side; `answered` the questions any candidate run scored;
    `doubted` the questions whose golden the judge doubted on a candidate run,
    `doubted_base` on a base run, and `matched` for each doubted question
    the candidate runs that passed it. `measured` counts each question's
    candidate tries, void ones included. `other_pins` names the settings that
    moved besides the model ("one change"); `extra_rules` are appended after
    it ("rows held"). Returns accept.check's result without the run names."""
    nb_ = {**dr.QUALITY_NUMBERS, **(numbers or {})}
    min_attempts, one_target = nb_["min_attempts"], nb_["min_attempts_one_target"]
    regression_fails, regression_attempts = nb_["regression_fails"], nb_["regression_attempts"]
    held_out = {q for q, s in split.items() if s == "test"}
    answered = sorted(q for q in answered if q not in held_out)
    set_aside = set(set_aside)
    matched = dict(matched or {})

    # Every `detail` below is printed to the agent conducting the run, so it counts the held-out questions
    # and names none (decide_rules.names_of). The lists beside the rules keep the ids: they are the record.
    hidden = {q for q, s in split.items() if s in dr.HELD_OUT_SPLITS}

    def named_(words: Iterable[str]) -> str:
        """Questions, each an id or "<id> (<what it did>)", as a detail says them."""
        by = {w.split(" (", 1)[0]: w for w in words}
        return dr.names_of(list(by), hidden, by.get)

    def tally(side: dict[str, Tally], q: str) -> Tally:
        return side.get(q, (0, 0, 0))

    def not_passed(side: dict[str, Tally], q: str) -> int:
        p, _, n = tally(side, q)
        return n - p

    named = targets is not None
    if targets is None:
        targets = [q for q in answered if not_passed(base, q) > 0]
    set_aside_targets = sorted(q for q in targets if q in set_aside)
    not_dev = sorted(q for q in targets if split.get(q) in ("holdout", "test"))
    # Doubted goldens (reference/keep-rule.md). A doubt clears when a candidate
    # run matched that golden: the golden was reachable, so the doubt is the
    # model's ambiguity and the case counts by its results. A baseline match
    # does not clear it: an edit can change what an entity means and leave
    # the old golden behind. An uncleared doubt the judge also raised on a base
    # run predates the edit, so no edit caused it: the question is held for
    # repair, left out of every rule, and blocks only itself. An uncleared
    # doubt raised only on the candidate counts as the worst case for the
    # edit: a loss when it was lost, never rerun. When the edit is kept
    # anyway, the question is held for repair. When the decision hinges on it
    # (net would be 0 or less, or the holdout would drop), the result is
    # undecided: the edit may have changed what the golden means, and a person
    # repairs the golden first.
    doubted_all = sorted(set(doubted))
    in_base = set(doubted_base)
    for q in doubted_all:
        matched.setdefault(q, [])
    held = sorted(q for q in doubted_all if not matched[q] and q in in_base)
    # A question set aside (its golden changed since the baseline) compares with
    # nothing, so its doubt neither halts nor holds the edit.
    doubted_ = [q for q in doubted_all if not matched[q] and q not in in_base and q not in set_aside]
    held_targets = sorted(q for q in targets if q in held)
    targets = [q for q in dict.fromkeys(targets)
               if q not in set_aside and q not in not_dev and q not in held]
    rules: dict[str, dict[str, Any]] = {}
    rules["twice"] = {"ok": candidates >= 2, "detail": f"{candidates} candidate run(s)"}

    def rate_words(ts: list[Tally]) -> tuple[int, int, int]:
        return sum(t[0] for t in ts), sum(t[0] + t[1] for t in ts), sum(cr.neither(t) for t in ts)

    def rate_of(passes: int, decided: int) -> float | None:
        """The one pass rate (compare_rules.share) of pooled tries: `decided` is passes plus fails."""
        return cr.share((passes, decided - passes, decided))

    # Targets: each needs min_attempts tries on each side
    # (min_attempts_one_target when it is the only one) before the check
    # decides; until then it asks for reruns of the ones short of it. Their
    # pooled pass rate is reported, and does not decide by itself: the score
    # over every dev question does ("score rises", below).
    need = one_target if len(targets) == 1 else min_attempts
    # A target whose golden the judge doubted only with the edit is never
    # rerun (a rerun against a doubted golden measures nothing): it counts by
    # the tries it has, and the doubt decides through the halt below.
    short_base = [q for q in targets if tally(base, q)[2] < need and q not in doubted_]
    short_cand = [q for q in targets if tally(cand, q)[2] < need and q not in doubted_]
    pb, db, eb = rate_words([tally(base, q) for q in targets])
    pc, dc, ec = rate_words([tally(cand, q) for q in targets])
    rate_b, rate_c = rate_of(pb, db), rate_of(pc, dc)
    solved = [q for q in targets if tally(cand, q)[2] and tally(cand, q)[0] == tally(cand, q)[2]]
    still_open = [f"{q} ({tally(cand, q)[0]} of {tally(cand, q)[2]})" for q in targets
                  if 0 < tally(cand, q)[0] < tally(cand, q)[2]]

    def neither_words(e: int) -> str:
        return f", {e} neither" if e else ""
    evidence = (f"targets passed {pb} of {db} before{neither_words(eb)} and {pc} of {dc} with it{neither_words(ec)}"
                if db and dc else f"targets passed {pb} of {db} before{neither_words(eb)}" if db
                else "no baseline pass or fail of a target")
    outcome = (f"; solved: {', '.join(solved) or 'none'}"
               + (f"; still open (kept, not solved): {', '.join(still_open)}" if still_open else ""))
    rerun_base: list[str] = []
    rerun_cand: list[str] = []
    # An aimed-at question with no verdict on any of at least `need` tries
    # with the edit (out of turns every time, say): nothing says whether the
    # edit worked, and more of the same tries measure nothing. The edit stays
    # undecided and no rerun is asked; an agent reads why each try was void.
    voided = [q for q in targets if not tally(cand, q)[2] and (measured or {}).get(q, 0) >= need]
    code = None
    if not targets and (set_aside_targets or not_dev or held_targets):
        # It aimed at something and none of it can be compared: an empty
        # check does not pass. Undecided, unless a rule fails on its own.
        ok, code = None, "aimed_not_compared"
        detail = "nothing it aimed at could be compared: " + "; ".join(
            [f"{named_(set_aside_targets)} {'is' if len(set_aside_targets) == 1 else 'are'} set aside (the "
             f"question or golden changed, or a try of it had its fields served unpicked)"] * bool(set_aside_targets)
            + [f"{named_(held_targets)} held for repair (the judge doubts the golden)"] * bool(held_targets)
            + [f"{named_(not_dev)} not a working question"] * bool(not_dev))
    elif not targets:
        ok, detail = True, "no targets"
    elif voided:
        ok, code = None, "aimed_unmeasured"
        detail = ("an aimed-at question could not be measured: " + ", ".join(
            f"{q} (no verdict on any of its {(measured or {})[q]} tries with the edit)" for q in voided)
            + "; more tries of the same measure nothing: read why each try was void")
    elif (short_base or short_cand) and not final:
        ok, detail = None, (f"more runs needed: each target needs {need} tries on each side; {evidence}")
        rerun_base, rerun_cand = list(short_base), list(short_cand)
    elif short_base or short_cand:
        # A target no candidate try scored (voided on every one, or never
        # answered) lands here too: it never lets the edit be kept.
        ok, detail = None, (f"undecided: each target needs {need} tries on each side and the reruns "
                            f"allowed are done; {evidence}{outcome}")
    else:
        ok, detail = True, evidence + outcome
    rules["targets tried"] = {"ok": ok, "detail": detail, **({"code": code} if code else {})}

    # Regressions (compare_rules): a stable pass passed every one of at least
    # stable_base_tries base tries; it regresses when it FAILS
    # regression_fails or more candidate tries (neither is not a fail).
    # Failing once (2 of 3) is rerun on the candidate until it has
    # regression_attempts tries; failing once in those is noise. A question
    # that passed every base try but had too few of them is rerun on the
    # base; with --final it is not a stable pass, so a holdout one that
    # failed leaves the holdout check unread. A dev regression is a loss on
    # an easy question: listed, and the conductor must explain the edit to
    # keep it. A holdout regression rejects.
    def stable(q: str) -> bool:
        p, _, n = tally(base, q)
        return n >= nb_.get("stable_base_tries", cr.STABLE_BASE_TRIES) and p == n

    regressions, noise, suspects, suspect_base, unstable_both = [], [], [], [], []
    suspect_cand: list[str] = []
    unmeasured: list[str] = []
    short_holdout: list[str] = []
    # Each held-out question short of base tries, and how many more would make it a stable pass or show
    # it never was one: the tries a confirm check reruns (decide_rules.confirm_quality).
    short_tries: dict[str, int] = {}
    went_neither: list[str] = []
    regressed: set[str] = set()
    doubted_void: list[str] = []
    for q in answered:
        if q in targets or q in set_aside or q in held:
            continue
        bp, bf, bn = tally(base, q)
        cp, cf, cn = tally(cand, q)
        every = cr.passed_every_try(tally(base, q))
        if q in doubted_:
            # Worst case, decided now: a rerun against a doubted golden measures
            # nothing. A holdout one that passed every base try counts as a
            # holdout regression; a dev one counts in the score by its results,
            # and when it was a stable pass that failed it is also an easy loss
            # the conductor explains. One that passed every base try and got no
            # verdict with the edit cannot be counted either way: the decision
            # waits on its golden.
            if every and not cn:
                doubted_void.append(q)
            elif split.get(q) == "holdout" and every and cf:
                regressions.append(f"{q} ({cf} of {cn} candidate attempts failed, key doubted)")
                regressed.add(q)
            elif split.get(q) != "holdout" and stable(q) and cf >= regression_fails:
                regressions.append(f"{q} ({cf} of {cn} candidate attempts failed, key doubted)")
                regressed.add(q)
            continue
        # A void (no verdict: out of turns, unreadable judge) measures
        # nothing, so a case voided on every candidate try is unmeasured,
        # never a pass.
        if every and not cn:
            unmeasured.append(q)
            continue
        if not every:
            # It failed on the base too: unstable on both, never a regression.
            if bn and cn - cp and bp > 0:
                unstable_both.append(f"{q} (passed {bp} of {bn} before, {cp} of {cn} with it)")
            continue
        if stable(q) and cf >= regression_fails:
            regressions.append(f"{q} ({cf} of {cn} candidate attempts failed)")
            regressed.add(q)
        elif cf and not final and (cf >= regression_fails or cn < regression_attempts):
            # Not yet known to be a stable pass, or failed once: more tries.
            suspects.append(q)
            if not stable(q):
                suspect_base.append(q)
            if cf < regression_fails:
                suspect_cand.append(q)
        elif cf >= regression_fails:
            # --final, and too few base tries to call it a stable pass.
            if split.get(q) == "holdout":
                short_holdout.append(f"{q} (passed {bp} of {bn} before, failed {cf} of {cn} with it)")
                short_tries[q] = max(1, nb_.get("stable_base_tries", cr.STABLE_BASE_TRIES) - bn)
        elif cf == 1:
            noise.append(f"{q} (1 of {cn})")
        if stable(q) and q not in regressed and cr.neither((cp, cf, cn)) >= regression_fails:
            went_neither.append(q)
    holdout_regressions = [r for r in regressions if split.get(r.split(" (")[0]) == "holdout"]
    if suspects:
        rules["regressions"] = {"ok": None, "detail": "more runs needed: failed with the candidate, which "
                                "cannot yet tell a regression from a question unstable on both models; "
                                f"rerun: {named_(suspects + unmeasured)}"}
        rerun_cand += [q for q in suspect_cand + unmeasured if q not in rerun_cand]
        rerun_base += [q for q in suspect_base if q not in rerun_base]
    elif unmeasured:
        rules["regressions"] = {"ok": None, "detail": (
            "undecided: " if final else "more runs needed: ") + "a stable pass got no verdict on "
            f"any candidate try (voided), so whether it held is unknown: {named_(unmeasured)}"}
        if not final:
            rerun_cand += [q for q in unmeasured if q not in rerun_cand]
    else:
        # A held-out question that broke is reported once, by its own rule below.
        dev_regressions = [r for r in regressions if r not in holdout_regressions]
        rules["regressions"] = {"ok": True, "detail": (", ".join(dev_regressions) or "none") + (
            f" (failed once, noise: {named_(noise)})" if noise else "") + (
            f" (unstable on both, not a regression: {named_(unstable_both)})" if unstable_both else "")}

    def more_tries(side: dict[str, Tally], q: str, is_base: bool) -> int:
        """How many more tries of `q` this side needs before the check can say."""
        goal = (need if q in targets else min_attempts if is_base else
                min_attempts if q in unmeasured else regression_attempts)
        return max(1, goal - tally(side, q)[2])
    rerun_tries = {"baseline": {q: more_tries(base, q, is_base=True) for q in rerun_base},
                   "candidate": {q: more_tries(cand, q, is_base=False) for q in rerun_cand}}

    # The score: every dev question both sides passed or failed at least once
    # (targets included; holdout, test, set-aside and held questions left
    # out), pooled over tries on each side, passes over passes and fails. Per
    # question it is gained, lost, the same, or unstable (compare_rules.counted):
    # lost only when it passed every base try and fails regression_fails or
    # more with the edit; a question the base already passed only sometimes
    # is set aside, neither gained nor lost and out of the pooled rate, unless
    # it passes every try with the edit (gained). The edit is kept only when
    # the pooled pass rate rises and net (gained minus lost) is above 0.
    def counted(b: dict[str, Tally], c: dict[str, Tally], q: str) -> str:
        return cr.counted(tally(b, q), tally(c, q), regression_fails)

    def scored_of(b: dict[str, Tally], c: dict[str, Tally]) -> list[str]:
        return [q for q in answered if (split.get(q) or "dev") == "dev" and q not in set_aside
                and q not in held and counted(b, c, q) not in ("", "unstable")]

    def unstable_of(b: dict[str, Tally], c: dict[str, Tally]) -> list[str]:
        return [q for q in answered if (split.get(q) or "dev") == "dev" and q not in set_aside
                and q not in held and counted(b, c, q) == "unstable"]

    def score_of(qs: list[str], b: dict[str, Tally], c: dict[str, Tally]) -> dict[str, Any]:
        g = [q for q in qs if counted(b, c, q) == "gained"]
        lo = [q for q in qs if counted(b, c, q) == "lost"]
        pb_, db_, _ = rate_words([tally(b, q) for q in qs])
        pc_, dc_, _ = rate_words([tally(c, q) for q in qs])
        rise = (rate_of(pc_, dc_) - rate_of(pb_, db_)) if db_ and dc_ else None
        return {"gained": g, "lost": lo, "net": len(g) - len(lo), "pb": pb_, "db": db_, "pc": pc_, "dc": dc_,
                "rise": rise, "ok": bool(rise is not None and rise > 0 and len(g) - len(lo) > 0)}
    scored = scored_of(base, cand)
    sc = score_of(scored, base, cand)
    gained, lost, net, srise = sc["gained"], sc["lost"], sc["net"], sc["rise"]
    _, _, ebs = rate_words([tally(base, q) for q in scored])
    _, _, ecs = rate_words([tally(cand, q) for q in scored])
    # A working question with tries that were all neither on one side is in
    # no rate, so the score above cannot show it moved: name it.
    def all_neither(side: dict[str, Tally]) -> list[str]:
        return [f"{q} ({tally(side, q)[2]} of {tally(side, q)[2]})" for q in answered
                if (split.get(q) or "dev") == "dev" and q not in set_aside and q not in held
                and tally(side, q)[2] and cr.neither(tally(side, q)) == tally(side, q)[2]]
    neither_before, neither_with = all_neither(base), all_neither(cand)

    # Where each question neither on every try before went with the edit: one
    # that became right on every try was solved, though no rate counts it.
    def went(q: str) -> str:
        t = tally(cand, q)
        if not t[2]:
            return "not tried with it"
        if t[0] == t[2]:
            return "now right on every try"
        if cr.neither(t) == t[2]:
            return "still neither on every try"
        return "now right on no try" if not t[0] else f"now right on {t[0]} of {t[2]} tries"
    moved_from_neither: dict[str, list[str]] = {}
    for q in (w.split(" (", 1)[0] for w in neither_before):
        moved_from_neither.setdefault(went(q), []).append(
            f"{q} ({tally(base, q)[2]} of {tally(base, q)[2]} before, {tally(cand, q)[0]} of {tally(cand, q)[2]} "
            f"with it)")
    unstable = unstable_of(base, cand)
    unstable_words = [f"{q} (passed {tally(base, q)[0]} of {tally(base, q)[2]} before, {tally(cand, q)[0]} of "
                      f"{tally(cand, q)[2]} with it)" for q in unstable]
    score_words = (f"dev questions passed {sc['pb']} of {sc['db']} tries before{neither_words(ebs)} and "
                   f"{sc['pc']} of {sc['dc']} with it{neither_words(ecs)}; gained {len(gained)}, lost {len(lost)}, "
                   f"net {net:+d}" if scored else "no dev question was passed or failed on both sides") + (
                   f"; set aside, unstable before the edit: {', '.join(unstable_words)}" if unstable else "") + (
                   "".join(f"; was neither on every try, {k}: {', '.join(v)}" for k, v in moved_from_neither.items())
                   ) + (
                   f"; neither on every try with it: {', '.join(neither_with)}" if neither_with else "")
    pending = any(r["ok"] is None for r in rules.values())
    if pending and not final:
        # Already lost? Score it again as if every pending try went the
        # edit's way: each candidate rerun a pass, each base rerun a fail.
        # When even that does not rise, more runs cannot keep it.
        bb = {**base, **{q: (tally(base, q)[0], tally(base, q)[1] + k, tally(base, q)[2] + k)
                         for q, k in rerun_tries["baseline"].items()}}
        cb = {**cand, **{q: (tally(cand, q)[0] + k, tally(cand, q)[1], tally(cand, q)[2] + k)
                         for q, k in rerun_tries["candidate"].items()}}
        best = score_of(scored_of(bb, cb), bb, cb)
        if best["ok"] or doubted_:
            rules["score rises"] = {"ok": None, "detail": "more runs needed first; " + score_words}
        else:
            rules["score rises"] = {"ok": False, "detail": "already lost: even if every pending try went the "
                                    f"edit's way, net would be {best['net']:+d}; " + score_words}
    else:
        rules["score rises"] = {"ok": sc["ok"], "detail": score_words}
    # No held-out question broke: no holdout stable pass regresses. Read per
    # question, not as a pooled rate: one noisy failure among stable holdout
    # passes would drop a pooled rate and reject a good edit. The detail
    # counts them; `heldOutBroke` holds their ids for the record.
    one_group = "holdout" not in split.values()
    rules[HOLDOUT_RULE] = {"ok": False if holdout_regressions else None if short_holdout else True,
                             "detail": (NO_HOLDOUT if one_group else
                                        f"a held-out question broke: {named_(holdout_regressions)}"
                                        if holdout_regressions else
                                        "undecided: too few base tries to call these stable passes, and "
                                        f"they failed with it: {named_(short_holdout)}"
                                        if short_holdout else
                                        "no holdout question that passed every try before failed with it")}

    # What makes the conductor explain the edit before it is kept
    # (reference/keep-rule.md). Movement fires only where the score alone
    # would keep it (net above 0). The flip trigger needs earlier decisions,
    # which the caller reads and adds (`flips`).
    critical = set(critical)
    easy = [r.split(" (")[0] for r in regressions if r not in holdout_regressions]
    triggers = {k: v for k, v in (
        ("movement", lost if lost and net > 0 and len(lost) >= nb_["churn_lost_per_net"] * net else []),
        ("easy_lost", easy),
        ("easy_neither", went_neither),
        ("critical_lost", [q for q in lost if q in critical])) if v}
    has_holdout = "holdout" in split.values()
    splits = {split.get(q) or "dev" for q in answered}   # no split field is a dev case
    rules["both splits"] = {"ok": not has_holdout or {"dev", "holdout"} <= splits,
                            "detail": (NO_HOLDOUT if not has_holdout else
                                       f"answered {', '.join(sorted(splits))}")}
    other = sorted(other_pins)
    rules["one change"] = {"ok": not other,
                           "detail": "only the model moved" if not other else
                           f"also moved: {', '.join(other)}"}
    rules.update(extra_rules or {})

    # The score fell only because what it aimed at could not be read (its
    # code above, or a target never judged before the edit, which cannot be
    # called fixed), and it lost no question: undecided, not dropped.
    never_before = [q for q in targets if not tally(base, q)[2]]
    if (code or never_before) and rules["score rises"]["ok"] is False and not lost:
        rules["score rises"] = {"ok": None, "detail": "undecided with its aim: nothing was lost; " + score_words}
    # Does the decision hinge on a doubted question? Score the edit again
    # without the doubted ones: when that passes where the worst case failed,
    # the doubt decides, so the result is undecided until the golden is repaired.
    halt_why: list[str] = []
    if doubted_ and rules["score rises"]["ok"] is False \
            and score_of([q for q in scored if q not in doubted_], base, cand)["ok"]:
        halt_why.append("net would be above 0 without the doubted question(s), and is not with them "
                        "counted as the edit's losses")
        rules["score rises"] = {"ok": None, "detail": "hinges on a doubted golden; " + score_words}
    if doubted_void:
        halt_why.append("no try with the edit got a verdict on the doubted question(s) "
                        + named_(doubted_void) + ", which passed every try before")
    doubted_holdout = [r for r in holdout_regressions if r.split(" (")[0] in doubted_]
    if doubted_holdout and len(doubted_holdout) == len(holdout_regressions):
        halt_why.append("the holdout drops only on the doubted question(s)")
        rules[HOLDOUT_RULE] = {"ok": None, "detail": f"hinges on a doubted golden: {named_(doubted_holdout)}"}
    halted = doubted_ if halt_why else []
    if halted and triggers.get("easy_lost"):
        # A loss on a golden the decision waits on is not explained yet: the golden is repaired first.
        triggers["easy_lost"] = [q for q in triggers["easy_lost"] if q not in halted]
        if not triggers["easy_lost"]:
            del triggers["easy_lost"]
    doubted_with_edit = [q for q in doubted_ if q not in halted]
    held_why = {**{q: "doubted before this edit too" for q in held},
                **{q: "doubted only with the edit" for q in doubted_with_edit}}
    # The result and its reason: the first rule that failed drops it; a
    # doubted golden it hinges on, or a rule short of tries, leaves it undecided.
    result, reason = result_of(rules, bool(halted), final)

    # Each question the rules read, with its role and its tallies on each
    # side: what record.py stores as decision_question, so the app shows the
    # evidence this check decided on instead of working it out again. The
    # stored `Failures` are every try that did not pass (neither included),
    # so passes are attempts minus failures; `Fails` are the fails alone.
    def role(q: str) -> str:
        return ("held" if q in held else "set_aside" if q in set_aside else "target" if q in targets
                else "regression" if q in regressed else "unstable" if q in unstable else "other")

    def moved_(q: str) -> str:
        return "gained" if q in gained else "lost" if q in lost else "same" if q in scored else ""
    questions = [{"qid": q, "split": split.get(q) or "", "role": role(q), "moved": moved_(q),
                  "baseFailures": not_passed(base, q), "baseAttempts": tally(base, q)[2],
                  "candidateFailures": not_passed(cand, q), "candidateAttempts": tally(cand, q)[2],
                  "baseFails": tally(base, q)[1], "candidateFails": tally(cand, q)[1]}
                 for q in dict.fromkeys([*targets, *answered])]
    sfb = sum(not_passed(base, q) for q in scored)
    snb = sum(tally(base, q)[2] for q in scored)
    sfc = sum(not_passed(cand, q) for q in scored)
    snc = sum(tally(cand, q)[2] for q in scored)
    return {"openTargets": [q.split(" (")[0] for q in still_open], "namedTargets": named,
            "noise": noise, "regressions": regressions, "unstableOnBoth": unstable_both,
            "heldOutBroke": [x.split(" (")[0] for x in holdout_regressions],
            "heldOutShort": short_tries,
            # Each held-out question that passed every try before and got no verdict on any try with the
            # edit: the holdout rule reads only fails, so it cannot say such a question held.
            "heldOutUnmeasured": sorted(q for q in unmeasured if split.get(q) == "holdout"),
            "unstableAtBase": unstable_words,
            "targetsFixed": solved, "testCasesLeftOut": len(held_out), "targets": targets,
            "notDevTargets": not_dev,
            "setAside": sorted(set_aside), "setAsideTargets": set_aside_targets,
            "doubtedGoldens": halted, "haltWhy": "; ".join(halt_why),
            "doubtedWithEdit": doubted_with_edit,
            "heldForRepair": held + doubted_with_edit, "heldWhy": held_why, "heldTargets": held_targets,
            "doubtedButMatched": {q: m for q, m in matched.items() if m and q in doubted_all},
            "evidence": {"baselineFailures": sum(not_passed(base, q) for q in targets),
                         "baselineAttempts": sum(tally(base, q)[2] for q in targets),
                         "candidateFailures": sum(not_passed(cand, q) for q in targets),
                         "candidateAttempts": sum(tally(cand, q)[2] for q in targets),
                         "rise": round(rate_c - rate_b, 6) if rate_b is not None and rate_c is not None else None},
            "rerun": {"baseline": rerun_base, "candidate": rerun_cand},
            "rerunTries": rerun_tries,
            "score": {"baselineFailures": sfb, "baselineAttempts": snb, "candidateFailures": sfc,
                      "candidateAttempts": snc, "rise": round(srise, 6) if srise is not None else None,
                      "gained": gained, "lost": lost, "net": net},
            "explain": triggers,
            "rules": rules, "result": result, "reason": reason, "questions": questions,
            "notes": [NO_HOLDOUT_NOTE] if one_group else [],
            "ruleVersion": KEEP_RULE_VERSION}


def flips(earlier_gained: dict[str, str], earlier_lost: dict[str, str],
          questions: list[dict[str, Any]]) -> dict[str, str]:
    """The flip trigger: the questions on which this candidate undoes an
    earlier kept edit. `earlier_gained` and `earlier_lost` map each question
    an earlier kept edit gained, or lost (or regressed), to that edit's id;
    `questions` are this result's (keep's `questions`). A question an earlier
    edit gained flips when this one fails it FLIP_FAILS tries or more; one an
    earlier edit lost flips when this one passes every try of it, with at
    least FLIP_FAILS tries. Returns {qid: words naming the earlier edit}."""
    out: dict[str, str] = {}
    for q in questions:
        qid, ca = q.get("qid"), int(q.get("candidateAttempts") or 0)
        cf = int(q.get("candidateFails", q.get("candidateFailures")) or 0)
        passes = ca - int(q.get("candidateFailures") or 0)
        if qid in earlier_gained and cf >= dr.FLIP_FAILS:
            out[qid] = f"gained by the earlier kept {earlier_gained[qid]}, and fails {cf} of {ca} tries with this one"
        elif qid in earlier_lost and ca >= dr.FLIP_FAILS and passes == ca:
            out[qid] = f"lost by the earlier kept {earlier_lost[qid]}, and passes every try with this one"
    return out


def result_of(rules: dict[str, dict[str, Any]], halted: bool, final: bool) -> tuple[str, str | None]:
    """The result and its reason code from the rules' outcomes, in order: the
    first rule that failed drops it; a doubted golden it hinges on (`halted`)
    leaves it undecided until a person repairs the golden; a rule short of
    tries leaves it undecided (`more_runs`, or with `final` that rule's code;
    a rule more runs would not read gives its own `code`); else kept, with
    the keep rule's own code (dr.KEPT_REASON): every decision ends with a
    reason."""
    failed = [k for k, r in rules.items() if r["ok"] is False]
    unread = [k for k, r in rules.items() if r["ok"] is None]
    if failed:
        return "dropped", dr.rule_code(failed[0])
    if halted:
        return "undecided", "doubted_golden"
    if unread:
        # A rule unread for a reason of its own (`code`) says it, final or not:
        # more runs would not read it.
        coded = next((rules[k]["code"] for k in unread if rules[k].get("code")), None)
        return "undecided", coded or (dr.rule_code(unread[0]) if final else "more_runs")
    return "kept", dr.KEPT_REASON["answer"]


# ------------------------------------------------------------ over a Comparison
# Decide reads the rule from a pooled Comparison (compare.pool): each item's
# split, tags, tries and passes on each side, and whether a side doubted its
# key. Nothing else. accept.check reads the same facts from run folders.
#
# What a Comparison cannot carry, and so differs from accept.check:
#   - a question whose text or key changed between the sides is set aside
#     by Compare, which leaves it out of the Comparison Decide hands this rule;
#   - a doubt cleared by a candidate match names how many tries matched,
#     not which runs;
#   - an empty `aims` means the default targets (every question a base try
#     did not pass), as accept.check's no --targets does.

# The rules, in accept.check's order, then the two that are not in its
# `rules`: a doubted golden that decides the outcome, and the triggers that
# need a written reason (accept's `explain`, which R decide enforces).
RULE_NAMES = (("two_candidate_runs", "twice"), ("targets_tried", "targets tried"),
              ("regressions_checked", "regressions"), ("score_rises", "score rises"),
              (dr.rule_code(HOLDOUT_RULE), HOLDOUT_RULE), ("both_splits", "both splits"),
              ("one_change", "one change"), ("doubt_does_not_decide", "doubt"),
              ("reason_written", "explain"))


def settings_moved(c: Any) -> list[str]:
    """The settings that differ between the sides, or within one, as
    accept.check counts them: a run setting (accept.RUN_SETTINGS) only when
    both sides recorded it."""
    import accept  # here, not at the top: accept imports this module
    from boxes import compare_rules
    b, k = c.base_totals, c.candidate_totals
    moved = set(b.get("settings_differ") or []) | set(k.get("settings_differ") or [])
    bs, ks = b.get("settings") or {}, k.get("settings") or {}
    # A setting Compare gates itself when both sides recorded it (the Scorer's tally and veto): one side
    # that never recorded it is a Scorecard made before it was kept, not a setting that moved.
    gated = compare_rules.SETTING_RULES.get("answer") or {}
    for key in set(bs) | set(ks):
        x, y = bs.get(key), ks.get(key)
        if (key in accept.RUN_SETTINGS or key in gated) and None in (x, y):
            continue
        if x != y:
            moved.add(key)
    return sorted(moved)


def from_comparison(c: Any, aims: list[str] | None, final: bool = False,
                    numbers: dict[str, int] | None = None, *, other_pins: list[str] | None = None,
                    matched: dict[str, list[str]] | None = None,
                    extra_rules: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    """`keep` over a pooled Comparison: the keep rule's reading of it. Every
    caller reads the same facts from the Comparison: the settings that moved
    are the Scorecards' (`settings_moved`), and a doubted golden a candidate
    try matched is counted from the tries. So accept.py, R decide, the
    scheduled routine and box.py reach the same reading of the same
    Comparison. `extra_rules` is the replay's rule, which only the standalone
    `eval.py accept --replay` adds. `other_pins` and `matched` are for a
    test that plants them."""
    if not c.items or "base_tries" not in c.items[0]:
        raise ValueError(f"Refused: comparison {c.id} pairs one scorecard a side; the answer run's keep "
                         "rule reads tries. Fix: compare with compare.pool (box.py compare pools the "
                         "answer instrument).")
    split = {i["qid"]: i.get("split") for i in c.items}
    def side(i: dict[str, Any], k: str) -> Tally:
        return i[f"{k}_passes"], i[f"{k}_fails"], i[f"{k}_tries"]
    base = {i["qid"]: side(i, "base") for i in c.items}
    cand = {i["qid"]: side(i, "candidate") for i in c.items}
    doubted = [i["qid"] for i in c.items if i["candidate_doubted"]]
    if matched is None:
        matched = {i["qid"]: ([f"{i['candidate_passes']} of {i['candidate_tries']} candidate tries"]
                              if i["candidate_passes"] else []) for i in c.items if i["candidate_doubted"]}
    return keep(split, base, cand, [i["qid"] for i in c.items if i["candidate_measured"]],
                list(aims) if aims else None,
                candidates=int(c.candidate_totals.get("measurements") or 0),
                set_aside=[i["qid"] for i in c.items if i["moved"] == "set_aside"], doubted=doubted,
                doubted_base=[i["qid"] for i in c.items if i["base_doubted"]], matched=matched,
                critical=[i["qid"] for i in c.items if CRITICAL_TAG in (i.get("tags") or [])],
                other_pins=settings_moved(c) if other_pins is None else other_pins, extra_rules=extra_rules,
                final=final, numbers=numbers, measured={i["qid"]: i.get("candidate_measured") or 0 for i in c.items})


def held_out_of(c: Any) -> frozenset[str]:
    """The held-out questions of a Comparison (or of one read from a result's file): a line counts them."""
    items = c.get("items") if isinstance(c, dict) else c.items
    return frozenset(i["qid"] for i in items or [] if i.get("split") in dr.HELD_OUT_SPLITS)


def times_words(tries: dict[str, int], hidden: frozenset[str]) -> str:
    """"q1 2 more times and 1 held out 3 more times": a held-out question is counted, with the most tries
    any of them needs."""
    def times(k: int) -> str:
        return f"{k} more time{'s' if k != 1 else ''}"
    held = [k for q, k in tries.items() if q in hidden]
    return (dr.names_of(list(tries), hidden, lambda q: f"{q} {times(tries[q])}")
            + (f" {times(max(held))}" if held else ""))


def rerun_words(r: dict[str, Any], hidden: frozenset[str] = frozenset()) -> str:
    tries = r.get("rerunTries") or {}
    tb, tc = tries.get("baseline") or {}, tries.get("candidate") or {}
    parts = ([f"{times_words(tb, hidden)} on the base"] if tb else []) + (
        [f"{times_words(tc, hidden)} on the candidate"] if tc else [])
    return ("; rerun " + " and ".join(parts)) if parts else ""


def reason_code(conditions: list[dict[str, Any]], final: bool) -> str | None:
    """The reason code R decide records (decide_rules.REASONS) for a Decision
    of the answer rule, read from its conditions: result_of over accept's
    rules, then an edit kept at search beneath it that lost a question
    (`lost_with_search_edits`), then a trigger with no written reason
    (`needs_reason`). Kept: the keep rule's own code."""
    held = {x["name"]: x["held"] for x in conditions}
    # Every rule the keep rule read, in the order it read them: accept's own, then any other the reading
    # held (decide.answer_rule's `extra`: the replay's "rows held"), named by its code.
    known = dict(RULE_NAMES)
    rules = {known.get(x["name"], x["name"]): {"ok": x["held"], "code": x.get("code")} for x in conditions
             if known.get(x["name"]) not in ("doubt", "explain") and x["name"] not in (COVERED_NAME, CONFIRM_NAME)}
    result, reason = result_of(rules, held.get("doubt_does_not_decide") is None, final)
    if result != "dropped" and reason != "more_runs" and held.get(COVERED_NAME) is False:
        # The keep rule did not drop it, and an edit kept at search beneath it lost a question.
        return LOST_WITH_SEARCH_EDITS
    if result == "kept" and held.get("reason_written") is None:
        return "needs_reason"
    return reason


def failed_codes(conditions: list[dict[str, Any]]) -> list[str]:
    """The reason code of each condition of an answer decision that failed: the keep rule's rules by
    their code (`twice`, `score_rises`), an edit kept at search that lost a question, the confirm check's
    own code."""
    known = dict(RULE_NAMES)
    return [LOST_WITH_SEARCH_EDITS if x["name"] == COVERED_NAME else x.get("code") or x["name"]
            if x["name"] == CONFIRM_NAME else dr.rule_code(known.get(x["name"], x["name"]))
            for x in conditions if x.get("held") is False]


def extra_rules(r: dict[str, Any]) -> list[str]:
    """The rules a keep rule's reading holds beside accept's own (the replay's "rows held", which only
    `eval.py accept --replay` adds): the answer rule takes each as a condition, so none is left unread."""
    known = {rule for _, rule in RULE_NAMES}
    return [k for k, v in (r.get("rules") or {}).items() if k not in known and isinstance(v, dict)]


def decision_columns(d: Any, c: Any, keep: dict[str, Any] | None = None) -> dict[str, Any]:
    """What a decision of the answer run stores beside the Decision itself,
    the same for every caller (the store asks the instrument: SPEC's
    `decision_columns`): the score's gained, lost and net and its rise, the
    targets' tries and failures on each side, the regressions, the triggers
    that asked for a written reason, and the rule's reading of each question
    (`questions`: its role, what it did in the score, and the earlier kept
    edit it undoes), which the store writes as decision_item rows."""
    params = next((x.get("params") or {} for x in d.rule.get("conditions") or [] if x.get("check") == "answer_keep"),
                  {})
    r = read(c, d.aims, params, keep)
    ev, sc = r.get("evidence") or {}, r.get("score") or {}
    fired_, flipped = fired(r, params)
    earlier = params.get("earlier") or {}
    undone = {**(earlier.get("lost") or {}), **(earlier.get("gained") or {})}
    # The triggers are this decision's only where the keep rule itself would keep it and no edit beneath it
    # lost a question: otherwise its lines are another rule's.
    held = {x["name"]: x["held"] for x in d.conditions}
    own = r.get("result") == "kept" and held.get(COVERED_NAME) is not False
    confirm = any(x.get("rule") == CONFIRM for x in d.rule.get("conditions") or [])
    questions = question_readings(r, undone, flipped)
    return {
        "statistic": sc.get("rise"), "base_failed": ev.get("baselineFailures"),
        "base_attempts": ev.get("baselineAttempts"), "candidate_failed": ev.get("candidateFailures"),
        "candidate_attempts": ev.get("candidateAttempts"),
        "gained": len(sc.get("gained") or []) if sc else None, "lost": len(sc.get("lost") or []) if sc else None,
        "net": sc.get("net"), "regressions": ",".join(x.split(" (")[0] for x in r.get("regressions") or []),
        # Each rule that failed, by its reason code (decide_rules.REASONS), as the history reads them.
        "failed_rules": ",".join(failed_codes(d.conditions)),
        "explain_triggers": [k for k in fired_ if own and not confirm],
        # The confirm check's decision keeps no reading of each question: the candidate's own answer check
        # holds its questions, and the history shows those.
        **({} if confirm else {"questions": questions})}


def question_readings(r: dict[str, Any], undone: dict[str, str], flipped: dict[str, str]) -> list[dict[str, Any]]:
    """The keep rule's reading of each question, for the decision's decision_item rows."""
    return [{"qid": q["qid"], "role": q.get("role"), "moved": q.get("moved"),
             # A flip is named where the keep rule itself would keep the edit, as the trigger is.
             "flip": undone.get(q["qid"], "") if q["qid"] in flipped and r.get("result") == "kept" else ""}
            for q in r.get("questions") or [] if q.get("qid")]


def read(c: Any, aims: list[str], params: dict[str, Any], keep: dict[str, Any] | None = None) -> dict[str, Any]:
    """The keep rule's reading of a Comparison, for Decide and for the store:
    `keep` when the caller already has it (accept.py wrote it into its result
    beside the Comparison it read: the same function made it), else
    from_comparison now. One reading: no caller works a rule out twice."""
    if keep is not None:
        return keep
    return from_comparison(c, aims, final=bool(params.get("final")), numbers=params.get("numbers"))


def lost(c: Any, aims: list[str], params: dict[str, Any], keep: dict[str, Any] | None = None) -> list[str]:
    """The questions the answer rule counts as lost, not every item Compare
    saw move: the working questions its score lost (compare_rules.counted),
    then each held-out question that broke, by its id."""
    r = read(c, aims, params, keep)
    return list((r.get("score") or {}).get("lost") or []) + list(r.get("heldOutBroke") or [])


# The condition an answer check adds when it also measured edits kept at
# search beneath the candidate (decide.answer_rule's `covers`), and the one
# condition of the confirm check's rule (decide.confirm_rule).
COVERED, CONFIRM = "covered", "confirm"
COVERED_NAME, CONFIRM_NAME = "edits_beneath_lost_nothing", "confirm_check_holds"
LOST_WITH_SEARCH_EDITS = "lost_with_search_edits"


def fired(r: dict[str, Any], params: dict[str, Any]) -> tuple[dict[str, list[str]], dict[str, str]]:
    """The triggers that ask for a written reason, and the flips among them:
    the keep rule's own (`explain`), and the flip trigger over the earlier
    kept edits the rule carries as data (`earlier`: {"gained": {qid: cid},
    "lost": {qid: cid}}). Returns ({trigger: qids}, {qid: words})."""
    earlier = params.get("earlier") or {}
    flipped = flips(earlier.get("gained") or {}, earlier.get("lost") or {}, r.get("questions") or [])
    return {**(r.get("explain") or {}), **({"flip": sorted(flipped)} if flipped else {})}, flipped


def condition(cond: dict[str, Any], c: Any, aims: list[str],
              keep: dict[str, Any] | None = None) -> tuple[bool | None, str]:
    """One condition of the answer rule (decide.answer_rule) or of the
    confirm check's (decide.confirm_rule): held, failed or unread, and why.
    `cond["rule"]` names one of accept.check's rules, or `doubt`, `explain`,
    `covered` or `confirm`. `keep` is the keep rule's reading of `c` when the
    caller has it (`read`)."""
    p = cond.get("params") or {}
    r = read(c, aims, p, keep)
    hidden = held_out_of(c)
    name = cond["rule"]
    if name == CONFIRM:
        # The confirm check's one rule (decide_rules.confirm_quality), three-valued, with its own code.
        got = dr.confirm_quality(r, search_kept=bool(p.get("search_kept")), aims=aims)
        return {"kept": True, "dropped": False, "undecided": None}[got["result"]], got["detail"], got["reason"]
    if name == COVERED:
        # Its check also measured edits kept at search beneath it. Nothing tells which edit lost a
        # question, so a loss there drops this one too. Not read while the keep rule waits for reruns.
        _, why = result_of({k: v for k, v in (r.get("rules") or {}).items() if isinstance(v, dict)},
                           bool(r.get("doubtedGoldens")), bool(p.get("final")))
        if why == "more_runs":
            return None, "read once the reruns the keep rule asked for are done"
        got = dr.confirm_quality(r, search_kept=True)
        under = ", ".join(p.get("covers") or [])
        if got["result"] == "dropped":
            return False, f"its answer check also measured the edits kept at search ({under}): {got['detail']}", \
                LOST_WITH_SEARCH_EDITS
        return True, f"the edits kept at search beneath it ({under}) lost no question on its answer check"
    if name == "doubt":
        if r.get("doubtedGoldens"):
            return None, (f"the judge doubts the golden on {dr.names_of(r['doubtedGoldens'], hidden)}, and the decision "
                          f"hinges on it: {r.get('haltWhy') or ''}; a person repairs the golden first")
        held = r.get("heldForRepair") or []
        return True, "no doubted golden decides it" + (f"; held for repair: {dr.names_of(held, hidden)}" if held else "")
    if name == "explain":
        # The flip trigger reads earlier kept decisions, which the rule
        # carries as data (`earlier`: {"gained": {qid: cid}, "lost": {...}}).
        fired_, _ = fired(r, p)
        said = "; ".join(f"{k}: {dr.names_of(v, hidden)}" for k, v in fired_.items())
        if not said:
            return True, "no trigger needs a written reason"
        missing = dr.reason_missing(fired_, p.get("explanation"))
        if not missing:
            return True, f"explained ({said}): {p['explanation']}"
        return None, f"needs {missing} before it is kept ({said})"
    rule = (r.get("rules") or {}).get(name)
    if not isinstance(rule, dict):
        # The reading holds no such rule: it could not be read, and is never read as held.
        return None, f"the keep rule's reading holds no \"{name}\" rule"
    detail = str(rule.get("detail") or "")
    if rule.get("ok") is None and name in ("targets tried", "regressions"):
        detail += rerun_words(r, hidden)
    return rule.get("ok"), detail, rule.get("code")
