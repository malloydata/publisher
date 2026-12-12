"""The answer run's keep rule: accept.py's rules, over tallies. Stdlib only.

This is the body of `accept.check`, lifted here so the one rule has one
copy. `accept.check` reads run folders, turns them into tallies and calls
`keep`; Decide turns a pooled Comparison into the same tallies and calls it
too (`from_comparison`). accept.py's docstring states the rules.

A tally is (failures, attempts) for one question on one side, pooled over
that side's runs. An attempt is any verdict; a failure is any verdict that is
not a pass, near_match included.
"""
from __future__ import annotations

from typing import Any, Iterable

# The keep rule's version. Bump it when a change can decide a recorded
# candidate differently: R candidate --reopen allows a candidate decided by an
# older version to be decided again. 2: a key doubted only with the edit
# counts as its loss and halts only when the decision hinges on it.
KEEP_RULE_VERSION = 2

# The keep rule's numbers (reference/acceptance-check.md states them).
MIN_ATTEMPTS = 3              # tries of each target on each side before the rate is read
MIN_ATTEMPTS_ONE_TARGET = 5   # the same, when the edit has a single target
REGRESSION_FAILS = 2          # candidate failures that make a regression
REGRESSION_ATTEMPTS = 6       # a case that failed once is rerun until it has this many candidate attempts
# A ton of movement: lost is at least this many times net. The conductor
# must then explain the edit to keep it. At 1, +200/-199 fires and
# +100/-2 and +12/-4 do not.
CHURN_LOST_PER_NET = 1
# A case is critical when its `tags` hold this: a loss on it makes the
# conductor explain the edit.
CRITICAL_TAG = "critical"

# A set of one group (every question working, sizing-a-set.md) has no holdout
# to check: the rule is skipped, and says so in plain words.
NO_HOLDOUT = "No holdout: this set has one group, so this check is skipped"

# The numbers as one value, so a rule written as data can carry them.
NUMBERS = {"min_attempts": MIN_ATTEMPTS, "min_attempts_one_target": MIN_ATTEMPTS_ONE_TARGET,
           "regression_fails": REGRESSION_FAILS, "regression_attempts": REGRESSION_ATTEMPTS,
           "churn_lost_per_net": CHURN_LOST_PER_NET}

Tally = tuple[int, int]


def keep(split: dict[str, str | None], base: dict[str, Tally], cand: dict[str, Tally],
         answered: list[str], targets: list[str] | None, *, candidates: int,
         set_aside: Iterable[str] = (), doubted: Iterable[str] = (), doubted_base: Iterable[str] = (),
         matched: dict[str, list[str]] | None = None, critical: Iterable[str] = (),
         other_pins: Iterable[str] = (), extra_rules: dict[str, dict[str, Any]] | None = None,
         final: bool = False, numbers: dict[str, int] | None = None) -> dict[str, Any]:
    """accept.py's rules over tallies.

    `split` is every case's split; `base` and `cand` each question's tally on
    each side; `answered` the questions any candidate run scored;
    `doubted` the questions whose key the judge doubted on a candidate run,
    `doubted_base` on a base run, and `matched` for each doubted question
    the candidate runs that passed it. `other_pins` names the settings that
    moved besides the model ("one change"); `extra_rules` are appended after
    it ("rows held"). Returns accept.check's result without the run names."""
    nb_ = {**NUMBERS, **(numbers or {})}
    min_attempts, one_target = nb_["min_attempts"], nb_["min_attempts_one_target"]
    regression_fails, regression_attempts = nb_["regression_fails"], nb_["regression_attempts"]
    held_out = {q for q, s in split.items() if s == "test"}
    answered = sorted(q for q in answered if q not in held_out)
    set_aside = set(set_aside)
    matched = dict(matched or {})

    def tally(side: dict[str, Tally], q: str) -> Tally:
        return side.get(q, (0, 0))

    def seen_all_passed(q: str) -> bool:
        f, n = tally(base, q)
        return n > 0 and f == 0

    named = targets is not None
    if targets is None:
        targets = [q for q in answered if tally(base, q)[0] > 0]
    set_aside_targets = sorted(q for q in targets if q in set_aside)
    not_dev = sorted(q for q in targets if split.get(q) in ("holdout", "test"))
    # Doubted keys (reference/acceptance-check.md). A doubt clears when a
    # candidate run matched that key: the key was reachable, so the doubt is
    # the model's ambiguity and the case counts by its results. A baseline
    # match does not clear it: an edit can change what an entity means and
    # leave the old key behind. An uncleared doubt the judge also raised on
    # a base run predates the edit, so no edit caused it: the question is
    # held for repair, left out of every rule, and blocks only itself. An
    # uncleared doubt raised only on the candidate counts as the worst case
    # for the edit: a loss when it was lost, never rerun. When the edit is
    # kept anyway, the question is held for repair. When the decision hinges
    # on it (net would be 0 or less, or the holdout would drop), the check
    # halts: the edit may have changed what the key means.
    doubted_all = sorted(set(doubted))
    in_base = set(doubted_base)
    for q in doubted_all:
        matched.setdefault(q, [])
    held = sorted(q for q in doubted_all if not matched[q] and q in in_base)
    # A question set aside (its key changed since the baseline) compares with
    # nothing, so its doubt neither halts nor holds the edit.
    doubted_ = [q for q in doubted_all if not matched[q] and q not in in_base and q not in set_aside]
    held_targets = sorted(q for q in targets if q in held)
    targets = [q for q in dict.fromkeys(targets)
               if q not in set_aside and q not in not_dev and q not in held]
    rules: dict[str, dict[str, Any]] = {}
    rules["twice"] = {"ok": candidates >= 2, "detail": f"{candidates} candidate run(s)"}

    # Targets: each needs min_attempts tries on each side
    # (min_attempts_one_target when it is the only one) before the check
    # decides; until then it asks for reruns of the ones short of it. Their
    # pooled pass rate is reported, and no longer decides by itself: the
    # score over every dev question does ("score rises", below).
    need = one_target if len(targets) == 1 else min_attempts
    short_base = [q for q in targets if tally(base, q)[1] < need]
    short_cand = [q for q in targets if tally(cand, q)[1] < need]
    fb = sum(tally(base, q)[0] for q in targets)
    nb = sum(tally(base, q)[1] for q in targets)
    fc = sum(tally(cand, q)[0] for q in targets)
    nc = sum(tally(cand, q)[1] for q in targets)
    rate_b = (nb - fb) / nb if nb else None
    rate_c = (nc - fc) / nc if nc else None
    solved = [q for q in targets if tally(cand, q)[1] and not tally(cand, q)[0]]
    still_open = [f"{q} ({tally(cand, q)[1] - tally(cand, q)[0]} of {tally(cand, q)[1]})" for q in targets
                  if 0 < tally(cand, q)[0] < tally(cand, q)[1]]
    evidence = (f"targets passed {nb - fb} of {nb} before and {nc - fc} of {nc} with it" if nb and nc else
                f"targets passed {nb - fb} of {nb} before" if nb else "no baseline try of a target")
    outcome = (f"; solved: {', '.join(solved) or 'none'}"
               + (f"; still open (kept, not solved): {', '.join(still_open)}" if still_open else ""))
    rerun_base: list[str] = []
    rerun_cand: list[str] = []
    if not targets:
        ok, detail = True, ("every target is set aside, held for repair or not a dev case: its "
                            "question or key changed, the judge doubts its key, or it is on holdout or test"
                            if set_aside_targets or not_dev or held_targets else "no targets")
    elif (short_base or short_cand) and not final:
        ok, detail = None, (f"more runs needed: each target needs {need} tries on each side; {evidence}")
        rerun_base, rerun_cand = list(short_base), list(short_cand)
    elif short_base or short_cand:
        # A target no candidate try scored (voided on every one, or never
        # answered) lands here too: it never lets the edit be kept.
        ok, detail = None, (f"inconclusive: each target needs {need} tries on each side and the reruns "
                            f"allowed are done; {evidence}{outcome}")
    else:
        ok, detail = True, evidence + outcome
    rules["targets tried"] = {"ok": ok, "detail": detail}

    # Regressions: a stable pass (it passed min_attempts or more baseline
    # tries, every one) that fails regression_fails or more candidate tries.
    # Failing once (2 of 3) is rerun on the candidate until it has
    # regression_attempts tries; failing once in those is noise. A dev
    # regression is a loss on an easy question: listed, and the conductor
    # must explain the edit to keep it. A holdout regression rejects.
    regressions, noise, suspects, suspect_base, unstable_both = [], [], [], [], []
    suspect_cand: list[str] = []
    unmeasured: list[str] = []
    regressed: set[str] = set()
    for q in answered:
        if q in targets or q in set_aside or q in held:
            continue
        bf, bn = tally(base, q)
        if q in doubted_:
            # Worst case, decided now: a rerun against a doubted key measures
            # nothing. A holdout one that passed every base try counts as a
            # holdout regression; a dev one counts in the score by its results.
            f, n = tally(cand, q)
            if split.get(q) == "holdout" and seen_all_passed(q) and f:
                regressions.append(f"{q} ({f} of {n} candidate attempts failed, key doubted)")
                regressed.add(q)
            continue
        # A candidate failure is any verdict that is not a pass, near_match
        # included. A void (no verdict: out of turns, unreadable judge)
        # measures nothing, so a case voided on every candidate try is
        # unmeasured, never a pass.
        f, n = tally(cand, q)
        if seen_all_passed(q) and not n:
            unmeasured.append(q)
            continue
        if not seen_all_passed(q):
            # It failed on the base too: unstable on both, never a regression.
            if bn and f and bn - bf > 0:
                unstable_both.append(f"{q} (passed {bn - bf} of {bn} before, {n - f} of {n} with it)")
            continue
        stable = bn >= min_attempts
        if f >= regression_fails and (stable or final):
            regressions.append(f"{q} ({f} of {n} candidate attempts failed)")
            regressed.add(q)
        elif f and not final and (f >= regression_fails or n < regression_attempts):
            # Not yet known to be a stable pass, or failed once: more tries.
            suspects.append(q)
            if not stable:
                suspect_base.append(q)
            if f < regression_fails:
                suspect_cand.append(q)
        elif f == 1:
            noise.append(f"{q} (1 of {n})")
    holdout_regressions = [r for r in regressions if split.get(r.split(" (")[0]) == "holdout"]
    if suspects:
        rules["regressions"] = {"ok": None, "detail": "more runs needed: failed with the candidate, which "
                                "cannot yet tell a regression from a question unstable on both models; "
                                f"rerun: {', '.join(suspects + unmeasured)}"}
        rerun_cand += [q for q in suspect_cand + unmeasured if q not in rerun_cand]
        rerun_base += [q for q in suspect_base if q not in rerun_base]
    elif unmeasured:
        rules["regressions"] = {"ok": None, "detail": (
            "inconclusive: " if final else "more runs needed: ") + "a stable pass got no verdict on "
            f"any candidate try (voided), so whether it held is unknown: {', '.join(unmeasured)}"}
        if not final:
            rerun_cand += [q for q in unmeasured if q not in rerun_cand]
    else:
        rules["regressions"] = {"ok": True, "detail": (", ".join(regressions) or "none") + (
            f" (failed once, noise: {', '.join(noise)})" if noise else "") + (
            f" (unstable on both, not a regression: {', '.join(unstable_both)})" if unstable_both else "")}

    # The score: every dev question both sides scored (targets included;
    # holdout, test, set-aside and held questions left out), pooled over
    # tries on each side. Per question, it is gained when it passes a larger
    # share of its tries with the candidate, lost when a smaller one. The
    # edit is kept only when the pooled pass rate rises and net (gained minus
    # lost) is above 0.
    scored = [q for q in answered if (split.get(q) or "dev") == "dev" and q not in set_aside
              and q not in held and tally(base, q)[1] and tally(cand, q)[1]]

    def share(side: dict[str, Tally], q: str) -> float:
        f, n = tally(side, q)
        return (n - f) / n
    gained = [q for q in scored if share(cand, q) > share(base, q)]
    lost = [q for q in scored if share(cand, q) < share(base, q)]
    net = len(gained) - len(lost)
    sfb = sum(tally(base, q)[0] for q in scored)
    snb = sum(tally(base, q)[1] for q in scored)
    sfc = sum(tally(cand, q)[0] for q in scored)
    snc = sum(tally(cand, q)[1] for q in scored)
    srise = ((snc - sfc) / snc - (snb - sfb) / snb) if snb and snc else None
    score_words = (f"dev questions passed {snb - sfb} of {snb} tries before and {snc - sfc} of {snc} with it; "
                   f"gained {len(gained)}, lost {len(lost)}, net {net:+d}" if scored else
                   "no dev question was scored on both sides")
    pending = any(r["ok"] is None for r in rules.values())
    if pending and not final:
        rules["score rises"] = {"ok": None, "detail": "more runs needed first; " + score_words}
    else:
        rules["score rises"] = {"ok": bool(srise is not None and srise > 0 and net > 0),
                                "detail": score_words}
    # The holdout must not drop: no holdout stable pass regresses. Kept as it
    # was, per question, not as a pooled rate: one noisy failure among
    # stable holdout passes would drop a pooled rate and reject a good edit.
    one_group = "holdout" not in split.values()
    rules["holdout held"] = {"ok": not holdout_regressions,
                             "detail": (NO_HOLDOUT if one_group else
                                        "no holdout question that passed every try before failed with it"
                                        if not holdout_regressions else
                                        "holdout regressed: " + ", ".join(holdout_regressions))}

    # What makes the conductor explain the edit before it is kept
    # (concepts.md, "The keep rule"). The flip trigger needs earlier
    # decisions, which R decide reads and adds.
    critical = set(critical)
    easy = [r.split(" (")[0] for r in regressions if r not in holdout_regressions]
    triggers = {k: v for k, v in (
        ("movement", lost if lost and len(lost) >= nb_["churn_lost_per_net"] * max(net, 0) else []),
        ("easy_lost", easy),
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

    # Does the decision hinge on a doubted question? Score the edit again
    # without the doubted ones: when that passes where the worst case failed,
    # the doubt decides, so the check halts.
    def score_ok(qs: list[str]) -> bool:
        g = sum(share(cand, q) > share(base, q) for q in qs)
        lo = sum(share(cand, q) < share(base, q) for q in qs)
        fb_ = sum(tally(base, q)[0] for q in qs)
        nb2 = sum(tally(base, q)[1] for q in qs)
        fc_ = sum(tally(cand, q)[0] for q in qs)
        nc_ = sum(tally(cand, q)[1] for q in qs)
        return bool(nb2 and nc_ and (nc_ - fc_) / nc_ > (nb2 - fb_) / nb2 and g - lo > 0)
    halt_why: list[str] = []
    if doubted_ and rules["score rises"]["ok"] is False and score_ok([q for q in scored if q not in doubted_]):
        halt_why.append("net would be above 0 without the doubted question(s), and is not with them "
                        "counted as the edit's losses")
    doubted_holdout = [r for r in holdout_regressions if r.split(" (")[0] in doubted_]
    if doubted_holdout and len(doubted_holdout) == len(holdout_regressions):
        halt_why.append("the holdout drops only on the doubted question(s)")
    halted = doubted_ if halt_why else []
    doubted_with_edit = [q for q in doubted_ if q not in halted]
    held_why = {**{q: "doubted before this edit too" for q in held},
                **{q: "doubted only with the edit" for q in doubted_with_edit}}
    if halted or any(r["ok"] is False for r in rules.values()):
        decision = "rejected"
    elif any(r["ok"] is None for r in rules.values()):
        decision = "inconclusive" if final else "more_runs"
    else:
        decision = "kept"

    def more_tries(side: dict[str, Tally], q: str, is_base: bool) -> int:
        """How many more tries of `q` this side needs before the check can say."""
        goal = (need if q in targets else min_attempts if is_base else
                min_attempts if q in unmeasured else regression_attempts)
        return max(1, goal - tally(side, q)[1])
    # Each question the rules read, with its role and its tallies on each
    # side: what record.py stores as decision_question, so the app shows the
    # evidence this check decided on instead of working it out again.

    def role(q: str) -> str:
        return ("held" if q in held else "set_aside" if q in set_aside else "target" if q in targets
                else "regression" if q in regressed else "other")

    def moved(q: str) -> str:
        return "gained" if q in gained else "lost" if q in lost else "same" if q in scored else ""
    questions = [{"qid": q, "split": split.get(q) or "", "role": role(q), "moved": moved(q),
                  "baseFailures": tally(base, q)[0], "baseAttempts": tally(base, q)[1],
                  "candidateFailures": tally(cand, q)[0], "candidateAttempts": tally(cand, q)[1]}
                 for q in dict.fromkeys([*targets, *answered])]
    return {"openTargets": [q.split(" (")[0] for q in still_open], "namedTargets": named,
            "noise": noise, "regressions": regressions, "unstableOnBoth": unstable_both,
            "targetsFixed": solved, "testCasesLeftOut": len(held_out), "targets": targets,
            "notDevTargets": not_dev,
            "setAside": sorted(set_aside), "setAsideTargets": set_aside_targets,
            "doubtedGoldens": halted, "haltWhy": "; ".join(halt_why),
            "doubtedWithEdit": doubted_with_edit,
            "heldForRepair": held + doubted_with_edit, "heldWhy": held_why, "heldTargets": held_targets,
            "doubtedButMatched": {q: m for q, m in matched.items() if m and q in doubted_all},
            "evidence": {"baselineFailures": fb, "baselineAttempts": nb, "candidateFailures": fc,
                         "candidateAttempts": nc,
                         "rise": round(rate_c - rate_b, 6) if nb and nc else None},
            "rerun": {"baseline": rerun_base, "candidate": rerun_cand},
            "rerunTries": {"baseline": {q: more_tries(base, q, is_base=True) for q in rerun_base},
                           "candidate": {q: more_tries(cand, q, is_base=False) for q in rerun_cand}},
            "score": {"baselineFailures": sfb, "baselineAttempts": snb, "candidateFailures": sfc,
                      "candidateAttempts": snc, "rise": round(srise, 6) if srise is not None else None,
                      "gained": gained, "lost": lost, "net": net},
            "explain": triggers,
            "rules": rules, "decision": decision, "questions": questions, "ruleVersion": KEEP_RULE_VERSION,
            "accepted": decision == "kept"}


# ------------------------------------------------------------ over a Comparison
# Decide reads the rule from a pooled Comparison (compare.pool): each item's
# split, tags, tries and passes on each side, and whether a side doubted its
# key. Nothing else. accept.check reads the same facts from run folders.
#
# What a Comparison cannot carry, and so differs from accept.check:
#   - no question is set aside: Compare refuses two workload versions, so a
#     question or key never changes between the sides;
#   - a doubt cleared by a candidate match names how many tries matched,
#     not which runs;
#   - an empty `aims` means the default targets (every question a base try
#     did not pass), as accept.check's no --targets does.

# The rules, in accept.check's order, then the two that are not in its
# `rules`: a doubted key that decides the outcome, and the triggers that
# need a written reason (accept's `explain`, which R decide enforces).
RULE_NAMES = (("two_candidate_runs", "twice"), ("targets_tried", "targets tried"),
              ("regressions_checked", "regressions"), ("score_rises", "score rises"),
              ("holdout_held", "holdout held"), ("both_splits", "both splits"),
              ("one_change", "one change"), ("doubt_does_not_decide", "doubt"),
              ("reason_written", "explain"))


def settings_moved(c: Any) -> list[str]:
    """The settings that differ between the sides, or within one, as
    accept.check counts them: a run setting (accept.RUN_SETTINGS) only when
    both sides recorded it."""
    import accept  # here, not at the top: accept imports this module
    b, k = c.base_totals, c.candidate_totals
    moved = set(b.get("settings_differ") or []) | set(k.get("settings_differ") or [])
    bs, ks = b.get("settings") or {}, k.get("settings") or {}
    for key in set(bs) | set(ks):
        x, y = bs.get(key), ks.get(key)
        if key in accept.RUN_SETTINGS and None in (x, y):
            continue
        if x != y:
            moved.add(key)
    return sorted(moved)


def from_comparison(c: Any, aims: list[str] | None, final: bool = False,
                    numbers: dict[str, int] | None = None) -> dict[str, Any]:
    """`keep` over a pooled Comparison."""
    if not c.items or "base_tries" not in c.items[0]:
        raise ValueError(f"Refused: comparison {c.id} pairs one scorecard a side; the answer run's keep "
                         "rule reads tries. Fix: compare with compare.pool (box.py compare pools the "
                         "answer instrument).")
    split = {i["qid"]: i.get("split") for i in c.items}
    base = {i["qid"]: (i["base_tries"] - i["base_passes"], i["base_tries"]) for i in c.items}
    cand = {i["qid"]: (i["candidate_tries"] - i["candidate_passes"], i["candidate_tries"]) for i in c.items}
    doubted = [i["qid"] for i in c.items if i["candidate_doubted"]]
    matched = {i["qid"]: ([f"{i['candidate_passes']} of {i['candidate_tries']} candidate tries"]
                          if i["candidate_passes"] else []) for i in c.items if i["candidate_doubted"]}
    return keep(split, base, cand, [i["qid"] for i in c.items if i["candidate_measured"]],
                list(aims) if aims else None,
                candidates=int(c.candidate_totals.get("measurements") or 0), doubted=doubted,
                doubted_base=[i["qid"] for i in c.items if i["base_doubted"]], matched=matched,
                critical=[i["qid"] for i in c.items if CRITICAL_TAG in (i.get("tags") or [])],
                other_pins=settings_moved(c), final=final, numbers=numbers)


def rerun_words(r: dict[str, Any]) -> str:
    def times(t: dict[str, int]) -> str:
        return ", ".join(f"{q} {k} more time{'s' if k != 1 else ''}" for q, k in t.items())
    tb, tc = r["rerunTries"]["baseline"], r["rerunTries"]["candidate"]
    parts = ([f"{times(tb)} on the base"] if tb else []) + ([f"{times(tc)} on the candidate"] if tc else [])
    return ("; rerun " + " and ".join(parts)) if parts else ""


def condition(cond: dict[str, Any], c: Any, aims: list[str]) -> tuple[bool | None, str]:
    """One condition of the answer rule (decide.answer_rule): held, failed or
    unread, and why. `cond["rule"]` names one of accept.check's rules, or
    `doubt` or `explain`."""
    p = cond.get("params") or {}
    r = from_comparison(c, aims, final=bool(p.get("final")), numbers=p.get("numbers"))
    name = cond["rule"]
    if name == "doubt":
        if r["doubtedGoldens"]:
            return False, (f"the judge doubts the key on {', '.join(r['doubtedGoldens'])}, and the decision "
                           f"hinges on it: {r['haltWhy']}")
        held = r["heldForRepair"]
        return True, "no doubted key decides it" + (f"; held for repair: {', '.join(held)}" if held else "")
    if name == "explain":
        fired = "; ".join(f"{k}: {', '.join(v)}" for k, v in r["explain"].items())
        if not fired:
            return True, "no trigger needs a written reason"
        if p.get("explanation"):
            return True, f"explained ({fired}): {p['explanation']}"
        return None, f"needs a written reason before it is kept ({fired})"
    rule = r["rules"][name]
    detail = rule["detail"]
    if rule["ok"] is None and name in ("targets tried", "regressions"):
        detail += rerun_words(r)
    return rule["ok"], detail
