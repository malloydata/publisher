"""Compare: two Scorecards in, a Comparison out. Pure: it reads nothing else.

The same for every instrument. It pairs the items by qid and reads only
each verdict's `status` and `score`, and the order of statuses the
scorecards carry (best first).

HOW AN ITEM MOVED, base to candidate:

  gained     its status is better on the candidate; or the status is the
             same and its score (for the search check, the item's exact
             recall) is higher.
  lost       its status is worse; or the same status and a lower score.
  same       the same status and the same score (a score missing on either
             side counts as the same).
  undecided  one side is `undecided` (or the item is missing from it) and
             the other is not. Both undecided is `same`.
  set_aside  its item or its golden changed between the two sides (each
             verdict's `item_sha` and `golden_sha`, values.stamp): it compares
             with nothing, as accept.py sets aside a question whose question
             or key changed since the baseline. `why` names which and the
             hashes. It is neither a gain nor a loss. So is an item one of
             whose tries had its fields served unpicked on a server set to
             pick them (Score's `unpicked` mark, compare_rules.UNPICKED_TRY):
             that try was measured another way than its pair. A Scorecard
             with too many such tries is refused whole
             (compare_rules.unpicked_refusal).

When an item is set aside, the totals of each side are the instrument's own
totals over the rest (`rest_totals`), with `set_aside` (how many) and
`totals_over` ("the rest"); an instrument whose totals cannot be made from
its verdicts alone keeps them whole and says `totals_over: "every item"`.

THE NOISE (`noise`, `with_noise`): every measurement of the base's unchanged
model in the run, and the spread of each replay's own timed calls: what each
item moved with nothing changed (decide_rules.query_noise). A latency confirm
stores it in its Comparison's base totals, and Decide's speed test reads it
(decide_rules.noise_allowance).

It refuses a pair whose instrument, search mode or status order differ, or
whose Measurements were made with a setting that changes the result set
another way (a cold replay beside a warm one: compare_rules.SETTING_RULES):
their items were not measured the same way (`same_way`). A baseline whose
run did not finish is no baseline (compare_rules.unfinished_refusal). A pair pinned before
items and keys had hashes is refused when its workload versions differ, as
before. It also refuses a baseline and candidate whose goldens are a
Measurement's rows (the replay) unless the candidate was checked against the
baseline's rows and the baseline against its own (`refusal`,
compare_rules.goldens_refusal), and two forecasts read off different base
replays (compare_rules.forecast_refusal).
"""
from __future__ import annotations

import dataclasses
from typing import Any, Iterable

from boxes import compare_rules, values

MATCHED = (("workload_version", "workload version"), ("instrument", "instrument"),
           ("search_mode", "search mode"), ("statuses", "status order"))
# What an item was when it was measured: the workload's hashes, and the
# question the run asked and the golden revision its judge read (an answer
# run's verdicts carry both, from the run's own events).
VERSIONED = (("item_sha", "item"), ("golden_sha", "golden"), ("question_sha", "question"),
             ("golden_revision", "golden revision"))


class CompareRefused(ValueError):
    pass


# The total a Scorecard names the Measurement its goldens came from in, when
# its goldens are a Measurement's rows (score_replay.totals).
GOLDENS_FROM = "goldens_from"


def refusal(base: values.Scorecard, cand: values.Scorecard) -> str | None:
    """The refusal message for a baseline and a candidate that cannot be
    compared, else None: they were not measured the same way (`same_way`), or
    their goldens are a Measurement's rows and the candidate was not checked
    against the baseline's (compare_rules.goldens_refusal)."""
    why = same_way(base, cand) or compare_rules.unfinished_refusal(base.totals.get("status")) \
        or unpicked_refused(base, "baseline") or unpicked_refused(cand, "candidate")
    if why:
        return why
    from boxes import instruments
    if base.instrument in instruments.NAMES and instruments.get(base.instrument).measure is None:
        # No Measure of its own (the simulation): both sides are forecasts off one Measurement, by one Scorer.
        return compare_rules.forecast_refusal(base.measurement_id, cand.measurement_id, base.scorer_id,
                                              cand.scorer_id)
    if GOLDENS_FROM not in base.totals and GOLDENS_FROM not in cand.totals:
        return None
    return compare_rules.goldens_refusal(base.measurement_id, base.totals.get(GOLDENS_FROM),
                                         cand.measurement_id, cand.totals.get(GOLDENS_FROM))


def unpicked_refused(sc: values.Scorecard, which: str) -> str | None:
    """The refusal for a Scorecard too many of whose tries were served unpicked
    (compare_rules.unpicked_refusal over its totals), else None."""
    return compare_rules.unpicked_refusal(sc.totals.get("unpicked_tries"), sc.totals.get("try_count"),
                                          sc.search_mode, which)


def same_way(base: values.Scorecard, cand: values.Scorecard) -> str | None:
    """The refusal message for two scorecards that were not measured the same
    way, else None: their instrument, search mode, status order or workload
    differ, or a setting of their Measurements that changes the result does
    (compare_rules.SETTING_RULES, read from each Scorecard's `settings`
    total: a cold replay beside a warm one). Two measurements of one model
    (the noise) are held to this alone: neither is the other's baseline."""
    # With each item hashed, a changed item is set aside rather than the pair refused.
    hashed = bool(base.items_version and cand.items_version)
    diffs = [f"{words} (base {getattr(base, f)!r}, candidate {getattr(cand, f)!r})"
             for f, words in MATCHED if getattr(base, f) != getattr(cand, f)
             and not (hashed and f == "workload_version")]
    differ = compare_rules.setting_differences(base.instrument, base.totals.get("settings"),
                                               cand.totals.get("settings")) if not diffs else []
    settings = [f"{name} (base {was!r}, candidate {now!r}: {why})" for name, was, now, why in differ]
    # A search Scorecard names the server that answered it (its `server` setting). Across two servers, a side
    # whose answers named no retriever is refused (compare_rules.provenance_refusal).
    if base.instrument == "search":
        refused = compare_rules.provenance_refusal(
            *({"label": which, "engine": (sc.totals.get("settings") or {}).get("server"),
               "unreported": compare_rules.unreported_provenance(sc.search_mode)}
              for which, sc in (("base", base), ("candidate", cand))))
        if refused:
            return refused
    if not diffs and not settings:
        return None
    # A setting of the Scorer is fixed by scoring again; a setting of the Measurement by measuring again.
    scored = bool(differ) and all(name in compare_rules.SCORER_SETTINGS for name, *_ in differ)
    return ("Refused: these scorecards were not measured the same way, so they are not compared: "
            + "; ".join(diffs + settings) + " differ."
            + (" Fix: score both sides the same way (box.py redo --scorecard <id>, or score each again)." if scored
               else " Fix: measure the candidate with the baseline's settings, or the baseline again with the "
                    "candidate's." if settings else ""))


def changed(a: dict[str, Any] | None, b: dict[str, Any] | None) -> str | None:
    """Why an item is set aside between two of its verdicts, or None. A hash
    either side lacks is not a difference: there is nothing to compare."""
    if not a or not b:
        return None
    for f, words in VERSIONED:
        if f == "item_sha" and b.get("rewritten"):
            continue  # a caller rewritten on purpose, its rows read against its old text's (score_replay.verdict)
        x, y = a.get(f), b.get(f)
        if x is not None and y is not None and x != y:
            return f"its {words} changed ({str(x)[:8]} -> {str(y)[:8]})"
    return None


def rest_totals(sc: values.Scorecard, aside: set[str]) -> dict[str, Any]:
    """A side's totals with the set-aside items left out: the instrument's own
    totals over the rest when it can make them from verdicts alone."""
    if not aside:
        return dict(sc.totals)
    rest = [v for v in sc.items if v["qid"] not in aside]
    from boxes import instruments
    make = instruments.get(sc.instrument).rest_totals
    if make is None:
        return {**sc.totals, "set_aside": len(aside), "totals_over": "every item"}
    return {**make(rest, sc.totals), "set_aside": len(aside), "totals_over": "the rest"}


def moved(a: dict[str, Any] | None, b: dict[str, Any] | None, order: list[str],
          found: tuple[str, ...] = ()) -> str:
    """How one item moved between two scorecards: gained, lost, same or
    undecided (judged on one side only). A better status is gained, and
    within one status a higher score is (`score_move`). `found` are the
    instrument's statuses on which the item got what it needed
    (instruments.Instrument.found): two different statuses outside them are
    not ranked against each other."""
    sa = a["status"] if a else None
    sb = b["status"] if b else None
    if sa not in order or sb not in order:
        return "same" if (sa not in order and sb not in order) else "undecided"
    return score_move(a, b, order, found)


def score_move(a: dict[str, Any], b: dict[str, Any], order: list[str] | tuple[str, ...],
               found: tuple[str, ...] = ()) -> str:
    """gained, lost or same by status first and score second: a better status
    is gained, and within one status a higher score is. Both sides judged.
    With `found` (the instrument's statuses on which the item got what it
    needed), two different statuses that are both outside them are not
    ranked against each other: the item is the same. For the search check
    that is a question with no route on one side and never returned on the
    other. What there is to find changed with the model, so the question is
    neither better nor worse, and its two scores are of different routes."""
    sa, sb = a["status"], b["status"]
    if found and sa != sb and sa not in found and sb not in found:
        return "same"
    ra, rb = order.index(sa), order.index(sb)
    if ra != rb:
        return "gained" if rb < ra else "lost"
    xa, xb = a.get("score"), b.get("score")
    if xa is None or xb is None or xa == xb:
        return "same"
    return "gained" if xb > xa else "lost"


def compare(base: values.Scorecard, cand: values.Scorecard) -> values.Comparison:
    why = refusal(base, cand)
    if why:
        raise CompareRefused(why)
    A = {v["qid"]: v for v in base.items}
    B = {v["qid"]: v for v in cand.items}
    qids = list(A) + [q for q in B if q not in A]
    from boxes import instruments
    found = instruments.get(base.instrument).found if base.instrument in instruments.NAMES else ()
    items = []
    for q in qids:
        a, b = A.get(q), B.get(q)
        # Its item or golden changed between the sides, or a try of it was measured another way than its
        # pair (its fields served unpicked): either way it compares with nothing.
        why = changed(a, b) or compare_rules.unpicked_aside(
            {"base": int((a or {}).get("unpicked") or 0), "candidate": int((b or {}).get("unpicked") or 0)})
        items.append({"qid": q, "base_status": a["status"] if a else None,
                      "candidate_status": b["status"] if b else None,
                      "base_score": a.get("score") if a else None,
                      "candidate_score": b.get("score") if b else None,
                      "moved": "set_aside" if why else moved(a, b, base.statuses, found),
                      **({"why": why} if why else {})})
    aside = {i["qid"] for i in items if i["moved"] == "set_aside"}
    return values.Comparison(
        instrument=base.instrument, workload_version=base.workload_version, search_mode=base.search_mode,
        base_scorecard_id=base.id, candidate_scorecard_id=cand.id, base_subject_id=base.subject_id,
        candidate_subject_id=cand.subject_id, items=items, base_totals=rest_totals(base, aside),
        candidate_totals=rest_totals(cand, aside),
        # The Candidate the candidate side was scored for, when its Scorecard names one (the simulation's
        # forecast of a Candidate's tables): this Comparison decides that Candidate and no other.
        candidate_id=cand.candidate_id)


def noise(base: values.Scorecard, others: list[values.Scorecard],
          cand: values.Scorecard | None = None) -> dict[str, dict[str, float]]:
    """What each item moved with nothing changed, for a replay (a score is
    minus a time): `across`, the spread of its typical time over `base` and
    `others`, every other replay of the base's unchanged model, and `times`,
    that time in each of them; `base_calls`
    and `confirm_calls`, the spread of its timed calls within the base replay
    and within `cand`'s (each verdict's `spread_ms`); and `moves`, the
    largest of the three (decide_rules.query_noise). An item with nothing
    measured is left out. Refuses another model or another way of measuring
    among `others`."""
    from boxes import decide_rules
    for o in others:
        why = same_way(base, o)
        if why or base.subject_id != o.subject_id:
            raise CompareRefused(why or f"Refused: noise is measured between measurements of one model, and "
                                 f"these are of {base.subject_id} and {o.subject_id}. Fix: pair replays "
                                 f"of the unchanged model.")
    scores = [{v["qid"]: v.get("score") for v in sc.items} for sc in (base, *others)]
    calls = [{v["qid"]: v.get("spread_ms") for v in sc.items} for sc in (base, cand) if sc is not None]
    out: dict[str, dict[str, Any]] = {"across": {}, "base_calls": {}, "confirm_calls": {}, "moves": {}, "times": {}}
    for q in [v["qid"] for v in base.items]:
        across = decide_rules.spread(-x for x in (s.get(q) for s in scores) if x is not None)
        if across is not None:
            out["across"][q] = round(across, 3)
        if len(scores) > 1 and any(s.get(q) is not None for s in scores):
            # Its typical time in each replay of the unchanged model, the base first (None where a replay
            # did not time it): what `across` is the range of, kept so Decide can read the noise of a
            # number over several queries (the typical query's) over those same queries.
            out["times"][q] = [None if s.get(q) is None else round(-s[q], 3) for s in scores]
        for k, side in zip(("base_calls", "confirm_calls"), calls):
            if side.get(q) is not None:
                out[k][q] = round(float(side[q]), 3)
        if q in out["across"] or q in out["base_calls"] or q in out["confirm_calls"]:
            out["moves"][q] = round(decide_rules.query_noise(
                *(out[k].get(q) for k in ("across", "base_calls", "confirm_calls"))), 3)
    return out


def with_noise(c: values.Comparison, base: values.Scorecard, others: list[values.Scorecard],
               cand: values.Scorecard | None = None, runs: list[str] | None = None) -> values.Comparison:
    """Comparison `c` with its base's noise in the base totals (`noise`):
    `others` are the other replays of the base's model, `runs` the run
    labels of all the replays it was measured over, `cand` the candidate's, and `allowed` the noise each query was
    allowed (decide_rules.noise_allowance: only one answered live). `control`: how far each query the change
    cannot have touched moved (decide_rules.untouched), after minus before in ms: the confirm's own noise.
    Compare measures and decides nothing: the noise of the typical query, which the keep rule reads when
    the candidate names no query, is Decide's to read from `times` over the queries it reads the typical
    query over (decide.replay_lists)."""
    from boxes import decide_rules
    if c.base_scorecard_id != base.id:
        raise CompareRefused(f"Refused: the noise belongs to the comparison's base {c.base_scorecard_id}, "
                             f"not {base.id}.")
    got = noise(base, others, cand)
    totals = cand.totals if cand is not None else c.candidate_totals
    answered = totals.get("answered") or {}
    allowed = {q: x for q, x in got["moves"].items() if decide_rules.noise_allowance(x, answered.get(q))}
    # The control: each query the change cannot have touched, and how far it moved (ms, after minus before).
    ms = [{v["qid"]: v.get("median_ms") for v in sc.items} for sc in (base, cand) if sc is not None]
    control = {q: round(ms[1][q] - ms[0][q], 1) for q in decide_rules.untouched_queries(totals)
               if len(ms) == 2 and ms[0].get(q) is not None and ms[1].get(q) is not None}
    return dataclasses.replace(c, base_totals={**c.base_totals, "noise": {
        **got, "runs": list(runs or []), "scorecard_ids": [o.id for o in others], "allowed": allowed,
        "control": control}})


def moves(c: values.Comparison, way: str) -> list[str]:
    return [i["qid"] for i in c.items if i["moved"] == way]


# ------------------------------------------------------------ pooled
# An instrument whose verdicts vary from try to try (the answer run) is
# measured several times a side, and each item is read as "n of m tries
# passed". `pool` pairs several scorecards a side, each of one subject, item
# by item. Per item and side it counts:
#
#   tries     the scorecards that judged it (its status is in the order)
#   passes    those whose status is the best one (`statuses[0]`)
#   fails     those whose status is the worst one; a status between the two
#             (the judges were not sure) is neither a pass nor a fail
#   measured  the scorecards that hold it at all, judged or not
#   doubted   whether any of them flagged its golden as doubted
#
# `score` is its pass rate (compare_rules.share: passes over passes plus
# fails; None when no try passed or failed). The item moved `gained` when that share is
# higher on the candidate, `lost` when lower, `same` when equal or tried on
# neither side, and `undecided` when tried on one side only. Its status on a
# side is the best status when every try reached it, the worst status when
# one did not, and `undecided` with no try. The scorecard ids of a side are
# listed in `base_scorecard_ids` and `candidate_scorecard_ids`, and the first
# of each is `base_scorecard_id` and `candidate_scorecard_id`.
# The totals of a side: how many scorecards, their ids, the tries, passes,
# fails and unsure tries pooled (over every item, the working items and the
# held-out ones) with the pass rate of each (the one rate: unsure tries are
# counted beside it, never in it),
# and the `settings` every scorecard of the side shares (None, with
# `settings_differ` naming the goldens, when they do not).
POOLED_FIELDS = ("split", "tags", "base_tries", "base_passes", "base_measured", "base_doubted",
                 "candidate_tries", "candidate_passes", "candidate_measured", "candidate_doubted",
                 "base_fails", "candidate_fails")


# The version of the rule below (each side's totals and each question's tries pooled, as a Comparison stores
# them), to be stored beside each fact it makes.
POOL_VERSION = 1


def side_totals(scs: list[values.Scorecard], best: str, aside: set[str] = frozenset()) -> dict[str, Any]:
    order = scs[0].statuses
    every = [v for s in scs for v in s.items if v["status"] in order and v["qid"] not in aside]

    def rate(vs: list[dict[str, Any]], prefix: str) -> dict[str, Any]:
        # The one pass rate (compare_rules.share, which is score_rules.rate): a try between the best
        # and the worst status (the judges were not sure) is neither, counted as `unsure` beside it.
        t = (sum(1 for v in vs if v["status"] == best), sum(1 for v in vs if v["status"] == order[-1]), len(vs))
        return {f"{prefix}tries": t[2], f"{prefix}passes": t[0], f"{prefix}fails": t[1],
                f"{prefix}unsure": compare_rules.neither(t), f"{prefix}pass_rate": compare_rules.share(t)}
    sets = [s.totals.get("settings") for s in scs]
    # A release the server did not say is unknown, not another one: it moves nothing.
    differ = sorted({k for x in sets for k in (x or {}) if any((y or {}).get(k) != x.get(k) for y in sets)
                     and not (k == "serverRelease" and len({(y or {}).get(k) for y in sets} - {None}) < 2)})
    released = {k: v for x in sets for k, v in (x or {}).items() if k == "serverRelease" and v}
    return {"measurements": len(scs), "scorecards": [s.id for s in scs], **rate(every, ""),
            **rate([v for v in every if (v.get("split") or "dev") == "dev"], "working_"),
            **rate([v for v in every if v.get("split") == "holdout"], "held_out_"),
            # The first card's settings stand for the side's, with the release any of them said.
            "settings": None if differ else {**(sets[0] or {}), **released} if released else sets[0],
            "settings_differ": differ,
            **({"set_aside": len(aside), "totals_over": "the rest"} if aside else {})}


def pool(bases: list[values.Scorecard], cands: list[values.Scorecard],
         first_pin: dict[str, str] | None = None, gone: Iterable[str] = ()) -> values.Comparison:
    """Several Scorecards a side, paired item by item. `first_pin` is the run's
    first pin of each golden (qid -> golden_sha): an item whose golden changed
    since is set aside, awaiting sign-off (compare_rules.changed_since_first_pin).
    `gone`: the items whose golden can no longer be scored, set aside too."""
    if not bases or not cands:
        raise CompareRefused("Refused: a pooled comparison needs at least one scorecard on each side.")
    ids = [s.id for s in [*bases, *cands]]
    twice = sorted({i for i in ids if ids.count(i) > 1})
    if twice:
        raise CompareRefused(f"Refused: scorecard {', '.join(twice)} is named twice. Each try is its own "
                             "measurement. Fix: name each scorecard once, on one side.")
    for side, scs in (("baseline", bases), ("candidate", cands)):
        for s in scs:
            why = unpicked_refused(s, side)
            if why:
                raise CompareRefused(why)
    for s in [*bases[1:], *cands]:
        why = refusal(bases[0], s)
        if why:
            raise CompareRefused(why)
    # A first card whose server did not say its release matches any: the others are held to the first that did.
    said = next((s for s in [*bases, *cands] if (s.totals.get("settings") or {}).get("serverRelease")), bases[0])
    for s in [*bases, *cands]:
        why = same_way(said, s)
        if why:
            raise CompareRefused(why)
    for side, scs in (("base", bases), ("candidate", cands)):
        subjects = sorted({s.subject_id for s in scs})
        if len(subjects) > 1:
            raise CompareRefused(f"Refused: the {side} scorecards measured {len(subjects)} subjects "
                                 f"({', '.join(subjects)}). The tries of one side are of one model. "
                                 f"Fix: pool only scorecards of one subject a side.")
    order, best = bases[0].statuses, bases[0].statuses[0]
    qids = list(dict.fromkeys(v["qid"] for s in [*bases, *cands] for v in s.items))

    def count(scs: list[values.Scorecard], q: str) -> dict[str, Any]:
        vs = [v for s in scs for v in s.items if v["qid"] == q]
        judged = [v for v in vs if v["status"] in order]
        passes = sum(1 for v in judged if v["status"] == best)
        # The worst status is a fail; one between best and worst (judges not
        # sure) is neither (score_rules.outcome).
        fails = sum(1 for v in judged if v["status"] == order[-1])
        return {"tries": len(judged), "passes": passes, "fails": fails, "measured": len(vs),
                "doubted": any(v.get("doubted") for v in vs),
                "status": "undecided" if not judged else best if passes == len(judged) else order[-1],
                "score": compare_rules.share((passes, fails, len(judged))), "first": vs[0] if vs else {}}
    now = {v["qid"]: v.get("golden_sha") or "" for s in [*bases, *cands] for v in s.items}
    since = compare_rules.changed_since_first_pin(first_pin or {}, now)

    def aside_why(q: str) -> str | None:
        """Set aside when any try's item or key differs from the first base try's,
        or the golden changed since the run's first pin."""
        if q in gone:
            return compare_rules.GOLDEN_GONE
        if q in since:
            return since[q]
        vs = [v for s in [*bases, *cands] for v in s.items if v["qid"] == q]
        moved_ = next((w for v in vs[1:] for w in [changed(vs[0], v)] if w), None) if vs else None
        # Or a try of it, on either side, had its fields served unpicked: measured another way.
        return moved_ or compare_rules.unpicked_aside(
            {side: sum(int(v.get("unpicked") or 0) for s in scs for v in s.items if v["qid"] == q)
             for side, scs in (("base", bases), ("candidate", cands))})
    items = []
    for q in qids:
        a, b = count(bases, q), count(cands, q)
        why = aside_why(q)
        if why:
            way = "set_aside"
        elif not a["tries"] or not b["tries"]:
            way = "same" if not a["tries"] and not b["tries"] else "undecided"
        else:
            way = compare_rules.moved((a["passes"], a["fails"], a["tries"]),
                                      (b["passes"], b["fails"], b["tries"])) or "same"
        first = a["first"] or b["first"]
        items.append({"qid": q, "base_status": a["status"], "candidate_status": b["status"],
                      "base_score": a["score"], "candidate_score": b["score"], "moved": way,
                      "split": first.get("split"), "tags": list(first.get("tags") or []),
                      **{f"{side}_{k}": x[k] for side, x in (("base", a), ("candidate", b))
                         for k in ("tries", "passes", "measured", "doubted", "fails")},
                      **({"why": why} if why else {})})
    aside = {i["qid"] for i in items if i["moved"] == "set_aside"}
    return values.Comparison(
        instrument=bases[0].instrument, workload_version=bases[0].workload_version,
        search_mode=bases[0].search_mode, base_scorecard_id=bases[0].id, candidate_scorecard_id=cands[0].id,
        base_scorecard_ids=[s.id for s in bases], candidate_scorecard_ids=[s.id for s in cands],
        base_subject_id=bases[0].subject_id,
        candidate_subject_id=cands[0].subject_id, items=items, base_totals=side_totals(bases, best, aside),
        candidate_totals=side_totals(cands, best, aside))
