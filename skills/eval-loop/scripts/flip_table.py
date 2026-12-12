#!/usr/bin/env python3
"""Compare two runs case by case and report the flips.

Point it at two runs of the *same* configuration to measure the noise floor, or
at two arms to measure a change. The output is the same either way, which is the
whole idea: an A/B result only means something read against an A/A from the same
harness.

    python3 flip_table.py --a results/sonnet-baseline --b results/sonnet-aa

Exits 1 if the runs disagree about which cases they contain, because a flip table
over two different case sets is not a flip table. To compare a targeted run with
the same cases of a stored full run, name them: `--set <set> --slice <name>` (or
`--tag`) limits both runs to that slice's qids first.

A case counts only where both runs scored the same question against the same
golden: its `question_sha` and `golden_revision` must match. One that differs
is set aside and listed, never counted as a flip. So editing one case's key
leaves the stored results for every other case usable.

Two retrieval replays (`retrieval_replay.py`, phase `replay`) are compared
one required answer at a time: which answers the second run gained and lost
for their own search target, the same for best picks and not-found targets,
and precision and latency side by side. No verdict is involved. Run it on two
replays of one configuration to see how many answers move with nothing changed.

Two query replays (`query_replay.py`, phase `query-replay`) are compared on
speed instead, as the replay itself compares them (`query_replay.compare`):
rows first (a query whose rows changed blocks, exit 1), a query whose
source's data moved set aside, then which queries got faster or slower than
the band (`--latency-band`, else the newer replay's `latencyBand`, else
boxes/decide_rules.py's). When the newer replay was compared with the older
one as it ran, that recorded comparison is printed. Run it on two replays of
one version to see how far timings move with nothing changed.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import statistics
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
import slices  # noqa: E402

# A flip is movement between PASS and FAIL. Everything else is neither.
#
# `near_match` is deliberately in NEITHER set. It means "defensibly different" --
# a tie broken the other way, a caveat buried, a reading the rubric allows but
# did not prefer -- and a verdict whose whole content is "this is arguable" has
# no business deciding an acceptance check. As a pass it was a large share of the measured
# noise -- the judge stepping across the match/near_match line on an unchanged
# answer, which is noise wearing a verdict's clothes. It is still counted and
# reported, just not as a pass or a fail. Per-set numbers live in that set's
# calibration record, not here, where they would go stale unnoticed.
#
# Answer verdicts only. Retrieval scoring folds near_match into recall and
# precision on purpose (`score_retrieval.py`), because there "the concept
# overlaps" is a genuine retrieval success.
PASS = {"match"}
FAIL = {"no_match", "wrong", "refused_wrongly"}
NEITHER = {"near_match", "needs_human"}


def passed(verdict: str | None) -> bool | None:
    """True for a pass, False for a fail, None for neither: outcome() as the
    value a table column or a rate needs."""
    return {"pass": True, "fail": False}.get(outcome(verdict))


def outcome(verdict: str | None) -> str:
    """"pass" / "fail" / "neither" -- the ONE classification of a verdict.

    Exported because the run package used to re-derive this in Malloy and got a
    different answer: it read anything that was not `match` as a non-pass, so a
    judge that hedged in one arm and not the other manufactured a flip. The
    package now reads this column instead of re-deciding, on the same grounds
    build_run_package already imports its scoring rather than reimplementing it.

    Anything unrecognised is "neither", never "fail". A verdict vocabulary this
    file has not been taught is not evidence that a case failed.
    """
    if verdict in PASS:
        return "pass"
    if verdict in FAIL:
        return "fail"
    return "neither"


# A golden a person has established is WRONG. Its verdict says nothing about
# the model -- the answer was scored against a key that does not hold -- so it
# leaves every aggregate.
EXCLUDED_GOLD = {"verified_wrong"}


def counts_toward_score(gold_status: str | None) -> bool:
    """Does this score belong in the run's aggregates?

    Exported for the same reason `outcome` is. `run_baseline.py` dropped
    `verified_wrong` before counting, `eval_run.malloy` did not, and the
    package's own doc comment on `gold_status` said it did -- so one
    `verified_wrong` golden made the printed pass rate and the notebook's
    `pass_rate` disagree (92.31% against 91.67% on a real 13-case run) with
    nothing to say which was right. One rule, three readers: this function,
    the `counts` column `build_run_package.py` writes from it, and the
    measures in `eval_run.malloy` that filter on that column.
    """
    return gold_status not in EXCLUDED_GOLD


def verdicts(run: Path) -> dict[str, dict[str, Any]]:
    """qid -> the scored outcome, for cases this run actually scored."""
    out: dict[str, dict[str, Any]] = {}
    queries: dict[str, str | None] = {}
    givens: dict[str, Any] = {}
    shas: dict[str, Any] = {}
    for line in (run / "events.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        e = json.loads(line)
        if e.get("kind") == "attempt":
            shas[e["qid"]] = e.get("question_sha")
            # The query the arm actually ran. A flip is a matched pair -- same
            # question, same model, one right answer and one wrong one -- and
            # the diff between the two queries is what isolates the cause. It
            # was not read here, so the richest evidence in the run was the one
            # thing the flip table did not print.
            queries[e["qid"]] = e.get("final_query")
            givens[e["qid"]] = e.get("final_givens")
            continue
        if e.get("kind") != "score":
            continue
        v = e.get("verdict")
        out[e["qid"]] = {
            "verdict": v,
            "confidence": e.get("confidence"),
            "reason": (e.get("reason") or "")[:200],
            "final_query": queries.get(e["qid"]),
            "final_givens": givens.get(e["qid"]),
            # What the verdict was about: the question as sealed, and the key's
            # revision. A case whose question or key moved between two runs is
            # not the same case, and a "flip" across that edit is the edit.
            "golden_revision": e.get("golden_revision"),
            # near_match and needs_human are neither: counting either as a fail
            # would manufacture a flip every time the judge hedged in one run
            # and not the other.
            "outcome": outcome(v),
            "passed": {"pass": True, "fail": False}.get(outcome(v)),
        }
    # Filled after the loop: an attempt event may follow its score event.
    for q, row in out.items():
        row["question_sha"] = shas.get(q)
    return out


def query_diff(a: dict[str, Any], b: dict[str, Any], la: str, lb: str) -> str:
    """The two queries a flipped case ran, side by side.

    The count says a case moved; this says what moved it. On a real set five
    flips over 28 cases read as an 18% churn rate, and the five turned out to
    be one question asked two ways -- two discrete query idioms, one returning
    443 rows and the other 2. Reading the diff would have handed over the
    finding; averaging the five hid it. The queries were already in the ledger
    and this table had never printed them.

    Identical queries are worth saying too: then the flip is downstream of the
    query, in the judge or in the data, and that is a different search.
    """
    qa, qb = (a.get("final_query") or "").strip(), (b.get("final_query") or "").strip()
    ga, gb = a.get("final_givens") or None, b.get("final_givens") or None
    if not qa and not qb:
        return "     (neither arm recorded a final query)"
    if qa == qb and ga == gb:
        return ("     both arms ran the SAME query, so the flip is downstream "
                "of it:\n     the judge, the rubric, or non-determinism in the "
                "data.")

    def shown(q: str, g: Any) -> str:
        # Givens are an argument beside the text: the same text under other
        # givens is a different query, so they are printed with it.
        out = q.replace("\n", "\n       ")
        return out + (f"\n       givens: {json.dumps(g, sort_keys=True)}"
                      if g else "")
    return (f"     {la} ran:\n       " + shown(qa, ga) +
            f"\n     {lb} ran:\n       " + shown(qb, gb))


def cost(run: Path) -> dict[str, float]:
    tot: dict[str, float] = {"usd": 0.0, "turns": 0.0, "seconds": 0.0}
    for line in (run / "events.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        e = json.loads(line)
        if e.get("kind") != "attempt":
            continue
        tot["usd"] += e.get("cost_usd") or 0.0
        tot["turns"] += e.get("num_turns") or 0
        tot["seconds"] += e.get("wall_seconds") or 0.0
    return tot


def config(run: Path) -> dict[str, Any]:
    f = run / "run.json"
    return json.loads(f.read_text()) if f.exists() else {}


# The pins two runs must share to be one measurement. A difference in any of
# them is a difference in what was measured, so a flip count across it is not a
# noise band and not an A/B -- it is two numbers about two different things.
# `modelGitSha` and `targetVersion` belong here for the same reason the rest do:
# they are WHICH BUILD answered. Two arms measured across a model edit or a
# republish are two numbers about two different models, and leaving them out let
# that pair read as a noise band. Both are null on runs that predate them, and
# two nulls compare equal, so an older pair is unaffected.
COMPARABLE = ("datasetVersion", "datasetSha", "judgeVersion", "rubricSha",
              "answererModel", "judgeModel", "answererManifest",
              "retrievalMode", "retrievalModel", "retrievalJudgeModel",
              "target", "modelGitSha", "targetVersion", "packageVersion")

# The retriever's own pins, besides `retrievalMode`: the embedding model and
# width, the retrieval judge's model, and the target (which retrieval engine
# answered: this repo's Publisher, or the hosted one). A pair that differs in
# any of them searched differently, so `retrieval_pins_gate` refuses it.
RETRIEVAL_PINS = ("retrievalModel", "retrievalJudgeModel", "target")


# The pins that say WHICH MODEL answered. An edit moves the git sha, and a
# version bump that ships it moves the version with it: that is one change,
# the edit under test, not two.
MODEL_PINS = ("modelGitSha", "targetVersion", "packageVersion")
# The set's own pins. A set edit is compared case by case instead: a case whose
# question or key changed is set aside (`incomparable`), and the rest still
# compare. Counting it as a second change forced a new full baseline after
# every set edit, which is the cost slices exist to avoid.
SET_PINS = ("datasetSha", "datasetVersion")


def pin_report(ca: dict, cb: dict) -> list[str]:
    """Lines naming the pins the two arms differ in, and what that makes the flips."""
    differing = [k for k in COMPARABLE if ca.get(k) != cb.get(k)]
    if not differing:
        return []
    out = [f"\nthe arms differ in {len(differing)} pin(s): {', '.join(differing)}"]
    out += [f"    {k:<20} {ca.get(k)}  ->  {cb.get(k)}" for k in differing]
    other = [k for k in differing if k not in MODEL_PINS + SET_PINS]
    model_moved = any(k in MODEL_PINS for k in differing)
    changes = len(other) + model_moved
    if changes > 1:
        out.append("  More than one thing changed between the arms, so the "
                   "flips cannot be put down to any one of them.")
    elif other:
        out.append(f"  Only {other[0]} changed: the flips measure that change.")
    elif model_moved:
        out.append("  Only the model changed (its git sha, and the version "
                   "that ships it): the flips measure that edit.")
    if any(k in SET_PINS for k in differing):
        out.append("  The set changed too: a case whose question or key changed is "
                   "set aside, and the rest compare as before.")
    return out


def completeness_note(ca: dict, cb: dict, la: str, lb: str,
                      A: dict, B: dict) -> int:
    """Say which cases one arm excluded and the other scored. Never refuses.

    This REPLACED a refusal, and the refusal was wrong. It rested on the claim
    that an excluded case "reads as a flip", and it does not: a flip requires a
    real pass or fail on BOTH sides (`a_only` / `b_only` below), so a case
    carrying `verdict: null` on either side lands in `unscored` and contributes
    to no flip count. The pairing already handles this, and the header already
    prints "N cases, M scored in both, K not". Refusing a 99-versus-100 pair
    threw away 99 good comparisons to avoid a distortion that was not there.

    What IS worth saying is the asymmetry, which nothing named before. The
    excluded cases are not a random sample: an attempt truncates BECAUSE it ran
    long, so the cases one arm drops are its hard ones, and the surviving
    comparison is over an easier subset than the case list suggests. That is a
    caveat to carry into the number, not a reason to withhold it.

    An `aborted` arm needs nothing here either: it stopped early, so its cases
    are absent rather than unscored, and the existing "the runs do not cover
    the same cases" check already exits 1 on it.
    """
    for label, cfg, mine, theirs in ((la, ca, A, B), (lb, cb, B, A)):
        excluded = [q for q in sorted(set(mine) & set(theirs))
                    if mine[q]["passed"] is None
                    and theirs[q]["passed"] is not None]
        if not excluded:
            continue
        # Name why each one is out. A near_match is the judge calling the
        # answer arguable, not an attempt that ran long, and blaming truncation
        # for it sent a reader looking for a turn limit that was never hit.
        tally: dict[str, int] = {}
        truncated = set(cfg.get("truncated") or [])
        for q in excluded:
            why_q = ("truncated" if q in truncated
                     else "contaminated" if q in (cfg.get("contaminated") or [])
                     else mine[q].get("verdict") or "unscored")
            tally[why_q] = tally.get(why_q, 0) + 1
        why = ", ".join(f"{n} {k}" for k, n in sorted(tally.items()))
        print(f"\n  ! {label} left {len(excluded)} case(s) unscored that "
              f"the other arm scored ({why}): {', '.join(excluded)}")
        print("    They are out of the flips above, so the comparison holds.")
        if tally.get("truncated"):
            print("    An attempt truncates BECAUSE it ran long, so the "
                  "truncated ones are not a random sample of the set.")
    return 0


def retrieval_gate(ca: dict, cb: dict, la: str, lb: str,
                   allow: bool) -> int:
    """Refuse a pair whose runs used different retrievers.

    Local retrieval is lexical when no embedding key is set. With a key, the
    server never answers lexically: it returns `indexing` or `error` instead,
    which reads as an empty or failed call. Either way the two arms searched
    differently, and the flips that produces read as a model
    change. eval-mvp's standing gate: no A/B is scored under an unavailable
    semantic path. A run written before the harness recorded this carries
    nothing, and an unrecorded mode is not evidence that it matched -- so that
    is reported and allowed, because refusing every historical run would make
    the gate unusable rather than safe.
    """
    ma, mb = ca.get("retrievalMode"), cb.get("retrievalMode")
    if ma is None or mb is None:
        print(f"\n  ! retrieval mode not recorded ({la}: {ma or 'absent'}, "
              f"{lb}: {mb or 'absent'}), so which retriever answered cannot be "
              f"checked. Re-run with a harness that records it before quoting "
              f"this pair.")
        return 0
    if "unavailable" in (ma, mb):
        # An arm with calls answered `indexing` or `error` scored those calls
        # as misses, so its numbers say the index was not ready, not how well
        # the model did. Equal modes do not rescue the pair: two arms that
        # were both unavailable are two unmeasured arms.
        bad = la if ma == "unavailable" else lb
        print(f"\n  ! {bad} had searches answered `indexing` or `error` "
              f"(modes: {la} {ma}, {lb} {mb}). Those calls returned nothing "
              f"to score and count as misses, so these flips are not a "
              f"measurement of the change.")
        if allow:
            print("    --allow-retrieval-mismatch given; reporting anyway.")
            return 0
        print("    Wait for the index to be ready and re-run the arm, or pass "
              "--allow-retrieval-mismatch to report anyway.")
        return 2
    if ma == mb and ma != "mixed":
        if ma != "semantic":
            print(f"\n  ! both arms retrieved {ma}, not semantic. The pair is "
                  f"internally consistent, so a band measured here holds for "
                  f"{ma} retrieval and for nothing else.")
        return 0
    if ma == mb == "mixed":
        # The guard above excludes an equal pair only when it is not `mixed`,
        # so two mixed arms land here and "retrieval differs: mixed, mixed"
        # read as a contradiction. Refusing is still right -- a mixed arm is
        # not a measurement whatever the other arm did -- but the reason is
        # the actionable part.
        print(f"\n  ! both arms changed retriever mid-run ({la} and {lb} are "
              f"both `mixed`), so neither is a measurement and the pair "
              f"cannot be compared.")
    else:
        print(f"\n  ! retrieval differs: {la} {ma}, {lb} {mb}. The arms did not "
              f"search the same way, so these flips are not a measurement of "
              f"the change.")
    if allow:
        print("    --allow-retrieval-mismatch given; reporting anyway.")
        return 0
    # Two mixed arms are not an embedding-provider problem: the provider
    # answered, and changed its mind mid-run. The fix is to let the index
    # settle before the arm starts, which is `run_baseline.py`'s retrieval gate.
    print("    Let the index settle before each arm and re-run (the retrieval "
          "gate in run_baseline.py), or pass --allow-retrieval-mismatch to "
          "report anyway."
          if ma == mb == "mixed" else
          "    Fix the embedding provider and re-run, or pass "
          "--allow-retrieval-mismatch to report anyway.")
    return 2


def retrieval_pins_gate(ca: dict, cb: dict, la: str, lb: str,
                        allow: bool) -> int:
    """Refuse a pair whose retrievers differ in a model or the target.

    Two arms with the same `retrievalMode` can still have searched with a
    different embedding model or width, a different retrieval judge, or a
    different target (this repo's Publisher against the hosted engine). Any of
    those moves what get_context returns, so the flips would read as a model
    change. A pin one run does not record (a run written before the harness
    recorded it) is reported and allowed, as `retrieval_gate` does for the
    mode. A run whose own calls disagreed records a list, which never matches.
    """
    missing = [k for k in RETRIEVAL_PINS
               if ca.get(k) is None or cb.get(k) is None]
    if missing:
        print(f"\n  ! not recorded by both runs: {', '.join(missing)}, so "
              f"whether the arms used the same retriever there cannot be "
              f"checked.")
    differing = [k for k in RETRIEVAL_PINS if k not in missing
                 and ca.get(k) != cb.get(k)]
    mixed = [k for k in RETRIEVAL_PINS if k not in missing
             and (isinstance(ca.get(k), list) or isinstance(cb.get(k), list))]
    if not differing and not mixed:
        return 0
    for k in sorted(set(differing) | set(mixed)):
        print(f"\n  ! {k} differs: {la} {ca.get(k)}, {lb} {cb.get(k)}. The "
              f"arms did not search the same way, so these flips are not a "
              f"measurement of the change.")
    if allow:
        print("    --allow-retrieval-mismatch given; reporting anyway.")
        return 0
    print("    Re-run both arms against the same retriever, or pass "
          "--allow-retrieval-mismatch to report anyway.")
    return 2


def calibration_block(ca: dict, cb: dict, la: str, lb: str, pa: int, pb: int,
                      scored: int, flips: int, stable_near: list[str],
                      picked: dict | None = None) -> str:
    """The set's CALIBRATION.md entry for this pair, ready to append.

    A band is only quotable against the configuration it was measured on, and
    observed bands have moved by a factor of three across a fortnight of
    ordinary work. So the block records every pin that has to match, and a
    reader compares them rather than trusting the number.
    """
    rows = [f"| {k} | {ca.get(k) if ca.get(k) == cb.get(k) else f'{ca.get(k)} / {cb.get(k)}'} |"
            for k in COMPARABLE]
    return "\n".join([
        f"## {ca.get('datasetVersion')} / judge v{ca.get('judgeVersion')} "
        f"/ {ca.get('answererModel')} answerer",
        "",
        f"Measured {time.strftime('%Y-%m-%d')} from `{la}` and `{lb}`.",
        "",
        *([f"Slice: `{picked['name'] or ', '.join(picked['tags'])}`, "
           f"{len(picked['qids'])} cases. Quote this band only for runs of this "
           "same slice; it says nothing about the whole set or another slice.", ""]
          if picked else []),
        "| pin | value |",
        "| --- | --- |",
        *rows,
        "",
        f"- **Flips: {flips}** over {scored} cases scored in both arms.",
        f"- Passed {pa} and {pb}, a difference of {pb - pa:+d} with no change "
        f"between the arms.",
        f"- Stable near_match: {len(stable_near)}"
        + (f" ({', '.join(stable_near)})" if stable_near else ""),
        "",
        "Quote this band only for a run whose pins above all match. One that "
        "differs in any of them is a different measurement.",
        "",
    ])


def targeted_report(args: argparse.Namespace, A: dict, B: dict,
                    la: str, lb: str, C: dict | None = None) -> None:
    """Judge a targeted fix on the cases it aimed at, not on the set total.

    The set-total flip count is the right instrument for a broad change and the
    wrong one for a narrow fix: a change that repairs three cases on a 49-case
    set moves the total by three, which is inside the noise band a same-config
    A/A already produces. Read that way, a mechanically-verified fix reports as
    no effect. Splitting targeted from untargeted recovers the signal, at the
    cost of requiring the targets to be named in advance -- which is the point,
    since choosing them afterwards is choosing the answer.
    """
    raw = args.targets
    path = Path(raw)
    names = (path.read_text().split() if path.exists()
             else [t.strip() for t in raw.split(",")])
    targets = [t for t in names if t]

    unknown = [t for t in targets if t not in A]
    if unknown:
        print(f"\nnot in the run: {', '.join(unknown)}")
    targets = [t for t in targets if t in A]

    print(f"\ntargeted cases ({len(targets)})\n{'-' * 22}")
    fixed = still = broke = 0
    for q in targets:
        was, now = A[q]["passed"], B[q]["passed"]
        if was is False and now:
            fixed += 1
            mark = "FIXED"
        elif was is False and now is False:
            still += 1
            mark = "still failing"
        elif was and now is False:
            broke += 1
            mark = "BROKE"
        else:
            mark = "was already passing"
        print(f"  {mark:<20} {q}  ({A[q]['verdict']} -> {B[q]['verdict']})")
    print(f"\n  {fixed} fixed, {still} still failing, {broke} broken")

    other = [q for q in A if q not in targets]
    o_better = [q for q in other if A[q]["passed"] is False and B[q]["passed"]]
    o_worse = [q for q in other if A[q]["passed"] and B[q]["passed"] is False]
    o_flips = len(o_better) + len(o_worse)

    print(f"\nuntargeted cases ({len(other)})\n{'-' * 22}")
    print(f"  {o_flips} flipped  ({len(o_better)} better, {len(o_worse)} worse)")
    for q in o_worse:
        print(f"    worse:  {q}")
    for q in o_better:
        print(f"    better: {q}")

    band = args.noise_band
    if band is None:
        print("\n  no --noise-band given, so whether that is noise is unknown."
              "\n  run an A/A and pass its flip count.")
    elif o_flips <= band:
        print(f"\n  within the measured noise band of {band}, so consistent with"
              f"\n  the fix having no untargeted effect.")
    elif not o_worse:
        # Saying "investigate before accepting" when every flip is an improvement
        # is a false alarm, and an acceptance check that cries wolf is one people learn to
        # click through. The count still exceeds the band, which is worth saying;
        # the direction is what changes what to do about it.
        print(f"\n  above the measured noise band of {band}, but every untargeted"
              f"\n  flip is an improvement. Nothing to revert; confirm below that"
              f"\n  they reproduce, then claim them.")
    else:
        print(f"\n  ABOVE the measured noise band of {band}, and {len(o_worse)} of the"
              f"\n  flips are regressions. Investigate those before accepting.")

    # The band counts flips. It does not ask WHICH cases flipped, and that is
    # the hole: noise scatters, so an untargeted case that breaks in two
    # independent post-edit arms is not noise no matter how small the count is.
    #
    # This is not hypothetical. A change that added a `units_sold` measure fixed
    # all three of its targets and broke `ecom_return_rate` in both post arms --
    # agents reached for the new measure as the return-rate denominator, which
    # excludes cancelled lines. Five untargeted flips against a band of seven,
    # so the band accepted it. Two arms make the same regression obvious.
    if C is not None:
        c_worse = {q for q in other
                   if A[q]["passed"] and q in C and C[q]["passed"] is False}
        c_better = {q for q in other
                    if A[q]["passed"] is False and q in C and C[q]["passed"]}
        repro_worse = sorted(set(o_worse) & c_worse)
        repro_better = sorted(set(o_better) & c_better)
        print(f"\nreproducibility ({len(other)} untargeted, second post arm)"
              f"\n{'-' * 22}")
        if repro_worse:
            print(f"  {len(repro_worse)} REGRESSED IN BOTH post arms -- not noise:")
            for q in repro_worse:
                print(f"    {q}")
        else:
            print("  no untargeted case broke in both post arms")
        if repro_better:
            print(f"  {len(repro_better)} improved in both arms (an unclaimed win):")
            for q in repro_better:
                print(f"    {q}")
        one_armed = sorted((set(o_worse) | set(o_better))
                           - set(repro_worse) - set(repro_better))
        if one_armed:
            print(f"  {len(one_armed)} flipped in one arm only, so noise: "
                  f"{', '.join(one_armed)}")
        if repro_worse:
            print("\n  DO NOT ACCEPT on the band alone. The targets are fixed,"
                  "\n  but the change also causes a reproducible regression."
                  "\n  Either narrow the edit or take the trade knowingly.")
    else:
        print("\n  only one post-edit arm, so a reproducible regression cannot be"
              "\n  told from a noise flip. Pass --b2 with a second arm.")


def restrict(runs: dict[str, dict[str, dict[str, Any]]],
             qids: list[str]) -> list[str]:
    """Limit every run to `qids`, in place. Returns '<label>: <qid>' for each
    qid a run does not hold, which the caller refuses: a slice compared against
    a run that never scored part of it is not the same slice."""
    missing = [f"{label}: {q}" for label, D in runs.items() for q in qids if q not in D]
    for D in runs.values():
        for q in list(D):
            if q not in qids:
                del D[q]
    return missing


def incomparable(A: dict[str, dict[str, Any]], B: dict[str, dict[str, Any]]) -> dict[str, str]:
    """qid -> why, for cases whose question or key differs between the runs.

    A field either run did not record (a run older than the field) is not a
    difference: there is nothing to compare, and refusing would void every
    stored run at once.
    """
    out = {}
    for q in sorted(set(A) & set(B)):
        for field, what in (("question_sha", "question"), ("golden_revision", "golden revision")):
            va, vb = A[q].get(field), B[q].get(field)
            if va is not None and vb is not None and va != vb:
                out[q] = f"{what} {va} -> {vb}"
                break
    return out


def retrieval_report(args: argparse.Namespace, la: str, lb: str, phases: list[Any]) -> int:
    """Two retrieval replays, required answer by required answer."""
    from retrieval_replay import compare, fmt_compare
    if phases != ["replay", "replay"]:
        print(f"one run is a retrieval replay and the other is not ({phases[0]}, {phases[1]}): "
              "this comparison needs two retrieval replays.")
        return 2
    ca, cb = config(args.a), config(args.b)
    if ca.get("datasetSha") != cb.get("datasetSha"):
        print("note: the two replays ran different versions of the set; targets whose search "
              "or label changed are set aside")
    A = [json.loads(x) for x in (args.a / "results.jsonl").read_text().splitlines() if x.strip()]
    B = [json.loads(x) for x in (args.b / "results.jsonl").read_text().splitlines() if x.strip()]
    qids = None
    if args.slice or args.tag:
        if not args.set_dir:
            print("--slice and --tag need --set, to read the set's slices.json and tags")
            return 2
        cases = [json.loads(x) for x in
                 (args.set_dir / "cases.jsonl").read_text().splitlines() if x.strip()]
        qids = slices.resolve(args.set_dir, cases, args.slice, args.tag)["qids"]
    print("\n".join(fmt_compare(compare(A, B, qids), la, lb)))
    return 0


def speed_report(args: argparse.Namespace, la: str, lb: str, phases: list[Any]) -> int:
    """Two query replays, query by query: rows first, then speed."""
    from query_replay import compare, fmt_compare, load_rows
    if phases != ["query-replay", "query-replay"]:
        print(f"one run is a query replay and the other is not ({phases[0]}, {phases[1]}): "
              "a speed comparison needs two query replays.")
        return 2
    ca, cb = config(args.a), config(args.b)
    for k in ("environment", "package", "repeats"):
        if ca.get(k) != cb.get(k):
            print(f"note: {k} differs ({ca.get(k)} vs {cb.get(k)})")
    from query_replay import data_moved
    from boxes.decide_rules import LATENCY_BAND, MIN_DELTA_MS

    def summary(run: Path) -> dict[str, Any]:
        try:
            return json.loads((run / "summary.json").read_text())
        except (OSError, ValueError):
            return {}
    band = args.latency_band or cb.get("latencyBand") or LATENCY_BAND
    sa, sb = summary(args.a), summary(args.b)
    # The comparison the recorder made, when the newer replay compared with
    # this one: the same moved sources and the same touched sources.
    recorded = sb.get("compare") or {}
    if (recorded.get("baseline") == args.a.name and not (args.slice or args.tag)
            and args.latency_band in (None, recorded.get("band"))):
        print(f"{la}: version {(ca.get('packageVersion') or {}).get('id') or 'working copy'}    "
              f"{lb}: version {(cb.get('packageVersion') or {}).get('id') or 'working copy'}")
        print("(the comparison recorded when the newer replay ran)")
        print("\n".join(fmt_compare(recorded, la, lb)))
        return 1 if recorded.get("blocked") else 0
    A = load_rows(args.a, [json.loads(x) for x in (args.a / "results.jsonl").read_text().splitlines() if x.strip()])
    B = load_rows(args.b, [json.loads(x) for x in (args.b / "results.jsonl").read_text().splitlines() if x.strip()])
    if args.slice or args.tag:
        if not args.set_dir:
            print("--slice and --tag need --set, to read the set's slices.json and tags")
            return 2
        cases = [json.loads(x) for x in
                 (args.set_dir / "cases.jsonl").read_text().splitlines() if x.strip()]
        keep = set(slices.resolve(args.set_dir, cases, args.slice, args.tag)["qids"])
        A = [r for r in A if r["qid"] in keep]
        B = [r for r in B if r["qid"] in keep]
    va = (ca.get("packageVersion") or {}).get("id") or "working copy"
    vb = (cb.get("packageVersion") or {}).get("id") or "working copy"
    print(f"{la}: version {va}    {lb}: version {vb}")
    # As the recorder compares (query_replay.replay): moved from the two
    # replays' source counts, and the sources the edit touched (--touched).
    c = compare(A, B, band, MIN_DELTA_MS, data_moved(sa.get("source_rows"), sb.get("source_rows")),
                touched={x.strip() for x in args.touched.split(",") if x.strip()} if args.touched is not None else None)
    print("\n".join(fmt_compare(c, la, lb)))
    return 1 if c["blocked"] else 0


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--a", type=Path, required=True)
    p.add_argument("--b", type=Path, required=True)
    p.add_argument("--label-a", default=None)
    p.add_argument("--label-b", default=None)
    p.add_argument("--targets", default=None,
                   help="comma-separated qids the change was meant to fix, or a "
                        "file with one per line. Declare them BEFORE the run.")
    p.add_argument("--b2", type=Path, default=None,
                   help="a SECOND post-edit arm. With it, an untargeted "
                        "case that breaks in both is reported as a real "
                        "regression rather than counted against the band.")
    p.add_argument("--noise-band", type=int, default=None,
                   help="flips your A/A measured. Untargeted flips at or below "
                        "this are consistent with noise.")
    p.add_argument("--allow-retrieval-mismatch", action="store_true",
                   help="report a pair whose arms used different retrievers. "
                        "The flips are then not a measurement of the change; "
                        "say so wherever the number is quoted.")
    p.add_argument("--set", dest="set_dir", type=Path, default=None,
                   help="the set directory; needed with --slice or --tag")
    slices.add_arguments(p)
    p.add_argument("--latency-band", type=float, default=None,
                   help="for two query replays: a change under this fraction is noise")
    p.add_argument("--touched", default=None,
                   help="for two query replays: the sources the edit changed, comma-separated, as "
                        "query-replay --touched; a result the row limit cut off blocks only on these")
    p.add_argument("--calibration", action="store_true",
                   help="print the set's CALIBRATION.md entry for this pair, "
                        "ready to append. Use it on an A/A.")
    a_args = p.parse_args()

    la = a_args.label_a or a_args.a.name
    lb = a_args.label_b or a_args.b.name
    phases = [config(r).get("phase") for r in (a_args.a, a_args.b)]
    if "query-replay" in phases:
        return speed_report(a_args, la, lb, phases)
    if "replay" in phases:
        return retrieval_report(a_args, la, lb, phases)
    A, B = verdicts(a_args.a), verdicts(a_args.b)
    B2 = verdicts(a_args.b2) if a_args.b2 else None
    picked = None
    if a_args.slice or a_args.tag:
        if not a_args.set_dir:
            print("--slice and --tag need --set, to read the set's slices.json and tags")
            return 2
        cases = [json.loads(x) for x in
                 (a_args.set_dir / "cases.jsonl").read_text().splitlines() if x.strip()]
        picked = slices.resolve(a_args.set_dir, cases, a_args.slice, a_args.tag)
        runs = {la: A, lb: B, **({"b2": B2} if B2 is not None else {})}
        missing = restrict(runs, picked["qids"])
        if missing:
            print(f"a run did not score every case of the slice ({len(missing)}):")
            for m in missing[:10]:
                print(f"  {m}")
            return 1
        print(f"limited to {picked['name'] or 'tags ' + ', '.join(picked['tags'])}: "
              f"{len(picked['qids'])} case(s)")

    moved = incomparable(A, B)
    if moved:
        print(f"set aside, the case changed between the runs ({len(moved)}):")
        for q, why in moved.items():
            print(f"  {q}: {why}")
        for D in (A, B) + ((B2,) if B2 is not None else ()):
            for q in moved:
                D.pop(q, None)

    only_a, only_b = sorted(set(A) - set(B)), sorted(set(B) - set(A))
    if only_a or only_b:
        print(f"the runs do not cover the same cases: "
              f"{len(only_a)} only in {la}, {len(only_b)} only in {lb}")
        for q in (only_a + only_b)[:10]:
            print(f"  {q}")
        return 1

    shared = sorted(A)
    both_pass = [q for q in shared if A[q]["passed"] and B[q]["passed"]]
    both_fail = [q for q in shared
                 if A[q]["passed"] is False and B[q]["passed"] is False]
    a_only = [q for q in shared
              if A[q]["passed"] and B[q]["passed"] is False]
    b_only = [q for q in shared
              if A[q]["passed"] is False and B[q]["passed"]]
    unscored = [q for q in shared
                if A[q]["passed"] is None or B[q]["passed"] is None]

    flips = len(a_only) + len(b_only)
    scored = len(shared) - len(unscored)

    print(f"\n{la}  vs  {lb}\n{'=' * (len(la) + len(lb) + 6)}")
    print(f"{len(shared)} cases, {scored} scored in both, {len(unscored)} not\n")

    # Over the cases scored in BOTH arms, so the numerator and the printed
    # denominator describe the same set (this once printed 19 / 17).
    both = [q for q in shared if q not in unscored]
    pa = len([q for q in both if A[q]['passed']])
    pb = len([q for q in both if B[q]['passed']])
    print(f"  {la:<24} {pa:>3} / {scored} passed")
    print(f"  {lb:<24} {pb:>3} / {scored} passed")
    print(f"  {'difference':<24} {pb - pa:>+3}\n")

    print(f"  passed in both         {len(both_pass):>3}")
    print(f"  failed in both         {len(both_fail):>3}")
    print(f"  flipped                {flips:>3}"
          f"  ({flips / scored * 100:.0f}% of scored)" if scored else "")
    print(f"    {la} only            {len(a_only):>3}")
    print(f"    {lb} only            {len(b_only):>3}")
    if unscored:
        # Broken out rather than lumped as "unscored", because the two mean
        # different things: near_match is the judge saying the answer is
        # arguable, needs_human is it declining to say anything. Excluding both
        # from the band is right; hiding how many there were is not, since a
        # rising near_match count is a rubric going vague.
        def why(q: str) -> str:
            for v in (A[q]["verdict"], B[q]["verdict"]):
                if v in NEITHER:
                    return v
            return "not scored"
        tally: dict[str, int] = {}
        for q in unscored:
            tally[why(q)] = tally.get(why(q), 0) + 1
        print(f"  neither pass nor fail  {len(unscored):>3}"
              f"  ({', '.join(f'{v} {k}' for k, v in sorted(tally.items()))})")

    if a_only or b_only:
        print(f"\nthe disagreement set\n--------------------")
        print("  Read these before averaging them. A flip is a case where the "
              "agent found\n  two paths and the model did not make one of them "
              "obviously right, which is\n  a model-quality signal and a "
              "matched pair: same question, same model, one\n  right answer "
              "and one wrong one. The band says how much movement there is;\n"
              "  these say what it IS.\n")
        # The verdicts and the query diff, never the judge's reason: it quotes
        # the key, and the conductor reads this console.
        for q in a_only + b_only:
            print(f"  {q}\n     {la}: {A[q]['verdict']}  ->  "
                  f"{lb}: {B[q]['verdict']}")
            print(query_diff(A[q], B[q], la, lb))

    if a_args.targets:
        targeted_report(a_args, A, B, la, lb, B2)

    # Stable on both sides: the judge is not hedging at random, it is saying
    # the model cannot distinguish two readings the question does. That is a
    # coverage finding for eval-diagnose, which selects no_match by default and
    # so never sees these.
    stable_near = sorted(q for q in shared
                         if A[q]["verdict"] == "near_match"
                         and B[q]["verdict"] == "near_match")
    if stable_near:
        print(f"\nstable near_match ({len(stable_near)})\n"
              f"{'-' * 20}")
        print("  near_match in BOTH arms, so not judge noise. Each is a "
              "coverage gap, not a rubric to soften:")
        for q in stable_near:
            print(f"    {q}")
        print(f"  diagnose.py --only {','.join(stable_near)} "
              f"--verdicts near_match")

    cfg_a, cfg_b = config(a_args.a), config(a_args.b)
    for line in pin_report(cfg_a, cfg_b):
        print(line)

    gate = max(retrieval_gate(cfg_a, cfg_b, la, lb,
                              a_args.allow_retrieval_mismatch),
               retrieval_pins_gate(cfg_a, cfg_b, la, lb,
                                   a_args.allow_retrieval_mismatch))
    completeness_note(cfg_a, cfg_b, la, lb, A, B)

    ca, cb = cost(a_args.a), cost(a_args.b)
    print(f"\ncost\n----")
    print(f"  {la:<24} ${ca['usd']:.2f}  {ca['turns']:.0f} turns  "
          f"{ca['seconds'] / 60:.0f} min")
    print(f"  {lb:<24} ${cb['usd']:.2f}  {cb['turns']:.0f} turns  "
          f"{cb['seconds'] / 60:.0f} min")

    if a_args.calibration:
        print("\n--- CALIBRATION.md entry, append to the set "
              "---------------------\n")
        print(calibration_block(cfg_a, cfg_b, la, lb, pa, pb, scored, flips,
                                stable_near, picked))

    return gate


if __name__ == "__main__":
    sys.exit(main())
