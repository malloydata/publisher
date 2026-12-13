#!/usr/bin/env python3
"""Check an edit's runs against the acceptance rules, in one command. Stdlib only.

  python3 eval.py accept --set <set-dir> --run tip-01 --run tip-02 \
      [--baseline record [--baseline more-01 ...]] [--targets q1,q2] [--replay accept-01] [--final]

It checks what reference/acceptance-check.md states as rules and a script can
decide, over the cases the candidate runs answered. Evidence is POOLED: every
baseline run (`--baseline`, repeated, plus `--aa`) is one side, every candidate
run (`--run`, repeated) the other, and a case counts once per run that scored it.

  twice          at least two different candidate runs of one model (the same
                 run named twice, the baseline named as a candidate, or
                 candidates whose model content differs, is refused)
  score rises    the decision. Over every dev question both sides scored,
                 targets included, the pass rate pooled over tries on each
                 side is higher on the candidate, and net is above 0. A
                 question is GAINED when it passes a larger share of its
                 tries with the candidate, LOST when a smaller one; net is
                 gained minus lost. A drop rejects, whatever the targets did
  holdout held   no holdout question that passed every one of 3 or more
                 baseline tries fails 2 or more candidate tries
  targets tried  each target has 3 tries on each side (5 when it is the
                 edit's only target); until then the check asks for reruns.
                 Their pooled pass rate is reported and decides nothing by
                 itself. A target that passed every candidate try is solved;
                 one that passed some (2 of 3) is still open. Default
                 targets: the cases a baseline run did not pass. Only dev
                 cases (or cases with no split) can be targets
  regressions    a stable pass (it passed every one of 3 or more baseline
                 tries) regresses when it fails 2 or more of its candidate
                 attempts. A failure is any verdict that is not a pass,
                 near_match included. A case voided on every candidate try
                 is rerun; with --final it makes the check inconclusive. One
                 that failed once (2 of 3) is rerun on the candidate until it
                 has 6 tries; failing once in those is noise. A case short of
                 3 baseline tries is rerun on the baseline first; one that
                 fails on the baseline too is unstable on both, never a
                 regression. A dev regression does not reject: it is listed,
                 and it makes the conductor explain the edit
  both splits    the candidates answered holdout cases as well as dev, when the
                 set has holdout. A case with no split is a dev case
  one change     the runs differ from the baseline only in the model: same
                 judge, judge prompt, answerer, turn cap and effort
  rows held      a query replay of the edit changed no stored answer (--replay)

EXPLAIN. The result's `explain` names each trigger that fired and its
questions: `movement` (lost is at least CHURN_LOST_PER_NET times net),
`easy_lost` (a dev regression), `critical_lost` (a lost case tagged
`critical`). `R decide` adds `flip` and refuses to record "kept" while any
fired, until the conductor writes one explanation of the trade.

MORE RUNS NEEDED. When a target has fewer tries than it needs on a side, or a
case that passed before failed with the candidate and has not had its reruns,
the check cannot say yet. It exits 4 and names what to rerun on each model
(`rerun` in the result). Rerun those cases, then check again with every run
named. With `--final` nothing is pending: a pass rate that rose on too few
tries makes the edit INCONCLUSIVE (exit 5), which is not a rejection, and a
case that failed once stays noise.

A case whose question or key changed since the baseline is SET ASIDE: it is
in no rule, and as a target it is dropped and listed, so a key correction
alone never reads as a fix.

A case on the `test` split is left out of every rule. It is the number that is
reported, so no decision may be made on it.

Every check that decides (kept, rejected or inconclusive) is appended to
<set>/attempts.jsonl (attempts.py): what was tried, on which cases, and how it
went. That file is what the next edit reads.

It decides nothing a rule cannot: a judge's verdict is taken as given, and a
suspect golden (read `doubtedGoldens` in run.json) is cleared when a
candidate run matched it exactly, and held for repair when the judge doubted
it on a baseline run too (it then blocks only itself). One doubted only on
the candidate counts as the edit's loss where it was lost: the edit is kept
if it passes anyway, with the question held for repair, and the check halts
only when the decision hinges on it.
Exit 0 kept, 1 rejected, 3 could not check (a run that is not there or did
not finish, the same run named twice, candidates that served different
models), 4 more runs needed, 5 inconclusive. The result is written to
<workdir>/acceptances/ (and to --result), with a checkpoint commit message that
names the runs.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import datetime
import json
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import attempts  # noqa: E402
import config  # noqa: E402
import run_index  # noqa: E402
from flip_table import (COMPARABLE, MODEL_PINS, SET_PINS, config as run_config,  # noqa: E402
                        incomparable, verdicts)
from ledger import read_jsonl  # noqa: E402
import ledger  # noqa: E402


class CannotCheck(Exception):
    """The check could not be made at all. Exit 3, never 1: a 1 says a rule failed."""


# Settings that change what an answer run measures and are not the model. They
# sit beside flip_table's COMPARABLE rather than in it: a noise band quoted
# across two turn caps is still a band, but an edit accepted across them is
# two changes. `packageSkillsSha` is deliberately absent: a package skill is
# part of the model's repository and an edit may be to it. A pin one side never
# recorded is not counted as moved, so a record made before the pin compares.
RUN_SETTINGS = ("maxTurns", "judgePromptSha", "effort")


def resolve(cfg: config.Config, name: str, kind: str = "run") -> pathlib.Path:
    """A run by label or path; `record` is the main line's newest full run."""
    if name == "record":
        import run_store
        run_store.sync(cfg)
        r = run_index.record(run_index.set_runs(cfg), kind)
        if r is None:
            raise CannotCheck(f"no record run: no complete, full main-line {kind} in "
                              f"{cfg.workdir() / 'runs'}. Fix: run the whole set once, "
                              f"or pull the team's (eval.py pull)")
        return pathlib.Path(r["path"])
    p = pathlib.Path(name)
    p = p if p.is_dir() else cfg.workdir() / "runs" / name
    if not (p / "run.json").exists():
        raise CannotCheck(f"no run at {p}")
    # A run that did not finish (`latest` moved mid-run, cases left open after
    # --recover) is not a measurement of anything, whoever named it.
    status = run_config(p).get("status")
    if status != "complete":
        raise CannotCheck(f"{p.name} is {status!r}, not complete, so it measures nothing. "
                          f"Fix: name a run that finished, or run it again")
    return p


def distinct(baseline: pathlib.Path, candidates: list[pathlib.Path]) -> None:
    """Refuse one run counted twice. "Twice" is two measurements, not two names."""
    seen: dict[pathlib.Path, str] = {}
    for c in candidates:
        r = c.resolve()
        if r == baseline.resolve():
            raise CannotCheck(f"{c.name} is the baseline, so it cannot also be a candidate. "
                              f"Fix: name the runs made after the edit")
        if r in seen:
            raise CannotCheck(f"{c.name} is named twice. The rule is two runs, each with "
                              f"its own answers. Fix: run the edit a second time under "
                              f"another --label and name both")
        seen[r] = c.name


# The pins that name the model's bytes, by name and how to read each.
MODEL_CONTENT = (
    ("packageVersion.contentHash", lambda r: (r.get("packageVersion") or {}).get("contentHash")),
    ("packageSha", lambda r: r.get("packageSha")),
    ("modelSha", lambda r: r.get("modelSha")))


def one_model(candidates: list[pathlib.Path]) -> None:
    """Refuse candidates that served different models. "Twice" is two runs of ONE
    edit: a run of edit A and a run of edit B are one measurement of each.

    Compared on every content pin all the candidates recorded. `modelGitSha` is
    not one: the commit moves with unrelated changes in the repository.
    """
    shared = [(k, [get(run_config(c)) for c in candidates]) for k, get in MODEL_CONTENT]
    shared = [(k, vs) for k, vs in shared if None not in vs]
    if not shared:
        raise CannotCheck(f"none of {', '.join(c.name for c in candidates)} records the model's "
                          f"content ({', '.join(k for k, _ in MODEL_CONTENT)}), so they cannot "
                          f"be shown to be runs of one edit. Fix: run the edit with "
                          f"eval.py run, which records modelSha")
    for k, vs in shared:
        if len(set(vs)) > 1:
            raise CannotCheck(f"the candidates served different models: {k} is "
                              + ", ".join(f"{v} in {c.name}" for c, v in zip(candidates, vs))
                              + ". Two runs of one edit share it. Fix: name runs of the same "
                                "edit, or run this edit a second time")


def same_measurement(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Do two runs share every pin, the model's included, and the same cases?

    The model is the same when the served package's content hash is the same.
    The repository's commit is only consulted when a run has no content hash:
    in a repository that holds more than the model, the commit moves with every
    unrelated change, and two runs of one unchanged package then never pair.
    Measured: two nights of one package, identical in every other pin, differed
    in `modelGitSha` alone.
    """
    def content(r: dict[str, Any]) -> Any:
        return (r.get("packageVersion") or {}).get("contentHash")
    same_content = content(a) is not None and content(a) == content(b)
    pins = [k for k in (*COMPARABLE, *RUN_SETTINGS) if not (same_content and k == "modelGitSha")]
    return (all(a.get(k) == b.get(k) for k in pins)
            and (a.get("slice") or {}).get("qids") == (b.get("slice") or {}).get("qids"))


def find_aa(cfg: config.Config, baseline: pathlib.Path) -> pathlib.Path | None:
    """A second run of the baseline: the newest other complete main-line run
    with its exact pins. Two nights with no edit between them are one."""
    base = run_config(baseline)
    fits = [r for r in run_index.set_runs(cfg)
            if r["kind"] in ("run", "slice") and r.get("status") == "complete"
            and not r.get("experiment")
            and pathlib.Path(r["path"]).resolve() != baseline.resolve()
            and same_measurement(base, run_config(pathlib.Path(r["path"])))]
    best = max(fits, key=lambda r: (r.get("started") or "", r["run"]), default=None)
    return pathlib.Path(best["path"]) if best else None


def unstable_cases(B: dict[str, dict[str, Any]], A2: dict[str, dict[str, Any]]) -> list[str]:
    """The cases two runs of one configuration disagree on."""
    return sorted(q for q in set(B) & set(A2)
                  if None not in (B[q]["passed"], A2[q]["passed"])
                  and B[q]["passed"] != A2[q]["passed"])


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


def tally(runs: dict[str, dict[str, dict[str, Any]]], q: str) -> tuple[int, int]:
    """(failures, attempts) of a case over runs. An attempt is any verdict; a
    failure is any verdict that is not a pass, near_match included, as a
    target must pass outright."""
    att = [v[q] for v in runs.values() if q in v and v[q].get("verdict") is not None]
    return sum(x["passed"] is not True for x in att), len(att)


# A set of one group (every question working, sizing-a-set.md) has no holdout
# to check: the rule is skipped, and says so in plain words.
NO_HOLDOUT = "No holdout: this set has one group, so this check is skipped"


def check(cfg: config.Config, baseline: pathlib.Path | list[pathlib.Path], candidates: list[pathlib.Path],
          targets: list[str] | None, replay: pathlib.Path | None,
          aa: pathlib.Path | None = None, final: bool = False) -> dict[str, Any]:
    bases = list(baseline) if isinstance(baseline, list) else [baseline]
    bases += [aa] if aa is not None else []
    split = {c["qid"]: c.get("split") for c in ledger.read_cases(cfg.set_dir)}
    held_out = {q for q, s in split.items() if s == "test"}

    def decided_on(v: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
        return {q: x for q, x in v.items() if q not in held_out}
    # Keyed by the full resolved path: two runs in different directories can
    # share a last directory name, and keyed by it they collapsed into one.
    def key(p: pathlib.Path) -> str:
        return str(p.resolve())
    shown = {key(p): p.name for p in [*bases, *candidates]}
    Bs = {key(b): decided_on(verdicts(b)) for b in bases}
    B = Bs[key(bases[0])]
    runs = {key(c): decided_on(verdicts(c)) for c in candidates}
    answered = sorted(set().union(*[set(v) for v in runs.values()]))
    unstable: set[str] = set()
    for v in list(Bs.values())[1:]:
        unstable |= set(unstable_cases(B, v))
    # A case whose question or key changed since the baseline compares with
    # nothing. As a target, a key correction alone would read as a fix.
    moved = {name: incomparable(B, C) for name, C in runs.items()}
    set_aside = set().union(*[set(m) for m in moved.values()])
    named = targets is not None
    if targets is None:
        targets = [q for q in answered if any(q in v and v[q]["passed"] is not True
                                              and v[q].get("verdict") is not None for v in Bs.values())]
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
    def doubts(rs: list[pathlib.Path]) -> set[str]:
        return {d.get("qid") for r in rs for d in run_config(r).get("doubtedGoldens") or [] if d.get("qid")}
    doubted_all = sorted(doubts(candidates))
    in_base = doubts(bases)
    matched = {q: sorted(shown[n] for n, v in runs.items() if q in v and v[q]["passed"] is True)
               for q in doubted_all}
    held = sorted(q for q in doubted_all if not matched[q] and q in in_base)
    # A question set aside (its key changed since the baseline) compares with
    # nothing, so its doubt neither halts nor holds the edit.
    doubted = [q for q in doubted_all if not matched[q] and q not in in_base and q not in set_aside]
    held_targets = sorted(q for q in targets if q in held)
    targets = [q for q in dict.fromkeys(targets)
               if q not in set_aside and q not in not_dev and q not in held]
    rules: dict[str, dict[str, Any]] = {}
    rules["twice"] = {"ok": len(candidates) >= 2,
                      "detail": f"{len(candidates)} candidate run(s)"}

    # Targets: each needs MIN_ATTEMPTS tries on each side
    # (MIN_ATTEMPTS_ONE_TARGET when it is the only one) before the check
    # decides; until then it asks for reruns of the ones short of it. Their
    # pooled pass rate is reported, and no longer decides by itself: the
    # score over every dev question does ("score rises", below).
    need = MIN_ATTEMPTS_ONE_TARGET if len(targets) == 1 else MIN_ATTEMPTS
    short_base = [q for q in targets if tally(Bs, q)[1] < need]
    short_cand = [q for q in targets if tally(runs, q)[1] < need]
    fb = sum(tally(Bs, q)[0] for q in targets)
    nb = sum(tally(Bs, q)[1] for q in targets)
    fc = sum(tally(runs, q)[0] for q in targets)
    nc = sum(tally(runs, q)[1] for q in targets)
    rate_b = (nb - fb) / nb if nb else None
    rate_c = (nc - fc) / nc if nc else None
    solved = [q for q in targets if tally(runs, q)[1] and not tally(runs, q)[0]]
    still_open = [f"{q} ({tally(runs, q)[1] - tally(runs, q)[0]} of {tally(runs, q)[1]})" for q in targets
                  if 0 < tally(runs, q)[0] < tally(runs, q)[1]]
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

    # Regressions: a stable pass (it passed MIN_ATTEMPTS or more baseline
    # tries, every one) that fails 2 or more candidate tries, so it passes at
    # most 1 of 3. Failing once (2 of 3) is rerun on the candidate until it
    # has REGRESSION_ATTEMPTS tries; failing once in those is noise. A dev
    # regression is a loss on an easy question: listed, and the conductor
    # must explain the edit to keep it. A holdout regression rejects.
    regressions, noise, suspects, suspect_base, unstable_both = [], [], [], [], []
    suspect_cand: list[str] = []
    unmeasured: list[str] = []
    regressed: set[str] = set()
    for q in answered:
        if q in targets or q in set_aside or q in held:
            continue
        if q in doubted:
            # Worst case, decided now: a rerun against a doubted key measures
            # nothing. A holdout one that passed every base try counts as a
            # holdout regression; a dev one counts in the score by its results.
            seen = [v[q]["passed"] for v in Bs.values() if q in v and v[q].get("verdict") is not None]
            f, n = tally(runs, q)
            if split.get(q) == "holdout" and seen and all(x is True for x in seen) and f:
                regressions.append(f"{q} ({f} of {n} candidate attempts failed, key doubted)")
                regressed.add(q)
            continue
        seen = [v[q]["passed"] for v in Bs.values() if q in v and v[q].get("verdict") is not None]
        # A candidate failure is any verdict that is not a pass, near_match
        # included, as tally() counts it. A void (no verdict: out of turns,
        # unreadable judge) measures nothing, so a case voided on every
        # candidate try is unmeasured, never a pass.
        f, n = tally(runs, q)
        if seen and all(x is True for x in seen) and not n:
            unmeasured.append(q)
            continue
        if not seen or not all(x is True for x in seen):
            # It failed on the base too: unstable on both, never a regression.
            if seen and f and any(x is True for x in seen):
                unstable_both.append(f"{q} (passed {sum(x is True for x in seen)} of {len(seen)} before, "
                                     f"{n - f} of {n} with it)")
            continue
        stable = len(seen) >= MIN_ATTEMPTS
        if f >= REGRESSION_FAILS and (stable or final):
            regressions.append(f"{q} ({f} of {n} candidate attempts failed)")
            regressed.add(q)
        elif f and not final and (f >= REGRESSION_FAILS or n < REGRESSION_ATTEMPTS):
            # Not yet known to be a stable pass, or failed once: more tries.
            suspects.append(q)
            if not stable:
                suspect_base.append(q)
            if f < REGRESSION_FAILS:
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
              and q not in held and tally(Bs, q)[1] and tally(runs, q)[1]]

    def share(side: dict[str, dict[str, dict[str, Any]]], q: str) -> float:
        f, n = tally(side, q)
        return (n - f) / n
    gained = [q for q in scored if share(runs, q) > share(Bs, q)]
    lost = [q for q in scored if share(runs, q) < share(Bs, q)]
    net = len(gained) - len(lost)
    sfb = sum(tally(Bs, q)[0] for q in scored)
    snb = sum(tally(Bs, q)[1] for q in scored)
    sfc = sum(tally(runs, q)[0] for q in scored)
    snc = sum(tally(runs, q)[1] for q in scored)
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
    critical = {c["qid"] for c in ledger.read_cases(cfg.set_dir) if CRITICAL_TAG in (c.get("tags") or [])}
    easy = [r.split(" (")[0] for r in regressions if r not in holdout_regressions]
    triggers = {k: v for k, v in (
        ("movement", lost if lost and len(lost) >= CHURN_LOST_PER_NET * max(net, 0) else []),
        ("easy_lost", easy),
        ("critical_lost", [q for q in lost if q in critical])) if v}
    has_holdout = "holdout" in split.values()
    splits = {split.get(q) or "dev" for q in answered}   # no split field is a dev case
    rules["both splits"] = {"ok": not has_holdout or {"dev", "holdout"} <= splits,
                            "detail": (NO_HOLDOUT if not has_holdout else
                                       f"answered {', '.join(sorted(splits))}")}
    # Every pooled baseline, as well as every candidate, is held to the first
    # baseline's pins: a baseline judged by another model is another change.
    base_pins = run_config(bases[0])
    others = [*bases[1:], *candidates]
    other = sorted({k for c in others for k in COMPARABLE
                    if k not in MODEL_PINS + SET_PINS
                    and run_config(c).get(k) != base_pins.get(k)}
                   | {k for c in others for k in RUN_SETTINGS
                      if None not in (run_config(c).get(k), base_pins.get(k))
                      and run_config(c).get(k) != base_pins.get(k)})
    rules["one change"] = {"ok": not other,
                           "detail": "only the model moved" if not other else
                           f"also moved: {', '.join(other)}"}
    if replay is not None:
        s = json.loads((replay / "summary.json").read_text()) if (replay / "summary.json").exists() else {}
        c = s.get("compare")
        # A comparison over no query held nothing: every query errored, was
        # missing, or changed its text.
        rules["rows held"] = {"ok": bool(c) and not c.get("blocked") and c.get("compared", 0) > 0,
                              "detail": ("no comparison in that replay: run it with --baseline"
                                         if not c else f"{len(c['rows_changed'])} changed, "
                                         f"{len(c['broke'])} broke, "
                                         f"{len(c.get('missing') or [])} missing, over {c['compared']}")}
    # Does the decision hinge on a doubted question? Score the edit again
    # without the doubted ones: when that passes where the worst case failed,
    # the doubt decides, so the check halts.
    def score_ok(qs: list[str]) -> bool:
        g = sum(share(runs, q) > share(Bs, q) for q in qs)
        lo = sum(share(runs, q) < share(Bs, q) for q in qs)
        fb_ = sum(tally(Bs, q)[0] for q in qs)
        nb_ = sum(tally(Bs, q)[1] for q in qs)
        fc_ = sum(tally(runs, q)[0] for q in qs)
        nc_ = sum(tally(runs, q)[1] for q in qs)
        return bool(nb_ and nc_ and (nc_ - fc_) / nc_ > (nb_ - fb_) / nb_ and g - lo > 0)
    halt_why: list[str] = []
    if doubted and rules["score rises"]["ok"] is False and score_ok([q for q in scored if q not in doubted]):
        halt_why.append("net would be above 0 without the doubted question(s), and is not with them "
                        "counted as the edit's losses")
    doubted_holdout = [r for r in holdout_regressions if r.split(" (")[0] in doubted]
    if doubted_holdout and len(doubted_holdout) == len(holdout_regressions):
        halt_why.append("the holdout drops only on the doubted question(s)")
    halted = doubted if halt_why else []
    doubted_with_edit = [q for q in doubted if q not in halted]
    held_why = {**{q: "doubted before this edit too" for q in held},
                **{q: "doubted only with the edit" for q in doubted_with_edit}}
    if halted or any(r["ok"] is False for r in rules.values()):
        decision = "rejected"
    elif any(r["ok"] is None for r in rules.values()):
        decision = "inconclusive" if final else "more_runs"
    else:
        decision = "kept"
    fixed = solved

    def more_tries(side: dict[str, dict[str, dict[str, Any]]], q: str, base: bool) -> int:
        """How many more tries of `q` this side needs before the check can say."""
        goal = (need if q in targets else MIN_ATTEMPTS if base else
                MIN_ATTEMPTS if q in unmeasured else REGRESSION_ATTEMPTS)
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
                  "baseFailures": tally(Bs, q)[0], "baseAttempts": tally(Bs, q)[1],
                  "candidateFailures": tally(runs, q)[0], "candidateAttempts": tally(runs, q)[1]}
                 for q in dict.fromkeys([*targets, *answered])]
    return {"baseline": bases[0].name, "baselines": [b.name for b in bases],
            "candidates": [c.name for c in candidates],
            "aa": aa.name if aa else None, "unstable": sorted(unstable),
            "openTargets": [q.split(" (")[0] for q in still_open], "namedTargets": named,
            "noise": noise, "regressions": regressions, "unstableOnBoth": unstable_both,
            "targetsFixed": fixed, "testCasesLeftOut": len(held_out),
            "replay": replay.name if replay else None, "targets": targets,
            "notDevTargets": not_dev,
            "setAside": sorted(set_aside), "setAsideTargets": set_aside_targets,
            "doubtedGoldens": halted, "haltWhy": "; ".join(halt_why),
            "doubtedWithEdit": doubted_with_edit,
            "heldForRepair": held + doubted_with_edit, "heldWhy": held_why, "heldTargets": held_targets,
            "doubtedButMatched": {q: m for q, m in matched.items() if m},
            "evidence": {"baselineFailures": fb, "baselineAttempts": nb, "candidateFailures": fc,
                         "candidateAttempts": nc,
                         "rise": round(rate_c - rate_b, 6) if nb and nc else None},
            "rerun": {"baseline": rerun_base, "candidate": rerun_cand},
            "rerunTries": {"baseline": {q: more_tries(Bs, q, base=True) for q in rerun_base},
                           "candidate": {q: more_tries(runs, q, base=False) for q in rerun_cand}},
            "score": {"baselineFailures": sfb, "baselineAttempts": snb, "candidateFailures": sfc,
                      "candidateAttempts": snc, "rise": round(srise, 6) if srise is not None else None,
                      "gained": gained, "lost": lost, "net": net},
            "explain": triggers,
            "rules": rules, "decision": decision, "questions": questions, "ruleVersion": KEEP_RULE_VERSION,
            "accepted": decision == "kept"}


def subject(what: str, width: int = 72) -> str:
    """A commit subject from an edit's description: whole when it fits, else
    cut at a word and marked, never mid-word. The full text goes in the body."""
    text = " ".join(what.split())
    if len(text) <= width:
        return text
    cut = text[:width].rsplit(" ", 1)[0].rstrip(",;:(-")
    return cut + "..."


def commit_message(r: dict[str, Any], what: str) -> str:
    full = " ".join(what.split())
    head = subject(full)
    lines = [f"checkpoint: {head}", ""] + ([full, ""] if head != full else []) + [
             f"Accepted against {r['baseline']}: " + ", ".join(
                 f"{k} ({v['detail']})" for k, v in r["rules"].items()) + ".",
             f"Targets: {', '.join(r['targets']) or 'none'}.",
             f"Runs: {', '.join(r['candidates'])}"
             + (f"; replay {r['replay']}" if r["replay"] else "") + "."]
    return "\n".join(lines)


EXIT = {"kept": 0, "rejected": 1, "more_runs": 4, "inconclusive": 5}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--run", action="append", required=True,
                    help="a candidate run, by label or path; give it at least twice")
    ap.add_argument("--baseline", action="append", default=None,
                    help="a run of the model before the edit; repeat it to pool more (the first "
                         "is the one compared for set changes and pins). Default: record, the "
                         "newest full main-line run")
    ap.add_argument("--targets", default=None, help="comma-separated qids the edit is meant to fix")
    ap.add_argument("--replay", default=None, help="a query replay of the edit, compared with --baseline")
    ap.add_argument("--what", default="<the edit>", help="one line for the commit message")
    ap.add_argument("--aa", default=None,
                    help="a second run of the baseline, pooled with it. Default: found by "
                         "itself, the newest other complete run with the baseline's exact pins, "
                         "when only one --baseline is named. `none` to use none")
    ap.add_argument("--final", action="store_true",
                    help="no more reruns: undecided targets are inconclusive, a case that "
                         "failed once is noise")
    ap.add_argument("--result", type=pathlib.Path, default=None,
                    help="also write the result JSON here")
    ap.add_argument("--issue", action="append", default=None,
                    help="the diagnosed issue this edit is for (recorded with the attempt)")
    ap.add_argument("--patch", type=pathlib.Path, default=None,
                    help="the edit as a diff file (recorded with the attempt, so the same "
                         "edit is recognised if it is proposed again)")
    ap.add_argument("--lesson", default=None,
                    help="one sentence about the model that the next edit should know")
    ap.add_argument("--no-record", action="store_true",
                    help="do not append this check to <set>/attempts.jsonl")
    a = ap.parse_args(argv)
    cfg = config.load(a.set_dir)
    try:
        bases = [resolve(cfg, b) for b in (a.baseline or ["record"])]
        candidates = [resolve(cfg, r) for r in a.run]
        replay = resolve(cfg, a.replay, "perf") if a.replay else None
        for b in bases:
            distinct(b, candidates)
        one_model(candidates)
        if len(bases) > 1:
            one_model(bases)
        aa = (None if a.aa == "none" else resolve(cfg, a.aa) if a.aa
              else find_aa(cfg, bases[0]) if len(bases) == 1 else None)
        if aa is not None and aa.resolve() in {c.resolve() for c in candidates}:
            raise CannotCheck(f"{aa.name} is a candidate, so it cannot also be the second "
                              f"run of the baseline")
        if aa is not None and not same_measurement(run_config(bases[0]), run_config(aa)):
            raise CannotCheck(f"{aa.name} is not a second run of {bases[0].name}: their pins "
                              f"differ, so a case that differs between them is not noise. "
                              f"Fix: name a run made with nothing changed, or --aa none")
    except CannotCheck as e:
        print(f"could not check: {e}", file=sys.stderr)
        # The reason goes to --result too, so a caller that ran this check
        # (improve mode) can record it with the attempt.
        if a.result:
            a.result.parent.mkdir(parents=True, exist_ok=True)
            a.result.write_text(json.dumps({"decision": "cannot_check", "accepted": False,
                                            "reason": str(e)}, indent=1) + "\n")
        return 3
    targets = a.targets.split(",") if a.targets else None
    r = check(cfg, bases, candidates, targets, replay, aa, final=a.final)
    print(f"acceptance: {', '.join(r['candidates'])} against {', '.join(r['baselines'])}")
    for name, rule in r["rules"].items():
        tag = "ok  " if rule["ok"] else "MORE" if rule["ok"] is None else "FAIL"
        print(f"  {tag} {name:<14} {rule['detail']}")
    sc = r["score"]
    if sc["lost"]:
        print(f"  lost ({len(sc['lost'])}): {', '.join(sc['lost'])}")
    for k, qs in r["explain"].items():
        print(f"  EXPLAIN {k}: {', '.join(qs)}")
    if r["unstable"]:
        print(f"  unstable in the baseline (passed in one run, failed in another): "
              f"{', '.join(r['unstable'])}")
    if len(r["baselines"]) == 1:
        print("  noise: one baseline run only. A target that fails by itself now and then "
              "needs a second run to show anything. Fix: run the baseline once more with "
              "nothing changed, or pass --aa <run>")
    if r["testCasesLeftOut"]:
        print(f"  {r['testCasesLeftOut']} case(s) on the test split left out of every rule")
    if r["notDevTargets"]:
        print(f"  not counted as targets (holdout or test): {', '.join(r['notDevTargets'])}")
    if r["setAside"]:
        print(f"  set aside (question or key changed since the baseline): {', '.join(r['setAside'])}")
        if r["setAsideTargets"]:
            print(f"    not counted as targets (set aside): {', '.join(r['setAsideTargets'])}")
    if r["doubtedGoldens"]:
        print(f"  HALT: the judge doubts the key on {', '.join(r['doubtedGoldens'])}, and the decision "
              f"hinges on it: {r['haltWhy']}. Settle each through the golden side door first "
              f"(golden-side-door.md).")
    before = [q for q in r["heldForRepair"] if q not in r["doubtedWithEdit"]]
    if before:
        print(f"  held for repair (the judge doubted the key before this edit too, so it blocks only "
              f"itself): {', '.join(before)}")
    if r["doubtedWithEdit"]:
        print(f"  held for repair (doubted only with the edit; counted as the edit's loss where it was "
              f"lost, and the decision does not hinge on it): {', '.join(r['doubtedWithEdit'])}. "
              f"Repair its key; a person reviews it")
        if r["heldTargets"]:
            print(f"    not counted as targets (held): {', '.join(r['heldTargets'])}")
    for q, m in r["doubtedButMatched"].items():
        print(f"  {q}: doubted, but matched in run {', '.join(m)}. Not a halt: the key was "
              f"reachable, so the case counts by its results")
    out = cfg.workdir() / "acceptances"
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    (out / f"{stamp}.json").write_text(json.dumps(r, indent=1) + "\n")
    if a.result:
        a.result.parent.mkdir(parents=True, exist_ok=True)
        a.result.write_text(json.dumps(r, indent=1) + "\n")
    if not a.no_record and r["decision"] != "more_runs":
        diff = None
        if a.patch:
            try:
                diff = a.patch.read_text()
            except OSError as e:
                print(f"  ! --patch {a.patch} could not be read ({e}); the attempt is "
                      f"recorded without its edit", file=sys.stderr)
        where = attempts.append(cfg.set_dir, attempts.row(
            what=a.what, outcome="accepted" if r["accepted"] else r["decision"],
            baseline=r["baseline"], aa=r["aa"], candidates=r["candidates"],
            targets=r["targets"] + r["setAsideTargets"] + r["heldTargets"] + r["notDevTargets"],
            issue_ids=a.issue,
            failed={k: v["detail"] for k, v in r["rules"].items() if not v["ok"]}
            | ({"doubted goldens": ", ".join(r["doubtedGoldens"])} if r["doubtedGoldens"] else {}),
            effect={"targets": len(r["targets"]), "targetsFixed": len(r["targetsFixed"]),
                    "regressions": r["regressions"], "unstable": len(r["unstable"])},
            diff=diff, lesson=a.lesson))
        print(f"  recorded in {where}")
    if r["accepted"] and r["explain"]:
        print("\nevery rule holds, and a trigger above fired: write down what the edit changed in "
              "behaviour and why its gains outweigh its losses before you keep it (R decide --explain).")
    if r["accepted"]:
        print("\nevery rule holds. Checkpoint with:\n")
        print(commit_message(r, a.what))
    elif r["decision"] == "more_runs":
        tb, tc = r["rerunTries"]["baseline"], r["rerunTries"]["candidate"]

        def times(t: dict[str, int]) -> str:
            return ", ".join(f"{q} {k} more time{'s' if k != 1 else ''}" for q, k in t.items())
        print("\nmore runs needed: rerun"
              + (f" {times(tb)} on the baseline model" if tb else "")
              + (" and" if tb and tc else "")
              + (f" {times(tc)} on the candidate" if tc else "")
              + ", then check again naming every run.")
    elif r["decision"] == "inconclusive":
        print("\ninconclusive: the score rose, but there are too few runs of the targets or of a "
              "question that passed before to say. Not a rejection.")
    else:
        print("\nnot accepted: fix the failing rule, or revert the edit.")
    return EXIT[r["decision"]]


if __name__ == "__main__":
    sys.exit(main())
