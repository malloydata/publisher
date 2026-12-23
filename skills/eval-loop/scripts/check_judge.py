#!/usr/bin/env python3
"""Re-judge frozen predictions and check the judge still agrees with a human.

Everything else in this loop measures the model. This measures the *judge*, which
nothing else does. An A/A band shows only that the judge is repeatable, and a
judge that answered `no_match` every time would post a perfect band. Repeatable
and correct are different properties and only this asserts the second.

The unit is a PREDICTION, not a question. One qid legitimately earns different
verdicts for different answers -- in the seed set `ecom_levis_customers` is a
match at 27016 and a no_match at 27041, because one filtered `= 'Levi\\'s'` and
the other `~ r'Levi'`. A fixture keyed on qid alone would assert something false.

It judges through `boxes/score_answer.run_judge`, the same function a real run uses,
so a prompt or input change that the run would see is a change this sees too. A
reimplementation here could pass while the thing it stands for was broken.

What a failure means, likeliest first:

1. You changed the judge skill, a rubric, or the judge's inputs and moved a
   verdict you did not mean to move.
2. The fixture is wrong. It is a human judgement and humans are wrong. Re-settle
   it and say why -- do not delete it. The case earned its place by being
   contested once and will be again.
3. Judge nondeterminism on identical input. `--repeat 3` separates this from the
   first two; do not touch anything until you know which you have.

Run after any edit to the judge skill, to a rubric, or to what the judge is
given:

    python3 check_judge.py --set <set-dir>
    python3 check_judge.py --set <set-dir> --repeat 3

Two things it reports besides pass and fail. A fixture with no `goldenRevision`
is not pinned to a golden, so a golden repair changes what it asserts
without anyone noticing; one pinned to a revision the case has moved past is
skipped rather than failed, because the judge did not regress, the golden moved.
And it counts fixtures by what they `protects`, against REQUIRED_CLASSES below:
a file covering none of the classes a run's verdicts turn on is not yet a check
on the judge, however many fixtures it holds.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import collections
import json
import pathlib
import shutil
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import run_baseline as rb  # noqa: E402
from boxes import score_answer  # noqa: E402
import ledger  # noqa: E402
from boxes import decide_rules, measure_rules, score_rules  # noqa: E402

DEFAULT_JUDGE = "sonnet"
VERDICTS = score_rules.JUDGE_VERDICTS


# The judge decisions a run's verdicts actually turn on, and therefore the
# classes a fixture file has to cover before it can be said to check anything.
# Each is a `protects` value on a fixture. Drawn from where the ecommerce set's
# own failures landed: both headline failures turned on a REQUIRED disclosure,
# eight of its cases are refusals in one direction or the other, and
# judge_doubt decides whether a case counts at all.
REQUIRED_CLASSES = ("required_disclosure", "refusal_correct", "refusal_wrong",
                    "judge_doubt", "tolerance_boundary")


def read_jsonl(p: pathlib.Path) -> list[dict]:
    return [json.loads(l) for l in p.read_text().splitlines() if l.strip()]


def fixture_attempt(prediction: dict) -> dict:
    """The attempt a fixture's frozen prediction stands for, as run_judge
    reads one.

    The givens travel with the queries. Without them the judge is shown the
    final query as if it ran unfiltered, and the re-execution runs it
    unfiltered, so a fixture settled on filtered rows fails for that alone.
    """
    return {"answer_text": prediction.get("answer_text") or "",
            "final_query": prediction.get("final_query") or "",
            "queries": prediction.get("queries") or [],
            "query_givens": prediction.get("query_givens"),
            "final_givens": prediction.get("final_givens")}


def gate_exit(n_fixtures: int, rows: list[dict], fails: list[dict],
              unresolved: list) -> int:
    """The exit code, with the one case a green `0/0` used to hide.

    A stale `goldenRevision` pin skips a fixture, and `verify_goldens.py
    --refresh` bumps the revision on every drifted case at once. So one refresh
    can leave every fixture skipped: `rows` empty, `fails` empty, and the gate
    printed `0/0 fixtures reproduce` and exited 0 having never called the
    judge. That is the failure the `--repeat < 1` guard exists to stop, arrived
    at by another road. A gate that passes without running is worse than one
    that errors, so fixtures present with nothing judged is a failure.
    """
    if fails or unresolved:
        return 1
    if n_fixtures and not rows:
        return 1
    return 0


def first_vote(e: dict) -> str | None:
    """The judge's own first vote on a score event, before the veto and
    before votes were tallied: what one judgement in this check is compared
    with. None when the event carries no `judge_votes`: no judge vote is
    known, so the answer is not sampled."""
    votes = [v for v in str(e.get("judge_votes") or "").split(",") if v and v != "None"]
    return votes[0] if votes else None


def judge_cost_per_answer(run: pathlib.Path) -> float | None:
    """What the run's judge spent on one answer, from its score events; None
    when it recorded no judge cost."""
    spent = [float(e.get("judge_cost_usd") or 0) for e in read_jsonl(run / "events.jsonl")
             if e.get("kind") == "score"]
    spent = [x for x in spent if x > 0]
    return sum(spent) / len(spent) if spent else None


def estimate(run: pathlib.Path, answers: int, repeat: int) -> tuple[float, float]:
    """(expected dollars, default cost cap) of judging `answers` answers
    `repeat` times: each judgement priced at what the run's judge spent on one
    answer (measure_rules.paid_calls)."""
    return measure_rules.paid_calls(answers * repeat, judge_cost_per_answer(run))


def sample_answers(run: pathlib.Path, n: int) -> list[dict]:
    """Up to `n` of a run's answers that a judge scored, chosen by a hash of
    the run and the question, so the same run always gives the same sample.
    Every judged answer can be sampled, the ones the judges were not sure of
    included: they are the likeliest to split. Left out: an answer code
    scored, or one the `mustNotUse` veto decided, since no judge decided
    either. Each is (qid, the recorded first vote and confidence, the attempt
    as run_judge reads one)."""
    import hashlib
    events = read_jsonl(run / "events.jsonl")
    queries: dict[str, list[str]] = collections.defaultdict(list)
    for e in events:
        if e.get("kind") == "tool_call" and e.get("tool") == "execute_query" and e.get("query"):
            queries[e.get("qid")].append(e["query"])
    attempts = {e["qid"]: e for e in events if e.get("kind") == "attempt"}
    out = []
    for e in events:
        if e.get("kind") != "score" or e.get("scorer") in ("code", "veto") \
                or e.get("must_not_use_hits") or first_vote(e) not in VERDICTS:
            continue
        att = attempts.get(e["qid"])
        if not att:
            continue
        text = att.get("answer_text")
        if not text:
            f = run / "artifacts" / e["qid"] / "answer.md"
            text = f.read_text() if f.exists() else ""
        out.append({"qid": e["qid"], "recorded": first_vote(e),
                    "confidence": e.get("confidence"),
                    "attempt": {"answer_text": text or "",
                                "final_query": att.get("final_query") or "",
                                "queries": queries.get(e["qid"]) or
                                ([att["final_query"]] if att.get("final_query") else []),
                                "final_givens": att.get("final_givens")}})
    out.sort(key=lambda r: hashlib.sha256(f"{run.name}|{r['qid']}".encode()).hexdigest())
    return out[:n]


def judge_sample(a: argparse.Namespace) -> int:
    """`--from-run`: judge a sample of a run's answers again, `--repeat`
    times each, and count how often a verdict changed. A verdict the judge
    gave above `score_rules.LOW_CONFIDENCE` that changes is the number that
    says whether the judge's confidence can be trusted: the rejudge rule only
    re-checks unsure verdicts and changed ones.

    Like is compared with like: each new judgement is one raw vote (no veto,
    no second votes), and it is compared with the run's first raw vote, by
    outcome (pass, fail or neither, score_rules.outcome). A match against a
    no_match is a change; "judges not sure" against "judges not sure" is not.

    The report holds verdicts and counts only, never the judge's reasons, which
    quote the golden.

    The judge is the run's own (its `judgeModel`) unless --judge-model names
    another: a check of a different judge says nothing about this run's
    verdicts. A judgement that came back with no verdict (an error, an
    unreadable reply) is counted as an error, not as the judge changing its
    mind. Exit 1 when nothing was judged: a check of zero answers is no check."""
    run = a.from_run
    meta = json.loads((run / "run.json").read_text())
    a.judge_model = a.judge_model or meta.get("judgeModel") or DEFAULT_JUDGE
    conf = rb.config.load(a.set_dir)
    a.publisher = a.publisher or meta.get("publisher") or conf.model_publisher()
    a.environment = a.environment or meta.get("environment") or conf.need(
        None, "model", "environment", "--environment")
    a.package = a.package or meta.get("package") or conf.need(None, "model", "package", "--package")
    a.model_path = a.model_path or meta.get("modelPath") or \
        conf.set_meta.get("targetModelPath") or "model.malloy"
    a.rebuild, a.rejudge = False, True
    cases = {c["qid"]: c for c in ledger.read_cases(a.set_dir)}
    served = rb.served_model_bytes(a.publisher, a.environment, a.package, a.model_path)
    model_src = served.decode() if served else ""
    # The files the run's judge was shown, else what is served now; nothing is added to a finished run.
    files = rb.judge_model_files(a, model_src, bool(model_src),
                                 run if (run / rb.MODEL_FILES).is_file() else None)
    rows = []
    # What the judgements cost, from each judge call's own total; a
    # code-scored answer costs nothing.
    cost = 0.0
    want = {x.strip() for x in a.only.split(",")} if a.only else None
    todo = [s for s in sample_answers(run, a.sample)
            if cases.get(s["qid"]) and (want is None or s["qid"] in want)]
    expected, default = estimate(run, len(todo), a.repeat)
    cap = a.max_cost_usd if a.max_cost_usd is not None else default
    print(f"judge check: {len(todo)} answer(s), {a.repeat} judgement(s) each; expected about ${expected:.2f} "
          f"at what this run's judge spent per answer; cost cap ${cap:g}", file=sys.stderr)
    too_much = measure_rules.over_cap(expected, cap, len(todo), "answer")
    if too_much:
        print(f"refused: the judge check {too_much[0]}. Fix: run it again with "
              + " or ".join(too_much[1]), file=sys.stderr)
        return 2
    not_judged: list[str] = []
    held = {q for q, c in cases.items() if ledger.is_held_out(c)}
    for s in todo:
        c = cases[s["qid"]]
        # The cap stops new answers from being judged; one started finishes its repeats.
        if cost >= cap:
            not_judged.append(s["qid"])
            continue
        got = []
        for _ in range(a.repeat):
            art = pathlib.Path(tempfile.mkdtemp(prefix="judgesample-"))
            (art / s["qid"]).mkdir(parents=True, exist_ok=True)
            try:
                v = score_answer.run_judge(c, s["attempt"], a, art, "",
                                           rb.case_model_src(a, c, s["attempt"], *files), bool(model_src))
                # The raw vote: before the confidence floor turned it into needs_human.
                got.append(v.get("judge_votes") or v.get("verdict"))
                cost += float(v.get("judge_cost_usd") or 0)
            finally:
                shutil.rmtree(art, ignore_errors=True)
        sure = isinstance(s["confidence"], int) and s["confidence"] > score_rules.LOW_CONFIDENCE
        judged = [g for g in got if g in VERDICTS]
        rows.append({"qid": s["qid"], "recorded": s["recorded"],
                     "confidence": s["confidence"], "sure": sure, "got": got,
                     "errors": len(got) - len(judged),
                     "changed": any(score_rules.outcome(g) != score_rules.outcome(s["recorded"])
                                    for g in judged),
                     # The repeats landed on different outcomes.
                     "mixed": score_rules.mixed(judged)})
        # A held-out question is counted below and never named: the conductor reads this output, and may
        # not learn how one was answered, nor whether the judge agreed with itself on it.
        if s["qid"] not in held:
            print(f"  {'changed' if rows[-1]['changed'] else 'same   '} {s['qid']:34s} "
                  f"recorded {s['recorded']} (confidence {s['confidence']}) got {'/'.join(str(g) for g in got)}"
                  f"  (judge spend so far ${cost:.2f})")
    again = [r["qid"] for r in rows if r["qid"] in held]
    if again:
        print(f"  {decide_rules.names_of(again, held)} judged again too: never named, counted in the totals below")
    errors = sum(r["errors"] for r in rows)
    # An answer every judgement of which failed tells nothing about the judge.
    rows_judged = [r for r in rows if r["errors"] < len(r["got"])]
    sure_rows = [r for r in rows_judged if r["sure"]]
    report = {"mode": "sample", "run": run.name, "datasetSha": meta.get("datasetSha"),
              "judgeModel": a.judge_model, "repeat": a.repeat, "sampled": len(rows_judged), "judgeErrors": errors,
              "sure": len(sure_rows),
              "sureChanged": sum(1 for r in sure_rows if r["changed"]),
              "changed": sum(1 for r in rows_judged if r["changed"]),
              # Stored as `unstable` (the judge_check table's column): the mixed ones.
              "unstable": sum(1 for r in rows_judged if r["mixed"]),
              "costUsd": round(cost, 4), "maxCostUsd": cap, "notJudged": not_judged,
              "rows": rows}
    print(f"\n{report['sampled']} answers judged {a.repeat} times: "
          f"{report['sureChanged']} of {report['sure']} verdicts the judge was sure of "
          f"came out differently; {report['unstable']} split across repeats."
          + (f" {errors} judgement(s) failed and are not counted." if errors else "")
          + f" Judge spend ${cost:.2f}.")
    if a.out:
        a.out.write_text(json.dumps(report, indent=2))
    if not_judged:
        print(f"\nstopped at the cost cap: the judge has cost ${cost:.2f}, at or over --max-cost-usd {cap:g}, "
              f"so {len(not_judged)} answer(s) were not judged again: {decide_rules.names_of(not_judged, held)}. Fix: R judge-check "
              f"--again with a larger --max-cost-usd", file=sys.stderr)
        return 1
    if not rows_judged:
        print(f"\nnothing was judged: {len(rows)} answer(s) sampled from {run.name}, "
              f"{errors} judgement(s) failed. A check of zero answers is no check. Fix: name a "
              f"run with judged answers, or read the judge's errors above", file=sys.stderr)
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--fixtures", type=pathlib.Path, default=None,
                    help="default: <set>/judge-regressions.jsonl")
    ap.add_argument("--publisher", default=None,
                    help="default: [model] port in the set's eval.toml")
    ap.add_argument("--environment", default=None,
                    help="default: [model] environment in eval.toml")
    ap.add_argument("--package", default=None,
                    help="default: [model] package in eval.toml, else set.json "
                         "targetPackage")
    ap.add_argument("--model-path", default=None, help="default: from set.json")
    ap.add_argument("--judge-model", default=None,
                    help=f"default: with --from-run the run's own judge, else {DEFAULT_JUDGE}")
    ap.add_argument("--skills-root", default=None,
                    help="a skills tree to load the judge's doctrine from "
                         "instead of this checkout's, searched first (also "
                         "EVAL_SKILLS_ROOT). This is how the deliberate break "
                         "is done: copy the tree, remove one rule from "
                         "eval-judge/SKILL.md in the copy, and point here. The "
                         "judge pin follows the copy, so the report names the "
                         "broken doctrine rather than the repo's.")
    ap.add_argument("--repeat", type=int, default=None,
                    help="judge each fixture N times, to tell a real regression "
                         "from judge nondeterminism (default 1; 3 with --from-run)")
    ap.add_argument("--only", default=None, help="comma-separated qids")
    ap.add_argument("--from-run", type=pathlib.Path, default=None,
                    help="judge a sample of this run's answers --repeat times "
                         "(default 3) instead of the fixtures, and report how "
                         "often a verdict the judge was sure of came out "
                         "differently. A measure of the judge's noise, not a gate")
    ap.add_argument("--sample", type=int, default=10,
                    help="with --from-run: how many answers to judge again (R judge-check "
                         "passes every answer)")
    ap.add_argument("--out", type=pathlib.Path, default=None)
    ap.add_argument("--max-cost-usd", type=float, default=None,
                    help="with --from-run: stop judging new answers once the judge has cost this much, "
                         "name the ones not judged and exit 1 (default: measure_rules.calls_cap over "
                         "the answers times --repeat)")
    a = ap.parse_args(argv)
    # The default depends on the mode, so it is applied only when --repeat was
    # not given. This turned an explicit `--repeat 1` into 3 under --from-run,
    # tripling the cost of a check that asked for one judgement.
    if a.repeat is None:
        a.repeat = 3 if a.from_run else 1
    # Refused, not clamped. `--repeat 0` judged nothing and still reported every
    # fixture green: `all(x == want for x in [])` is vacuously True, so `fails`
    # came back empty and this exited 0 having never called the judge once. A
    # gate that passes without running is worse than one that errors.
    if a.repeat < 1:
        ap.error(f"--repeat must be at least 1, got {a.repeat}. Each fixture is "
                 f"judged N times; 0 would assert nothing. Fix: --repeat 3")
    # score_answer.run_judge reads two attributes off this namespace that the
    # CLI never defined, so the checker died on its first fixture with an
    # AttributeError -- which is how the only thing that checks the judge came
    # to be unrunnable. `rebuild`/`rejudge` are set below; these are the rest.
    # The SAME skills a run gives its judge. Empty here would hand the judge
    # nothing at all now that the doctrine is skill:eval-judge rather than a
    # pasted file -- which is exactly what happened, and every fixture came
    # back with no parseable verdict.
    a.judge_skills = list(rb.JUDGE_SKILLS)
    a.roots = rb.skills_roots(a.skills_root)
    # This measures the judge, so every answer goes to the judge, once per
    # repeat: no code scorer, and no rejudging inside a repeat.
    a.no_code_scorer, a.judge_once = True, True
    if a.from_run:
        return judge_sample(a)
    a.judge_model = a.judge_model or DEFAULT_JUDGE

    fx_path = a.fixtures or (a.set_dir / "judge-regressions.jsonl")
    if not fx_path.exists():
        print(f"no fixture file at {fx_path}, so nothing asserts this judge is "
              f"correct rather than merely repeatable. Seed one from the cases "
              f"an A/A pair disagreed on.")
        return 0

    conf = rb.config.load(a.set_dir)
    a.publisher = a.publisher or conf.model_publisher()
    a.environment = conf.need(a.environment, "model", "environment",
                              "--environment")
    # `targetPackage`, the set.json key. This read `package`, which no set
    # carries, and fell back to a package from one particular set.
    a.package = conf.need(a.package, "model", "package", "--package")
    # `targetModelPath` is the set.json key (ledger-schema.md:67) and what
    # run_baseline.py reads. `modelPath` is a real key ELSEWHERE -- on a case,
    # and on a run event -- so the wrong name here read as correct while always
    # missing, silently checking the judge against a different model than the
    # set configures. Default matches run_baseline's for the same reason.
    a.model_path = (a.model_path or conf.set_meta.get("targetModelPath")
                    or "model.malloy")
    # run_judge reads these off the namespace; a fixture check never rebuilds
    # from a cache and always re-judges, which is the entire point of it.
    a.rebuild, a.rejudge = False, True

    fixtures = read_jsonl(fx_path)
    if a.only:
        want = {x.strip() for x in a.only.split(",")}
        fixtures = [f for f in fixtures if f["qid"] in want]
    cases = {c["qid"]: c for c in ledger.read_cases(a.set_dir)}

    # Pinned from the root the judge will actually load, so a run against a
    # deliberately broken copy is not stamped with the repo's judge version.
    judge_md = next((r / "eval-judge" / "SKILL.md" for r in a.roots
                     if (r / "eval-judge" / "SKILL.md").exists()),
                    HERE.parent.parent / "eval-judge" / "SKILL.md")
    jv, rsha = rb.judge_pins(judge_md)
    JUDGE_MD = ""   # the judge LOADS the skill; this arg only pins it
    served = rb.served_model_bytes(a.publisher, a.environment, a.package, a.model_path)
    model_src = served.decode() if served else ""
    files = rb.judge_model_files(a, model_src, bool(model_src), None)
    if not model_src:
        print("warning: the served model is unknown (said above), so predictions "
              "cannot be re-executed and the judge sees prose only -- the same "
              "degraded input a real run would flag. Verdicts may differ for "
              "that reason alone.")

    print(f"{len(fixtures)} fixtures | judge v{jv} rubric {(rsha or '')[:8]} | "
          f"model {rb.sha256(model_src.encode())[:8] if model_src else 'unserved'}"
          + (f" | {a.repeat}x" if a.repeat > 1 else ""))

    rows, unresolved, unpinned, stale_pin = [], [], [], []
    for f in fixtures:
        c = cases.get(f["qid"])
        if not c:
            unresolved.append((f, "qid is no longer in cases.jsonl"))
            continue
        # A fixture is a human verdict about a prediction judged against ONE
        # golden. Repair the golden and the verdict may be right about a
        # question nobody is asking any more, so the fixture has to say which
        # revision it was settled against. Unpinned is reported and still run;
        # pinned-and-stale is skipped, because failing it would report the
        # judge as regressed when the golden moved underneath it.
        want_rev = f.get("goldenRevision")
        have_rev = c.get("goldenRevision")
        if want_rev is None:
            unpinned.append(f["fixtureId"])
        elif want_rev != have_rev:
            stale_pin.append((f["fixtureId"], want_rev, have_rev))
            continue
        att = fixture_attempt(f["prediction"])
        got = []
        for _ in range(a.repeat):
            # Fresh artifact root per judgement: run_judge caches the
            # re-execution and the verdict per qid, and a cache hit would have
            # this assert nothing at all.
            art = pathlib.Path(tempfile.mkdtemp(prefix="judgefix-"))
            (art / f["qid"]).mkdir(parents=True, exist_ok=True)
            try:
                # Same prompt a run builds. This argument used to be the CASE
                # rubric, which the prompt also supplies as `rubric_note`, so
                # the judge saw it twice and the judge doctrine not at all --
                # the failure this file's docstring warns about. Now the judge
                # doctrine is skill:eval-judge, installed for both paths, and
                # this argument carries nothing.
                v = score_answer.run_judge(c, att, a, art, JUDGE_MD, rb.case_model_src(a, c, att, *files),
                                 bool(model_src))
                got.append(v.get("verdict"))
            finally:
                shutil.rmtree(art, ignore_errors=True)

        agree = all(x == f["verdict"] for x in got)
        stable = len(set(got)) == 1
        rows.append({"fixtureId": f["fixtureId"], "qid": f["qid"],
                     "want": f["verdict"], "got": got, "agree": agree,
                     "stable": stable, "protects": f.get("protects")})
        mark = "ok  " if agree else ("FAIL " if stable else "FLAKY")
        print(f"  {mark} {f['qid']:34s} want {f['verdict']:11s} "
              f"got {'/'.join(str(x) for x in got)}")

    fails = [r for r in rows if not r["agree"]]
    flaky = [r for r in rows if not r["stable"]]
    print(f"\n{len(rows) - len(fails)}/{len(rows)} fixtures reproduce"
          + (f"; {len(flaky)} unstable across {a.repeat} judgements"
             if a.repeat > 1 else ""))
    for f, why in unresolved:
        print(f"  unresolved: {f['fixtureId']} -- {why}")
    if unpinned:
        print(f"\n  ! {len(unpinned)} fixture(s) carry no goldenRevision, so a "
              f"golden repair silently changes what they are judged against: "
              f"{', '.join(unpinned[:8])}{' ...' if len(unpinned) > 8 else ''}")
    for fid, want, have in stale_pin:
        print(f"  ! skipped {fid}: settled against goldenRevision {want}, the "
              f"case is now {have}. Re-settle the verdict and re-pin it.")
    if fixtures and not rows:
        print(f"\n! none of {len(fixtures)} fixture(s) was judged: "
              f"{len(stale_pin)} stale-pinned, {len(unresolved)} unresolved. "
              f"That is a failure, not 0/0 green: a gate that passes without "
              f"running is worse than one that errors. Re-settle and re-pin "
              f"the fixtures, then run again.")

    # A fixture that has never failed is not yet known to be a test, and a file
    # that covers none of the classes a run's verdicts turn on is not yet known
    # to be a check. These five are the classes the ecommerce set's own
    # failures turned on: see skill:eval-loop, reference/checking-the-judge.md.
    covered = {r["protects"] for r in rows if r["protects"]}
    missing = [k for k in REQUIRED_CLASSES if k not in covered]
    print(f"\nclasses covered: {len(REQUIRED_CLASSES) - len(missing)}"
          f"/{len(REQUIRED_CLASSES)}")
    for k in sorted(covered):
        n = sum(1 for r in rows if r["protects"] == k)
        print(f"  {n:2d}  {k}")
    if missing:
        print("  ! no fixture protects: " + ", ".join(missing))
        print("    Nothing checks the judge on those, so a change to them "
              "regresses silently. Seed one from a case an A/A pair disagreed "
              "on, settle it by hand, and set `protects`.")
    if fails:
        print("\nwhat regressed, by what it protects:")
        for k, n in collections.Counter(r["protects"] for r in fails).most_common():
            print(f"  {n:2d}  {k}")
        print("\nEach fixture is a settled human judgement. If the judge is now "
              "right and the fixture wrong, re-settle it and record why in `why`; "
              "do not delete it.")
    if a.out:
        a.out.write_text(json.dumps(
            {"judgeVersion": jv, "rubricSha": rsha, "repeat": a.repeat,
             "fixtures": len(fixtures), "judged": len(rows),
             "rows": rows, "unpinned": unpinned,
             "stalePins": [f for f, _, _ in stale_pin],
             "classesMissing": missing,
             "unresolved": [f["fixtureId"] for f, _ in unresolved]},
            indent=2))
    return gate_exit(len(fixtures), rows, fails, unresolved)


if __name__ == "__main__":
    sys.exit(main())
