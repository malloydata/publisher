#!/usr/bin/env python3
"""The improve half of a routine: turn a diagnosis into a branch. Stdlib only.

  python3 eval.py routine --kind quality --mode improve --set <set-dir>

Run after the routine has its number. For each diagnosed cluster the model's
repository owns (largest first, `--max-edits` of them, default 1):

  1. improve     one agent makes one smallest edit, probing it as an experiment
                 beside the main package (improve.py --experiment)
  2. commit      the edit, on a new branch eval/<label> in the model's repository
  3. experiment  that commit, served beside the main package
  4. run, twice  the cases the edit aimed at, every holdout case, and every
                 case that shares a tag with a target
  5. accept      the acceptance rules, against tonight's run (accept.py), with
                 the reruns it asks for: the edit's on its experiment, the
                 baseline's on an experiment of the commit tonight measured
  6. keep or drop   a kept edit stays on the branch, with the acceptance in
                 its commit message. A dropped or undecided one is taken off.
                 Either way the attempt is recorded in <set>/attempts.jsonl and
                 that line is committed, so the next night reads it.

It ends on the branch it found the repository on. What it leaves is the branch
eval/<label>: nothing is published, pushed or merged. Opening a pull request
from that branch is for whoever, or whatever, runs the routine.

It needs the model's repository to be a git checkout with nothing uncommitted
anywhere in it: it commits there, and takes a dropped edit off with a reset.
With uncommitted work it tries no edit and says so.
"""
from __future__ import annotations

import json
import pathlib
import re
import subprocess
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import accept  # noqa: E402
import config  # noqa: E402
from boxes import keep_answer, loop_rules  # noqa: E402
from ledger import read_jsonl  # noqa: E402
import ledger  # noqa: E402
import rules  # noqa: E402
from boxes import diagnose_rules, propose_rules  # noqa: E402

IDENTITY = ("-c", "user.name=eval-loop", "-c", "user.email=eval-loop@localhost")


def git(cwd: pathlib.Path, *args: str, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True,
                          check=check)


def commit(repo: pathlib.Path, message: str, *args: str) -> bool:
    """Commit as whoever git is configured for, or as `eval-loop` when nobody is:
    an agent's fresh checkout often has no identity, and a commit that fails
    for that reason loses the edit."""
    who = () if git(repo, "config", "user.email").stdout.strip() else IDENTITY
    return git(repo, *who, "commit", "-q", *args, "-m", message).returncode == 0


def open_issues(run: pathlib.Path) -> list[dict[str, Any]]:
    """The clusters an edit to the model's repository can close, largest first.
    Speed issues are the other routine's."""
    # Which findings are open, and which an edit may act on: Propose's rule.
    got = diagnose_rules.to_improve(propose_rules.open_findings(ledger.read_findings(run), kind="quality"))
    return sorted(got, key=lambda i: (-len(i.get("qids") or []), i["issue_id"]))


# Tags every production case carries, which say nothing about what an edit
# might break: sharing one does not make a case a neighbour.
BROAD_TAGS = {"production", "failure", "control", "mixed", "follow-up"}


def candidate_cases(set_dir: pathlib.Path, targets: list[str]) -> list[str]:
    """The cases an edit is re-asked on: its targets, every holdout case, every
    `control` case, and every case that shares a specific tag with a target.

    Not the whole set, which would double the night's cost per edit. The
    neighbours by tag are where a doc or a rename is most likely to break
    something, and the controls are the questions production gets right, which
    an edit must not break. Never a `test` case: no decision is made on those.

    A set with neither holdout nor control cases, such as questions a person
    wrote before launch, has nothing else that would catch an edit breaking an
    unrelated question, so every case but `test` is re-asked.
    """
    cases = ledger.read_cases(set_dir)
    if not any(c.get("split") == "holdout" or "control" in (c.get("tags") or []) for c in cases):
        return [c["qid"] for c in cases if c.get("split") != "test"]
    want = set(targets)
    tags = {t for c in cases if c.get("qid") in want for t in c.get("tags") or []} - BROAD_TAGS
    return [c["qid"] for c in cases if c.get("split") != "test" and (
        c["qid"] in want or c.get("split") == "holdout" or "control" in (c.get("tags") or [])
        or tags & set(c.get("tags") or []))]


NO_EDIT = "the agent made no edit"


def stopped_because(code: int, result: dict[str, Any], edited: bool) -> str | None:
    """Why an improve step's result is not put to the acceptance check, or None
    when it is. The most specific reason first: a reader acts differently on a
    doubted golden than on an edit that repeats a dropped one."""
    doubted = [g.get("qid") for g in result.get("goldenSuspect") or [] if g.get("qid")]
    said = (result.get("disagreement") or "")[:300]
    if doubted:
        return (f"the agent doubts the golden on {', '.join(doubted)}, so "
                + ("its edit was not measured" if edited else "it made no edit")
                + ". Settle each through the golden side door first"
                + (f". It said: {said}" if said else ""))
    if result.get("goldenLeak"):
        named = sorted({x["qid"] for x in result["goldenLeak"] if x.get("qid")})
        held = any(x.get("heldOut") for x in result["goldenLeak"])
        return ("the edit states a case's answer ("
                + ", ".join(named + (["a held-out case"] if held else [])) + "), so it was not measured")
    if result.get("duplicateOf"):
        return (f"the edit is the same as one dropped on {result['duplicateOf'].get('at')}, "
                f"so it was not measured again")
    if edited and result.get("kindStops"):
        # Propose's checks on the edit's kind (propose_rules.stated_edit): unattended, nobody can
        # write the reason a passable one asks for, so any of them stops the edit.
        return (f"the edit did not pass the checks of its kind ({result.get('editKind') or 'not stated'}), so "
                f"it was not measured: " + "; ".join(x["said"] for x in result["kindStops"]))
    if code == 2:
        return ("the improve step stopped it: its check of the golden failed or could "
                "not run. Read the improve step's output")
    if code != 0:
        return f"the improve step failed (exit {code})"
    if not edited:
        return f"{NO_EDIT}: {said or result.get('agentError') or 'it gave no reason'}"
    return None


# The annotations that build a table in the source's own warehouse, and the
# one that builds it in the lake. `storage=` on any of them is refused in
# every mode by rules.annotation_refusal, before this check.
WAREHOUSE_TAGS = ("#@ persist", "#@ preaggregate", "#(materialize)", "#(rollup)")
LAKE_TAG = "#(extract)"


def storage_breach(added: list[dict[str, Any]], allowed: str) -> str | None:
    """Why an edit puts a table where `[performance] serving`
    (`table_storage`) forbids, or None. `added` is rules.check_annotations'
    `added`. `lake` allows only `#(extract)`; `warehouse` allows every
    form but `#(extract)`; `either` allows both."""
    for a in added:
        if allowed == "warehouse" and a["tag"] == LAKE_TAG:
            return (f"the edit builds an extract in the lake ({a['text']}), and serving is "
                    f"\"warehouse\": tables stay in the source's own warehouse")
        if allowed == "lake" and a["tag"] in WAREHOUSE_TAGS:
            return (f"the edit builds a table in the warehouse ({a['text']}), and serving is "
                    f"\"lake\": no table is built there, so the only form is #(extract)")
    return None


def malloy_names(z_output: str) -> list[str]:
    """The .malloy paths in `git diff --name-only -z` output. Without -z, git
    quotes a name that is not plain ASCII (`"caf\\303\\251.malloy"`), which
    neither ends in .malloy nor names a file."""
    return [n for n in z_output.split("\0") if n.endswith(".malloy")]


def annotation_check(repo: pathlib.Path) -> dict[str, list[Any]]:
    """rules.check_annotations over the staged edit: every .malloy file it
    touches, as committed before and as staged now."""
    # --no-renames lists a moved file under both names, so what it held
    # before still counts as held.
    names = malloy_names(git(repo, "diff", "--cached", "--name-only", "-z", "--no-renames", "--relative",
                             "--", ".").stdout)
    before = "\n".join(git(repo, "show", f"HEAD:./{n}").stdout for n in names)
    after = "\n".join(git(repo, "show", f":./{n}").stdout for n in names)
    return rules.check_annotations(before, after)


def make_edit(R: Any, repo: pathlib.Path, issue: dict[str, Any], k: int,
              extra: tuple[str, ...] = ()) -> tuple[dict[str, Any], pathlib.Path, bool]:
    """Run the improve step for one cluster and commit what it wrote.

    Returns (what happened so far, the cluster's artifact directory, whether a
    candidate commit now sits on the branch). With no commit, the tree is back
    as it was and `outcome` says why.
    """
    label = R.label
    iid, targets = issue["issue_id"], list(issue.get("qids") or [])
    out: dict[str, Any] = {"issue": iid, "targets": targets, "outcome": None}
    cluster = R.run_dir / "artifacts" / "clusters" / iid.replace("/", "_")
    code = R.do(f"improve {iid}", "improve", *R.s, "--label", label, "--only", iid,
                "--experiment", f"{label}-i{k}", "--no-isolate", "--force", *extra)
    result = json.loads((cluster / "result.json").read_text()) if (
        cluster / "result.json").exists() else {}
    out["what"] = " ".join((result.get("edit") or f"close {iid}").split())
    dirty = git(repo, "status", "--porcelain", "--", ".").stdout.strip()
    stop = stopped_because(code, result, bool(dirty))
    if stop:
        git(repo, "checkout", "--", ".")
        git(repo, "clean", "-fdq", "--", ".")
        # The agent looked and declined: no edit, no failure, nothing for a
        # person to settle. The routine does not page anyone over it.
        declined = stop.startswith(NO_EDIT)
        return {**out, "outcome": "skipped", "why": stop, **({"noEdit": True} if declined else {})}, \
            cluster, False
    git(repo, "add", "-A", "--", ".")
    refused = propose_check(R, repo, targets, issue, cluster) if diagnose_rules.kind_of(issue) == "quality" else None
    if refused:
        git(repo, "reset", "-q", "--hard")
        git(repo, "clean", "-fdq", "--", ".")
        return {**out, "outcome": "skipped", "why": refused}, cluster, False
    checked = annotation_check(repo)
    if checked["legacy"]:
        out["legacyAnnotations"] = checked["legacy"]
    breach = (" ".join(checked["refused"]) or None) or storage_breach(
        checked["added"], config.table_storage(R.cfg))
    if breach:
        git(repo, "reset", "-q", "--hard")
        git(repo, "clean", "-fdq", "--", ".")
        return {**out, "outcome": "skipped", "why": breach}, cluster, False
    if not commit(repo, f"candidate: {accept.subject(out['what'])}\n\n{out['what']}"):
        git(repo, "reset", "-q", "--hard")
        return {**out, "outcome": "skipped", "why": "the edit could not be committed"}, cluster, False
    return out, cluster, True


def propose_check(R: Any, repo: pathlib.Path, targets: list[str], issue: dict[str, Any],
                  cluster: pathlib.Path) -> str | None:
    """Propose's checks on a quality finding's finished edit
    (propose_rules.check_candidate), as R candidate and R decide run them: its targets are working questions,
    it states no golden, it repeats no dropped edit, and the agent that wrote it
    read no sealed golden. Unattended, nobody can write the reason a passable
    check asks for, so any refusal stops the edit before it is measured.
    None when it passes."""
    import attempts
    diff = git(repo, "diff", "--cached", "--", ".").stdout
    transcript = cluster / "improver.jsonl"
    got = propose_rules.check_candidate(
        targets=targets, splits={c["qid"]: c.get("split") or "" for c in ledger.read_cases(R.cfg.set_dir)},
        findings=[issue], diff=diff, leaks_of=lambda d: propose_rules.leaks(d, R.cfg.set_dir),
        rejected=attempts.read(R.cfg.set_dir),
        golden_read=lambda: propose_rules.strong(propose_rules.golden_reads(
            R.cfg.set_dir, since=None, agent_files=[transcript])) if transcript.is_file() else [])
    return "; ".join(r["said"] for r in got) or None


def keep_or_drop(R: Any, repo: pathlib.Path, out: dict[str, Any], accepted: bool,
                 message: str, why: str | None, measured: bool, before: int,
                 outcome: str | None = None) -> dict[str, Any]:
    """Settle the candidate commit: amend it into the checkpoint, or take it off.

    Either way the line the acceptance wrote to attempts.jsonl is committed: a
    dropped attempt nobody can read is one somebody pays to drop again.
    `before` is how many attempts the file held before this one.
    """
    import attempts
    line = attempts.path(R.cfg.set_dir)
    recorded = len(attempts.read(R.cfg.set_dir)) > before
    # A set version keeps its attempts in the optimization package, outside
    # the model's repository: nothing to commit, and nothing a reset can lose.
    top = pathlib.Path(git(repo, "rev-parse", "--show-toplevel").stdout.strip() or repo)
    in_repo = line.resolve().is_relative_to(top.resolve())
    kept = line.read_text() if line.exists() and in_repo else None
    if accepted:
        if in_repo:
            git(repo, "add", "-A", "--", str(line))
        commit(repo, message, "--amend")
        return {**out, "outcome": "kept",
                "commit": git(repo, "rev-parse", "HEAD").stdout.strip()}
    git(repo, "reset", "-q", "--hard", "HEAD~1")
    if in_repo and kept is not None and recorded:
        line.write_text(kept)
        git(repo, "add", "-A", "--", str(line))
        commit(repo, f"eval: record a dropped attempt at {out['issue']}\n\n{out['what']}")
    return {**out, "outcome": outcome or ("dropped" if measured else "skipped"),
            "why": why or "not kept"}


# Rounds of the reruns the acceptance check asks for, before it must decide
# (--final), and what each round runs: Decide's, the same as R decide's
# (boxes/decide_rules.py rerun_plan).
from boxes import decide_rules  # noqa: E402
RERUN_ROUNDS = decide_rules.MAX_RERUN_ROUNDS


def judge_failed(cfg: Any, lab: str) -> str | None:
    """Why a run has no number because its judge failed, or None.

    A run whose judgements failed on more than half its cases is `incomplete`
    (run_baseline.run_status), and the acceptance check refuses an incomplete
    run. A one-case rerun whose one judgement failed is such a run."""
    try:
        m = json.loads((cfg.workdir() / "runs" / lab / "run.json").read_text())
    except (OSError, ValueError):
        return None
    errs = m.get("judgeErrors") or []
    if m.get("status") != "incomplete" or not errs:
        return None
    return f"the judge failed on {len(errs)} case(s) of {lab}: {', '.join(map(str, errs))}"


def other_model(R: Any, base: list[str]) -> str | None:
    """Why the baseline runs did not all serve the baseline's model, or None.

    The acceptance check's own test (accept.one_model), asked before it runs,
    so the answer is recorded with the attempt instead of ending the check."""
    import accept
    try:
        accept.one_model([R.cfg.workdir() / "runs" / b for b in base])
    except accept.CannotCheck as e:
        return f"the baseline reruns are not runs of the baseline's model: {e}"
    return None


def one_edit(R: Any, repo: pathlib.Path, issue: dict[str, Any], k: int,
             base_commit: str | None = None) -> dict[str, Any]:
    """Improve, commit, measure, accept, keep or drop. Returns what happened.

    The edit is re-asked twice as an experiment. When the acceptance check
    needs more tries (exit 4), the reruns it names are run, on the baseline
    model and on the experiment, for up to RERUN_ROUNDS rounds; the last check
    is --final, so it keeps, drops, or leaves it undecided, and each of those
    is recorded in attempts.jsonl. Never a decision left at "more runs".

    The baseline's reruns are an experiment too, made from `base_commit`, the
    commit the night's run measured. The main package can serve the candidate
    by now (a watched package serves the working tree), so a rerun on it would
    measure the edit as the baseline. Before each check, every baseline run
    must have served one model; when not, the edit is undecided.

    A run whose judge failed (judge_failed) is run once more under a new
    label. When that one fails too, the edit is undecided. An undecided
    edit is recorded in attempts.jsonl with its reason, never skipped."""
    import accept
    import attempts
    cfg, s, label = R.cfg, R.s, R.label
    out, cluster, committed = make_edit(R, repo, issue, k)
    if not committed:
        return out
    iid, targets, what = out["issue"], out["targets"], out["what"]
    name = f"{label}-c{k}"
    base_name = f"{name}-base"
    base_commit = base_commit or git(repo, "rev-parse", "HEAD~1").stdout.strip()
    only = ",".join(candidate_cases(cfg.set_dir, targets))
    cand: list[str] = []
    base = [label]
    # Every run this edit started, finished or not: each one cost money.
    out["costRuns"] = started = []
    failed, unsure, r = None, None, {}
    final_round = False  # whether the last acceptance check ran as final
    served_base = False
    before = len(attempts.read(cfg.set_dir))

    def run(lab: str, qids: str, *extra: str) -> str | None:
        """Run one; the label that measured, or None (`failed` or `unsure` set)."""
        nonlocal failed, unsure
        for n, l in enumerate((lab, f"{lab}-retry")):
            started.append(l)
            if R.do(f"run {l}", "run", *s, *extra, "--only", qids, "--label", l, "--no-share",
                    "--recover", "--max-turns", R.a.max_turns, "--parallel", R.a.parallel) != 0:
                failed = f"the run {l} did not finish"
                return None
            why = judge_failed(cfg, l)
            if why is None:
                return l
            if n == 1:
                unsure = f"{why}, and again on its retry"
        return None

    if R.do(f"experiment {name}", "experiment", "start", name, *s) != 0:
        failed = "the edit could not be served as an experiment"
    else:
        try:
            for lab in (f"{name}-1", f"{name}-2"):
                got = run(lab, only, "--experiment", name) if failed is None and unsure is None else None
                if got:
                    cand.append(got)
            for rnd in range(RERUN_ROUNDS + 1):
                if failed is not None or unsure is not None:
                    break
                if len(base) > 1:
                    unsure = other_model(R, base)
                    if unsure:
                        break
                final = final_round = rnd == RERUN_ROUNDS
                result = cfg.workdir() / "acceptances" / f"{name}-{rnd}.json"
                # One left by an earlier try under the same name is not this check's.
                result.unlink(missing_ok=True)
                # The base runs are the night's run and its reruns, as R decide's
                # are its baseline check and its reruns: accept never picks a
                # second base run by itself (--aa none).
                code = R.do(f"accept {iid}", "accept", *s,
                            *(w for b in base for w in ("--baseline", b)), "--aa", "none",
                            *(w for c in cand for w in ("--run", c)), "--targets", ",".join(targets),
                            "--issue", iid, "--patch", str(cluster / "edit.patch"), "--what", what,
                            "--result", str(result), *(("--final",) if final else ()),
                            # The Scorecards it reads go in the routine's record, with the decision made on them.
                            "--record", str(record_of(R).out))
                if code == 3:
                    # The check refused to measure (accept's CannotCheck): the
                    # edit is undecided, in accept's own words, and recorded.
                    said = json.loads(result.read_text()).get("detail") if result.is_file() else None
                    unsure = f"the acceptance check could not check: {said or 'it gave no reason (exit 3)'}"
                    break
                if code not in (0, 1, 4, 5):
                    failed = f"the acceptance check could not run (exit {code})"
                    break
                if not result.is_file():
                    # Every other file there is another edit's decision, so none of them says anything of this one.
                    failed = f"the acceptance check ended (exit {code}) and wrote no result for this edit"
                    break
                r = json.loads(result.read_text())
                if code != 4:
                    break
                tries = r.get("rerunTries") or {}
                for side, want in (("b", tries.get("baseline") or {}), ("r", tries.get("candidate") or {})):
                    if side == "b" and want and not served_base:
                        if R.do(f"experiment {base_name}", "experiment", "start", base_name, *s,
                                "--from", base_commit) != 0:
                            failed = f"the baseline commit {base_commit[:12]} could not be served as an experiment"
                            break
                        served_base = True
                    extra = ("--experiment", base_name if side == "b" else name)
                    for i, qs in enumerate(decide_rules.rerun_plan(want), 1):
                        got = run(f"{name}-{side}{rnd + 1}-{i}", ",".join(qs), *extra)
                        if got is None:
                            break
                        (base if side == "b" else cand).append(got)
                    if failed is not None or unsure is not None:
                        break
        finally:
            # On every way out, an error or an interrupt included: an experiment left served holds the
            # edit beside the main package until someone stops it by hand.
            R.do(f"stop {name}", "experiment", "stop", name, *s)
            if served_base:
                R.do(f"stop {base_name}", "experiment", "stop", base_name, *s)
    out["runs"] = cand
    if len(base) > 1:
        out["baselineRuns"] = base
    from boxes import decide, values
    st = record_of(R)

    def rule_now(final_: bool, version: Any = None, extra: list[str] | None = None) -> dict[str, Any]:
        """The answer keep rule as this routine applies it: nobody is here to write the reason a trigger
        asks for, and the flip trigger reads the edits this routine kept earlier. `final_` is whether the
        check it reads ran as final; `version` the version of the rule that read the runs."""
        gained, lost = earlier_kept(cfg.workdir(), name)
        rule = decide.answer_rule(final=final_, explanation="", earlier={"gained": gained, "lost": lost},
                                  extra=extra)
        return {**rule, "version": int(version or rule["version"])}

    def left_undecided(why: str, code: str) -> dict[str, Any]:
        """Undecided with no Comparison read: stored as a Decision (decide.without_comparison), and said in
        attempts.jsonl: a skipped edit nobody recorded is proposed again tomorrow and fails the same way."""
        cid = candidate_of(st, "", cluster, what, targets)
        d_ = decide.without_comparison(rule_now(True), None, targets, cid, why, at=ledger.now(), code=code)
        st.write_decision(d_, None)
        out["decisions"] = [d_.id]
        diff = (cluster / "edit.patch").read_text() if (cluster / "edit.patch").exists() else None
        attempts.append(cfg.set_dir, attempts.row(
            what=what, outcome="undecided", baseline=label, candidates=cand, targets=targets,
            issue_ids=[iid], failed={"measured" if code == "cannot_check" else code: why}, effect={}, diff=diff))
        return keep_or_drop(R, repo, out, False, "", why, True, before, outcome="undecided")
    if unsure is not None and failed is None:
        return left_undecided(unsure, "cannot_check")
    if not r or failed is not None:
        return keep_or_drop(R, repo, out, False, "", failed, failed is None, before)
    out["acceptance"] = {k: r.get(k) for k in ("targetsFixed", "failedAnotherWay", "regressions", "noise",
                                                "unstable", "doubtedGoldens", "result", "reason")}
    out["acceptance"]["rules"] = {k: v.get("ok") for k, v in (r.get("rules") or {}).items()}
    # A measurement that is not valid decides nothing, as R decide refuses on a check that is not VALID
    # (a read of a held-out golden by the agent that wrote the edit stopped it before it was measured:
    # propose_check). Unattended it is recorded as undecided.
    checks = [*((f"run {lab}", "VALID" if run_status(cfg, lab) == "complete" else run_status(cfg, lab))
                for lab in [*base, *cand]),
              *((f"the {side} runs", validity(cfg, labs)) for side, labs in (("base", base), ("candidate", cand)))]
    bad = [f"{what_}: {v or 'none'}" for what_, v in checks if v != "VALID"]
    if bad:
        said = f"{decide_rules.REASON_WORDS['check_invalid']} ({'; '.join(bad)})"
        out["acceptance"]["result"], out["acceptance"]["reason"] = "undecided", "check_invalid"
        if result.is_file():
            result.write_text(json.dumps({**r, "result": "undecided", "reason": "check_invalid"}, indent=1) + "\n")
        return left_undecided(said, "check_invalid")
    # The one quality decision, made as R decide makes it (boxes/decide.decide over the Comparison accept
    # read, with the keep rule's reading of it), and stored by the writer R uses. With nobody here to
    # write the reason a trigger asks for, a trigger leaves the edit undecided, never kept.
    c_value = values.Comparison(**r["comparison"]) if r.get("comparison") else None
    if c_value is None:
        return left_undecided("the acceptance check wrote no Comparison into its result", "cannot_check")
    cid = candidate_of(st, c_value.base_subject_id, cluster, what, targets)
    dec = decide.decide(c_value, rule_now(final_round, r.get("ruleVersion"), keep_answer.extra_rules(r)), targets,
                        cid, at=ledger.now(), keep=r)
    st.write_comparison(c_value)
    st.write_decision(dec, c_value, keep=r)
    out["decisions"] = [dec.id]
    d = {"result": dec.result, "reason": decide.reason_code(dec) or None,
         "detail": "; ".join(x["detail"] for x in dec.conditions
                             if x["held"] is {"dropped": False, "undecided": None}.get(dec.result, True))}
    out["acceptance"]["result"], out["acceptance"]["reason"] = d["result"], d["reason"]
    if result.is_file():
        result.write_text(json.dumps({**r, "result": d["result"], "reason": d["reason"]}, indent=1) + "\n")
    if d["result"] == "undecided":
        why = f"{decide_rules.REASON_WORDS.get(d['reason'] or '', d['reason'] or '')} ({d['detail']})"
        if d["reason"] == "needs_reason":
            # accept recorded the check as it saw it; the decision is this one.
            diff = (cluster / "edit.patch").read_text() if (cluster / "edit.patch").exists() else None
            attempts.append(cfg.set_dir, attempts.row(
                what=what, outcome="undecided", baseline=label, candidates=cand, targets=targets,
                issue_ids=[iid], failed={d["reason"]: d["detail"]}, effect={}, diff=diff))
        return keep_or_drop(R, repo, out, False, "", why, True, before, outcome="undecided")
    why = "; ".join(f"{k}: {v['detail']}" for k, v in (r.get("rules") or {}).items() if v["ok"] is False)
    return keep_or_drop(R, repo, out, d["result"] == "kept",
                        accept.commit_message(r, what) if d["result"] == "kept" else "",
                        why, True, before)


def validity(cfg: Any, labels: list[str]) -> str:
    """R check's tests on these runs of one model (record.runs_check), as a
    check verdict: VALID, or INVALID with the tests it fails. The flip test is
    left to R check: it needs flip triage, which asks an agent."""
    import record
    failed = record.runs_check(cfg.set_dir, [cfg.workdir() / "runs" / lab for lab in labels])
    return "VALID" if not failed else f"INVALID ({', '.join(failed)})"


def run_status(cfg: Any, lab: str) -> str | None:
    """A run's status in its run.json, or None when it cannot be read."""
    try:
        return json.loads((cfg.workdir() / "runs" / lab / "run.json").read_text()).get("status")
    except (OSError, ValueError):
        return None


def earlier_kept(workdir: pathlib.Path, name: str) -> tuple[dict[str, str], dict[str, str]]:
    """For the flip trigger: each question an earlier kept edit gained, and
    each it lost (or regressed), with that edit's name, from the acceptance
    results this routine decided (`result` kept). This edit's own are not
    read."""
    gained: dict[str, str] = {}
    lost: dict[str, str] = {}
    for f in sorted((workdir / "acceptances").glob("*.json")):
        # Only a result this routine decided: `<label>-c<k>-<round>.json` (one_edit). accept.py also keeps a
        # copy of every check under its time, this edit's own included, and that copy is no earlier edit.
        who = re.fullmatch(r"(.+-c\d+)-\d+", f.stem)
        if not who or who[1] == name:
            continue
        try:
            got = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if got.get("result") != "kept":
            continue
        who = who[1]
        for q in got.get("questions") or []:
            if q.get("moved") == "gained":
                gained[q["qid"]] = who
            elif q.get("moved") == "lost" or q.get("role") == "regression":
                lost[q["qid"]] = who
    return gained, lost


# ------------------------------------------------------------------- speed

# Speed codes no edit closes: Propose's (boxes/propose_rules.py).
NO_EDIT_CODES = propose_rules.NO_EDIT_CODES


def speed_issues(run: pathlib.Path) -> list[dict[str, Any]]:
    """The speed issues an edit can close, the source that costs most first.

    Ranked on the replay itself, before anything is built: a source's cost is
    each of its queries' time by how often it ran. `TABLE-NOT-BUILT` and
    `LIVE-FALLBACK` need a build or a look at the server, not an edit.
    """
    try:
        by_source = json.loads((run / "summary.json").read_text()).get("by_source") or {}
    except (OSError, ValueError):
        by_source = {}

    def cost(i: dict[str, Any]) -> float:
        s = by_source.get((i.get("evidence") or {}).get("source")) or {}
        return s.get("weighted_ms") or s.get("total_ms") or 0.0
    got = propose_rules.open_findings(ledger.read_findings(run), kind="performance", owners=("model",))
    return sorted(got, key=lambda i: (-cost(i), i["issue_id"]))


def target_answers(run: pathlib.Path, targets: list[str]) -> dict[str, dict[str, Any]]:
    """What the server said of each targeted query in one replay, from its
    path report: `{qid: {"kind", "skipped"}}`. For the words of an attempt
    only (why_live): the decision reads the replay's Scorecard, not this."""
    path = run / "results.jsonl"
    rows = read_jsonl(path) if path.is_file() else []
    want = set(targets)
    return {r["qid"]: {"kind": (r.get("served_by") or {}).get("kind"),
                       "skipped": r.get("skipped") or []}
            for r in rows if r.get("qid") in want and not r.get("error")}


def why_live(answers: dict[str, dict[str, Any]], verdicts: list[dict[str, Any]] | None = None) -> str:
    """The server's own reason a targeted query was answered live: a table that
    does not serve at all, else the first skip on the first live query."""
    for v in verdicts or []:
        if v.get("verdict") not in (None, "serves", "awaiting_build"):
            return f"{v.get('source')} does not serve: {v.get('message') or v.get('reason')}"
    for q in sorted(q for q, a in answers.items() if a["kind"] == "live"):
        for sk in answers[q]["skipped"]:
            return f"{q}: {sk.get('reason')}" + (f" ({sk['detail']})" if sk.get("detail") else "")
    return "no table answered them, and the path report gave no reason"


def record_of(R: Any) -> Any:
    """The record of the decisions this routine makes: a boxes Store in the
    workdir, beside the routine's own file (`routines/<label>.record`). Every
    Decision the routine makes is a row there, written by the one writer
    (boxes/store.Store.write_decision), as R's are in its out folder."""
    from boxes import store as box_store
    return box_store.Store(R.cfg.workdir() / "routines" / f"{R.label}.record",
                           str(R.cfg.get("model", "package") or ""))


def candidate_of(st: Any, base_subject_id: str, cluster: pathlib.Path, what: str, targets: list[str]) -> str:
    """The edit as a Candidate in the routine's record (its diff, what it
    aims at, the model it applies to): a Decision is stored under the
    candidate it decides. Returns its id."""
    from boxes import values
    diff = (cluster / "edit.patch").read_text() if (cluster / "edit.patch").exists() else ""
    c = values.Candidate(base_subject_id=base_subject_id, diff=diff, aims=sorted(targets), title=what)
    if not st.rows("candidate", candidate_id=c.id):
        st.write_candidate(c)
    return c.id


def decide_replay(R: Any, st: Any, run: pathlib.Path, base: str, targets: list[str], cid: str) -> tuple[Any, Any]:
    """One replay of a speed edit decided by the path `R measure --confirm`
    takes: the finished replay folder Measured and Scored against the base
    replay's rows (boxes/chain.replay_run), then Compare and Decide, both
    stored (boxes/chain.confirm_replay). Nothing is read from the replay's
    own summary. Returns the Decision and the Comparison as lists (None when
    there is no Comparison)."""
    from boxes import chain
    import ledger
    meta = json.loads((run / "run.json").read_text())
    band, floor = decide_rules.bounds_of(meta, R.cfg)
    _, sc = chain.replay_run(st, run, base)
    _, d, lists, _ = chain.confirm_replay(
        st, run, base, sc, sorted(targets), cid, band, floor, at=ledger.now(),
        bookkeeping={"candidate_id": cid, "base_run_id": base, "candidate_run_id": run.name, "base_kind": "baseline"})
    return d, lists


def build_said(build: dict[str, Any]) -> str:
    """The commit message's build line. A time no table reported is said to be
    missing, never printed as None, and a sum over some tables says how many
    it leaves out."""
    n = build.get("tables")
    ms = build.get("build_ms")
    missing = (build.get("unreported") or {}).get("build_ms") or 0
    if ms is None:
        return f"It builds {n} table(s) on each refresh; their build time was not reported."
    return (f"It builds {n} table(s) in {ms:g} ms on each refresh"
            + (f" ({missing} of them did not report a build time, so the total leaves them out)."
               if missing else "."))


def edit_sources(repo: pathlib.Path, issue: dict[str, Any]) -> set[str]:
    """The sources the candidate commit touched: the one its issue is about,
    and each source a table annotation it added or changed sits on. A replay
    blocks on a result cut by the row limit only on these."""
    names = malloy_names(git(repo, "diff", "--name-only", "-z", "--no-renames", "--relative", "HEAD~1",
                             "HEAD", "--", ".").stdout)
    before = "\n".join(git(repo, "show", f"HEAD~1:./{n}").stdout for n in names)
    after = "\n".join(git(repo, "show", f"HEAD:./{n}").stdout for n in names)
    added = rules.check_annotations(before, after)["added"]
    out = {a["name"] for a in added if a.get("on") == "source" and a.get("name")}
    src = (issue.get("evidence") or {}).get("source")
    return out | ({src} if src else set())


def one_speed_edit(R: Any, repo: pathlib.Path, issue: dict[str, Any], k: int,
                   base_commit: str | None = None) -> dict[str, Any]:
    """Improve, commit, build, replay twice, decide, keep or drop. A replay
    compares with the stored replay of the night, so `base_commit` is unused.

    Each replay is decided by the one latency keep rule on the one path
    (decide_replay: the Comparison and the Decision `R measure --confirm`
    makes, stored in the routine's record). Two replays, because one replay's
    total moves by itself and the routine has one replay of the unchanged
    model to compare with: the edit is kept only when both Decisions keep it,
    dropped when either drops it, and undecided otherwise
    (decide_rules.replays_agree, which reads the Decisions alone).

    After the first replay the second is skipped when the first Decision says
    no stored table answered what the edit aimed at: a table that never
    answers cannot be the speed-up. That is read from the Decision, so the
    whole rule ran first: a changed answer still drops the edit."""
    import attempts
    from boxes import chain, decide
    cfg, s, label = R.cfg, R.s, R.label
    # Nobody is here to approve a table. The edit is measured and left on a
    # branch, and merging the branch is the approval.
    out, cluster, committed = make_edit(R, repo, issue, k, ("--unattended",))
    if not committed:
        return out
    iid, what = out["issue"], out["what"]
    touched = edit_sources(repo, issue)
    name = f"{label}-c{k}"
    replays = [f"{name}-1", f"{name}-2"]
    runs = cfg.workdir() / "runs"
    failed, early = None, None
    decided: list[tuple[Any, Any]] = []
    st, cid = record_of(R), ""
    if R.do(f"experiment {name}", "experiment", "start", name, *s) != 0:
        failed = "the edit could not be served and built as an experiment"
    else:
        try:
            for r in replays:
                if failed is not None or early is not None:
                    break
                # Exit 1 is a replay that ran and found changed rows: a result.
                if R.do(f"query-replay {r}", "query-replay", *s, "--experiment", name,
                        "--from", label, "--baseline", label, "--label", r, "--no-share",
                        "--touched", ",".join(sorted(touched))) not in (0, 1):
                    failed = f"the replay {r} did not run"
                    break
                if not cid:
                    # The night's replay as values, once: the base every replay of the edit is compared with.
                    base_m = chain.replay_base(st, runs / r, label)
                    if base_m is not None and not st.rows("measurement", run_id=label):
                        chain.replay_run(st, runs / label)
                    cid = candidate_of(st, base_m.subject_id if base_m is not None else "", cluster, what,
                                       out["targets"])
                d, lists = decide_replay(R, st, runs / r, label, out["targets"], cid)
                decided.append((d, lists))
                if r == replays[0] and decide.reason_code(d) == "none_from_storage":
                    meta = runs / r / "run.json"
                    mat = (json.loads(meta.read_text()).get("materialization") or {}) if meta.exists() else {}
                    early = (f"no targeted query was answered by a table; "
                             f"{why_live(target_answers(runs / r, out['targets']), mat.get('serveVerdicts'))}")
        finally:
            # On every way out, an error or an interrupt included (one_edit says why).
            R.do(f"stop {name}", "experiment", "stop", name, *s)
    out["runs"] = replays[:len(decided)] if failed is None else replays
    before = len(attempts.read(cfg.set_dir))
    result, rules, effect = "undecided", {}, {}
    if failed is None:
        codes = [(d.result, decide.reason_code(d) or None) for d, _ in decided]
        result, _, _ = decide_rules.replays_agree(codes)
        # Why each replay did not keep it, in the rule's words, with the server's reason for a live answer.
        for n, (res, reason) in enumerate(codes, 1):
            if res != "kept":
                words = decide_rules.REASON_WORDS.get(reason or "", reason or "")
                if reason == "none_from_storage":
                    words += f"; {early if n == 1 and early else why_live(target_answers(runs / replays[n - 1], out['targets']))}"
                rules[f"replay {n}"] = words
        if len(decided) < decide_rules.UNATTENDED_REPLAYS and early is None:
            rules["twice"] = f"{len(decided)} replay(s) of the edit"
        # What the replay itself reported of its builds; the times are the Comparison's.
        last = decided[-1][1] or {} if decided else {}
        try:
            summary = json.loads((runs / out["runs"][-1] / "summary.json").read_text()) if out["runs"] else {}
        except (OSError, ValueError):
            summary = {}
        effect = {"totalBeforeMs": last.get("total_before_ms"),
                  "totalAfterMs": last.get("total_after_ms"),
                  "buildBefore": (summary.get("compare") or {}).get("build_before"),
                  "buildAfter": summary.get("build")}
        diff = (cluster / "edit.patch").read_text() if (cluster / "edit.patch").exists() else None
        attempts.append(cfg.set_dir, attempts.row(
            what=what, outcome=result, baseline=label,
            candidates=out["runs"], targets=out["targets"], issue_ids=[iid], failed=rules,
            effect=effect, diff=diff))
        out["decisions"] = [d.id for d, _ in decided]
    accepted = result == "kept"
    out["effect"] = effect
    build = (effect.get("buildAfter") or {})
    # The gain the keep rule kept it for, in the rule's own words (the last replay's). Never the workload's
    # total: that holds the queries the edit cannot have touched, whose move is the machine's noise.
    last_lists = (decided[-1][1] or {}) if decided else {}
    gain = decide.gain_words(last_lists, decide_rules.measured_gain(last_lists, out["targets"]))
    message = "\n".join([
        f"checkpoint: {accept.subject(what)}", "", what, "",
        f"A speed edit, kept on two query replays against {label}: a stored table answered "
        f"what it was aimed at, no answer changed, no query slower, and faster where it aimed: "
        f"{', '.join(gain) or 'nothing'}.",
        build_said(build) if build else "It builds no table.",
        f"Replays: {', '.join(replays)}."])
    why = failed or "; ".join(f"{k}: {v}" for k, v in rules.items())
    return keep_or_drop(R, repo, out, accepted, message, why, failed is None, before,
                        outcome="undecided" if failed is None and result == "undecided" else None)


def improve_quality(R: Any) -> dict[str, Any]:
    """Every edit a quality routine tries, on a branch. Returns its `improve` record."""
    return on_a_branch(R, open_issues(R.run_dir), one_edit,
                       "the diagnosis found nothing the model's repository owns")


def improve_speed(R: Any) -> dict[str, Any]:
    """Every edit a speed routine tries, on a branch. Returns its `improve` record."""
    return on_a_branch(R, speed_issues(R.run_dir), one_speed_edit,
                       "the replay found no source an edit would speed up")


def edit_cost(R: Any, issue: dict[str, Any], edit: dict[str, Any]) -> float:
    """What one edit cost in model calls: the improving agent, then every run
    the edit started: its candidate runs, the baseline's reruns, a judge
    retry, and a run that failed part way, which was paid for all the same.
    The night's own run is counted with the night, not here. A replay costs
    nothing."""
    total = 0.0
    cluster = R.run_dir / "artifacts" / "clusters" / issue["issue_id"].replace("/", "_")
    try:
        total += json.loads((cluster / "result.json").read_text()).get("cost_usd") or 0
    except (OSError, ValueError):
        pass
    runs = (edit.get("costRuns") if edit.get("costRuns") is not None else
            [*(edit.get("runs") or []), *(edit.get("baselineRuns") or [])])
    for r in dict.fromkeys(x for x in runs if x != R.label):
        try:
            m = json.loads((R.cfg.workdir() / "runs" / r / "run.json").read_text())
        except (OSError, ValueError):
            continue
        total += (m.get("answererCostUsd") or 0) + (m.get("judgeCostUsd") or 0)
    return round(total, 4)


def repo_not_ready(repo: pathlib.Path) -> str | None:
    """Why improve mode cannot leave edits in `repo`, or None."""
    if git(repo, "rev-parse", "--is-inside-work-tree").stdout.strip() != "true":
        return f"{repo} is not a git checkout, so there is no branch to leave an edit on"
    # The whole repository, not only the package: a dropped edit is taken off
    # with a hard reset, which would take any other uncommitted work with it.
    top = pathlib.Path(git(repo, "rev-parse", "--show-toplevel").stdout.strip())
    dirty = git(top, "status", "--porcelain").stdout.strip()
    if dirty:
        return (f"the repository at {top} has uncommitted changes "
                f"({len(dirty.splitlines())} path(s)). Commit or stash them: "
                f"an edit is committed there and a dropped one is reset away")
    return None


def on_a_branch(R: Any, found: list[dict[str, Any]], try_one: Any, nothing: str) -> dict[str, Any]:
    """Try an edit for each of `found` on the branch eval/<label>, and end on
    the branch the repository was on."""
    repo = pathlib.Path(R.cfg.need(None, "model", "repo"))
    # Asked again here, not only before the run: the repository can change
    # while the run is answering.
    why = repo_not_ready(repo)
    if why:
        return {"edits": [], "why": why}
    issues = found[:R.a.max_edits]
    if not issues:
        return {"edits": [], "why": nothing}
    start = git(repo, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
    if start == "HEAD":
        start = git(repo, "rev-parse", "HEAD").stdout.strip()
    base = git(repo, "rev-parse", "HEAD").stdout.strip()
    branch = f"eval/{R.label}"
    if git(repo, "checkout", "-q", "-b", branch).returncode != 0:
        return {"edits": [], "why": f"the branch {branch} could not be made; it may already exist"}
    edits: list[dict[str, Any]] = []
    # The cap covers the night, not only the run: checked before each edit,
    # so the last edit can run past it by at most what one edit costs.
    cap = getattr(R.a, "max_cost_usd", None)
    spent = sum(v or 0 for v in ((R.result.get("number") or {}).get("costUsd") or {}).values())
    capped = None
    stop_after = getattr(R.a, "max_dropped", None)
    settled = base  # the branch's tip once every edit tried so far is kept or taken off
    try:
        for k, issue in enumerate(issues, 1):
            # The loop's stop rules (boxes/loop_rules.py): the cost cap, and
            # drops in a row. An undecided edit or one never
            # measured (skipped) is not a drop.
            ends = loop_rules.stops(tried=k - 1, results=[e["outcome"] for e in edits], max_dropped=stop_after,
                                    spent=spent, cap=cap)
            if "cost" in ends:
                capped = (f"stopped before edit {k} of {len(issues)}: ${spent:.2f} spent, at or "
                          f"over --max-cost-usd {cap:g}")
                break
            if "dropped" in ends:
                in_a_row = loop_rules.dropped_in_a_row(e["outcome"] for e in edits)
                capped = (f"stopped before edit {k} of {len(issues)}: the last {in_a_row} "
                          f"edits were dropped (--max-dropped {stop_after})")
                break
            e = try_one(R, repo, issue, k, base)
            e["costUsd"] = edit_cost(R, issue, e)
            spent += e["costUsd"]
            edits.append(e)
            # Every edit so far is settled: kept as a commit, or taken off.
            settled = git(repo, "rev-parse", "HEAD").stdout.strip()
    except BaseException:
        # An edit cut short (an error, an interrupt) is written and not decided. It is put back before the
        # branch is left: its files would follow the checkout to the branch the run started on, and its
        # candidate commit would sit on the branch a person merges. The repository was clean when the run
        # began (repo_not_ready), so nothing else is lost.
        git(repo, "reset", "-q", "--hard", settled)
        git(repo, "clean", "-fdq", "--", ".")
        raise
    finally:
        moved = git(repo, "rev-parse", "HEAD").stdout.strip() != base
        git(repo, "checkout", "-q", start)
        if not moved:
            git(repo, "branch", "-q", "-D", branch)
    return {"branch": branch if moved else None, "base": base, "edits": edits,
            "kept": sum(e["outcome"] == "kept" for e in edits),
            "measured": sum(e["outcome"] in decide_rules.OUTCOMES for e in edits),
            "costUsd": round(sum(e["costUsd"] for e in edits), 4),
            **({"capped": capped} if capped else {})}


# ------------------------------------------------------------------ the PR

def for_a_person(run: pathlib.Path, set_dir: pathlib.Path,
                 imp: dict[str, Any]) -> list[str]:
    """What only a person can settle, one line each: keys nobody verified,
    verdicts the judge would not decide, keys the judge or the improving agent
    doubted, and failures diagnosed as the eval's own (dataset)."""
    cases = {c["qid"]: c for c in ledger.read_cases(set_dir)} if (
        set_dir / "cases.jsonl").is_file() else {}
    events = (read_jsonl(run / "events.jsonl") if (run / "events.jsonl").is_file() else []) \
        + ledger.read_findings(run)
    out = []
    for q, c in cases.items():
        st = (c.get("golden") or {}).get("status")
        if st and st != "verified":
            out.append(f"`{q}`: the golden is `{st}`, not verified"
                       + ("" if from_production(c) else f". \"{c['question']}\""))
    for e in events:
        # Codes and qids only. The judge's reason and note, and a diagnosis,
        # describe the golden, and this body is published with the branch and
        # named to the conductor. The text stays in events.jsonl and findings.jsonl.
        if e.get("kind") == "score" and e.get("verdict") == "needs_human":
            out.append(f"`{e['qid']}`: the judge would not decide")
        elif e.get("kind") == "score" and e.get("judge_doubt") in ("suspect", "verified_wrong"):
            out.append(f"`{e['qid']}`: the judge doubts the golden ({e['judge_doubt']})")
        elif e.get("kind") == "issue" and e.get("owner") == "dataset" or (
                e.get("kind") == "issue" and e.get("component") == "dataset"):
            out.append(f"`{', '.join(e.get('qids') or [])}`: diagnosed as the eval's own problem "
                       f"({e.get('primary_code')})")
    for e in imp.get("edits") or []:
        for g in (e.get("acceptance") or {}).get("doubtedGoldens") or []:
            out.append(f"`{g}`: the acceptance check set this golden aside as doubted")
        if e.get("outcome") == "skipped" and "golden" in (e.get("why") or ""):
            out.append(f"{e['issue']}: {e['why'][:200]}")
    return list(dict.fromkeys(out))


def from_production(c: dict[str, Any]) -> bool:
    """A case whose question a production user asked. Its text stays out of
    the model repository's pull request: the optimization package holds it."""
    return "asked" in (c.get("sourceFields") or {}) or "production" in (c.get("tags") or [])


def pr_body(R: Any, imp: dict[str, Any]) -> str:
    """The pull request body for the branch: why (production failures, with how
    often they were asked), what changed, the evidence, and what a person must
    settle. Plain Markdown, no answer values, no production user's question
    (a case id and its failure codes name it), and no path on this machine."""
    set_dir = R.cfg.set_dir
    meta = R.cfg.set_meta
    cases = {c["qid"]: c for c in ledger.read_cases(set_dir)} if (
        set_dir / "cases.jsonl").is_file() else {}
    n = R.result.get("number") or {}
    lines = [f"Eval routine `{R.label}` on set `{R.cfg.set_name}`"
             + (f", version `{meta['version']}`" if meta.get("version") else "")
             + ".", ""]
    accepted = [e for e in imp.get("edits") or [] if e["outcome"] == "kept"]
    lines += ["## What changed", ""]
    for e in accepted:
        lines.append(f"- {e['what']}")
    if not accepted:
        lines.append("- No edit was kept.")
    aimed = [q for e in accepted or [e for e in imp.get("edits") or [] if e.get("targets")]
             for q in e.get("targets") or []]
    # A set written before launch has no production behind its questions:
    # say what it does have, not "asked ? times".
    from_prod = any("asked" in ((cases.get(q) or {}).get("sourceFields") or {}) for q in aimed)
    lines += ["", ("## Why: production failures it closes" if accepted
                   else "## The production failures the edits aimed at") if from_prod
              else ("## Why: the set's questions it fixes" if accepted
                    else "## The set's questions the edits aimed at"), ""]
    for q in aimed:
        c = cases.get(q) or {}
        sf = c.get("sourceFields") or {}
        codes = [t.split(":", 1)[1] for t in c.get("tags") or [] if t.startswith("failure:")]
        if not from_production(c):
            lines.append(f"- \"{c.get('question', q)}\": wrong in the baseline run, and the "
                         f"failure it had gone in every run of the edit" if accepted else
                         f"- \"{c.get('question', q)}\": wrong in the baseline run")
            continue
        lines.append(f"- `{q}`: asked {sf.get('asked', '?')} time(s), "
                     f"judged wrong {sf.get('judgedWrong', '?')}"
                     + (f" ({', '.join(codes)})" if codes else "")
                     + (f"; key from {sf['keyFrom']}" if sf.get("keyFrom") else ""))
    if from_prod:
        lines += ["", "Each question's text is in the optimization package, in set "
                  + (f"version `{meta['version']}`" if meta.get("version") else f"`{R.cfg.set_name}`")
                  + "'s cases.jsonl: production users asked them, so they stay out of this repository."]
    lines += ["", "## Evidence", "",
              f"- Baseline run `{R.label}`: {n.get('passed')} of {n.get('decided')} decided cases passed."]
    controls = [q for q, c in cases.items() if "control" in (c.get("tags") or [])]
    for e in imp.get("edits") or []:
        acc = e.get("acceptance") or {}
        rules = acc.get("rules") or {}
        lines.append(f"- `{e['issue']}`: {e['outcome']}"
                     + (f", runs {', '.join(f'`{r}`' for r in e.get('runs') or [])}" if e.get("runs") else "")
                     + (f"; targets fixed: {len(acc.get('targetsFixed') or [])} of {len(e.get('targets') or [])}"
                        if acc else "")
                     + (f"; wrong another way, a separate issue: {', '.join(acc['failedAnotherWay'])}"
                        if acc.get("failedAnotherWay") else "")
                     + (f"; regressions: {len(acc.get('regressions') or [])}" if acc else "")
                     + (f"; controls re-asked: {len(controls)}" if controls else "")
                     + (f"; rules: {', '.join(k + (' ok' if v else ' FAILED') for k, v in rules.items())}"
                        if rules else "")
                     + (f". Why not: {e['why'][:300]}" if e.get("why") and e["outcome"] != "kept" else ""))
    if imp.get("capped"):
        lines.append(f"- {imp['capped']}")
    cost = (n.get("costUsd") or {})
    lines.append(f"- Cost: run ${sum(v or 0 for v in cost.values()):.2f}, edits ${imp.get('costUsd') or 0:.2f}.")
    people = for_a_person(R.run_dir, set_dir, imp)
    lines += ["", "## For a person to settle", ""]
    lines += [f"- {x}" for x in people] or ["- Nothing."]
    if people:
        lines += ["", f"Why, for each: the score events in run `{R.label}`'s `events.jsonl` and the "
                      f"issue events in its `findings.jsonl`. "
                      f"They quote the goldens, so an agent must not read them."]
    lines += ["", "Every edit tried, accepted or not, is in the set's attempts file "
              f"(`{__import__('attempts').FILE}`)."]
    return "\n".join(lines) + "\n"
