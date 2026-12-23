#!/usr/bin/env python3
"""Tests for improve_mode.py: what an edit is re-asked on, and what is left on the branch."""
import argparse
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import attempts  # noqa: E402
import config  # noqa: E402
import improve_mode as im  # noqa: E402
from boxes import decide_rules  # noqa: E402
import rules  # noqa: E402
from accept_test import DOUBT, case  # noqa: E402
from boxes import answer_fixtures as F  # noqa: E402


def sh(cwd, *args):
    return subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True,
                          check=True).stdout.strip()


def ledger_qids(set_dir):
    """Every non-test question of the set: what the night's run answered."""
    return [json.loads(x)["qid"] for x in (set_dir / "cases.jsonl").read_text().splitlines()
            if x.strip() and json.loads(x).get("split") != "test"]


# A pooled Comparison of the answer run, as accept.py writes into its result: what the routine decides on.
POOLED = {"instrument": "answer", "workload_version": "v", "search_mode": "lexical", "base_scorecard_id": "sc-b",
          "candidate_scorecard_id": "sc-c", "base_subject_id": "sb-b", "candidate_subject_id": "sb-c",
          "items": [], "base_totals": {}, "candidate_totals": {}, "base_scorecard_ids": ["sc-b"],
          "candidate_scorecard_ids": ["sc-c"]}


class FakeRoutine:
    """A routine whose steps are functions, so no server or agent is needed."""

    def __init__(self, cfg, label, on):
        self.cfg, self.label, self.on, self.ran = cfg, label, on, []
        self.s = ["--set", str(cfg.set_dir)]
        self.run_dir = cfg.workdir() / "runs" / label
        self.a = argparse.Namespace(max_turns="40", parallel="4", max_edits=1, max_cost_usd=None,
                                    max_dropped=None)
        self.result = {}

    def do(self, name, *args):
        self.ran.append((name, args))
        return self.on.get(name.split()[0], lambda *a: 0)(*args) or 0


class Mode(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.repo = self.root / "repo"
        (self.repo / "pkg").mkdir(parents=True)
        (self.repo / "evals").mkdir()
        (self.repo / "pkg" / "m.malloy").write_text("source: orders is t\n")
        (self.repo / "evals" / "set.json").write_text('{"name": "s"}')
        (self.repo / "evals" / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev", "tags": ["returns"]},
            {"qid": "near", "split": "dev", "tags": ["returns", "dates"]},
            {"qid": "far", "split": "dev", "tags": ["geo"]},
            {"qid": "held", "split": "holdout", "tags": ["geo"]},
            {"qid": "final", "split": "test", "tags": ["returns"]})))
        (self.repo / "evals" / "eval.toml").write_text(
            f'[paths]\nworkdir = "{self.root / "w"}"\n[model]\npackage = "p"\n'
            f'environment = "e"\nrepo = "../pkg"\n'
            # The speed edits here build tables in the warehouse.
            f'[performance]\nserving = "warehouse"\n')
        sh(self.repo, "init", "-q", "-b", "main")
        sh(self.repo, "add", ".")
        sh(self.repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base")
        self.cfg = config.load(self.repo / "evals")
        self.run = self.root / "w" / "runs" / "night"
        self.run.mkdir(parents=True)
        self.issue([{"id": "night:c1", "qids": ["fix"], "owner": "model"}])

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def issue(self, issues):
        ev = []
        for i in issues:
            ev += [{"kind": "issue", "issue_id": i["id"], "qids": i["qids"], "owner": i["owner"],
                    "component": i.get("component")},
                   {"kind": "issue_status", "issue_id": i["id"], "status": i.get("status", "open")}]
        (self.run / "findings.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))

    def steps(self, accepted=True, edit=True, improve_exit=0):
        """What each step would have done: the agent's edit, and accept's record."""
        def improve(*args):
            d = self.run / "artifacts" / "clusters" / "night:c1"
            d.mkdir(parents=True, exist_ok=True)
            (d / "result.json").write_text(json.dumps(
                {"edit": "say what net sales excludes"} if edit else {"disagreement": "the golden is wrong"}))
            (d / "edit.patch").write_text("+  #(doc) net\n")
            if edit:
                (self.repo / "pkg" / "m.malloy").write_text("#(doc) net\nsource: orders is t\n")
            return improve_exit

        def accept(*args):
            out = pathlib.Path(args[args.index("--result") + 1])
            out.parent.mkdir(parents=True, exist_ok=True)
            # A whole result, as accept.py writes one: every rule of the keep rule, and the Comparison it read.
            rules = {k: {"ok": True, "detail": "holds"} for k in (
                "twice", "targets tried", "regressions", "no held-out question broke", "both splits", "one change")}
            rules["score rises"] = {"ok": accepted, "detail": "net +1" if accepted else "net -1"}
            out.write_text(json.dumps({
                "result": "kept" if accepted else "dropped",
                "reason": "keep_rule_held" if accepted else "score_rises",
                "baseline": "night", "candidates": ["a", "b"],
                "replay": None, "targets": ["fix"], "rules": rules, "comparison": POOLED}))
            attempts.append(self.cfg.set_dir, attempts.row(
                what="say what net sales excludes", outcome="kept" if accepted else "dropped",
                baseline="night", candidates=["a", "b"], targets=["fix"],
                failed={} if accepted else {"score rises": "net -1"}, effect={}))
            return 0 if accepted else 1

        def run(*args):
            d = self.root / "w" / "runs" / args[args.index("--label") + 1]
            d.mkdir(parents=True, exist_ok=True)
            (d / "run.json").write_text(json.dumps({"status": "complete"}))
        (self.run / "run.json").write_text(json.dumps({"status": "complete"}))
        return {"improve": improve, "accept": accept, "run": run}

    def go(self, cap=None, spent=None, **kw):
        R = FakeRoutine(self.cfg, "night", self.steps(**kw))
        R.a.max_cost_usd = cap
        if spent is not None:
            R.result = {"number": {"costUsd": {"answerer": spent, "judge": None}}}
        return im.improve_quality(R), R

    def test_each_edit_says_what_it_cost_the_agent_and_its_two_runs(self):
        on = self.steps()
        improve = on["improve"]

        def priced(*args):
            code = improve(*args)
            d = self.run / "artifacts" / "clusters" / "night:c1"
            (d / "result.json").write_text(json.dumps(
                {"edit": "say what net sales excludes", "cost_usd": 0.5}))
            return code

        def run(*args):
            label = args[args.index("--label") + 1]
            d = self.root / "w" / "runs" / label
            d.mkdir(parents=True, exist_ok=True)
            (d / "run.json").write_text(json.dumps({"answererCostUsd": 0.75, "judgeCostUsd": 0.25}))
            return 0
        R = FakeRoutine(self.cfg, "night", {**on, "improve": priced, "run": run})
        r = im.improve_quality(R)
        self.assertEqual((r["edits"][0]["costUsd"], r["costUsd"]), (2.5, 2.5))

    def test_a_check_that_wrote_no_result_never_takes_another_edit_s(self):
        """The newest file in acceptances/ was read in its place, so an edit was committed on another's `kept`."""
        on = self.steps()
        other = self.root / "w" / "acceptances" / "other-c1-0.json"
        on["accept"]("--result", str(other))
        attempts.path(self.cfg.set_dir).unlink()   # only its result is wanted, not a line in this repository
        for left in (None, "night-c1-0.json"):   # nothing of this edit's, or what an earlier try of it left
            with self.subTest(left):
                if left:
                    (other.parent / left).write_text(other.read_text())
                r = im.improve_quality(FakeRoutine(self.cfg, "night", {**on, "accept": lambda *a: 0}))
                self.assertEqual([e["outcome"] for e in r["edits"]], ["skipped"])
                self.assertIn("wrote no result for this edit", r["edits"][0]["why"])

    def test_a_night_already_at_the_cap_tries_no_edit_and_says_why(self):
        r, R = self.go(cap=2, spent=2.5)
        self.assertEqual((r["edits"], r["branch"]), ([], None))
        self.assertIn("stopped before edit 1 of 1: $2.50 spent, at or over --max-cost-usd 2",
                      r["capped"])
        self.assertNotIn("improve", [n.split()[0] for n, _ in R.ran])
        self.assertEqual(sh(self.repo, "branch", "--list", "eval/night"), "")

    # ------------------------------------------------------------- the cases

    def test_an_edit_is_re_asked_on_its_targets_holdout_and_tag_neighbours_never_test(self):
        self.assertEqual(im.candidate_cases(self.cfg.set_dir, ["fix"]), ["fix", "near", "held"])

    def test_only_open_clusters_the_models_repository_owns_largest_first(self):
        self.issue([{"id": "a", "qids": ["x"], "owner": "model"},
                    {"id": "b", "qids": ["x", "y"], "owner": "package-skill"},
                    {"id": "c", "qids": ["x", "y", "z"], "owner": "retrieval"},
                    {"id": "d", "qids": ["x", "y", "z"], "owner": "model", "component": "performance"},
                    {"id": "e", "qids": ["x", "y", "z"], "owner": "model", "status": "fixed"}])
        self.assertEqual([i["issue_id"] for i in im.open_issues(self.run)], ["b", "a"])

    def test_controls_are_always_re_asked_and_a_tag_every_production_case_has_is_no_neighbour(self):
        (self.repo / "evals" / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev", "tags": ["production", "failure", "failure:MISSING"]},
            {"qid": "same", "split": "dev", "tags": ["production", "failure", "failure:MISSING"]},
            {"qid": "other", "split": "dev", "tags": ["production", "failure", "failure:GRAIN"]},
            {"qid": "ok", "split": "dev", "tags": ["production", "control"]})))
        self.assertEqual(im.candidate_cases(self.cfg.set_dir, ["fix"]), ["fix", "same", "ok"])

    def test_a_set_with_no_holdout_and_no_controls_re_asks_every_case_but_test(self):
        (self.repo / "evals" / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev", "tags": ["rank"]},
            {"qid": "far", "split": "dev", "tags": ["count"]},
            {"qid": "kept", "split": "test", "tags": ["rank"]})))
        self.assertEqual(im.candidate_cases(self.cfg.set_dir, ["fix"]), ["fix", "far"])

    def test_a_table_is_refused_where_serving_forbids_it(self):
        ex = rules.check_annotations("", '#(extract) into="lake.s"\nsource: s is t -> { select: a }\n')["added"]
        wh = rules.check_annotations("", 'source: s is t extend {\n  #(rollup) grain=["a"]\n'
                                         '  measure: n is count()\n}\n')["added"]
        mat = rules.check_annotations("", "#(materialize)\nsource: s is t\n")["added"]
        self.assertIn("builds an extract in the lake", im.storage_breach(ex, "warehouse"))
        self.assertIsNone(im.storage_breach(wh + mat, "warehouse"))
        self.assertIn("the only form is #(extract)", im.storage_breach(wh, "lake"))
        self.assertIn("the only form is #(extract)", im.storage_breach(mat, "lake"))
        self.assertIsNone(im.storage_breach(ex, "lake"))
        self.assertIsNone(im.storage_breach(ex + wh + mat, "either"))
        # A table the model already declared is not the edit's.
        kept = rules.check_annotations("#(materialize)\nsource: s is t\n", "#(materialize)\nsource: s is t\n")
        self.assertIsNone(im.storage_breach(kept["added"], "lake"))

    def test_storage_is_refused_in_every_mode(self):
        lake_text = '#(materialize) storage="lake"\nsource: s is t\n'
        for before in ("", "#(materialize)\nsource: s is t\n"):
            # Added, or written onto a table the model already declared.
            got = rules.check_annotations(before, lake_text)
            self.assertEqual(len(got["refused"]), 1)
            self.assertIn("`storage=` on source `s`: it is retired", got["refused"][0])
        # On another tag line of the same definition, and on a rollup.
        split = rules.check_annotations("", '#(materialize)\n# storage="lake"\nsource: s is t\n')
        self.assertIn("`storage=`", " ".join(split["refused"]))
        roll = rules.check_annotations("", 'source: s is t extend {\n  #(rollup) grain=["a"] storage="lake"\n'
                                           '  measure: n is count()\n}\n')
        self.assertIn("`storage=` on measure `n`", " ".join(roll["refused"]))
        # The refusal comes before the serving rule, so no mode lets it through.
        self.assertTrue(rules.check_annotations("", lake_text)["refused"])
        # One the model already had is reported, never refused.
        kept = rules.check_annotations(lake_text, lake_text)
        self.assertEqual((kept["refused"], len(kept["legacy"])), ([], 1))

    def test_after_k_edits_in_a_row_rejected_it_stops_and_says_so_and_undecided_is_no_drop(self):
        self.issue([{"id": f"night:c{i}", "qids": ["fix"], "owner": "model"} for i in range(5)])
        R = FakeRoutine(self.cfg, "night", {})
        R.a.max_edits, R.a.max_dropped = 5, 2
        tried = []
        outcomes = ["dropped", "undecided", "skipped", "dropped", "dropped"]

        def one(R, repo, issue, k, base):
            tried.append(k)
            return {"issue": issue["issue_id"], "outcome": outcomes[k - 1], "targets": ["fix"]}
        r = im.on_a_branch(R, im.open_issues(self.run), one, "nothing")
        # The undecided and the unmeasured edits count as tried, not as drops.
        self.assertEqual(tried, [1, 2, 3, 4])
        self.assertIn("stopped before edit 5 of 5: the last 2 edits were dropped (--max-dropped 2)", r["capped"])

    def test_the_pr_body_names_the_set_version_the_failures_the_evidence_and_the_human_list(self):
        (self.repo / "evals" / "set.json").write_text('{"name": "s", "version": "prod-20261126"}')
        (self.repo / "evals" / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "question": "Net sales by month", "split": "dev",
             "tags": ["production", "failure", "failure:RULE_UNWRITTEN"],
             "golden": {"status": "verified"},
             "sourceFields": {"asked": 45, "judgedWrong": 3, "keyFrom": "judging:prod-1:t9"}},
            {"qid": "ok", "question": "Orders?", "split": "dev", "tags": ["production", "control"],
             "golden": {"status": "provisional"}})))
        (self.run / "events.jsonl").write_text(json.dumps(
            {"kind": "score", "qid": "ok", "verdict": "needs_human", "reason": "two readings"}) + "\n")
        R = FakeRoutine(config.load(self.repo / "evals"), "night", {})
        R.result = {"number": {"passed": 1, "decided": 2, "costUsd": {"answerer": 1.0}}}
        imp = {"edits": [{"issue": "night:c1", "outcome": "kept", "what": "say what net sales excludes",
                          "targets": ["fix"], "runs": ["night-c1-1", "night-c1-2"], "costUsd": 2.0,
                          "acceptance": {"targetsFixed": ["fix"], "regressions": [],
                                         "rules": {"twice": True, "no regression": True}}}],
               "costUsd": 2.0}
        body = im.pr_body(R, imp)
        self.assertIn("version `prod-20261126`", body)
        self.assertIn("- say what net sales excludes", body)
        self.assertIn('`fix`: asked 45 time(s), judged wrong 3 (RULE_UNWRITTEN); key from judging:prod-1:t9', body)
        # A production user's question, and this machine's paths, stay out.
        self.assertNotIn("Net sales by month", body)
        self.assertNotIn("Orders?", body)
        self.assertNotIn(str(self.repo), body)
        self.assertIn("text is in the optimization package, in set version `prod-20261126`", body)
        self.assertIn("targets fixed: 1 of 1; regressions: 0; controls re-asked: 1", body)
        self.assertIn("`ok`: the golden is `provisional`, not verified", body)
        self.assertIn("`ok`: the judge would not decide", body)
        # The judge's reason describes the golden; the body names where it is.
        self.assertNotIn("two readings", body)
        self.assertIn("events.jsonl", body)

    def test_a_pr_body_for_a_set_written_before_launch_names_no_production(self):
        (self.repo / "evals" / "cases.jsonl").write_text(json.dumps(
            {"qid": "fix", "question": "Who are our best customers?", "split": "dev",
             "golden": {"status": "verified"}}) + "\n")
        R = FakeRoutine(config.load(self.repo / "evals"), "night", {})
        R.result = {"number": {"passed": 8, "decided": 11, "costUsd": {}}}
        imp = {"edits": [{"issue": "night:c1", "outcome": "kept", "what": "say what best means",
                          "targets": ["fix"], "runs": ["a", "b"],
                          "acceptance": {"targetsFixed": ["fix"], "regressions": [],
                                         "failedAnotherWay": ["x in b (SYNTAX, not RULE)"]}}]}
        body = im.pr_body(R, imp)
        self.assertNotIn("production", body)
        self.assertNotIn("?", body.split("## Evidence")[0].replace("customers?", ""))
        self.assertIn("## Why: the set's questions it fixes", body)
        self.assertIn('"Who are our best customers?": wrong in the baseline run, and the failure it had '
                      'gone in every run of the edit', body)
        self.assertIn("wrong another way, a separate issue: x in b (SYNTAX, not RULE)", body)

    # ------------------------------------------------------------ the branch

    def test_an_accepted_edit_is_one_commit_on_the_branch_with_its_attempt(self):
        r, R = self.go(accepted=True)
        self.assertEqual((r["branch"], r["kept"], r["edits"][0]["outcome"]),
                         ("eval/night", 1, "kept"))
        self.assertEqual(sh(self.repo, "rev-parse", "--abbrev-ref", "HEAD"), "main")
        self.assertEqual(sh(self.repo, "log", "--format=%s", "main..eval/night"),
                         "checkpoint: say what net sales excludes")
        changed = sh(self.repo, "diff", "--name-only", "main", "eval/night").splitlines()
        self.assertEqual(sorted(changed), ["evals/attempts.jsonl", "pkg/m.malloy"])
        self.assertEqual(sh(self.repo, "status", "--porcelain"), "")
        run = next(a for n, a in R.ran if n.startswith("run "))
        self.assertEqual(run[run.index("--only") + 1], "fix,near,held")
        self.assertEqual(run[run.index("--experiment") + 1], "night-c1")
        acc = next(a for n, a in R.ran if n.startswith("accept"))
        self.assertEqual((acc[acc.index("--baseline") + 1], acc[acc.index("--targets") + 1]),
                         ("night", "fix"))
        self.assertEqual([n.split()[0] for n, _ in R.ran],
                         ["improve", "experiment", "run", "run", "accept", "stop"])

    def test_an_edit_cut_short_stops_the_experiment_it_started(self):
        # Left open by the second review: an error or an interrupt between `experiment start` and
        # `experiment stop` left the edit served beside the main package.
        for exc in (RuntimeError("the run crashed"), KeyboardInterrupt()):
            with self.subTest(exc=type(exc).__name__):
                self.tearDown(), self.setUp()

                def run(*args, exc=exc):
                    raise exc
                R = FakeRoutine(self.cfg, "night", {**self.steps(accepted=True), "run": run})
                with self.assertRaises(type(exc)):
                    im.improve_quality(R)
                steps = [(n.split()[0], a[:3]) for n, a in R.ran]
                self.assertEqual([n for n, _ in steps], ["improve", "experiment", "run", "stop"])
                self.assertEqual(steps[-1][1], ("experiment", "stop", "night-c1"))

    def real_accept(self, judge_fails=None, cost=None, fails=(), answer=None, doubted=()):
        """Steps whose runs are written to disk and whose acceptance check is
        accept.py itself. The edit fixes `fix` every time it is asked.

        Each run records the model it was served, read from what serves it: an
        experiment serves the commit it was started from (or the working tree
        when it named none), and the main package serves the working tree, as
        a watched package does. `judge_fails(label)` says whether that run's
        judge failed; `cost` puts a cost in every run.json; a label in `fails`
        does not finish. `answer(qid, edited)` gives a verdict, in place of
        the edit fixing `fix` alone."""
        import accept
        import contextlib
        import hashlib
        import io
        on = self.steps()
        runs = self.root / "w" / "runs"
        pins = {"judgeModel": "sonnet", "phase": "baseline"}
        served = {}

        def tree(ref=None):
            text = (sh(self.repo, "show", f"{ref}:pkg/m.malloy") + "\n" if ref
                    else (self.repo / "pkg" / "m.malloy").read_text())
            return text, hashlib.sha256(text.encode()).hexdigest()[:8]

        def write(d, verdicts, model, status="complete", extra=None):
            d.mkdir(parents=True, exist_ok=True)
            (d / "run.json").write_text(json.dumps({**pins, "status": status, "modelSha": model,
                                                    "packageVersion": {"contentHash": model},
                                                    **(extra or {})}))
            with (d / "events.jsonl").open("a") as f:   # the baseline's issues stay
                f.write("".join(json.dumps(e) + "\n" for q, v in verdicts.items()
                                for e in ({"kind": "attempt", "qid": q, "question_sha": "s"},
                                          {"kind": "score", "qid": q, "verdict": v})))
            # What Score reads: the answerer's transcript and the judge's saved reply.
            doubts = {x["qid"] for x in (extra or {}).get("doubtedGoldens") or []}
            for q, v in verdicts.items():
                (d / "artifacts" / q).mkdir(parents=True, exist_ok=True)
                (d / "artifacts" / q / "answerer.jsonl").write_text(F.transcript(f"It is 5 for {q}."))
                (d / "artifacts" / q / "judge.md").write_text(F.reply(v, DOUBT if q in doubts else None))
        verdict = answer or (lambda q, edited: "match" if edited or q != "fix" else "no_match")
        write(self.run, {q: verdict(q, False) for q in ledger_qids(self.cfg.set_dir)}, tree("HEAD")[1])

        def experiment(*args):
            if args[1] == "start":   # args[0] is eval.py's command
                ref = args[args.index("--from") + 1] if "--from" in args else None
                served[args[2]] = tree(ref)

        def run(*args):
            label = args[args.index("--label") + 1]
            exp = args[args.index("--experiment") + 1] if "--experiment" in args else None
            text, model = served[exp] if exp else tree()
            qids = args[args.index("--only") + 1].split(",")
            got = {q: verdict(q, "#(doc) net" in text) for q in qids}
            bad = bool(judge_fails and judge_fails(label))
            write(runs / label, {} if bad else got, model, "incomplete" if bad else "complete",
                  {"judgeErrors": qids if bad else [],
                   **({"doubtedGoldens": [{"qid": q} for q in doubted if q in qids]}
                      if doubted and "#(doc) net" in text else {}),
                   **({"answererCostUsd": cost, "judgeCostUsd": 0} if cost else {})})
            return 1 if label in fails else 0

        def check(*args):
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                return accept.main(list(args[1:]))   # args[0] is eval.py's command
        return {**on, "run": run, "accept": check, "experiment": experiment}

    def test_the_reruns_accept_asks_for_are_run_and_the_edit_can_be_kept(self):
        R = FakeRoutine(self.cfg, "night", self.real_accept())
        r = im.improve_quality(R)
        e = r["edits"][0]
        self.assertEqual((e["outcome"], r["kept"]), ("kept", 1))
        steps = [n.split()[0] for n, _ in R.ran]
        # One target needs 5 tries a side: 4 more on the baseline, 3 on the
        # edit. A round runs at most 3 a side (decide_rules.rerun_plan, as R
        # decide does), so the base's fourth is in a second round.
        self.assertEqual(steps.count("accept"), 3)
        self.assertEqual(steps[-1], "stop")
        self.assertEqual(len(e["baselineRuns"]), 5)
        self.assertEqual(len(e["runs"]), 5)
        last = [a for n, a in R.ran if n.startswith("accept")][-1]
        self.assertIn("--aa", last)
        on_branch = sh(self.repo, "show", "eval/night:evals/attempts.jsonl").splitlines()
        self.assertEqual(json.loads(on_branch[-1])["outcome"], "kept")

    def test_an_edit_a_trigger_asks_a_reason_for_is_left_undecided_with_nobody_to_write_it(self):
        # The edit gains fix and fix2 and loses near, a question that passed
        # every try before: net +1, with a lot of movement and a lost stable
        # pass. R decide refuses to keep it without a written reason; with
        # nobody there to write one, improve mode leaves it undecided, never
        # kept.
        def answer(q, edited):
            if q == "near":
                return "no_match" if edited else "match"
            return "match" if edited or q not in ("fix", "fix2") else "no_match"
        (self.cfg.set_dir / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev", "tags": ["returns"]},
            {"qid": "fix2", "split": "dev", "tags": ["returns"]},
            {"qid": "near", "split": "dev", "tags": ["returns", "dates"]},
            {"qid": "held", "split": "holdout", "tags": ["geo"]})))
        sh(self.repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "cases")
        R = FakeRoutine(self.cfg, "night", self.real_accept(answer=answer))
        e = im.improve_quality(R)["edits"][0]
        self.assertEqual(e["outcome"], "undecided", e.get("why"))
        self.assertIn("needs a written reason", e["why"])
        line = json.loads(sh(self.repo, "show", "eval/night:evals/attempts.jsonl").splitlines()[-1])
        self.assertEqual(line["outcome"], "undecided")

    def four_cases(self):
        (self.cfg.set_dir / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev", "tags": ["returns"]},
            {"qid": "fix2", "split": "dev", "tags": ["returns"]},
            {"qid": "near", "split": "dev", "tags": ["returns", "dates"]},
            {"qid": "held", "split": "holdout", "tags": ["geo"]})))
        sh(self.repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "cases")

    def test_a_doubted_key_that_decides_the_edit_leaves_it_undecided_unattended(self):
        # The edit fixes fix and loses near, whose golden the judge doubts only
        # with the edit: net 0 counted as a loss, +1 without it. The doubt
        # decides, so the edit is undecided (doubted_golden), never dropped.
        def answer(q, edited):
            if q == "near":
                return "no_match" if edited else "match"
            return "match" if edited or q != "fix" else "no_match"
        self.four_cases()
        R = FakeRoutine(self.cfg, "night", self.real_accept(answer=answer, doubted=("near",)))
        e = im.improve_quality(R)["edits"][0]
        self.assertEqual((e["outcome"], e["acceptance"]["reason"]), ("undecided", "doubted_golden"), e.get("why"))

    def test_a_loss_on_too_few_base_tries_reruns_the_base_before_the_edit_is_dropped(self):
        # The edit fixes nothing and fails near, which the base passed on too few
        # tries to call it lost: the base is rerun first (near might be unstable
        # before the edit), then the edit is dropped on the score.
        def answer(q, edited):
            if q == "near":
                return "no_match" if edited else "match"
            return "match" if q not in ("fix", "fix2") else "no_match"
        self.four_cases()
        R = FakeRoutine(self.cfg, "night", self.real_accept(answer=answer))
        e = im.improve_quality(R)["edits"][0]
        self.assertEqual(e["outcome"], "dropped")
        self.assertIn("score rises", e["why"])
        ran = [n.split()[0] for n, _ in R.ran]
        self.assertEqual(ran.count("accept"), 2)
        self.assertIn("night-c1-base", [n.split()[1] for n, _ in R.ran if n.startswith("experiment")])

    def test_reruns_are_bounded_and_the_last_check_is_final_and_recorded(self):
        R = FakeRoutine(self.cfg, "night", self.real_accept())
        old = im.RERUN_ROUNDS
        im.RERUN_ROUNDS = 0
        try:
            r = im.improve_quality(R)
        finally:
            im.RERUN_ROUNDS = old
        e = r["edits"][0]
        acc = [a for n, a in R.ran if n.startswith("accept")]
        self.assertEqual(len(acc), 1)
        self.assertIn("--final", acc[0])
        # Undecided, not dropped: an undecided check is recorded as such.
        self.assertEqual((e["outcome"], e["acceptance"]["result"]), ("undecided", "undecided"))
        # The undecided check is in attempts.jsonl, committed on the branch,
        # so the next night does not propose the same edit blind.
        on_branch = sh(self.repo, "show", "eval/night:evals/attempts.jsonl").splitlines()
        self.assertEqual(json.loads(on_branch[-1])["outcome"], "undecided")

    def test_the_baseline_is_rerun_on_the_commit_the_night_measured_not_the_main_package(self):
        # The main package serves the working tree, which holds the candidate
        # once it is committed: a rerun there would measure the edit as the
        # baseline, and the check could never pool it with the night's run.
        R = FakeRoutine(self.cfg, "night", self.real_accept())
        r = im.improve_quality(R)
        e = r["edits"][0]
        self.assertEqual(e["outcome"], "kept")
        base_runs = [a for n, a in R.ran if n.startswith("run night-c1-b")]
        self.assertTrue(base_runs)
        for a in base_runs:
            self.assertEqual(a[a.index("--experiment") + 1], "night-c1-base")
        start = next(a for n, a in R.ran if n == "experiment night-c1-base")
        self.assertEqual(start[start.index("--from") + 1], sh(self.repo, "rev-parse", "main"))
        self.assertIn("stop night-c1-base", [n for n, _ in R.ran])

    def test_baseline_reruns_that_served_another_model_make_the_edit_inconclusive(self):
        on = self.real_accept()
        # The night's run measured a model the base commit no longer is: the
        # repository moved between the run and the edit.
        meta = json.loads((self.run / "run.json").read_text())
        (self.run / "run.json").write_text(json.dumps({**meta, "modelSha": "other",
                                                       "packageVersion": {"contentHash": "other"}}))
        R = FakeRoutine(self.cfg, "night", on)
        e = im.improve_quality(R)["edits"][0]
        self.assertEqual(e["outcome"], "undecided")
        self.assertIn("not runs of the baseline's model", e["why"])
        line = json.loads(sh(self.repo, "show", "eval/night:evals/attempts.jsonl").splitlines()[-1])
        self.assertEqual(line["outcome"], "undecided")
        self.assertIn("not runs of the baseline's model", line["failedRules"]["measured"])

    def test_an_edit_the_check_cannot_check_is_recorded_as_inconclusive_in_its_words(self):
        on = self.real_accept()
        # The night's run is not complete, so accept refuses to measure (exit 3).
        meta = json.loads((self.run / "run.json").read_text())
        (self.run / "run.json").write_text(json.dumps({**meta, "status": "incomplete"}))
        R = FakeRoutine(self.cfg, "night", on)
        e = im.improve_quality(R)["edits"][0]
        self.assertEqual(e["outcome"], "undecided")
        self.assertIn("could not check: night is 'incomplete', not complete", e["why"])
        self.assertEqual(sh(self.repo, "show", "eval/night:pkg/m.malloy"), "source: orders is t")
        line = json.loads(sh(self.repo, "show", "eval/night:evals/attempts.jsonl").splitlines()[-1])
        self.assertEqual(line["outcome"], "undecided")
        self.assertIn("night is 'incomplete', not complete", line["failedRules"]["measured"])

    def test_a_rerun_whose_judge_failed_is_run_once_more(self):
        R = FakeRoutine(self.cfg, "night", self.real_accept(
            judge_fails=lambda lab: lab == "night-c1-b1-1"))
        e = im.improve_quality(R)["edits"][0]
        self.assertEqual(e["outcome"], "kept")
        self.assertIn("night-c1-b1-1-retry", e["baselineRuns"])
        self.assertNotIn("night-c1-b1-1", e["baselineRuns"])

    def test_a_rerun_whose_judge_failed_twice_is_recorded_as_inconclusive(self):
        R = FakeRoutine(self.cfg, "night", self.real_accept(
            judge_fails=lambda lab: lab.startswith("night-c1-b1-1")))
        r = im.improve_quality(R)
        e = r["edits"][0]
        self.assertEqual(e["outcome"], "undecided")
        self.assertIn("the judge failed on 1 case(s) of night-c1-b1-1-retry: fix, and again on its retry",
                      e["why"])
        self.assertEqual(r["measured"], 1)
        # Taken off the branch, and its attempt kept there for the next night.
        self.assertEqual(sh(self.repo, "show", "eval/night:pkg/m.malloy"), "source: orders is t")
        line = json.loads(sh(self.repo, "show", "eval/night:evals/attempts.jsonl").splitlines()[-1])
        self.assertEqual((line["outcome"], line["issueIds"]), ("undecided", ["night:c1"]))
        self.assertIn("again on its retry", line["failedRules"]["measured"])

    def test_an_edit_costs_every_run_it_started_baseline_reruns_and_failed_runs_too(self):
        R = FakeRoutine(self.cfg, "night", self.real_accept(cost=1.0))
        r = im.improve_quality(R)
        e = r["edits"][0]
        # Five runs of the edit and four reruns of the baseline; the night's
        # own run is the night's cost.
        self.assertEqual((len(e["runs"]), len(e["baselineRuns"])), (5, 5))
        self.assertEqual((e["costUsd"], r["costUsd"]), (9.0, 9.0))

    def test_a_run_that_did_not_finish_is_still_paid_for(self):
        R = FakeRoutine(self.cfg, "night", self.real_accept(cost=1.0, fails=("night-c1-b1-1",)))
        r = im.improve_quality(R)
        e = r["edits"][0]
        self.assertEqual(e["outcome"], "skipped")
        self.assertIn("the run night-c1-b1-1 did not finish", e["why"])
        # The edit's two runs and the baseline rerun that failed part way.
        self.assertEqual(e["costUsd"], 3.0)

    def test_a_rejected_edit_is_taken_off_and_its_attempt_is_kept(self):
        r, _ = self.go(accepted=False)
        self.assertEqual((r["kept"], r["edits"][0]["outcome"]), (0, "dropped"))
        self.assertIn("score rises: net -1", r["edits"][0]["why"])
        self.assertEqual(sh(self.repo, "diff", "--name-only", "main", "eval/night"),
                         "evals/attempts.jsonl")
        self.assertEqual(sh(self.repo, "show", "eval/night:pkg/m.malloy"), "source: orders is t")
        self.assertEqual(sh(self.repo, "status", "--porcelain"), "")

    def test_no_edit_leaves_no_branch(self):
        r, R = self.go(edit=False)
        self.assertEqual((r["branch"], r["edits"][0]["outcome"]), (None, "skipped"))
        self.assertIn("the golden is wrong", r["edits"][0]["why"])
        self.assertEqual(sh(self.repo, "branch", "--list", "eval/night"), "")
        self.assertEqual([n.split()[0] for n, _ in R.ran], ["improve"])
        # Declining is marked, so the routine does not page anyone over it.
        self.assertTrue(r["edits"][0].get("noEdit"))

    def test_an_edit_the_improve_step_stopped_is_dropped_and_not_measured(self):
        r, R = self.go(improve_exit=2)
        self.assertNotIn("noEdit", r["edits"][0])
        self.assertEqual(r["edits"][0]["outcome"], "skipped")
        self.assertIn("check of the golden failed", r["edits"][0]["why"])
        self.assertEqual(sh(self.repo, "status", "--porcelain"), "")
        self.assertEqual(sh(self.repo, "show", "HEAD:pkg/m.malloy"), "source: orders is t")
        self.assertNotIn("run", [n.split()[0] for n, _ in R.ran])

    def test_propose_s_checks_stop_an_edit_aimed_at_a_held_out_question_before_it_is_measured(self):
        # Improve mode runs propose_rules.check_candidate on the finished
        # edit, as R candidate and R decide do: a target that is not a
        # working question is refused, and nothing is measured.
        self.issue([{"id": "night:c1", "qids": ["fix", "held"], "owner": "model"}])
        r, R = self.go()
        e = r["edits"][0]
        self.assertEqual(e["outcome"], "skipped")
        self.assertEqual(e["why"], "held is not a working question, so it is never a target.")
        self.assertNotIn("run", [n.split()[0] for n, _ in R.ran])
        self.assertEqual(sh(self.repo, "show", "HEAD:pkg/m.malloy"), "source: orders is t")

    def test_why_an_edit_was_not_measured_names_the_most_specific_reason(self):
        f = im.stopped_because
        self.assertIsNone(f(0, {}, True))
        self.assertIn("doubts the golden on q1, so it made no edit",
                      f(2, {"goldenSuspect": [{"qid": "q1"}], "disagreement": "both bases"}, False))
        self.assertIn("states a case's answer (q2)", f(2, {"goldenLeak": [{"qid": "q2"}]}, True))
        self.assertIn("same as one dropped on 2026-11-01",
                      f(2, {"duplicateOf": {"at": "2026-11-01"}}, True))
        self.assertIn("made no edit: not a model fault", f(0, {"disagreement": "not a model fault"}, False))
        self.assertIn("failed (exit 1)", f(1, {}, False))
        # Unattended, nobody writes the reason a kind check asks for: any of them stops the edit.
        said = f(2, {"editKind": "define", "kindStops": [{"said": "a define edit adds business meaning, and "
                                                                  "names no attested source."}]}, True)
        self.assertIn("did not pass the checks of its kind (define), so it was not measured: a define edit", said)

    def test_uncommitted_work_anywhere_in_the_repository_means_no_edit_is_tried(self):
        (self.repo / "evals" / "notes.md").write_text("mine\n")
        r, R = self.go()
        self.assertEqual((r["edits"], R.ran), ([], []))
        self.assertIn("uncommitted changes", r["why"])
        self.assertEqual((self.repo / "evals" / "notes.md").read_text(), "mine\n")

    def test_nothing_to_fix_says_so(self):
        self.issue([{"id": "c", "qids": ["x"], "owner": "retrieval"}])
        r, _ = self.go()
        self.assertIn("nothing the model's repository owns", r["why"])


class Base(unittest.TestCase):
    """The temporary repository and set both modes are tested in."""
    setUp, tearDown, issue = Mode.setUp, Mode.tearDown, Mode.issue


class Speed(Base):
    def setUp(self):
        super().setUp()
        ev = [{"kind": "issue", "issue_id": "perf-hot-orders", "qids": ["a"], "owner": "model",
               "component": "performance", "primary_code": "HOT-SOURCE",
               "evidence": {"source": "orders"}},
              {"kind": "issue", "issue_id": "perf-items", "qids": ["b"], "owner": "model",
               "component": "performance", "primary_code": "SLOW-QUERY",
               "evidence": {"source": "items"}},
              {"kind": "issue", "issue_id": "perf-events", "qids": ["c"], "owner": "model",
               "component": "performance", "primary_code": "TABLE-NOT-BUILT",
               "evidence": {"source": "events"}}]
        ev += [{"kind": "issue_status", "issue_id": e["issue_id"], "status": "open"} for e in list(ev)]
        (self.run / "findings.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        (self.run / "summary.json").write_text(json.dumps({"by_source": {
            "orders": {"weighted_ms": 400.0, "total_ms": 10.0},
            "items": {"weighted_ms": 90.0, "total_ms": 90.0},
            "events": {"weighted_ms": 900.0}}}))

    def recorded(self):
        """The attempts committed on the branch the routine left."""
        text = sh(self.repo, "show", "eval/night:evals/attempts.jsonl")
        return [json.loads(x) for x in text.splitlines()]

    # --- real replay folders, as query_replay.py writes them (results.jsonl, rows/, run.json, summary.json)
    BASE_ROWS = {"a": 1000.0, "b": 300.0, "c": 200.0}

    def replay_rows(self, ms=None, served=None, over=None):
        """A replay's rows: each query's time (`ms`), what answered it (`served`, a path report's
        servedBy; live when not named) and any other field of its row (`over`)."""
        ms, served, over = {**self.BASE_ROWS, **(ms or {})}, served or {}, over or {}
        return [{"qid": q, "source": "orders", "query": f"run: orders -> {q}", "modelPath": "m.malloy", "count": 1,
                 "median_ms": t, "min_ms": t, "max_ms": t, "rows_sha": f"sha-{q}", "rows": [{"n": 1}],
                 "served_by": served.get(q, {"kind": "live"}),
                 "served_from": ["storage"] if served.get(q, {}).get("kind") not in (None, "live") else ["none"],
                 **over.get(q, {})} for q, t in ms.items()]

    def write_replay(self, label, rows, base=None, meta=None, source_rows=None):
        """One finished replay folder under the workdir, compared with `base` as query_replay.py compares it.
        `source_rows`: how many rows each source held when it ran."""
        from boxes import chain
        import ledger
        d = self.root / "w" / "runs" / label
        (d / "rows").mkdir(parents=True, exist_ok=True)
        summary = {"source_rows": source_rows or {"orders": 10},
                   **({"by_source": json.loads((d / "summary.json").read_text())["by_source"]}
                      if (d / "summary.json").is_file() else {})}
        if base:
            folder = self.root / "w" / "runs" / base
            old = [json.loads(x) for x in (folder / "results.jsonl").read_text().splitlines()]
            summary["compare"] = {"baseline": base, "build_before": None, **chain.rows_lists(
                old, rows, 0.2, 5.0, json.loads((folder / "summary.json").read_text())["source_rows"],
                summary["source_rows"])}
            summary["build"] = {"tables": 1, "build_ms": 30}
        (d / "run.json").write_text(json.dumps({
            "status": "complete", "phase": "query-replay", "package": "p", "environment": "e",
            "publisher": "http://localhost:4890", "packageSha": f"sha-of-{label}", "latencyBand": 0.2,
            "minDeltaMs": 5.0, "baselineRun": base, "started": "2026-12-14T00:00:00Z", **(meta or {})}))
        for r in rows:
            (d / "rows" / f"{r['qid']}.json").write_text(json.dumps(r.get("rows", [])))
        ledger.write_events(d / "results.jsonl", [{k: v for k, v in r.items() if k != "rows"} for r in rows])
        (d / "summary.json").write_text(json.dumps(summary))
        return d

    def routine(self, replays, model="#(materialize)\nsource: orders is t\n", night=None, night_meta=None):
        """The speed routine over real replay folders: the night's replay is the base (`night`, its rows;
        `night_meta`, what its run.json says of how it was replayed), and `replays` are the rows each
        replay of the edit returns, in order."""
        self.write_replay("night", night or self.replay_rows(), meta=night_meta)
        replays = list(replays)

        def improve(*args):
            d = self.run / "artifacts" / "clusters" / "perf-hot-orders"
            d.mkdir(parents=True, exist_ok=True)
            (d / "result.json").write_text(json.dumps({"edit": "materialize orders"}))
            (d / "edit.patch").write_text("+#(materialize)\n")
            (self.repo / "pkg" / "m.malloy").write_text(model)
            return 0

        def replay(*args):
            rows, meta = replays.pop(0)
            meta = dict(meta or {})
            d = self.write_replay(args[args.index("--label") + 1], rows, base="night",
                                  source_rows=meta.pop("source_rows", None), meta=meta)
            return 1 if json.loads((d / "summary.json").read_text())["compare"]["rows_changed"] else 0
        R = FakeRoutine(self.cfg, "night", {"improve": improve, "query-replay": replay})
        return im.improve_speed(R), R

    def cut_short(self, where: str, exc: BaseException):
        """The speed routine with its edit written (and, for `replay`, committed as a candidate), then cut
        short by `exc` raised from that step. Returns what the model's repository holds afterwards."""
        self.write_replay("night", self.replay_rows())
        start = sh(self.repo, "rev-parse", "--abbrev-ref", "HEAD").strip()
        head = sh(self.repo, "rev-parse", "HEAD").strip()

        def improve(*args):
            d = self.run / "artifacts" / "clusters" / "perf-hot-orders"
            d.mkdir(parents=True, exist_ok=True)
            (d / "result.json").write_text(json.dumps({"edit": "materialize orders"}))
            (self.repo / "pkg" / "m.malloy").write_text("#(materialize)\nsource: orders is t\n")
            if where == "improve":
                raise exc
            return 0

        def replay(*args):
            raise exc
        R = FakeRoutine(self.cfg, "night", {"improve": improve, "query-replay": replay})
        with self.assertRaises(type(exc)):
            im.improve_speed(R)
        return {"branch": sh(self.repo, "rev-parse", "--abbrev-ref", "HEAD").strip(), "start": start,
                "head": sh(self.repo, "rev-parse", "HEAD").strip(), "was": head,
                "dirty": sh(self.repo, "status", "--porcelain").strip(),
                "model": (self.repo / "pkg" / "m.malloy").read_text(),
                "branches": sh(self.repo, "branch", "--list", "eval/*").strip()}

    def test_an_edit_cut_short_is_never_left_in_the_model_s_files_or_on_the_branch(self):
        # The second review, finding 1, in the routine: an edit that is written and not yet decided is put
        # back on every way out. An error or an interrupt left the edit's files in the working tree, which
        # the checkout back carried to the branch the run started on, or left its undecided candidate commit
        # on the branch a person merges.
        for where, exc in (("improve", RuntimeError("the improver crashed")), ("replay", RuntimeError("boom")),
                           ("replay", KeyboardInterrupt())):
            with self.subTest(where=where, exc=type(exc).__name__):
                self.tearDown(), self.setUp()
                got = self.cut_short(where, exc)
                self.assertEqual((got["branch"], got["head"], got["dirty"]), (got["start"], got["was"], ""), got)
                self.assertNotIn("#(materialize)", got["model"])
                self.assertEqual(got["branches"], "", "an undecided candidate was left on the branch to merge")

    def test_an_edit_cut_short_stops_the_experiment_it_started(self):
        # Left open by the second review: an error or an interrupt between `experiment start` and
        # `experiment stop` left the edit served beside the main package, with its tables built.
        for exc in (RuntimeError("boom"), KeyboardInterrupt()):
            with self.subTest(exc=type(exc).__name__):
                self.tearDown(), self.setUp()
                self.write_replay("night", self.replay_rows())

                def improve(*args):
                    d = self.run / "artifacts" / "clusters" / "perf-hot-orders"
                    d.mkdir(parents=True, exist_ok=True)
                    (d / "result.json").write_text(json.dumps({"edit": "materialize orders"}))
                    (d / "edit.patch").write_text("+#(materialize)\n")
                    (self.repo / "pkg" / "m.malloy").write_text("#(materialize)\nsource: orders is t\n")
                    return 0

                def replay(*args, exc=exc):
                    raise exc
                R = FakeRoutine(self.cfg, "night", {"improve": improve, "query-replay": replay})
                with self.assertRaises(type(exc)):
                    im.improve_speed(R)
                steps = [(n.split()[0], a[:3]) for n, a in R.ran]
                self.assertEqual([n for n, _ in steps], ["improve", "experiment", "query-replay", "stop"])
                self.assertEqual(steps[-1][1], ("experiment", "stop", "night-c1"))

    def test_a_simulated_materialization_is_never_kept_by_the_scheduled_routine(self):
        # The reviewer's case (P1-3). The rows are the base's, the aimed query is routed to a rollup that
        # simulated materialization never built, and its time is quicker. The boxes say undecided
        # (simulated). The routine reduced what answered to "a table" and kept it on two replays.
        table = {"a": {"kind": "rollup", "mode": "simulated"}}
        rows = self.replay_rows(ms={"a": 400.0}, served=table)
        r, _ = self.routine([(rows, None), (rows, None)])
        e = r["edits"][0]
        self.assertEqual((e["outcome"], r["kept"]), ("undecided", 0), e.get("why"))
        self.assertIn(decide_rules.REASON_WORDS["simulated"], e["why"])
        self.assertEqual(sh(self.repo, "show", "eval/night:pkg/m.malloy"), "source: orders is t")

    def test_the_costliest_source_an_edit_can_help_is_first(self):
        # `events` costs most and needs a build, not an edit.
        self.assertEqual([i["issue_id"] for i in im.speed_issues(self.run)],
                         ["perf-hot-orders", "perf-items"])

    TABLE = {"a": {"kind": "materialized"}}

    def faster(self, served=None, **over):
        """A replay in which the aimed query `a` got faster, answered by a stored table."""
        return self.replay_rows(ms={"a": 400.0}, served=self.TABLE if served is None else served, over=over)

    def decisions(self):
        """The decisions the routine stored, in order: its record is a boxes Store beside its own file."""
        from boxes.store import Store
        return sorted(Store(self.root / "w" / "routines" / "night.record", "p").rows("decision"),
                      key=lambda d: d["round"])

    def test_a_speed_edit_is_decided_by_the_one_latency_rule_on_both_replays(self):
        # Each replay's Decision is the keep rule's, stored by the one writer with its rule and conditions.
        r, _ = self.routine([(self.faster(), None), (self.faster(), None)])
        self.assertEqual(r["kept"], 1)
        rows = self.decisions()
        self.assertEqual([(d["rule"], d["result"], d["reason"], d["instrument"]) for d in rows],
                         [("replay_keep", "kept", "latency_rule_held", "replay")] * 2)
        self.assertEqual({d["candidate_id"] for d in rows}, {rows[0]["candidate_id"]})
        self.assertTrue(all(d["decision_id"] and d["comparison_id"] and d["rule_json"] and d["conditions_json"]
                            for d in rows))
        self.assertEqual(json.loads(rows[0]["aims_json"]), ["a"])
        self.assertEqual(r["edits"][0]["decisions"], [d["decision_id"] for d in rows])
        # A replay in which the targeted query got no faster keeps nothing: undecided, with why.
        for second, result, reason in (
                (self.replay_rows(served=self.TABLE), "undecided", "no_measured_gain"),
                # Nor does a gain on a query the edit was not aimed at.
                (self.replay_rows(ms={"b": 100.0}, served=self.TABLE), "undecided", "no_measured_gain"),
                (self.faster(b={"median_ms": 900.0}), "dropped", "slower"),
                (self.faster(b={"error": "500", "median_ms": None}), "dropped", "query_failed"),
                ([x for x in self.faster() if x["qid"] != "c"], "undecided", "answers_unchecked")):
            self.setUp()
            r, _ = self.routine([(self.faster(), None), (second, None)])
            e = r["edits"][0]
            self.assertEqual((e["outcome"], self.decisions()[-1]["reason"]), (result, reason), reason)
            self.assertIn(f"replay 2: {decide_rules.REASON_WORDS[reason]}", e["why"])

    def test_an_accepted_speed_edit_is_built_replayed_twice_and_kept_with_its_cost(self):
        r, R = self.routine([(self.faster(), None), (self.faster(), None)])
        self.assertEqual((r["kept"], r["branch"]), (1, "eval/night"))
        self.assertEqual([n.split()[0] for n, _ in R.ran],
                         ["improve", "experiment", "query-replay", "query-replay", "stop"])
        self.assertIn("--unattended", R.ran[0][1])
        replay = R.ran[2][1]
        self.assertEqual((replay[replay.index("--from") + 1], replay[replay.index("--baseline") + 1],
                          replay[replay.index("--experiment") + 1]), ("night", "night", "night-c1"))
        # A result the row limit cut blocks only on the source the edit is for.
        self.assertEqual(replay[replay.index("--touched") + 1], "orders")
        body = sh(self.repo, "log", "-1", "--format=%B", "eval/night")
        self.assertIn("faster where it aimed: a 1000.000 -> 400.000 ms.", body)
        self.assertIn("It builds 1 table(s) in 30 ms on each refresh", body)
        row = self.recorded()[-1]
        self.assertEqual((row["outcome"], row["issueIds"], row["effect"]["totalAfterMs"]),
                         ("kept", ["perf-hot-orders"], 900.0))

    def test_an_edit_that_adds_persist_on_a_source_is_refused_before_it_is_built(self):
        r, R = self.routine([], model="#@ persist\nsource: orders is t\n")
        self.assertEqual([n.split()[0] for n, _ in R.ran], ["improve"])
        self.assertEqual(r["edits"][0]["outcome"], "skipped")
        self.assertEqual(r["edits"][0]["why"], "`#@ persist` on source `orders`: it is retired, "
                                               "and fails the load (`persist-retired`). Fix: `#(materialize)` in its place.")
        self.assertEqual(sh(self.repo, "status", "--porcelain"), "")

    def test_the_build_line_says_when_a_build_time_was_not_reported(self):
        self.assertEqual(im.build_said({"tables": 2, "build_ms": None, "unreported": {"build_ms": 2}}),
                         "It builds 2 table(s) on each refresh; their build time was not reported.")
        self.assertEqual(im.build_said({"tables": 3, "build_ms": 120.0, "unreported": {"build_ms": 1}}),
                         "It builds 3 table(s) in 120 ms on each refresh (1 of them did not report a "
                         "build time, so the total leaves them out).")
        self.assertEqual(im.build_said({"tables": 1, "build_ms": 80, "unreported": {"build_ms": 0}}),
                         "It builds 1 table(s) in 80 ms on each refresh.")

    def test_a_speed_edit_whose_table_answers_the_target_in_both_replays_is_kept(self):
        rollup = {"a": {"kind": "rollup"}}
        r, _ = self.routine([(self.faster(rollup), None), (self.faster(rollup), None)])
        self.assertEqual(r["kept"], 1)

    LIVE = {"skipped": [{"reason": "GRAIN_TOO_COARSE",
                         "detail": "the query groups by `month`, which the rollup does not"}]}

    def test_a_built_table_that_answers_no_target_stops_after_one_replay(self):
        mat = {"materialization": {"serveVerdicts": [{"source": "orders_by_month", "verdict": "live",
                                                      "message": "fields_not_carried"}]}}
        r, R = self.routine([(self.replay_rows(ms={"a": 400.0}, over={"a": self.LIVE}), mat)])
        self.assertEqual([n.split()[0] for n, _ in R.ran],
                         ["improve", "experiment", "query-replay", "stop"])
        e = r["edits"][0]
        # Undecided, not dropped: the replay measured the model as it was.
        self.assertEqual(e["outcome"], "undecided")
        self.assertIn("orders_by_month does not serve: fields_not_carried", e["why"])
        self.assertEqual(self.recorded()[-1]["candidates"], ["night-c1-1"])
        self.assertEqual([(d["result"], d["reason"]) for d in self.decisions()], [("undecided", "none_from_storage")])

    def test_a_changed_answer_drops_the_edit_even_when_no_table_answered_its_target(self):
        # The reviewer's second point (P1-3, L1): the routine stopped on "no table answered the target"
        # before the whole rule ran, so a changed answer was read as undecided. Changed answers come first.
        rows = self.replay_rows(over={"a": self.LIVE, "b": {"rows_sha": "other", "rows": [{"n": 2}]}})
        r, R = self.routine([(rows, None), (rows, None)])
        e = r["edits"][0]
        self.assertEqual(e["outcome"], "dropped", e["why"])
        self.assertIn(decide_rules.REASON_WORDS["rows_changed"], e["why"])
        self.assertEqual(self.decisions()[0]["reason"], "rows_changed")

    def test_faster_on_the_clock_is_not_enough_when_the_target_stayed_live(self):
        # The second replay answered the target live: the clock passed it, the path report does not.
        r, _ = self.routine([(self.faster({"a": {"kind": "rollup"}}), None),
                             (self.replay_rows(ms={"a": 400.0}, over={"a": self.LIVE}), None)])
        self.assertEqual(r["edits"][0]["outcome"], "undecided")
        self.assertIn("replay 2: no stored table answered the calls it was aimed at", r["edits"][0]["why"])
        self.assertIn("GRAIN_TOO_COARSE", r["edits"][0]["why"])

    def test_no_path_report_fails_the_table_rule(self):
        # A server that sends no path report: nothing says what answered the aimed query.
        silent = self.replay_rows(ms={"a": 400.0}, served={"a": {"kind": None}}, over={"a": {"served_from": []}})
        r, _ = self.routine([(silent, None), (silent, None)])
        self.assertEqual(r["edits"][0]["outcome"], "undecided")
        self.assertEqual([d["reason"] for d in self.decisions()], ["answerer_unknown"] * 2)
        self.assertIn(decide_rules.REASON_WORDS["answerer_unknown"], r["edits"][0]["why"])

    def test_moved_data_under_the_aimed_query_leaves_a_speed_edit_undecided(self):
        # The source of the query it was made for moved between the replays:
        # that query is set aside, so nothing shows the edit held.
        moved = (self.faster(a={"rows_sha": "other", "rows": [{"n": 2}]}), {"source_rows": {"orders": 12}})
        r, _ = self.routine([moved, moved])
        self.assertEqual(r["edits"][0]["outcome"], "undecided", r["edits"][0]["why"])
        self.assertIn(decide_rules.REASON_WORDS["data_moved"], r["edits"][0]["why"])

    def test_a_speed_edit_that_changes_rows_is_taken_off_and_recorded(self):
        changed = self.faster(a={"rows_sha": "other", "rows": [{"n": 2}]})
        r, _ = self.routine([(changed, None), (changed, None)])
        self.assertEqual(r["edits"][0]["outcome"], "dropped")
        self.assertIn("a call returned other rows with its tables", r["edits"][0]["why"])
        self.assertEqual(sh(self.repo, "show", "eval/night:pkg/m.malloy"), "source: orders is t")
        self.assertEqual(self.recorded()[-1]["outcome"], "dropped")
        self.assertEqual(sh(self.repo, "status", "--porcelain"), "")
        # the line is on the branch, for the pull request, and not left behind here
        self.assertEqual(attempts.read(self.cfg.set_dir), [])


class ChangedFiles(unittest.TestCase):
    def test_a_model_file_with_a_non_ascii_name_is_read(self):
        repo = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, repo, True)
        f = repo / "caf\u00e9.malloy"
        f.write_text("source: orders is duckdb.table('o.parquet')\n")
        sh(repo, "init", "-q", "-b", "main")
        sh(repo, "add", ".")
        sh(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base")
        f.write_text("#(materialize)\nsource: orders is duckdb.table('o.parquet')\n")
        sh(repo, "add", ".")
        sh(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "edit")
        self.assertEqual(im.edit_sources(repo, {}), {"orders"})


if __name__ == "__main__":
    unittest.main()
