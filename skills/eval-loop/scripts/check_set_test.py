#!/usr/bin/env python3
"""Tests for check_set.py: every gap in a set, named before anything starts."""
import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check_set  # noqa: E402

CASE = {"qid": "q1", "question": "How many?", "split": "dev",
        "golden": {"status": "provisional", "kind": "scalar", "value": {"n": 1},
                   "canonicalQuery": "run: t -> { aggregate: n is count() }"}}


def a_set(toml: str, cases: list | None = None, truth: str | None = None,
          truth_malloy: str = "") -> pathlib.Path:
    root = pathlib.Path(tempfile.mkdtemp(prefix="check-set-")).resolve()
    (root / "pkg").mkdir()
    (root / "pkg" / "publisher.json").write_text("{}")
    d = root / "set"
    d.mkdir()
    (d / "set.json").write_text(json.dumps(
        {"name": "s", **({"truthPackage": truth} if truth else {})}))
    (d / "eval.toml").write_text(toml)
    if cases is not None:
        (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
    if truth_malloy:
        (root / "truth").mkdir()
        (root / "truth" / "publisher.json").write_text("{}")
        (root / "truth" / "truth.malloy").write_text(truth_malloy)
    return d


MODEL = '[model]\nenvironment = "e"\npackage = "p"\nrepo = "../pkg"\n'


class Report(unittest.TestCase):
    def setUp(self):
        # CI runs these without a built Publisher; that check has its own line.
        built = mock.patch.object(check_set.config.Config, "publisher_dir",
                                  return_value=pathlib.Path("/built"))
        built.start()
        self.addCleanup(built.stop)

    def report(self, d):
        with mock.patch.object(check_set.serve, "listening", return_value=False):
            return check_set.report(d)

    def test_a_complete_set_has_no_problems(self):
        problems, notes = self.report(a_set(MODEL, [CASE]))
        self.assertEqual(problems, [])
        self.assertIn("1 cases from 1 lines", notes)

    def test_a_workload_only_run_needs_no_cases_but_a_bad_case_still_fails(self):
        with mock.patch.object(check_set.serve, "listening", return_value=False):
            for cases in (None, []):
                problems, notes = check_set.report(a_set(MODEL, cases), workload_only=True)
                self.assertEqual(problems, [])
                self.assertIn("no cases: fine, this run times a query workload", "\n".join(notes))
            problems, _ = check_set.report(a_set(MODEL, None))
            self.assertIn("no cases.jsonl", "\n".join(problems))
            problems, _ = check_set.report(a_set(MODEL, [{"question": "no qid"}]), workload_only=True)
            self.assertTrue(problems)

    def test_a_latency_set_is_ready_with_no_questions(self):
        """A latency set never has a question, and the check called it not ready."""
        def checked(d):
            out = io.StringIO()
            with mock.patch.object(check_set.serve, "listening", return_value=False), contextlib.redirect_stdout(out):
                return check_set.main(["--set", str(d)]), out.getvalue()

        def holds(d, name):
            (d / name).parent.mkdir(exist_ok=True)
            (d / name).write_text('{"qid": "w0", "query": "run: s -> v"}\n')
            return d
        note = a_set(MODEL)
        (note / "set.json").write_text('{"name": "s", "workloadNote": "from the logs"}')
        for d in (holds(a_set(MODEL), "workload.jsonl"), holds(a_set(MODEL, []), "workloads/team.jsonl"), note,
                  a_set(MODEL + '[performance]\nobjective = "latency"\n')):
            code, out = checked(d)
            self.assertEqual(code, 0, out)
            self.assertIn("no cases: fine", out)
            self.assertIn("ready: nothing blocks a run", out)
        # Nothing says this one times queries, and a set with a question is checked as one that asks it.
        self.assertIn("no cases.jsonl", checked(a_set(MODEL))[1])
        self.assertEqual(checked(holds(a_set(MODEL, [{"question": "no qid"}]), "workload.jsonl"))[0], 1)

    def test_a_latency_run_needs_no_quality_set(self):
        # A latency workflow pulls no set: its folder holds only eval.toml.
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "eval.toml").write_text('[model]\nenvironment = "box"\npackage = "p"\n'
                                     'publisher = "http://localhost:4000"\n')
        with mock.patch.object(check_set.serve, "listening", return_value=False):
            problems, _ = check_set.report(d, workload_only=True)
            self.assertEqual(problems, [])
            problems, _ = check_set.report(d)
        self.assertTrue(any("no set.json" in p for p in problems))

    def test_an_empty_set_waits_for_its_questions(self):
        # A set filled from the logs is committed with an empty cases.jsonl
        # and filled after this check, so the check must pass.
        problems, notes = self.report(a_set(MODEL, []))
        self.assertEqual(problems, [])
        self.assertIn("no cases yet: add questions first", "\n".join(notes))
        problems, _ = self.report(a_set(MODEL, None))
        self.assertIn("no cases.jsonl", "\n".join(problems))
    def test_every_gap_is_named_at_once(self):
        # No cases.jsonl, no [model] environment, a truth package named in
        # set.json with no [truth]: three scripts used to find these one by one.
        d = a_set('[model]\npackage = "p"\nrepo = "../pkg"\n', truth="t")
        problems, _ = self.report(d)
        text = "\n".join(problems)
        self.assertIn("no cases.jsonl", text)
        self.assertIn("no [model] environment", text)
        self.assertIn("has no [truth] section", text)

    def test_ready_says_what_r_begin_will_refuse(self):
        """Live: eval.py check listed the storefront tour's missing patterns and
        still ended "ready: nothing blocks a run", and R begin refused it."""
        import contextlib
        import io
        out = io.StringIO()
        with mock.patch.object(check_set.serve, "listening", return_value=False), contextlib.redirect_stdout(out):
            self.assertEqual(check_set.main(["--set", str(a_set(MODEL, [CASE]))]), 0)
        text = out.getvalue()
        self.assertIn("  set audit gap, which R begin refuses a quality run on: 1 question(s) have no `patterns`: q1. "
                      "Fix: tag each with the patterns it exercises", text)
        self.assertTrue(text.endswith(
            "\nready for a direct run (eval.py run): nothing blocks it. Refused by R begin: a recorded quality run, "
            "for the 1 set audit gap above (a direct `eval.py run` does not run the set audit; R begin does, and "
            "refuses a recorded quality run on a gap). Fix: close each gap, or R begin ... --skip-set-audit "
            "\"<why this run goes ahead>\"\n"), text[-600:])

    def test_a_model_served_elsewhere_needs_no_repo_and_no_truth(self):
        # A hosted machine serves the model itself: nothing to edit, nothing
        # to re-derive keys with, and the run still scores against stored keys.
        d = a_set('[model]\nenvironment = "e"\npackage = "p"\n'
                  'publisher = "http://localhost:4000"\n', [CASE], truth="t")
        problems, notes = self.report(d)
        self.assertEqual(problems, [])
        text = "\n".join(notes)
        self.assertIn("no [model] repo: runs record no model git sha", text)
        self.assertIn("runs score against the goldens as stored", text)

    def test_a_truth_model_served_over_rest_needs_no_local_package(self):
        # A hosted run: keys are derived and verified on `<target>-opt`'s
        # truth/ on the host, so there is no /tmp/set/truth-package to find.
        d = a_set('[model]\nenvironment = "box"\npackage = "p"\npublisher = "http://localhost:4000"\n'
                  '[truth]\nenvironment = "demo"\npublisher = "https://data.example"\nversion = "0.1.2"\n',
                  [CASE], truth="p-opt")
        problems, notes = self.report(d)
        self.assertEqual(problems, [])
        self.assertTrue(any("p-opt at https://data.example (version 0.1.2)" in n for n in notes), notes)

    def test_a_truth_ref_that_leaves_the_package_is_a_problem(self):
        d = a_set(MODEL + '[truth]\npackage_dir = "../truth"\n', [CASE], truth="t",
                  truth_malloy="source: u is duckdb.table('../pkg/data/u.parquet')\n")
        problems, _ = self.report(d)
        self.assertEqual(len(problems), 1)
        self.assertIn("resolves to nothing once served", problems[0])

    def test_what_init_truth_package_writes_passes(self):
        # The scaffolder links the model's data in; check once refused that
        # link, so the two tools disagreed on the package one of them wrote.
        d = a_set(MODEL + '[truth]\npackage_dir = "../truth"\n', [CASE], truth="t")
        pkg = d.parent / "pkg"
        (pkg / "data").mkdir()
        (pkg / "data" / "u.parquet").write_text("")
        (pkg / "data" / "v-01.parquet").write_text("")
        (pkg / "m.malloy").write_text("source: u is duckdb.table('data/u.parquet')\n"
                                      "source: v is duckdb.table('data/v-*.parquet')\n")
        with mock.patch("builtins.print"):
            check_set.init_truth_package.main(
                ["--package", str(pkg), "--out", str(d.parent / "truth"), "--name", "t"])
        problems, _ = self.report(d)
        self.assertEqual(problems, [])

    def test_no_clone_is_a_note_naming_the_release_npx_will_run(self):
        d = a_set(MODEL + '[paths]\npublisher_version = "0.12.5"\n', [CASE])
        with mock.patch.object(check_set.config.Config, "publisher_dir", return_value=None):
            problems, notes = self.report(d)
        self.assertEqual(problems, [])
        self.assertTrue(any("@malloy-publisher/server@0.12.5" in n for n in notes))

    def test_a_store_inside_the_model_repo_is_a_problem(self):
        d = a_set(MODEL, [CASE])
        with mock.patch.object(check_set, "git_toplevel", return_value=d.parent):
            (d / "eval.toml").write_text((d / "eval.toml").read_text()
                                         + f'[store]\npath = "{d.parent / "runs-here"}"\n')
            problems, _ = self.report(d)
        self.assertTrue(any("never go in git" in p for p in problems), problems)

    def test_eval_toml_and_set_json_naming_two_packages_is_a_problem(self):
        d = a_set(MODEL, [CASE])
        meta = json.loads((d / "set.json").read_text())
        (d / "set.json").write_text(json.dumps({**meta, "targetPackage": "q"}))
        problems, _ = self.report(d)
        self.assertEqual(len(problems), 1)
        self.assertIn("[model] package is 'p' but set.json targetPackage is 'q'",
                      problems[0])

    def test_runs_left_in_the_set_directory_are_noted(self):
        d = a_set(MODEL, [CASE])
        (d / "runs" / "baseline-01").mkdir(parents=True)
        problems, notes = self.report(d)
        self.assertEqual(problems, [])
        self.assertTrue(any("from before runs moved to the workdir" in n
                            for n in notes))

    def test_a_case_the_importer_refuses_is_a_problem(self):
        bad = {**CASE, "golden": {**CASE["golden"], "value": 1}}
        problems, _ = self.report(a_set(MODEL, [bad]))
        self.assertIn("holds a bare int", "\n".join(problems))

    def test_an_attested_definition_is_checked_against_the_sets_conventions(self):
        # Paid run 6: three goldens named a convention set.json lists, and the check, which read the
        # cases without the set's conventions, called each one a problem.
        case = {**CASE, "golden": {**CASE["golden"], "authority": "business_definition", "definitions": [
            {"term": "summer", "source": "attested", "convention": "summer"}]}}
        d = a_set(MODEL, [case])
        meta = json.loads((d / "set.json").read_text())
        (d / "set.json").write_text(json.dumps({**meta, "conventions": [
            {"id": "summer", "term": "summer", "means": "25 May to 15 September", "questions": ["q1"],
             "source": {"by": "the business", "when": "2026-09-21"}}]}))
        problems, _ = self.report(d)
        self.assertEqual([p for p in problems if "convention" in p], [])
        (d / "set.json").write_text(json.dumps(meta))
        problems, _ = self.report(d)
        self.assertIn("names no convention of the set", "\n".join(problems))

    def test_the_shipped_storefront_set_has_no_case_problem(self):
        shipped = pathlib.Path(__file__).resolve().parents[3] / "examples" / "storefront-evals" / "storefront-tour"
        if not shipped.is_dir():
            self.skipTest("the example set is not in this tree")
        problems, _ = check_set.check_cases(check_set.config.load(shipped))
        self.assertEqual(problems, [])

    def test_a_line_that_is_not_an_object_is_a_problem_not_a_crash(self):
        problems, _ = self.report(a_set(MODEL, [CASE, []]))
        self.assertTrue(problems)

    def test_a_port_held_by_another_process_names_the_key(self):
        d = a_set(MODEL, [CASE])
        with mock.patch.object(check_set.serve, "listening",
                               side_effect=lambda p: p == 4811):
            problems, _ = check_set.report(d)
        self.assertEqual(problems, [
            f"model port 4811 is in use by another process. Fix: change "
            f"`port` under [model] in {d / 'eval.toml'}"])


    def test_a_server_the_set_names_by_url_is_not_a_port_problem(self):
        # A host's dev command serves the model through a hosted connection: the set
        # names its URL, and nothing here started it or binds its ports.
        d = a_set(MODEL + 'publisher = "http://localhost:4811"\n', [CASE])
        with mock.patch.object(check_set.serve, "listening", return_value=True):
            problems, notes = check_set.report(d)
        self.assertEqual(problems, [])
        self.assertTrue(any("http://localhost:4811" in n and "not started by" in n
                            for n in notes), notes)

class Exit(unittest.TestCase):
    """What the command prints last and exits with: problems exit 1, notes alone exit 0."""

    def run_main(self, d):
        import contextlib
        import io
        out = io.StringIO()
        with mock.patch.object(check_set.serve, "listening", return_value=False), \
                mock.patch.object(check_set.config.Config, "publisher_dir", return_value=pathlib.Path("/built")), \
                contextlib.redirect_stdout(out):
            code = check_set.main(["--set", str(d)])
        return code, out.getvalue()

    def test_problems_exit_1_and_say_not_ready(self):
        bad = {**CASE, "golden": {**CASE["golden"], "value": 1}}
        code, said = self.run_main(a_set(MODEL, [bad]))
        self.assertEqual(code, 1)
        self.assertIn("1 problem(s), each marked `!`: not ready (exit 1)", said)
        self.assertNotIn("ready: nothing blocks", said)

    def test_notes_alone_exit_0_and_never_say_problem(self):
        code, said = self.run_main(a_set(MODEL, [CASE]))
        self.assertEqual(code, 0)
        self.assertNotIn("problem(s)", said)
        self.assertFalse([l for l in said.splitlines() if l.startswith("!")])


if __name__ == "__main__":
    unittest.main()
