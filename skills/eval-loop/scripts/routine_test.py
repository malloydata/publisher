#!/usr/bin/env python3
"""Tests for routine.py: each kind's steps, what stops it, the exit code and the result file."""
import contextlib
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import routine  # noqa: E402
import run_store  # noqa: E402


class Kinds(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text('{"qid": "a"}\n{"qid": "b"}\n')
        self.work = self.root / "w"
        self.store = self.root / "store"
        (self.set / "eval.toml").write_text(
            f'[paths]\nworkdir = "{self.work}"\n[model]\npackage = "p"\n[truth]\n'
            f'[store]\npath = "{self.store}"\n')
        self.run_dir = self.work / "runs" / "n"

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def answer_run(self, d: pathlib.Path, status="complete", **meta):
        d.mkdir(parents=True, exist_ok=True)
        (d / "run.json").write_text(json.dumps({"status": status, "package": "p",
                                                "started": "2026-11-01", **meta}))
        (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in (
            {"kind": "attempt", "qid": "a", "question_sha": "s"},
            {"kind": "score", "qid": "a", "verdict": "match"},
            {"kind": "attempt", "qid": "b", "question_sha": "s"},
            {"kind": "score", "qid": "b", "verdict": "no_match"})))

    def replay_run(self, d: pathlib.Path, status="complete", errors=0, compare=None):
        d.mkdir(parents=True, exist_ok=True)
        (d / "run.json").write_text(json.dumps({"status": status, "package": "p",
                                                "phase": "query-replay", "started": "2026-11-02"}))
        (d / "results.jsonl").write_text("")
        (d / "summary.json").write_text(json.dumps({
            "queries": 2, "errors": errors, "p50_ms": 5, "p95_ms": 9, "total_ms": 14,
            "slow": [], **({"compare": compare} if compare else {})}))

    def go(self, kind, codes=None, on=None, *extra):
        """Run a routine with `step` faked: `codes` are exit codes by step name,
        `on` are side effects by step name (what the step would have written)."""
        ran, calls = [], []

        def step(name, *args):
            ran.append(name)
            calls.append(args)
            (on or {}).get(name, lambda: None)()
            return (codes or {}).get(name, 0)
        out = io.StringIO()
        with mock.patch.object(routine, "step", side_effect=step), \
                contextlib.redirect_stdout(out):
            code = routine.main(["--set", str(self.set), "--kind", kind, "--label", "n", *extra])
        result = json.loads((self.work / "routines" / "n.json").read_text())
        return code, ran, result, calls

    # ---------------------------------------------------------------- quality

    def test_a_run_with_no_decided_case_has_no_number_and_is_not_shared(self):
        def judged_none():
            self.answer_run(self.run_dir)
            (self.run_dir / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in (
                {"kind": "attempt", "qid": "a"},
                {"kind": "score", "qid": "a", "verdict": None, "reason": "judge_error: x"},
                {"kind": "attempt", "qid": "b"},
                {"kind": "score", "qid": "b", "verdict": None, "reason": "judge_error: x"})))
        code, ran, r, _ = self.go("quality", on={"run": judged_none})
        self.assertEqual((code, ran), (5, ["check", "verify", "run"]))
        self.assertIn("no case was decided", r["reason"])
        self.assertFalse(self.store.exists())

    def test_quality_runs_its_steps_in_order_and_reports_the_pass_rate(self):
        code, ran, r, _ = self.go("quality", on={"run": lambda: self.answer_run(self.run_dir)})
        self.assertEqual((code, ran), (0, ["check", "verify", "run", "diagnose",
                                           "package", "history"]))
        self.assertEqual((r["kind"], r["exit"], r["number"]["passed"], r["number"]["decided"],
                          r["number"]["passRate"]), ("quality", 0, 1, 2, 0.5))
        self.assertEqual([s["step"] for s in r["steps"]], ran)

    def test_the_number_is_split_and_the_test_split_is_the_one_to_quote(self):
        (self.set / "cases.jsonl").write_text(
            '{"qid": "a", "split": "test"}\n{"qid": "b", "split": "dev"}\n')
        _, _, r, _ = self.go("quality", on={"run": lambda: self.answer_run(self.run_dir)})
        self.assertEqual(r["number"]["bySplit"],
                         {"dev": {"passed": 0, "decided": 1, "passRate": 0.0},
                          "test": {"passed": 1, "decided": 1, "passRate": 1.0}})
        self.assertIn("1 of 1 on the test split", r["reason"])

    def test_the_summary_says_what_search_found_before_the_pass_rate(self):
        split = {"found_right": 1, "found_wrong": 0, "missed_right": 0, "missed_wrong": 1,
                 "not_checkable": 0, "not_scored": 0, "checked": 2, "found": 1, "mean_recall": 0.5}
        _, _, r, _ = self.go("quality", on={"run": lambda: self.answer_run(self.run_dir, retrievalSplit=split)})
        self.assertEqual(r["number"]["retrieval"], split)
        self.assertTrue(r["reason"].startswith(
            "Search found 50% of the entities each answer needed, on average over 2 cases. "
            "It found every one for 1 case; 1 of those was answered right. "
            "For the other 1 it missed something; 0 of those were right anyway."),
            r["reason"])
        self.assertLess(r["reason"].index("Search found"), r["reason"].index("Pass rate: 1 of 2"))
        # A run that stored no split says only the pass rate.
        shutil.rmtree(self.run_dir)
        (self.work / "routines" / "n.json").unlink()
        _, _, r, _ = self.go("quality", on={"run": lambda: self.answer_run(self.run_dir)})
        self.assertTrue(r["reason"].startswith("Pass rate: 1 of 2 decided cases passed"), r["reason"])

    def test_no_pages_skips_the_run_page_and_the_history(self):
        code, ran, _, _ = self.go("quality", None, {"run": lambda: self.answer_run(self.run_dir)}, "--no-pages")
        self.assertEqual(code, routine.DONE)
        self.assertIn("diagnose", ran)
        self.assertNotIn("package", ran)
        self.assertNotIn("history", ran)

    def test_quality_never_times_queries(self):
        _, ran, _, _ = self.go("quality", on={"run": lambda: self.answer_run(self.run_dir)})
        self.assertNotIn("query-replay", ran)

    def test_a_failed_step_stops_everything_after_it_and_exits_1(self):
        code, ran, r, _ = self.go("quality", {"verify": 3})
        self.assertEqual((code, ran), (1, ["check", "verify"]))
        self.assertIn("stopped at verify", r["reason"])

    def test_a_failed_package_keeps_the_diagnosis_cost(self):
        def diagnosed():
            (self.run_dir / "findings.jsonl").write_text(
                json.dumps({"kind": "diagnoser", "model": "m", "cost_usd": 1.8}) + "\n")
        code, ran, r, _ = self.go("quality", {"package": 1},
                                  {"run": lambda: self.answer_run(self.run_dir), "diagnose": diagnosed})
        self.assertEqual((code, ran[-1]), (1, "package"))
        self.assertEqual(r["number"]["costUsd"]["diagnose"], 1.8)

    def test_a_run_that_did_not_finish_has_no_number_and_is_not_diagnosed(self):
        code, ran, r, _ = self.go("quality", on={"run": lambda: self.answer_run(
            self.run_dir, "incomplete", truncated=["b"])})
        self.assertEqual((code, ran[-1]), (5, "run"))
        self.assertIn("1 truncated", r["reason"])

    def test_a_case_voided_twice_is_left_out_and_the_routine_exits_4(self):
        code, ran, r, calls = self.go("quality", on={"run": lambda: self.answer_run(
            self.run_dir, "complete", truncated=["b"], recovered=["b"])})
        self.assertEqual((code, ran[-1]), (4, "history"))
        self.assertIn("voided twice and left out: b", r["reason"])
        self.assertIn("--recover", next(c for c in calls if c[0] == "run"))

    def test_a_run_stopped_at_the_cost_cap_has_no_number(self):
        code, ran, r, calls = self.go(
            "quality", {"run": 1},
            {"run": lambda: self.answer_run(self.run_dir, "aborted", abortReason="max_cost")},
            "--max-cost-usd", "5")
        self.assertEqual((code, ran[-1]), (5, "run"))
        self.assertIn("--max-cost-usd 5", r["reason"])
        run = next(c for c in calls if c[0] == "run")
        self.assertEqual(run[run.index("--max-cost-usd") + 1], "5.0")

    def test_a_run_that_reached_the_cap_keeps_its_number_and_is_not_diagnosed(self):
        code, ran, r, _ = self.go(
            "quality", None,
            {"run": lambda: self.answer_run(self.run_dir, answererCostUsd=4.5, judgeCostUsd=0.6)},
            "--max-cost-usd", "5")
        self.assertEqual((code, ran), (4, ["check", "verify", "run", "history"]))
        self.assertIn("was not diagnosed", r["reason"])
        self.assertEqual(r["number"]["passed"], 1)

    def test_under_the_cap_everything_runs(self):
        code, ran, _, _ = self.go(
            "quality", None,
            {"run": lambda: self.answer_run(self.run_dir, answererCostUsd=1.0, judgeCostUsd=0.1)},
            "--max-cost-usd", "5")
        self.assertEqual((code, "diagnose" in ran), (0, True))

    def test_the_run_is_shared_after_the_diagnosis_is_written_into_it(self):
        def diagnose():
            with (self.run_dir / "events.jsonl").open("a") as f:
                f.write(json.dumps({"kind": "issue", "qid": "b"}) + "\n")
        code, _, r, calls = self.go("quality", on={"run": lambda: self.answer_run(self.run_dir),
                                                   "diagnose": diagnose})
        self.assertEqual((code, r["shared"]), (0, "in the store"))
        stored = (self.store / "s" / "runs" / "n" / "events.jsonl").read_text()
        self.assertIn('"issue"', stored)
        self.assertIn("--no-share", next(c for c in calls if c[0] == "run"))

    # ------------------------------------------------------------------ speed

    def test_speed_times_the_last_record_runs_queries_the_first_time(self):
        self.answer_run(self.work / "runs" / "base")
        code, ran, r, calls = self.go("speed", on={"query-replay": lambda: self.replay_run(self.run_dir)})
        self.assertEqual((code, ran), (0, ["check", "query-replay", "diagnose", "package", "history"]))
        replay = next(c for c in calls if c[0] == "query-replay")
        self.assertEqual(replay[replay.index("--from") + 1], str(self.work / "runs" / "base"))
        self.assertNotIn("--baseline", replay)
        self.assertEqual((r["number"]["totalMs"], r["number"]["queries"]), (14, 2))

    def test_speed_replays_and_compares_with_the_record_replay_after_that(self):
        self.replay_run(self.work / "runs" / "old-perf")
        _, _, _, calls = self.go("speed", on={"query-replay": lambda: self.replay_run(self.run_dir)})
        replay = next(c for c in calls if c[0] == "query-replay")
        self.assertEqual(replay[replay.index("--from") + 1], str(self.work / "runs" / "old-perf"))
        self.assertEqual(replay[replay.index("--baseline") + 1], "record")

    def test_speed_times_a_workload_file_when_given_one(self):
        _, _, _, calls = self.go("speed", None,
                                 {"query-replay": lambda: self.replay_run(self.run_dir)},
                                 "--queries", "/logs/day.jsonl")
        replay = next(c for c in calls if c[0] == "query-replay")
        self.assertEqual(replay[replay.index("--queries") + 1], "/logs/day.jsonl")
        self.assertNotIn("--from", replay)

    def test_speed_with_nothing_to_time_cannot_start(self):
        code, ran, r, _ = self.go("speed")
        self.assertEqual((code, ran), (3, ["check"]))
        self.assertIn("--kind quality", r["reason"])

    def test_changed_rows_exit_4_and_the_rest_still_runs(self):
        self.replay_run(self.work / "runs" / "old-perf")
        blocked = {"baseline": "old-perf", "rows_changed": ["a"], "broke": [], "blocked": True}
        code, ran, r, _ = self.go("speed", {"query-replay": 1},
                                  {"query-replay": lambda: self.replay_run(self.run_dir, compare=blocked)})
        self.assertEqual((code, ran[-1]), (4, "history"))
        self.assertIn("1 stored answer(s) changed rows", r["reason"])
        # Not shared, and not tomorrow's baseline: the change would read as settled.
        self.assertIn("not shared: 1 stored answer(s) changed rows", r["shared"])
        self.assertEqual(run_store.listed(run_store.config.load(self.set)), [])
        import run_index
        self.assertEqual(run_index.record(run_index.set_runs(run_store.config.load(self.set)),
                                          "perf")["run"], "old-perf")

    def test_a_replay_in_which_every_query_errored_has_no_number(self):
        self.answer_run(self.work / "runs" / "base")
        code, ran, _, _ = self.go("speed", {"query-replay": 1}, {
            "query-replay": lambda: self.replay_run(self.run_dir, "aborted", errors=2)})
        self.assertEqual((code, ran[-1]), (5, "query-replay"))

    def test_a_reused_label_is_refused_before_anything_runs(self):
        # The old run would be reported as today's: the replay refuses the
        # directory, and its number was read anyway.
        self.replay_run(self.run_dir)
        ran = []
        with mock.patch.object(routine, "step", side_effect=lambda n, *a: ran.append(n) or 0), \
                contextlib.redirect_stderr(io.StringIO()) as err:
            code = routine.main(["--set", str(self.set), "--kind", "speed", "--label", "n"])
        self.assertEqual((code, ran), (3, []))
        self.assertIn("Invalid --label 'n': it is already used", err.getvalue())
        self.assertFalse((self.work / "routines" / "n.json").exists())

    def test_the_default_label_names_the_second(self):
        with mock.patch.object(routine, "Routine") as R:
            routine.main(["--set", str(self.set), "--kind", "speed"])
        self.assertRegex(R.call_args.args[2], r"^speed-\d{8}-\d{6}$")

    def test_a_replay_that_failed_after_writing_a_complete_run_is_a_failed_step(self):
        self.answer_run(self.work / "runs" / "base")
        code, ran, _, _ = self.go("speed", {"query-replay": 2},
                                  {"query-replay": lambda: self.replay_run(self.run_dir)})
        self.assertEqual((code, ran), (1, ["check", "query-replay"]))

    def test_a_replay_that_wrote_nothing_is_a_failed_step(self):
        self.answer_run(self.work / "runs" / "base")
        code, _, _, _ = self.go("speed", {"query-replay": 1})
        self.assertEqual(code, 1)

    # ------------------------------------------------------------------ serve

    def test_serve_starts_what_is_not_up_and_stops_only_what_it_started(self):
        with mock.patch("check_set.ours", side_effect=lambda cfg, role, port: role == "truth"):
            code, ran, _, _ = self.go("quality", None,
                                      {"run": lambda: self.answer_run(self.run_dir)}, "--serve")
        self.assertEqual(code, 0)
        self.assertEqual(ran[0], "serve model")
        self.assertEqual([x for x in ran if x.startswith(("serve", "stop"))],
                         ["serve model", "stop model"])

    def test_a_server_that_will_not_start_stops_the_routine(self):
        with mock.patch("check_set.ours", return_value=False):
            code, ran, _, _ = self.go("quality", {"serve model": 1}, None, "--serve")
        self.assertEqual((code, ran), (1, ["serve model"]))

    def test_a_server_left_up_by_a_failed_serve_is_still_stopped(self):
        # serve exits 2 when a package did not load, with the server up.
        with mock.patch("check_set.ours", side_effect=[False, True]):
            code, ran, _, _ = self.go("quality", {"serve model": 2}, None, "--serve")
        self.assertEqual((code, ran), (1, ["serve model", "stop model"]))

    def test_improve_mode_with_a_dirty_repository_stops_before_anything_runs(self):
        # Found live: a run and its diagnosis were paid for, and only then did
        # improve mode find it had nowhere to leave an edit.
        (self.set / "eval.toml").write_text(
            (self.set / "eval.toml").read_text().replace('package = "p"', 'package = "p"\nrepo = "."'))
        with mock.patch("improve_mode.repo_not_ready", return_value="the repository at /r "
                        "has uncommitted changes (3 path(s))"):
            code, ran, result, _ = self.go("quality", None, None, "--mode", "improve")
        self.assertEqual((code, ran), (routine.CANNOT_START, []))
        self.assertIn("improve mode cannot start: the repository at /r", result["reason"])

    def test_improve_mode_over_a_proxied_connection_stops_before_anything_runs(self):
        (self.set / "eval.toml").write_text(
            (self.set / "eval.toml").read_text().replace('package = "p"', 'package = "p"\nrepo = "."'))
        with mock.patch("improve_mode.repo_not_ready", return_value=None), \
                mock.patch("publish.proxy_connections", return_value=["wh"]):
            code, ran, result, _ = self.go("quality", None, None, "--mode", "improve")
        self.assertEqual((code, ran), (routine.CANNOT_START, []))
        self.assertIn("--allow-proxy-connections", result["reason"])

    def test_improve_mode_with_no_repo_named_cannot_start(self):
        code, ran, result, _ = self.go("quality", None, None, "--mode", "improve")
        self.assertEqual((code, ran), (routine.CANNOT_START, []))
        self.assertIn("no [model] repo in", result["reason"])

    def test_run_mode_does_not_ask_about_the_repository(self):
        with mock.patch("improve_mode.repo_not_ready", side_effect=AssertionError("asked")):
            code, _, _, _ = self.go("quality", None, {"run": lambda: self.answer_run(self.run_dir)})
        self.assertEqual(code, routine.DONE)

    def test_with_no_truth_package_the_keys_go_unchecked_and_the_routine_says_so(self):
        (self.set / "eval.toml").write_text(
            (self.set / "eval.toml").read_text().replace("[truth]\n", ""))
        code, ran, result, calls = self.go("quality", {"verify": 3},
                                           {"run": lambda: self.answer_run(self.run_dir)})
        self.assertEqual(code, routine.DONE)
        self.assertIn("--skip-golden-check", calls[ran.index("run")])
        self.assertIs(result["keysVerified"], False)
        self.assertIn("the goldens were not re-derived", result["reason"])

    def test_with_a_truth_package_the_run_checks_its_keys(self):
        _, ran, _, calls = self.go("quality", None, {"run": lambda: self.answer_run(self.run_dir)})
        self.assertNotIn("--skip-golden-check", calls[ran.index("run")])

    def test_a_truth_server_that_could_not_check_still_stops_the_routine(self):
        code, ran, _, _ = self.go("quality", {"verify": 3})
        self.assertEqual((code, ran[-1]), (routine.STEP_FAILED, "verify"))

    def test_the_improve_sentence_names_the_edits_cost_and_the_cap(self):
        said = routine.improve_said({"branch": "eval/n", "kept": 1, "measured": 1,
                                     "edits": [{"outcome": "kept"}], "costUsd": 3.25,
                                     "capped": "stopped before edit 2 of 2: $9.00 spent"})
        self.assertEqual(said, "1 of 1 edit(s) kept, on the branch eval/n. Nothing is pushed "
                               "or published: open a pull request from it. The edits cost $3.25. "
                               "Stopped before edit 2 of 2: $9.00 spent")
        self.assertEqual(routine.improve_said({"edits": [], "capped": "stopped before edit 1 of 1"}),
                         "No edit was tried: stopped before edit 1 of 1")

    def test_the_kind_is_required(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            routine.main(["--set", str(self.set)])


class Secondary(unittest.TestCase):
    def test_coverage_refusals_and_effort_to_a_right_answer(self):
        import routine
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        (root / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in (
            {"qid": "a", "golden": {"kind": "scalar"}}, {"qid": "b", "golden": {"kind": "scalar"}},
            {"qid": "u", "golden": {"kind": "unanswerable"}}, {"qid": "v", "golden": {"kind": "unanswerable"}})))
        ev = [{"kind": "score", "qid": q, "verdict": v} for q, v in
              (("a", "match"), ("b", "no_match"), ("u", "match"), ("v", "no_match"))]
        ev += [{"kind": "attempt", "qid": "a", "n_get_context": 2, "n_execute": 3, "num_turns": 9,
                "input_tokens": 100, "output_tokens": 20},
               {"kind": "attempt", "qid": "u", "n_get_context": 1, "n_execute": 0, "num_turns": 3,
                "input_tokens": 50, "output_tokens": 10}]
        (root / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        got = routine.secondary(root, root)
        self.assertEqual(got["coverage"], 0.5)
        self.assertEqual(got["refusals"], {"right": 1, "decided": 2})
        self.assertEqual(got["effortToRight"], {"toolCalls": 3.0, "failedQueries": 0.0,
                                                "turns": 6.0, "tokens": 90.0})

    def test_a_question_with_no_key_counts_as_answered_only_through_a_query_that_ran(self):
        import routine
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        (root / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in (
            {"qid": "x"}, {"qid": "y"}, {"qid": "z"}, {"qid": "k", "golden": {"kind": "scalar"}})))
        ev = [{"kind": "attempt", "qid": "x", "submitted": True, "final_query": "run: a", "answer_captured": True,
               "n_get_context": 1, "n_execute": 2, "n_execute_errors": 1},
              {"kind": "attempt", "qid": "y", "submitted": False, "final_query": None, "answer_captured": True},
              {"kind": "attempt", "qid": "k", "submitted": True, "final_query": "run: b", "answer_captured": True}]
        (root / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        self.assertEqual(routine.secondary(root, root)["unkeyed"],
                         {"cases": 3, "answered": 1, "toolCalls": 3.0, "failedQueries": 1.0})


class ImproveBlocked(unittest.TestCase):
    def test_an_edit_stopped_before_measuring_needs_a_person(self):
        self.assertTrue(routine.improve_blocked({"edits": [{"why": "key check failed"}], "measured": 0}))
        self.assertFalse(routine.improve_blocked({"edits": [{"outcome": "dropped"}], "measured": 1}))
        # Every edit inconclusive: the check could not decide, so a person looks.
        self.assertTrue(routine.improve_blocked(
            {"edits": [{"outcome": "undecided", "why": "the acceptance check could not check"}],
             "measured": 1, "kept": 0}))
        self.assertFalse(routine.improve_blocked(
            {"edits": [{"outcome": "undecided"}, {"outcome": "dropped"}], "measured": 2}))
        self.assertFalse(routine.improve_blocked({"edits": []}))
        self.assertFalse(routine.improve_blocked(None))
        # The agent looked and declined: a correct no-op, not a page.
        self.assertFalse(routine.improve_blocked(
            {"edits": [{"outcome": "skipped", "why": "the agent made no edit: 7 ms", "noEdit": True}],
             "measured": 0}))
        self.assertTrue(routine.improve_blocked(
            {"edits": [{"noEdit": True}, {"why": "the edit states a case's answer"}], "measured": 0}))
        self.assertEqual(routine.median([3.0, None, 1.0, 2.0, 10.0]), 2.5)


if __name__ == "__main__":
    unittest.main()
