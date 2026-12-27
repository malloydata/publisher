#!/usr/bin/env python3
"""The exit code of the judge check, where a green 0/0 used to hide.

`check_judge.py` skips a fixture whose `goldenRevision` pin is stale, and
`verify_goldens.py --refresh` bumps every drifted case's revision at once. So
one refresh could skip every fixture, and the gate printed `0/0 fixtures
reproduce` and exited 0 having never called the judge. Reproduced by review;
the `--repeat < 1` guard exists to stop the same failure by another road."""
import json
import pathlib
import tempfile
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check_judge as cj  # noqa: E402


class GateExit(unittest.TestCase):
    def test_every_fixture_skipped_is_a_failure_not_a_pass(self):
        self.assertEqual(cj.gate_exit(12, rows=[], fails=[], unresolved=[]), 1)

    def test_no_fixtures_at_all_is_not_this_failure(self):
        # The no-fixture-file case returns 0 earlier with its own message; an
        # empty fixture list here must not be reported as a skipped gate.
        self.assertEqual(cj.gate_exit(0, rows=[], fails=[], unresolved=[]), 0)

    def test_judged_and_agreeing_passes(self):
        self.assertEqual(cj.gate_exit(2, rows=[{}, {}], fails=[], unresolved=[]), 0)

    def test_a_regression_fails(self):
        self.assertEqual(cj.gate_exit(2, rows=[{}, {}], fails=[{}], unresolved=[]), 1)

    def test_an_unresolved_fixture_fails(self):
        self.assertEqual(cj.gate_exit(2, rows=[{}], fails=[], unresolved=[({}, "gone")]), 1)



class FixtureAttempt(unittest.TestCase):
    """A fixture's givens reach the judge with its query."""

    def test_the_final_givens_are_shown_with_the_final_query(self):
        att = cj.fixture_attempt({
            "answer_text": "West is 5.",
            "final_query": "run: s -> { aggregate: n }",
            "queries": ["run: s -> { aggregate: n }"],
            "final_givens": {"region": "West"}})
        self.assertEqual(att["final_givens"], {"region": "West"})
        self.assertEqual(
            cj.score_answer.queries_for_judge(att),
            '[1] run: s -> { aggregate: n }\n    givens: {"region": "West"}')


class SampleAnswers(unittest.TestCase):
    """--from-run picks judged answers only, the same ones every time."""

    def test_a_vetoed_answer_is_not_sampled_and_the_first_raw_vote_is_compared(self):
        import json
        import shutil
        import tempfile
        run = pathlib.Path(tempfile.mkdtemp()) / "q-run-1"
        run.mkdir()
        ev = [{"kind": "attempt", "qid": q, "final_query": "run: s -> v", "answer_text": "a"} for q in ("a", "b")]
        ev += [{"kind": "score", "qid": "a", "verdict": "no_match", "scorer": "veto", "must_not_use_hits": ["x"]},
               {"kind": "score", "qid": "b", "verdict": "needs_human", "judge_votes": "match,needs_human,no_match"}]
        (run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        try:
            got = cj.sample_answers(run, 10)
            self.assertEqual([(s["qid"], s["recorded"]) for s in got], [("b", "match")])
        finally:
            shutil.rmtree(run.parent, ignore_errors=True)

    def test_judged_answers_only_and_a_stable_choice(self):
        import json
        import shutil
        import tempfile
        run = pathlib.Path(tempfile.mkdtemp()) / "q-run-1"
        run.mkdir()
        ev = []
        for i in range(7):
            q = f"q{i}"
            ev.append({"kind": "attempt", "qid": q, "final_query": f"run: s -> v{i}", "answer_text": "a"})
            ev.append({"kind": "tool_call", "qid": q, "tool": "execute_query", "query": f"run: s -> v{i}"})
        ev += [{"kind": "score", "qid": "q0", "verdict": "match", "judge_votes": "match", "confidence": 9},
               {"kind": "score", "qid": "q1", "verdict": "no_match", "judge_votes": "no_match", "confidence": 6},
               {"kind": "score", "qid": "q2", "verdict": "match", "scorer": "code"},
               {"kind": "score", "qid": "q3", "verdict": None, "reason": "contaminated"},
               {"kind": "score", "qid": "q4", "verdict": "needs_human", "judge_votes": "match,no_match", "confidence": 4},
               {"kind": "score", "qid": "q5", "verdict": "no_match", "judge_votes": "no_match", "confidence": 8},
               # A score event with no judge_votes has no known vote: not sampled.
               {"kind": "score", "qid": "q6", "verdict": "match", "confidence": 9}]
        (run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        try:
            got = cj.sample_answers(run, 10)
            # Every judged answer, the ones the judges were not sure of (q4)
            # included; not a code-scored one (q2) or a voided one (q3).
            self.assertEqual(sorted(s["qid"] for s in got), ["q0", "q1", "q4", "q5"])
            self.assertEqual([s["qid"] for s in got], [s["qid"] for s in cj.sample_answers(run, 10)])
            self.assertEqual(len(cj.sample_answers(run, 2)), 2)
            one = next(s for s in got if s["qid"] == "q1")
            self.assertEqual(one["attempt"]["queries"], ["run: s -> v1"])
        finally:
            shutil.rmtree(run.parent, ignore_errors=True)


class JudgeSample(unittest.TestCase):
    """--from-run: the run's own judge, errors apart from instability, and
    nothing judged is a failure."""

    def setUp(self):
        import json
        import tempfile
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text('{"qid": "q0", "split": "dev"}\n{"qid": "q1", "split": "dev"}\n')
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\n')
        self.run = self.root / "run"
        self.run.mkdir()
        (self.run / "run.json").write_text(json.dumps({"judgeModel": "haiku", "publisher": "http://h",
                                                       "environment": "e", "package": "p"}))
        ev = []
        for q in ("q0", "q1"):
            ev += [{"kind": "attempt", "qid": q, "final_query": "run: s", "answer_text": "a"},
                   {"kind": "score", "qid": q, "verdict": "match", "judge_votes": "match", "confidence": 9}]
        (self.run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))

    def tearDown(self):
        import shutil
        shutil.rmtree(self.root, ignore_errors=True)

    def check(self, verdicts, *extra):
        import contextlib
        import io
        import json
        from unittest import mock
        seen, out = [], self.root / "r.json"
        it = iter(verdicts)

        def judge(c, att, a, *rest):
            seen.append(a.judge_model)
            return {"verdict": next(it)}
        with mock.patch.object(cj.score_answer, "run_judge", judge), \
                mock.patch.object(cj.rb, "served_model_bytes", lambda *a: None), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            rc = cj.main(["--set", str(self.set), "--from-run", str(self.run), "--repeat", "2",
                          "--out", str(out), *extra])
        return rc, json.loads(out.read_text()), seen

    def test_the_runs_own_judge_and_errors_are_not_instability(self):
        rc, r, seen = self.check(["match", None, "match", "match"])
        self.assertEqual((rc, set(seen), r["judgeModel"]), (0, {"haiku"}, "haiku"))
        self.assertEqual((r["sampled"], r["unstable"], r["changed"], r["judgeErrors"]), (2, 0, 0, 1))

    def test_outcomes_are_compared_not_words(self):
        # One answer: match then needs_human, a pass and a neither, so changed
        # (the recorded vote was match) and mixed. The other: needs_human then
        # needs_human, both neither, so changed but not mixed.
        _, r, _ = self.check(["match", "needs_human", "needs_human", "needs_human"])
        self.assertEqual(sorted((x["got"][0], x["changed"], x["mixed"]) for x in r["rows"]),
                         [("match", True, True), ("needs_human", True, False)])
        self.assertEqual(r["unstable"], 1)

    def test_a_held_out_answer_is_counted_and_never_named(self):
        # Paid run 9, item 7: the conductor reads this output, and may not learn how a held-out question
        # was answered, nor whether the judge agreed with itself on it. The report file still says.
        import contextlib
        import io
        from unittest import mock
        (self.set / "cases.jsonl").write_text('{"qid": "q0", "split": "dev"}\n{"qid": "q1", "split": "holdout"}\n')
        said = io.StringIO()
        votes = {"q0": iter(["match", "match"]), "q1": iter(["no_match", "match"])}
        with mock.patch.object(cj.score_answer, "run_judge", lambda c, *a: {"verdict": next(votes[c["qid"]])}), \
                mock.patch.object(cj.rb, "served_model_bytes", lambda *a: None), \
                contextlib.redirect_stdout(said), contextlib.redirect_stderr(io.StringIO()):
            cj.main(["--set", str(self.set), "--from-run", str(self.run), "--repeat", "2",
                     "--out", str(self.root / "r.json")])
        lines = {x.split()[1]: x for x in said.getvalue().splitlines() if x.split()[:1] in (["same"], ["changed"])}
        self.assertIn("recorded match (confidence 9) got match/match", lines["q0"])
        self.assertEqual(list(lines), ["q0"])
        self.assertNotIn("q1", said.getvalue())
        self.assertIn("1 held out judged again too: never named, counted in the totals below", said.getvalue())
        self.assertEqual({x["qid"] for x in json.loads((self.root / "r.json").read_text())["rows"]}, {"q0", "q1"})

    def test_a_judge_named_on_the_line_wins(self):
        _, r, seen = self.check(["match"] * 4, "--judge-model", "opus")
        self.assertEqual(set(seen), {"opus"})

    def left_out(self, cj, qid, judge):
        """What the same capped check says it left when `qid` is held out."""
        import contextlib
        import io
        from unittest import mock
        cases = self.set / "cases.jsonl"
        was = cases.read_text()
        cases.write_text("".join(json.dumps({"qid": q, "split": "holdout" if q == qid else "dev"}) + "\n"
                                 for q in ("q0", "q1")))
        said = io.StringIO()
        with mock.patch.object(cj.score_answer, "run_judge", judge), \
                mock.patch.object(cj.rb, "served_model_bytes", lambda *a: None), \
                mock.patch.object(cj, "estimate", lambda *a: (0.4, 0.5)), \
                contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            cj.main(["--set", str(self.set), "--from-run", str(self.run), "--repeat", "2",
                     "--max-cost-usd", "0.5"])
        cases.write_text(was)
        return said.getvalue().split("so ")[-1].split(". Fix")[0]

    def test_it_stops_at_its_cost_cap_and_names_what_it_did_not_judge(self):
        import contextlib
        import io
        import json
        from unittest import mock
        out, said = self.root / "r.json", io.StringIO()
        judge = lambda *a, **k: {"verdict": "match", "judge_cost_usd": 0.3}  # noqa: E731
        # The estimate fit the cap; the judge cost more than it said.
        with mock.patch.object(cj.score_answer, "run_judge", judge), \
                mock.patch.object(cj.rb, "served_model_bytes", lambda *a: None), \
                mock.patch.object(cj, "estimate", lambda *a: (0.4, 0.5)), \
                contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            rc = cj.main(["--set", str(self.set), "--from-run", str(self.run), "--repeat", "2",
                          "--out", str(out), "--max-cost-usd", "0.5"])
        r = json.loads(out.read_text())
        (left,) = r["notJudged"]
        self.assertEqual(self.left_out(cj, left, judge), "1 answer(s) were not judged again: 1 held out")
        self.assertEqual((rc, r["sampled"], r["costUsd"], r["maxCostUsd"], {left, r["rows"][0]["qid"]}),
                         (1, 1, 0.6, 0.5, {"q0", "q1"}))
        self.assertIn(f"stopped at the cost cap: the judge has cost $0.60, at or over --max-cost-usd 0.5, "
                      f"so 1 answer(s) were not judged again: {left}. Fix: R judge-check --again with a larger "
                      f"--max-cost-usd", said.getvalue())

    def test_it_refuses_before_spending_when_the_estimate_passes_the_cap(self):
        import contextlib
        import io
        from unittest import mock
        out, said, judged = self.root / "r.json", io.StringIO(), []
        with mock.patch.object(cj.score_answer, "run_judge", lambda *a, **k: judged.append(1)), \
                mock.patch.object(cj.rb, "served_model_bytes", lambda *a: None), \
                mock.patch.object(cj, "estimate", lambda *a: (4.01, 6.03)), \
                contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            rc = cj.main(["--set", str(self.set), "--from-run", str(self.run), "--out", str(out),
                          "--max-cost-usd", "2"])
        self.assertEqual((rc, judged, out.exists()), (2, [], False))
        self.assertIn("refused: the judge check expects about $4.01 for 2 answer(s), past its cost cap $2, so it "
                      "would stop part way and store nothing. Fix: run it again with --max-cost-usd 7",
                      said.getvalue())

    def test_it_prices_each_judgement_at_what_the_runs_judge_spent_per_answer(self):
        from boxes import measure_rules
        self.assertEqual(measure_rules.calls_cap(12), 4.5)
        run = pathlib.Path(tempfile.mkdtemp())
        (run / "events.jsonl").write_text("")
        self.assertEqual(cj.estimate(run, 4, 3), (3.0, measure_rules.calls_cap(12)))
        # The paid run: its judge spent $1.34 on 15 answers; 15 answers judged 3 times.
        (run / "events.jsonl").write_text("".join(json.dumps({"kind": "score", "judge_cost_usd": 1.34 / 15}) + "\n"
                                                  for _ in range(15)))
        self.assertEqual(cj.estimate(run, 15, 3), (4.02, 6.03))

    def test_nothing_judged_fails(self):
        rc, r, _ = self.check([None] * 4)
        self.assertEqual((rc, r["sampled"], r["judgeErrors"]), (1, 0, 4))


class RepeatDefault(unittest.TestCase):
    """`--repeat` defaults to 3 under --from-run, and only when it is not given."""

    def _repeat(self, *extra):
        from unittest import mock
        seen = {}
        with mock.patch.object(cj, "judge_sample", lambda a: seen.setdefault("n", a.repeat) and 0):
            cj.main(["--set", "s", "--from-run", "r", *extra])
        return seen["n"]

    def test_an_explicit_repeat_1_is_kept(self):
        self.assertEqual(self._repeat("--repeat", "1"), 1)

    def test_no_repeat_means_3(self):
        self.assertEqual(self._repeat(), 3)

    def test_an_explicit_repeat_5_is_kept(self):
        self.assertEqual(self._repeat("--repeat", "5"), 5)


if __name__ == "__main__":
    unittest.main()
