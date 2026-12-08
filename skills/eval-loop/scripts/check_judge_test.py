#!/usr/bin/env python3
"""The exit code of the judge check, where a green 0/0 used to hide.

`check_judge.py` skips a fixture whose `goldenRevision` pin is stale, and
`verify_goldens.py --refresh` bumps every drifted case's revision at once. So
one refresh could skip every fixture, and the gate printed `0/0 fixtures
reproduce` and exited 0 having never called the judge. Reproduced by review;
the `--repeat < 1` guard exists to stop the same failure by another road."""
import pathlib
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
            cj.rb.queries_for_judge(att),
            '[1] run: s -> { aggregate: n }\n    givens: {"region": "West"}')


class SampleAnswers(unittest.TestCase):
    """--from-run picks judged answers only, the same ones every time."""

    def test_judged_answers_only_and_a_stable_choice(self):
        import json
        import shutil
        import tempfile
        run = pathlib.Path(tempfile.mkdtemp()) / "q-run-1"
        run.mkdir()
        ev = []
        for i in range(6):
            q = f"q{i}"
            ev.append({"kind": "attempt", "qid": q, "final_query": f"run: s -> v{i}", "answer_text": "a"})
            ev.append({"kind": "tool_call", "qid": q, "tool": "execute_query", "query": f"run: s -> v{i}"})
        ev += [{"kind": "score", "qid": "q0", "verdict": "match", "confidence": 9},
               {"kind": "score", "qid": "q1", "verdict": "no_match", "confidence": 6},
               {"kind": "score", "qid": "q2", "verdict": "match", "scorer": "code"},
               {"kind": "score", "qid": "q3", "verdict": None, "reason": "contaminated"},
               {"kind": "score", "qid": "q4", "verdict": "needs_human", "confidence": 4},
               {"kind": "score", "qid": "q5", "verdict": "near_match", "confidence": 8}]
        (run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        try:
            got = cj.sample_answers(run, 10)
            self.assertEqual(sorted(s["qid"] for s in got), ["q0", "q1", "q5"])
            self.assertEqual([s["qid"] for s in got], [s["qid"] for s in cj.sample_answers(run, 10)])
            self.assertEqual(len(cj.sample_answers(run, 2)), 2)
            one = next(s for s in got if s["qid"] == "q1")
            self.assertEqual(one["attempt"]["queries"], ["run: s -> v1"])
        finally:
            shutil.rmtree(run.parent, ignore_errors=True)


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
