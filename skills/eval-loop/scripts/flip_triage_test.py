"""flip_triage.py: which flips are decided without asking an agent.

  cd skills/eval-loop/scripts && python3 -m unittest flip_triage_test
"""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import flip_triage as ft  # noqa: E402
import record  # noqa: E402


class FailedRunTest(unittest.TestCase):
    def test_the_harness_explains_these(self):
        self.assertTrue(ft.failed_run({"verdict": "match", "run_error": "timeout"}))
        self.assertTrue(ft.failed_run({"verdict": "match", "contaminated": True}))
        self.assertTrue(ft.failed_run({"verdict": None, "judge_reason": "answerer_truncated"}))

    def test_these_go_to_the_classifier(self):
        self.assertFalse(ft.failed_run({"verdict": "no_match"}))
        # A null verdict for the golden's own state is the set's problem, not the run's.
        self.assertFalse(ft.failed_run({"verdict": None, "judge_reason": "golden_provisional"}))

    def test_classes_are_record_s(self):
        self.assertEqual(ft.CLASSES, record.FLIP_CLASSES)
        self.assertEqual(set(ft.OWNERS) - {""}, set(record.FLIP_CLASSES))
        self.assertNotIn("fix", ft.PROMPT.split("Reply with")[1])


class ModelInThePromptTest(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.repo, self.set, self.run = self.tmp / "model", self.tmp / "set", self.tmp / "run"
        for d in (self.repo / "sub", self.repo / ".hidden", self.set, self.run):
            d.mkdir(parents=True)
        (self.repo / "m.malloy").write_text("dimension: season is year(obs_date) # the 2023-24 season is 2023\n")
        (self.repo / "sub" / "r.malloy").write_text("source: r is m\n")
        (self.repo / ".hidden" / "x.malloy").write_text("NOT THIS\n")
        (self.set / "eval.toml").write_text(f'[model]\nrepo = "{self.repo}"\n')

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_the_prompt_carries_the_model_text_and_both_queries(self):
        text = ft.model_text(self.set, self.run)
        self.assertIn("--- m.malloy\ndimension: season", text)
        self.assertIn("--- sub/r.malloy", text)
        self.assertNotIn("NOT THIS", text)
        ev = {"question": "q", "run_a": {"final_query": "run: a -> x"}, "run_b": {"final_query": "run: b -> y"}}
        body = ft.prompt(ev, text)
        for want in ("the 2023-24 season is 2023", "run: a -> x", "run: b -> y", "does not say which is right"):
            self.assertIn(want, body)

    def test_the_model_text_is_cut_and_falls_back_to_the_run_snapshot(self):
        self.assertIn("(cut: the model is", ft.model_text(self.set, self.run, cap=20))
        (self.set / "eval.toml").write_text("")
        (self.run / "model.malloy").write_text("source: snap is t\n")
        self.assertIn("source: snap", ft.model_text(self.set, self.run))

    def test_a_slip_needs_a_quoted_model_line(self):
        self.assertEqual(ft.classify({"class": "answerer_slip", "dimension": "period"}),
                         ("model_ambiguous", "period"))
        self.assertEqual(ft.classify({"class": "answerer_slip", "dimension": "period", "quote": "  "}),
                         ("model_ambiguous", "period"))
        self.assertEqual(ft.classify({"class": "answerer_slip", "dimension": "measure",
                                      "quote": "measure: checklists is count(distinct sub_id)"}),
                         ("answerer_slip", "measure"))
        self.assertEqual(ft.classify({"class": "nonsense"}), ("", ""))

    def test_an_agent_cannot_call_a_run_failed(self):
        # Only the run's record says a run failed (failed_run). An agent that
        # says so about two finished runs leaves the flip unclassified, and
        # the prompt does not offer the class.
        self.assertEqual(ft.classify({"class": "run_failed", "dimension": "other"}), ("", "other"))
        self.assertNotIn("- run_failed:", ft.PROMPT)


if __name__ == "__main__":
    unittest.main()
