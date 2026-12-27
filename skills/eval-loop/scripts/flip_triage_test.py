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


    def test_the_classifier_holds_no_skill_and_the_class_is_golden_wrong(self):
        # Before: it was given eval-judge, which it does not read; the class
        # was `key_wrong`.
        import contextlib
        import io
        from unittest import mock
        import agent_harness
        (self.set / "cases.jsonl").write_text(json.dumps({"qid": "q1", "question": "Q?", "split": "dev",
                                                          "golden": {"kind": "scalar", "value": {"n": 1}}}) + "\n")
        for run, verdict in ((self.tmp / "a", "match"), (self.tmp / "b", "no_match")):
            run.mkdir()
            (run / "events.jsonl").write_text(
                json.dumps({"kind": "attempt", "qid": "q1", "final_query": "run: x"}) + "\n"
                + json.dumps({"kind": "score", "qid": "q1", "verdict": verdict}) + "\n")
        # A record that holds only what a confirming agent found does not stand in for the golden.
        (self.set / "gold").mkdir()
        (self.set / "gold" / "q1.json").write_text(json.dumps({"confirmation": {"why": "CONFIRMING"}}))
        seen = []

        def agent(prompt, **kw):
            seen.append((prompt, kw))
            return agent_harness.AgentResult(text='{"class": "golden_wrong", "dimension": "grain"}', cost_usd=0.37)
        err = io.StringIO()
        with mock.patch.object(agent_harness, "spawn_agent", agent), contextlib.redirect_stderr(err), \
                contextlib.redirect_stdout(io.StringIO()):
            ft.main(["--a", str(self.tmp / "a"), "--b", str(self.tmp / "b"), "--set", str(self.set)])
        # What the call cost is printed and kept beside the flips, never on a flip's own row.
        self.assertIn("the flip classifier cost $0.37: 1 agent call(s)", err.getvalue())
        self.assertEqual(ft.read_cost(self.tmp / "b"), {"model": "opus", "calls": 1, "cost_usd": 0.37, "unpriced": 0})
        self.assertNotIn("cost", (self.tmp / "b" / "flips.jsonl").read_text())
        (prompt, kw), = seen
        self.assertEqual(list(kw["skills"]), [])
        self.assertIn("- golden_wrong: the golden is wrong.", prompt)
        self.assertIn('"value": {', prompt)
        self.assertNotIn("CONFIRMING", prompt)
        self.assertNotIn("key_wrong", prompt)
        row = json.loads((self.tmp / "b" / "flips.jsonl").read_text())
        self.assertEqual((row["class"], row["owner"]), ("golden_wrong", "dataset"))


class HeldOutFlipTest(ModelInThePromptTest):
    """Paid run 9, item 7: nothing the conductor runs says how a held-out question was answered. R check
    prints this script's table, so a held-out flip is counted there and never named: that it flipped is itself
    how it was answered."""

    def test_a_held_out_flip_is_counted_and_never_named(self):
        import contextlib
        import io
        from unittest import mock
        import agent_harness
        golden = {"kind": "scalar", "value": {"n": 1}}
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "question": "Q?", "split": split, "golden": golden}) + "\n"
            for q, split in (("q-dev", "dev"), ("q-held", "holdout"))))
        for run, verdict in ((self.tmp / "a", "match"), (self.tmp / "b", "no_match")):
            run.mkdir()
            (run / "events.jsonl").write_text("".join(
                json.dumps({"kind": "attempt", "qid": q, "final_query": "run: x"}) + "\n"
                + json.dumps({"kind": "score", "qid": q, "verdict": verdict}) + "\n" for q in ("q-dev", "q-held")))
        out, err = io.StringIO(), io.StringIO()
        agent = lambda prompt, **kw: agent_harness.AgentResult(  # noqa: E731
            text='{"class": "golden_wrong", "dimension": "grain"}')
        with mock.patch.object(agent_harness, "spawn_agent", agent), contextlib.redirect_stderr(err), \
                contextlib.redirect_stdout(out):
            ft.main(["--a", str(self.tmp / "a"), "--b", str(self.tmp / "b"), "--set", str(self.set)])
        dev, held = out.getvalue().splitlines()
        self.assertIn("match -> no_match", dev)
        self.assertIn("golden_wrong", dev)
        self.assertEqual(held, "1 held out moved too: never named, and neither verdict nor class is shown")
        self.assertNotIn("q-held", out.getvalue() + err.getvalue())
        # The file R check reads holds both, classified.
        rows = [json.loads(x) for x in (self.tmp / "b" / "flips.jsonl").read_text().splitlines()]
        self.assertEqual([(r["qid"], r["class"]) for r in rows], [("q-dev", "golden_wrong"), ("q-held", "golden_wrong")])


if __name__ == "__main__":
    unittest.main()
