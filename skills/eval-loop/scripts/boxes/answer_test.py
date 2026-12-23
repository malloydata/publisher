"""Measure and Score for the answer run, proven on saved files with no model call.

Both read a finished run's saved transcripts and judge replies, and say
what the run's own ledger says.
"""
import contextlib
import io
import json
import pathlib
import shutil
import tempfile
import unittest
from unittest import mock

import boxes  # noqa: F401
from boxes import answer_fixtures as F
from boxes import chain, measure_answer, pin, score_answer
from boxes.store import Store

import agent_harness  # noqa: E402
import ledger  # noqa: E402
import run_baseline as rb  # noqa: E402

NO_MODEL = mock.patch.object(agent_harness, "claude", side_effect=AssertionError("a model was called"))


class MeasureAndScore(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        cases = [dict(c) for c in F.CASES]
        cases[2] = {**cases[2], "golden": {**cases[2]["golden"], "mustNotUse": ["order_items.gross_sales"]}}
        self.set = F.write_set(self.root, cases)
        self.run = F.make_run(self.root / "run", {"fix": "match", "fix2": ("no_match", "suspect"),
                                                  "keep": "match", "held": "cut"})
        query = "run: order_items -> { aggregate: s is order_items.gross_sales }"
        art = self.run / "artifacts"
        (art / "keep" / "answerer.jsonl").write_text(F.transcript("It is 5.", query=query))
        (art / "keep" / "prediction.json").write_text(json.dumps({"query": query, "rows": [{"s": 5}]}))
        F.finish(self.run, self.set, "m1")
        self.w = pin.workload(self.set)

    def measure(self, items=None):
        with NO_MODEL:
            return measure_answer.measure_run(self.run, items or self.w.items, F.subject("m1"), self.w.id, self.set)

    def test_measure_reads_what_the_answerer_did_from_the_saved_transcript(self):
        m = self.measure()
        keep = next(i for i in m.items if i["qid"] == "keep")["event"]
        self.assertEqual((keep["answer_text"], keep["final_query"], keep["rows"], keep["cost_usd"], keep["error"]),
                         ("It is 5.", "run: order_items -> { aggregate: s is order_items.gross_sales }",
                          [{"s": 5}], 0.1, None))
        self.assertEqual([c["tool"] for c in keep["calls"]], ["execute_query"])
        held = next(i for i in m.items if i["qid"] == "held")
        self.assertEqual((held["error"], m.finished, m.instrument), ("error_max_turns", False, "answer"))
        self.assertEqual(held["request"]["question"], "question held?")

    def test_measure_refuses_a_key_and_a_run_of_another_model(self):
        with self.assertRaises(ValueError) as e:
            self.measure([{**self.w.items[0], "golden": {"kind": "rubric"}}])
        self.assertIn("Item fix carries golden", str(e.exception))
        with self.assertRaises(ValueError) as e, NO_MODEL:
            measure_answer.measure_run(self.run, self.w.items, F.subject("m2"), self.w.id, self.set)
        self.assertIn("answered from content m1, not the subject's m2", str(e.exception))

    def test_score_settles_each_verdict_as_the_run_recorded_it(self):
        sc = score_answer.score(self.measure(), score_answer.goldens(self.set, self.w.id), self.w)
        got = {v["qid"]: (v["status"], v["verdict"], v["doubted"], v["must_not_use"]) for v in sc.items}
        self.assertEqual(got, {
            "fix": ("pass", "match", False, []),
            "fix2": ("fail", "no_match", True, []),          # doubted, still counted
            "keep": ("fail", "no_match", False, ["order_items.gross_sales"]),   # the veto
            "held": ("undecided", None, False, [])})         # out of turns: voided
        # The run's own ledger, written by run_baseline --rebuild, says the same.
        events = [json.loads(l) for l in (self.run / "events.jsonl").read_text().splitlines()]
        self.assertEqual({e["qid"]: e["verdict"] for e in events if e["kind"] == "score"},
                         {q: v[1] for q, v in got.items()})
        t = sc.totals
        self.assertEqual((t["working_passes"], t["working_tries"], t["held_out_tries"], t["doubted"]), (1, 3, 0, 1))

    def test_a_scorer_without_the_veto_rereads_the_saved_replies(self):
        m = self.measure()
        k = score_answer.goldens(self.set, self.w.id)
        by = score_answer.scorer(m, veto=False)
        self.assertEqual({x: by.settings[x] for x in ("votes", "tally", "veto", "code_scorer")},
                         {"votes": 3, "tally": "majority", "veto": False, "code_scorer": True})
        with NO_MODEL:
            plain, unvetoed = score_answer.score(m, k, self.w), score_answer.score(m, k, self.w, by)
        self.assertEqual([v["status"] for v in unvetoed.items if v["qid"] == "keep"], ["pass"])
        self.assertNotEqual(plain.id, unvetoed.id)
        self.assertEqual(unvetoed.scorer_id, by.id)
        # The same Measurement under two Scorers: they disagree on the vetoed question only.
        from boxes import agree
        g = agree.agree(plain, unvetoed)
        self.assertEqual(([i["qid"] for i in g.items if i["a"] != i["b"]], g.counts["only_b"], g.agree_share),
                         (["keep"], 1, 2 / 3))
        with self.assertRaises(ValueError) as e:
            score_answer.scorer(m, tally="best")
        self.assertEqual(str(e.exception), "Invalid answer scorer tally 'best': expected one of majority, first. "
                                           "Fix: --tally majority")

    def test_values_read_back_from_the_record_as_written(self):
        st = Store(self.root / "rec", "p")
        s = F.subject("m1")
        m = self.measure()
        sc = score_answer.score(m, score_answer.goldens(self.set, self.w.id), self.w)
        st.write_measurement(m, s, self.w)
        st.write_scorecard(sc)
        self.assertEqual(st.measurement(m.id), m)
        self.assertEqual(st.scorecard(sc.id), sc)


class NoVerdictIsLostOnTheWay(unittest.TestCase):
    """A run scored once, then read again: by the record's Scorecard and by a rebuild."""

    AVG = 8.227579607117315

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        golden = {"kind": "scalar", "value": {"avg_flock_size": self.AVG}, "status": "verified"}
        self.set = F.write_set(self.root, [{"qid": "avg", "question": "how many?", "split": "dev", "golden": golden},
                                           {**F.CASES[0], "qid": "died"}])
        self.run = F.make_run(self.root / "run", {"avg": None, "died": None})
        query = "run: visits -> by_season"
        d = self.run / "artifacts" / "avg"
        (d / "answerer.jsonl").write_text(F.transcript(
            "About 8.23 birds per report, 782,377 birds across 95,092 checklists. The season before averaged 8.52. (8.2276)",
            query=query))
        (d / "prediction.json").write_text(json.dumps({"query": query, "rows": [
            {"season": "PFW_2024", "birds_per_checklist": self.AVG, "checklists": 95092},
            {"season": "PFW_2023", "birds_per_checklist": 8.52, "checklists": 99120}]}))

    def baseline(self, how):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), \
                mock.patch.object(agent_harness, "claude", side_effect=OSError("no judge")):
            rb.main(["--set", str(self.set), "--out", str(self.run), "--no-coverage", "--environment", "e",
                     "--package", "p", how, "--publisher", F.CLOSED, "--mcp-url", f"{F.CLOSED}/mcp"])
        ledger.update_run(self.run, modelSha="m1", packageSha="m1")
        return out.getvalue(), json.loads((self.run / "run.json").read_text())["judgeErrors"]

    def test_a_script_scored_answer_keeps_its_verdict_in_the_scorecard(self):
        self.baseline("--rejudge")
        w = pin.workload(self.set)
        _, sc, _ = chain.run_scorecard(self.set, self.run, w, score_answer.goldens(self.set, w.id), F.subject("m1"))
        v = next(x for x in sc.items if x["qid"] == "avg")
        self.assertEqual((v["status"], v["verdict"], v["judge"].get("scorer")), ("pass", "match", "code"))

    def test_an_answer_the_judge_never_scored_is_named_on_a_rebuild_too(self):
        for how in ("--rejudge", "--rebuild"):
            said, errors = self.baseline(how)
            self.assertEqual(errors, ["died"], how)
            self.assertRegex(said, r"no verdict    1 .*\n +died\n")


if __name__ == "__main__":
    unittest.main()
