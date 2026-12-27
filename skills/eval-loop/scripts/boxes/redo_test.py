"""Redo makes the boxes after a changed Scorer again from the stored Measurements, and overwrites nothing."""
import contextlib
import io
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, fixtures, measure_search, pin, redo, score_search, values
from boxes.scorer_test import send as sibling_send
from boxes.store import Store

import box as box_cli  # noqa: E402


class Redo(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        root = pathlib.Path(self.t.name)
        self.set = fixtures.write_set(root)
        self.rec = root / "record"
        st = self.st = Store(self.rec, "p")
        w = pin.workload(self.set)
        k = score_search.goldens(self.set, w.id)
        # The base misses customers.total_spend; the candidate returns its name on another source.
        m1 = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send)
        m2 = measure_search.measure(w.items, fixtures.SUBJECT, w.id, sibling_send)
        by = score_search.scorer()
        r = fixtures.routes(w)
        self.base, self.cand = score_search.score(m1, k, w, by, r), score_search.score(m2, k, w, by, r)
        self.c = compare.compare(self.base, self.cand)
        self.cd = values.Candidate(base_subject_id=fixtures.SUBJECT.id, diff="+x\n", aims=["missed"])
        self.d = decide.decide(self.c, decide.SEARCH_RULE, self.cd.aims, self.cd.id, at="2026-12-11T00:00:00Z")
        st.write_workload(w)
        st.write_subject(fixtures.SUBJECT)
        st.write_routes(r)
        for m in (m1, m2):
            st.write_measurement(m, fixtures.SUBJECT, w)
        st.write_scorer(by)
        for sc in (self.base, self.cand):
            st.write_scorecard(sc)
        st.write_candidate(self.cd)
        st.write_comparison(self.c)
        st.write_decision(self.d, self.c)

    def box(self, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = box_cli.main([args[0], "--record", str(self.rec), *args[1:]])
        return code, out.getvalue()

    def test_lineage_names_every_value_made_from_a_scorecard(self):
        self.assertEqual(self.st.lineage(self.base.id), [("comparison", self.c.id), ("decision", self.d.id)])
        self.assertEqual([t for t, _ in self.st.lineage(self.base.measurement_id)],
                         ["scorecard", "comparison", "decision"])

    def test_the_same_name_on_another_source_gains_nothing(self):
        # SC2: the candidate's sibling-source hit was "shaky", so found, under the old credits.
        self.assertEqual(self.d.result, "dropped")

    def test_a_comparison_changed_since_it_was_made_decides_nothing(self):
        """One item's row said `gained` where the Comparison was made with another move, and `decide` kept the edit."""
        rows = self.st.rows("comparison_item", comparison_id=self.c.id)
        self.assertEqual(self.box("decide", "--comparison", self.c.id, "--candidate", self.cd.id)[0], 0)
        self.st.put("comparison_item", self.c.id, [{**{k: v for k, v in r.items() if k in ("comparison_id", "target",
                    "qid", "seq", "base_status", "candidate_status", "base_score", "candidate_score")},
                    "moved": "gained" if r["qid"] == "missed" else r["moved"]} for r in rows])
        before = sorted(p.name for p in self.rec.iterdir())
        for args in (("decide", "--comparison", self.c.id, "--candidate", self.cd.id),
                     ("redo", "--scorecard", self.base.id, "--latency-band", "0.2")):
            with self.subTest(args[0]):
                code, said = self.box(*args)
                self.assertEqual(code, 1, said)
                self.assertTrue(said.startswith(f"Refused: comparison {self.c.id} "), said)
                self.assertIn("\nFix: compare its scorecards again", said)
        self.assertEqual(sorted(p.name for p in self.rec.iterdir()), before)

    def test_a_comparison_of_a_candidate_the_workflow_named_is_decided_again(self):
        """R stores a latency confirm's candidate beside its Comparison, which was made without it."""
        self.st.write_comparison(self.c, {"candidate_id": self.cd.id})
        self.assertEqual(self.st.comparison(self.c.id).candidate_id, self.cd.id)
        self.assertEqual(self.st.comparison_to_decide(self.c.id).id, self.c.id)

    def test_made_again_it_reads_the_routes_the_scorecard_read(self):
        self.assertIn(self.base.routes_id, {r["routes_id"] for r in self.st.rows("route")})
        code, said = self.box("redo", "--scorecard", self.base.id, "--latency-band", "0.2")
        self.assertEqual(code, 0, said)
        # The same Routes read back: the Scorecards are the same ones.
        self.assertTrue(said.splitlines()[0].startswith(f"scored {self.base.id}"), said)

    def test_a_new_rule_keeps_what_the_old_one_knew_of_the_edit_and_never_guesses_it(self):
        new = decide.replay_rule(0.2, 5.0, False)
        for old, want in ((True, True), (False, False), (None, None)):
            got = redo.rule_for(decide.replay_rule(0.1, 5.0, old), new)["conditions"][0]
            self.assertEqual((got["changes_code"], got["band"]), (want, 0.2))
        old = {"conditions": [{"name": "latency_keep"}]}
        self.assertIsNone(redo.rule_for(old, new)["conditions"][0]["changes_code"])

    def test_nothing_changed_is_refused_and_writes_nothing(self):
        before = sorted(p.name for p in self.rec.iterdir())
        code, said = self.box("redo", "--scorecard", self.base.id)
        self.assertEqual(code, 1)
        self.assertTrue(said.startswith(f"Refused: scorecard {self.base.id} made again under this Scorer is the same "
                                        "Scorecard, and no keep rule was given"), said)
        self.assertEqual(sorted(p.name for p in self.rec.iterdir()), before)
        code, said = self.box("redo", "--scorecard", self.base.id, "--scorer-setting", "judgeModel=\"opus\"")
        self.assertEqual(said, "Invalid --scorer-setting judgeModel: the search Scorer has no such setting. "
                               "Fix: one of needs, status_rule.\n")


if __name__ == "__main__":
    unittest.main()
