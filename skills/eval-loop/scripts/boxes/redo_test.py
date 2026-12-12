"""Redo makes the boxes after a changed Scorer again from the stored Measurements, and overwrites nothing."""
import contextlib
import io
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, fixtures, measure_search, pin, score_search, values
from boxes.scorer_test import send as alias_send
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
        # The base misses customers.total_spend; the candidate returns it under a sibling source.
        m1 = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send)
        m2 = measure_search.measure(w.items, fixtures.SUBJECT, w.id, alias_send)
        by = score_search.scorer()
        self.base, self.cand = score_search.score(m1, k, w, by), score_search.score(m2, k, w, by)
        self.c = compare.compare(self.base, self.cand)
        self.cd = values.Candidate(base_subject_id=fixtures.SUBJECT.id, diff="+x\n", aims=["missed"])
        self.d = decide.decide(self.c, decide.SEARCH_RULE, self.cd.aims, self.cd.id, at="2026-12-11T00:00:00Z")
        st.write_workload(w)
        st.write_subject(fixtures.SUBJECT)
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

    def test_a_scorer_that_credits_exact_only_drops_what_the_sibling_source_kept(self):
        self.assertEqual(self.d.result, "kept")
        code, said = self.box("redo", "--scorecard", self.base.id, "--credits", "exact")
        self.assertEqual(code, 0, said)
        lines = said.splitlines()
        self.assertEqual(len(lines), 4)
        self.assertTrue(lines[0].endswith(f"miss 1, undecided 2 of 4 (was {self.base.id})"), lines[0])
        self.assertTrue(lines[2].endswith(f"gained 0, lost 0 (was {self.c.id})"), lines[2])
        self.assertTrue(lines[3].endswith(f": dropped: no aimed item improved (1 aimed) (was {self.d.id})"), lines[3])
        new_d = lines[3].split()[1].rstrip(":")
        # The old values are still in the record, and the new Decision is the candidate's second round.
        self.assertEqual(self.st.decision(self.d.id), self.d)
        self.assertEqual({r["decision_id"]: r["round"] for r in self.st.rows("decision", candidate_id=self.cd.id)},
                         {self.d.id: 1, new_d: 2})
        self.assertEqual(self.st.scorecard(self.cand.id), self.cand)

    def test_nothing_changed_is_refused_and_writes_nothing(self):
        before = sorted(p.name for p in self.rec.iterdir())
        code, said = self.box("redo", "--scorecard", self.base.id)
        self.assertEqual(code, 1)
        self.assertTrue(said.startswith(f"Refused: scorecard {self.base.id} made again under this Scorer is the same "
                                        "Scorecard, and no keep rule was given"), said)
        self.assertEqual(sorted(p.name for p in self.rec.iterdir()), before)
        code, said = self.box("redo", "--scorecard", self.base.id, "--scorer-setting", "judgeModel=\"opus\"")
        self.assertEqual(said, "Invalid --scorer-setting judgeModel: the search Scorer has no such setting. "
                               "Fix: one of credits, status_rule.\n")


if __name__ == "__main__":
    unittest.main()
