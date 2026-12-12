"""Every value the record stores reads back equal."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, fixtures, values
from boxes.store import Store


class RoundTrip(unittest.TestCase):
    def test_each_value_written_reads_back_equal(self):
        with tempfile.TemporaryDirectory() as t:
            w, m, _, sc = fixtures.chain(pathlib.Path(t))
            st = Store(pathlib.Path(t) / "record", "p")
            s = fixtures.SUBJECT
            cand = values.Candidate(base_subject_id=s.id, diff="--- a\n+++ b\n-x\n+y\n", aims=["missed"], title="t")
            c = compare.compare(sc, sc)
            d = decide.decide(c, decide.SEARCH_RULE, cand.aims, cand.id, at="2026-12-11T00:00:00Z")
            st.write_workload(w)
            st.write_subject(s)
            st.write_measurement(m, s, w)
            st.write_scorecard(sc)
            st.write_candidate(cand)
            st.write_comparison(c)
            st.write_decision(d, c)
            self.assertEqual(st.workload(w.id), w)
            self.assertEqual(st.subject(s.id), s)
            self.assertEqual(st.measurement(m.id), m)
            self.assertEqual(st.scorecard(sc.id), sc)
            self.assertEqual(st.candidate(cand.id), cand)
            self.assertEqual(st.comparison(c.id), c)
            self.assertEqual(st.decision(d.id), d)
            self.assertEqual(st.decision(d.id).id, d.id)
            # "dropped" is stored in the decision table's own word.
            self.assertEqual(st.rows("decision", decision_id=d.id)[0]["result"], "rejected")


if __name__ == "__main__":
    unittest.main()
