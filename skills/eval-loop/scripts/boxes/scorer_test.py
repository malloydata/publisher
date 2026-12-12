"""A Scorecard names how its verdicts were made, so one Measurement scored two ways gives two Scorecards."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, measure_search, pin, score_search
from boxes.store import Store

ALIAS = "measure:shoppers:total_spend"   # the needed customers.total_spend, under a sibling source


def send(args):
    """The fixture server, except that `spend` comes back only under a sibling source."""
    if args["search_targets"][0].get("search_text") == "spend":
        return fixtures.response(ALIAS, text="spend")
    return fixtures.send(args)


class TwoScorers(unittest.TestCase):
    def test_an_uncredited_route_reads_as_not_returned(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            set_dir = fixtures.write_set(root)
            w = pin.workload(set_dir)
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, send, settings={"timeout": 5})
            k = score_search.goldens(set_dir, w.id)
            every, exact = score_search.scorer(), score_search.scorer(["exact"])
            a, b = score_search.score(m, k, w, every), score_search.score(m, k, w, exact)
            self.assertEqual(every.settings["credits"], ["exact", "alias", "in_docs"])
            self.assertNotEqual(a.id, b.id)
            self.assertEqual((a.parents()[-1], b.parents()[-1]), (every.id, exact.id))
            va = next(v for v in a.items if v["qid"] == "missed")
            vb = next(v for v in b.items if v["qid"] == "missed")
            self.assertEqual((va["status"], va["why"]), ("shaky", f"only by a weaker route: {fixtures.SPEND}; "
                                                                  "first hit not needed on 1 of 1 targets"))
            self.assertEqual((vb["status"], vb["why"]),
                             ("miss", f"only by a route this scorer does not credit: {fixtures.SPEND}"))
            # The score is exact recall either way: only the status reads the credits.
            self.assertEqual((va["score"], vb["score"]), (0.0, 0.0))
            st = Store(root / "record", "p")
            for s in (every, exact):
                st.write_scorer(s)
                self.assertEqual(st.scorer(s.id), s)
            self.assertEqual(st.rows("scorer", scorer_id=exact.id)[0]["credits"], "exact")
            self.assertEqual(m.settings, {"scope": {"environment": "e", "package": "p", "model_path": "m.malloy"},
                                          "timeout": 5})

    def test_a_scorer_that_credits_no_exact_route_is_refused(self):
        with self.assertRaises(ValueError) as e:
            score_search.scorer(["alias"])
        self.assertEqual(str(e.exception), "Invalid search scorer credits ['alias']: expected `exact` and any of "
                                           "alias, in_docs. Fix: --credits exact,alias,in_docs")


if __name__ == "__main__":
    unittest.main()
