"""A Scorecard names how its verdicts were made and the routes it read, so one
Measurement scored against two Routes values gives two Scorecards."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, measure_search, pin, score_search
from boxes.store import Store

SIBLING = "measure:shoppers:total_spend"   # the needed customers.total_spend's name, on another source


def send(args):
    """The fixture server, except that `spend` comes back only on another source."""
    if args["search_targets"][0].get("search_text") == "spend":
        return fixtures.response(SIBLING, text="spend")
    return fixtures.send(args)


class TwoRoutes(unittest.TestCase):
    def test_the_same_name_on_another_source_is_not_found_and_the_routes_are_a_parent(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            set_dir = fixtures.write_set(root)
            w = pin.workload(set_dir)
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, send, settings={"timeout": 5})
            k = score_search.goldens(set_dir, w.id)
            ra, rb = fixtures.routes(w), fixtures.routes(w, {**fixtures.ROUTE_NEEDS, "missed": [SIBLING]})
            a, b = score_search.score(m, k, w, routes=ra), score_search.score(m, k, w, routes=rb)
            self.assertNotEqual(a.id, b.id)
            self.assertEqual((a.parents()[-1], b.parents()[-1]), (ra.id, rb.id))
            va = next(v for v in a.items if v["qid"] == "missed")
            vb = next(v for v in b.items if v["qid"] == "missed")
            # The old scorer called this shaky ("only by a weaker route"); it is a miss (SC2).
            self.assertEqual((va["status"], va["score"]), ("miss", 0.0))
            self.assertEqual((vb["status"], vb["score"]), ("ready", 1.0))
            st = Store(root / "record", "p")
            by = score_search.scorer()
            st.write_scorer(by)
            self.assertEqual(st.scorer(by.id), by)
            self.assertEqual(by.settings["needs"], "routes")
            self.assertEqual(m.settings, {"scope": {"environment": "e", "package": "p", "model_path": "m.malloy"},
                                          "timeout": 5})


if __name__ == "__main__":
    unittest.main()
