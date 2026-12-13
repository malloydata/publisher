"""Score keeps every item, and gives each a status."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, score_rules, score_search


class EveryItem(unittest.TestCase):
    def test_no_item_is_dropped_and_one_it_cannot_judge_is_undecided(self):
        with tempfile.TemporaryDirectory() as t:
            _, m, _, sc = fixtures.chain(pathlib.Path(t))
        self.assertEqual([(v["qid"], v["status"], v["why"]) for v in sc.items], [
            ("found", "ready", "every need of one route returned on its source, first"),
            ("missed", "miss", "not returned on its source: measure:customers:total_spend"),
            ("nogolden", "undecided", score_rules.NO_ROUTES),
            ("broken", "undecided", "the request failed")])
        self.assertEqual({k: sc.totals[k] for k in ("items", "ready", "shaky", "miss", "undecided", "judged")},
                         {"items": 4, "ready": 1, "shaky": 0, "miss": 1, "undecided": 2, "judged": 2})
        self.assertEqual(sc.totals["recall_exact"], 0.5)
        self.assertEqual(sc.totals["ready_share"], 0.25)
        self.assertEqual(sc.parents(), [m.id, sc.golden_id, score_search.scorer().id, sc.routes_id])


class ByRoute(unittest.TestCase):
    """SC2: found is every need of one route, on that route's source."""

    def test_the_same_name_on_another_source_is_a_miss_and_a_missing_definition_has_nothing_to_find(self):
        with tempfile.TemporaryDirectory() as t:
            w, m, k, _ = fixtures.chain(pathlib.Path(t))
            # "missed" got total_sales on order_items back; its route reads total_sales on customers.
            other = fixtures.routes(w, {"missed": ["measure:customers:total_sales"]})
            sc = score_search.score(m, k, w, routes=other)
            self.assertEqual(next(v["status"] for v in sc.items if v["qid"] == "missed"), "miss")
            gap = fixtures.routes(w, {"missed": [fixtures.SALES]})
            gap = gap.__class__(**{**gap.__dict__, "items": [{**gap.items[0], "missing": [
                {"term": "spend", "why": "the model has no field for it"}]}]})
            sc = score_search.score(m, k, w, routes=gap)
            v = next(v for v in sc.items if v["qid"] == "missed")
            self.assertEqual(v["status"], "nothing_to_find")
            self.assertIn("spend", v["why"])


if __name__ == "__main__":
    unittest.main()
