"""Score keeps every item, and gives each a status."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, score_search


class EveryItem(unittest.TestCase):
    def test_no_item_is_dropped_and_one_it_cannot_judge_is_undecided(self):
        with tempfile.TemporaryDirectory() as t:
            _, m, _, sc = fixtures.chain(pathlib.Path(t))
        self.assertEqual([(v["qid"], v["status"], v["why"]) for v in sc.items], [
            ("found", "ready", "every needed field returned exactly, first"),
            ("missed", "miss", "not returned: measure:customers:total_spend"),
            ("nogolden", "undecided", "the golden names no needed field"),
            ("broken", "undecided", "the request failed")])
        self.assertEqual({k: sc.totals[k] for k in ("items", "ready", "shaky", "miss", "undecided", "judged")},
                         {"items": 4, "ready": 1, "shaky": 0, "miss": 1, "undecided": 2, "judged": 2})
        self.assertEqual(sc.totals["recall_exact"], 0.5)
        self.assertEqual(sc.totals["ready_share"], 0.25)
        self.assertEqual(sc.parents(), [m.id, sc.golden_id, score_search.scorer().id])


if __name__ == "__main__":
    unittest.main()
