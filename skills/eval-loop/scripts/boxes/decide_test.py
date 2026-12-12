"""Decide's three outcomes, with their reasons."""
import unittest

import boxes  # noqa: F401
from boxes import compare, decide
from boxes.fixtures import scorecard


def comparison(base_items, cand_items, base_recall, cand_recall):
    return compare.compare(scorecard(base_items, totals={"recall_exact": base_recall}),
                           scorecard(cand_items, totals={"recall_exact": cand_recall}, measurement_id="ms-2"))


class Outcomes(unittest.TestCase):
    def test_kept_when_the_aimed_item_improved_nothing_found_was_lost_and_recall_held(self):
        c = comparison([("a", "miss", 0.5), ("b", "ready", 1.0)], [("a", "shaky", 1.0), ("b", "ready", 1.0)],
                       0.75, 1.0)
        d = decide.decide(c, decide.SEARCH_RULE, ["a"], "cd-1")
        self.assertEqual(d.result, "kept")
        self.assertEqual(d.reason, "kept: every item judged on both sides or neither; every aimed item "
                                   "improved (1); no item went from ready or shaky to miss; recall exact held "
                                   "(0.750 -> 1.000)")
        self.assertEqual(d.lost, [])

    def test_dropped_names_each_failed_condition_and_every_item_lost(self):
        c = comparison([("a", "miss", 0.5), ("b", "shaky", 1.0), ("c", "ready", 1.0)],
                       [("a", "shaky", 1.0), ("b", "miss", 0.5), ("c", "shaky", 1.0)], 0.833, 0.833)
        d = decide.decide(c, decide.SEARCH_RULE, [], "cd-1")
        self.assertEqual(d.result, "dropped")
        self.assertEqual(d.reason, "dropped: no aimed items, so recall exact did not rise (0.833 -> 0.833); "
                                   "1 item(s) went from ready or shaky to miss; items lost (2): b, c")
        self.assertEqual(d.lost, ["b", "c"])

    def test_undecided_says_what_is_missing(self):
        c = comparison([("a", "miss", 0.0)], [("a", "ready", 1.0)], 0.0, None)
        d = decide.decide(c, decide.SEARCH_RULE, ["a"], "cd-1")
        self.assertEqual(d.result, "undecided")
        self.assertEqual(d.reason, "undecided: recall exact is missing on the candidate")

    def test_an_item_judged_on_one_side_only_is_undecided_whatever_else_failed(self):
        c = comparison([("a", "undecided", None), ("b", "ready", 1.0)], [("a", "ready", 1.0), ("b", "miss", 0.0)],
                       1.0, 0.0)
        d = decide.decide(c, decide.SEARCH_RULE, [], "cd-1")
        self.assertEqual(d.result, "undecided")
        self.assertEqual(d.reason, "undecided: 1 item(s) judged on one side only: a; measure that side again")


if __name__ == "__main__":
    unittest.main()
