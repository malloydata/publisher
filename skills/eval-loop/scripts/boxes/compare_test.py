"""Compare pairs items and refuses a pair measured differently."""
import unittest

import boxes  # noqa: F401
from boxes import compare
from boxes.fixtures import scorecard


class Refuses(unittest.TestCase):
    def test_a_pair_from_two_workload_versions_and_search_modes_is_refused_by_name(self):
        base = scorecard([("q", "ready", 1.0)])
        cand = scorecard([("q", "ready", 1.0)], workload_version="v2", search_mode="semantic")
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(base, cand)
        self.assertEqual(str(e.exception),
                         "Refused: these scorecards were not measured the same way, so they are not "
                         "compared: workload version (base 'v1', candidate 'v2'); search mode (base "
                         "'lexical', candidate 'semantic') differ.")

    def test_a_pair_from_two_instruments_is_refused(self):
        with self.assertRaisesRegex(compare.CompareRefused, r"instrument \(base 'search', candidate 'answer'\)"):
            compare.compare(scorecard([]), scorecard([], instrument="answer"))


class Moves(unittest.TestCase):
    def test_each_item_is_gained_lost_same_or_undecided(self):
        base = scorecard([("up", "miss", 0.5), ("down", "ready", 1.0), ("closer", "miss", 0.0),
                          ("still", "shaky", 1.0), ("unjudged", "undecided", None), ("both", "undecided", None)])
        cand = scorecard([("up", "shaky", 1.0), ("down", "shaky", 1.0), ("closer", "miss", 0.5),
                          ("still", "shaky", 1.0), ("unjudged", "ready", 1.0), ("both", "undecided", None)],
                         subject_id="sb-2", measurement_id="ms-2")
        c = compare.compare(base, cand)
        self.assertEqual({i["qid"]: i["moved"] for i in c.items},
                         {"up": "gained", "down": "lost", "closer": "gained", "still": "same",
                          "unjudged": "undecided", "both": "same"})
        self.assertEqual((c.base_subject_id, c.candidate_subject_id), ("sb-1", "sb-2"))
        self.assertEqual(c.parents(), [base.id, cand.id])


if __name__ == "__main__":
    unittest.main()
