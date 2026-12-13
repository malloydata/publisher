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


class Noise(unittest.TestCase):
    """Two scorecards of the unchanged model: what each item moved with nothing changed."""

    def test_each_item_s_move_between_two_measurements_of_one_model(self):
        # A replay's score is minus a time in ms.
        base = scorecard([("a", "ready", -155.0), ("b", "ready", -40.0), ("c", "ready", None)], instrument="replay")
        other = scorecard([("a", "ready", -331.0), ("b", "ready", -27.0), ("c", "ready", -9.0)],
                          instrument="replay", measurement_id="ms-2")
        self.assertEqual(compare.noise(base, other), {"a": 176.0, "b": 13.0})
        cand = scorecard([("a", "ready", -192.0)], instrument="replay", subject_id="sb-2", measurement_id="ms-3")
        c = compare.with_noise(compare.compare(base, cand), base, other, run="l-3")
        self.assertEqual(c.base_totals["noise"], {"scorecard_id": other.id, "run": "l-3",
                                                  "moves": {"a": 176.0, "b": 13.0}})

    def test_two_measurements_of_different_models_measure_no_noise(self):
        base = scorecard([("a", "ready", -155.0)], instrument="replay")
        edited = scorecard([("a", "ready", -15.0)], instrument="replay", subject_id="sb-2")
        with self.assertRaisesRegex(compare.CompareRefused, "two measurements of one model"):
            compare.noise(base, edited)


if __name__ == "__main__":
    unittest.main()
