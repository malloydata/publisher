"""Compare's reading of a question's series of tries, from its one home (boxes/compare_rules.py)."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import unittest

from boxes import compare_rules as cr
from boxes import score_rules


class SeriesReading(unittest.TestCase):
    """The order and the route of each try are kept: O1, O2, O1 is not O2, O2, O2."""

    def test_each_reading(self):
        self.assertEqual(cr.series_reading(["right", "right", "followed_policy"]), "steady_right")
        self.assertEqual(cr.series_reading(["right_other_route"] * 3), "steady_other_route")
        self.assertEqual(cr.series_reading(["right", "right_other_route", "right"]), "changing_routes")
        self.assertEqual(cr.series_reading(["right_other_route", "right_other_route", "wrong"]), "some_tries")
        self.assertEqual(cr.series_reading(["wrong", "wrong"]), "steady_wrong")
        self.assertIsNone(cr.series_reading([None, None]))
        # A try with no outcome is not a try.
        self.assertEqual(cr.series_reading(["right", None]), "steady_right")

    def test_only_right_on_some_tries_and_steady_wrong_are_failures(self):
        self.assertEqual([k for k, v in cr.SERIES_READINGS.items() if v["failure"]], ["some_tries", "steady_wrong"])

    def test_the_readings_read_score_s_outcomes(self):
        names = {o["name"] for o in score_rules.TRY_OUTCOMES.values()}
        self.assertTrue(set(score_rules.RIGHT_OUTCOMES) < names)


class QuestionStanding(unittest.TestCase):
    """"All right" means right on every try of the newest check."""

    def test_each_standing(self):
        self.assertEqual(cr.question_standing(["pass", "pass", "pass"]), "right")
        self.assertEqual(cr.question_standing(["pass", "near", "pass"]), "unstable")
        self.assertEqual(cr.question_standing(["pass", "fail"]), "unstable")
        self.assertEqual(cr.question_standing(["fail", "near"]), "wrong")
        self.assertEqual(cr.question_standing([None, None]), "unscored")
        # A try with no verdict is not a try: one broken run leaves a pass right.
        self.assertEqual(cr.question_standing(["pass", None]), "right")

    def test_the_line_counts_whole_questions_never_a_half(self):
        s = {"a": "right", "b": "right", "c": "unstable", "d": "wrong", "e": "unscored"}
        self.assertEqual(cr.standings_line(s), "2 of 5 right on every try; 1 unstable; 1 right on no try; "
                                               "1 with no verdict")
        self.assertEqual(cr.standings_line({"a": "right"}), "1 of 1 right on every try")


if __name__ == "__main__":
    unittest.main()
