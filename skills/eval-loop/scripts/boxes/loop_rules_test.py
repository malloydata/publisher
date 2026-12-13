"""The loop's rules, from their one home (boxes/loop_rules.py)."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import unittest

from boxes import loop_rules as lr


class QuestionStanding(unittest.TestCase):
    """"All right" means right on every try of the newest check."""

    def test_each_standing(self):
        self.assertEqual(lr.question_standing(["pass", "pass", "pass"]), "right")
        self.assertEqual(lr.question_standing(["pass", "near", "pass"]), "unstable")
        self.assertEqual(lr.question_standing(["pass", "fail"]), "unstable")
        self.assertEqual(lr.question_standing(["fail", "near"]), "wrong")
        self.assertEqual(lr.question_standing([None, None]), "unscored")
        # A try with no verdict is not a try: one broken run leaves a pass right.
        self.assertEqual(lr.question_standing(["pass", None]), "right")

    def test_the_line_counts_whole_questions_never_a_half(self):
        s = {"a": "right", "b": "right", "c": "unstable", "d": "wrong", "e": "unscored"}
        self.assertEqual(lr.standings_line(s), "2 of 5 right on every try; 1 unstable; 1 right on no try; "
                                               "1 with no verdict")
        self.assertEqual(lr.standings_line({"a": "right"}), "1 of 1 right on every try")

    def test_all_right_needs_every_question_right_on_every_try(self):
        self.assertTrue(lr.all_right({"a": "right", "b": "right"}))
        self.assertFalse(lr.all_right({"a": "right", "b": "unstable"}))
        self.assertFalse(lr.all_right({}))
        self.assertEqual(lr.STOP_WORDS["all_right"], "every working question was right on every try of the newest check")


if __name__ == "__main__":
    unittest.main()
