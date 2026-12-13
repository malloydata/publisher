"""The loop's rules, from their one home (boxes/loop_rules.py)."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import unittest

from boxes import loop_rules as lr


class AllRight(unittest.TestCase):
    """"All right" means right on every try of the newest check (compare_rules.question_standing)."""

    def test_all_right_needs_every_question_right_on_every_try(self):
        self.assertTrue(lr.all_right({"a": "right", "b": "right"}))
        self.assertFalse(lr.all_right({"a": "right", "b": "unstable"}))
        self.assertFalse(lr.all_right({}))
        self.assertEqual(lr.STOP_WORDS["all_right"], "every working question was right on every try of the newest check")


if __name__ == "__main__":
    unittest.main()
