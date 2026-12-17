"""Ids are a hash of content and parents."""
import unittest

import boxes  # noqa: F401
from boxes import values
from boxes.fixtures import scorecard


class Ids(unittest.TestCase):
    def test_equal_content_and_parents_give_the_same_id(self):
        self.assertEqual(scorecard([("q", "ready", 1.0)]).id, scorecard([("q", "ready", 1.0)]).id)

    def test_a_different_parent_gives_a_different_id(self):
        a = scorecard([("q", "ready", 1.0)])
        b = scorecard([("q", "ready", 1.0)], measurement_id="ms-2")
        self.assertNotEqual(a.id, b.id)
        self.assertEqual(a.parents(), ["ms-1", "ky-1"])

    def test_a_field_outside_the_content_does_not_move_the_id(self):
        self.assertEqual(scorecard([("q", "ready", 1.0)], at="2026-01-01").id,
                         scorecard([("q", "ready", 1.0)], at="2026-12-11").id)

    def test_the_id_names_the_value(self):
        self.assertTrue(scorecard([]).id.startswith("sc-"))
        self.assertEqual(len(scorecard([]).id), 19)
        self.assertEqual(values.make_id("x", {"a": 1}, []), values.make_id("x", {"a": 1}, []))


if __name__ == "__main__":
    unittest.main()
