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


class SeriesLine(unittest.TestCase):
    """"All right" means right on every try of the newest check, counted by series reading (CO1)."""

    def test_the_line_counts_whole_questions_never_a_half(self):
        r = {"a": "steady_right", "b": "steady_other_route", "c": "some_tries", "d": "steady_wrong", "e": None}
        self.assertEqual(cr.series_line(r), "2 of 5 right on every try (1 steady right, 1 steady right by another "
                                            "route); 1 right on some tries; 1 steady wrong; 1 with no verdict")
        self.assertEqual(cr.series_line({"a": "steady_right"}), "1 of 1 right on every try (1 steady right)")

    def test_right_every_try(self):
        self.assertEqual([cr.right_every_try(r) for r in (*cr.SERIES_READINGS, None)],
                         [True, True, True, False, False, False])


class Overfit(unittest.TestCase):
    """O6: a note on a kept define or structure edit, never a rule."""
    CASES = [{"qid": "gross", "family": "spend", "patterns": ["top-n", "spend"]},
             {"qid": "net", "family": "net-spend", "patterns": ["spend"]},
             {"qid": "same-family", "family": "spend", "patterns": ["spend"]},
             {"qid": "other", "family": "x", "patterns": ["count"]}]

    def test_a_sibling_shares_a_pattern_in_another_family(self):
        self.assertEqual(cr.siblings_of(["gross"], self.CASES), ["net"])

    def test_each_note(self):
        self.assertEqual(cr.overfit_note(["gross"], self.CASES, {"net": "steady_right"}), ("held", ["net"]))
        self.assertEqual(cr.overfit_note(["gross"], self.CASES, {"net": "some_tries"}), ("overfit", ["net"]))
        # Not asked at the final check, or no sibling at all: not checked.
        self.assertEqual(cr.overfit_note(["gross"], self.CASES, {}), ("not_checked", []))
        self.assertEqual(cr.overfit_note(["other"], self.CASES, {"net": "steady_right"}), ("not_checked", []))
        self.assertEqual(cr.OVERFIT_WORDS["not_checked"], "not checked for overfit")


class ChangedSinceTheFirstPin(unittest.TestCase):
    def test_either_way_and_only_a_question_pinned_then(self):
        got = cr.changed_since_first_pin({"a": "s1", "b": "s2", "c": "s3"}, {"a": "s1", "b": "s9", "d": "s4"})
        self.assertEqual(list(got), ["b"])
        self.assertTrue(got["b"].startswith(cr.AWAITING_SIGNOFF))

    def test_the_pool_sets_it_aside(self):
        import dataclasses
        from boxes import compare, fixtures
        base = fixtures.scorecard([("q1", "pass", 1.0), ("q2", "fail", 0.0)], instrument="answer",
                                  statuses=["pass", "unsure", "fail"], items_version="iv")
        base = dataclasses.replace(base, items=[{**v, "golden_sha": "new"} for v in base.items])
        cand = dataclasses.replace(base, measurement_id="ms-2", subject_id="sb-2",
                                   items=[{**v, "status": "pass", "score": 1.0} for v in base.items])
        c = compare.pool([base], [cand], {"q1": "new", "q2": "old"})
        self.assertEqual({i["qid"]: i["moved"] for i in c.items}, {"q1": "same", "q2": "set_aside"})


if __name__ == "__main__":
    unittest.main()
