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


class ATryTheJudgesLeftForAPerson(unittest.TestCase):
    """Paid run 8, items 1 and 2: right, right, then judges that were not sure. One line read "steady
    right", the next "unstable, a failure to fix", and the run's last line counted the question right
    while it listed it as a failure. The series is the one reading, and every count asks it."""

    def test_it_is_a_try_and_not_a_right_one(self):
        self.assertEqual(cr.series_try("right", "pass"), "right")
        self.assertEqual(cr.series_try(None, "unsure"), cr.UNSURE_TRY)
        # No verdict at all, or a golden that does not count: no try.
        self.assertIsNone(cr.series_try(None, "none"))
        self.assertIsNone(cr.series_try(None, "not_counted"))
        self.assertIsNone(cr.series_try("", None))

    def test_beside_a_right_try_the_question_is_right_on_some_tries(self):
        tries = ["right", "right", cr.UNSURE_TRY]
        self.assertEqual(cr.series_reading(tries), "some_tries")
        self.assertTrue(cr.SERIES_READINGS["some_tries"]["failure"])
        self.assertTrue(cr.unstable_series(tries))
        self.assertFalse(cr.right_every_try(cr.series_reading(tries)))
        self.assertEqual(cr.series_reading(["right_other_route", cr.UNSURE_TRY]), "some_tries")

    def test_unstable_and_the_count_of_right_questions_are_one_reading(self):
        for tries in (["right", cr.UNSURE_TRY], ["right", "wrong"], ["right", None], ["right", "right"],
                      ["wrong", cr.UNSURE_TRY], ["wrong", "wrong"], [cr.UNSURE_TRY], ["right", "right_other_route"]):
            reading = cr.series_reading(tries)
            self.assertNotEqual(cr.unstable_series(tries), cr.right_every_try(reading) or reading in (
                "steady_wrong", None), tries)
        line = cr.series_line({"a": cr.series_reading(["right", "right", cr.UNSURE_TRY]),
                               "b": cr.series_reading(["right", "right"])})
        self.assertEqual(line, "1 of 2 right on every try (1 steady right); 1 right on some tries")

    def test_with_no_right_try_it_is_never_called_wrong_by_itself(self):
        self.assertEqual(cr.series_reading(["wrong", cr.UNSURE_TRY]), "steady_wrong")
        # Every try left for a person: nothing was right or wrong, so there is no reading.
        self.assertIsNone(cr.series_reading([cr.UNSURE_TRY, cr.UNSURE_TRY]))
        self.assertFalse(cr.unstable_series([cr.UNSURE_TRY, None]))
        # A run that broke is not a try, as before.
        self.assertEqual(cr.series_reading(["right", None]), "steady_right")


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
    """O6: a note on a kept edit, never a rule. A sibling counts only when it rests on what the edit changed."""
    ATTESTED = {"term": "customer", "source": "attested", "convention": "customer"}
    CASES = [
        # The edit's target: a count of customers, by the set's convention `customer`.
        {"qid": "count", "family": "count", "patterns": ["distinct-count", "convention"],
         "golden": {"definitions": [ATTESTED]}},
        # Shares a pattern and rests on the same convention: a sibling.
        {"qid": "by-region", "family": "region", "patterns": ["distinct-count"],
         "golden": {"definitions": [ATTESTED]}},
        # Shares a pattern, and its "customer" is the model's own count, which the edit did not add.
        {"qid": "per-customer", "family": "ratio", "patterns": ["distinct-count"],
         "golden": {"definitions": [{"term": "customer", "source": "model",
                                     "field": "measure:order_items:customer_count"}]}},
        # Shares a pattern, and its route on the final model reads the field the edit added.
        {"qid": "repeat", "family": "repeat", "patterns": ["distinct-count"], "golden": {"definitions": []}},
        # Rests on the same convention, in the target's own family: a variant of it, not a sibling.
        {"qid": "same-family", "family": "count", "patterns": ["distinct-count"],
         "golden": {"definitions": [ATTESTED]}},
        {"qid": "other", "family": "x", "patterns": ["revenue-sum"], "golden": {"definitions": [ATTESTED]}}]
    ROUTES = {"repeat": {"routes": [{"source": "order_items", "fields": ["delivered_customer_count", "status"]}]},
              "per-customer": {"routes": [{"source": "customers", "fields": ["delivered_customer_count"]}]}}

    def touched(self):
        return cr.edit_touched([("order_items", "delivered_customer_count")], ["count"], self.CASES, ["customer"])

    def test_only_the_convention_the_edit_attests_counts_not_every_one_its_targets_rest_on(self):
        # The FeederWatch run (paid run 9b): an edit about species, attested by the `species` convention.
        # Its target also rests on `season`, which 82 other questions rest on, and the note named all 82
        # as siblings. A question rests on the edit only by what the edit itself attests.
        both = [{"term": "species", "source": "attested", "convention": "species"},
                {"term": "season", "source": "attested", "convention": "season"}]
        season = [both[1]]
        cases = [{"qid": "target", "family": "t", "patterns": ["by-season"], "golden": {"definitions": both}},
                 {"qid": "species-sibling", "family": "s", "patterns": ["by-season"],
                  "golden": {"definitions": [both[0]]}},
                 *({"qid": f"season-{i:02d}", "family": f"f{i}", "patterns": ["by-season"],
                    "golden": {"definitions": season}} for i in range(82))]
        touched = cr.edit_touched([], ["target"], cases, ["species"])
        self.assertEqual(touched["conventions"], {"species"})
        self.assertEqual(cr.siblings_of(["target"], cases, touched), ["species-sibling"])
        # Before, with every convention of its targets counted: all 83.
        every = {"fields": set(), "conventions": {"species", "season"}}
        self.assertEqual(len(cr.siblings_of(["target"], cases, every)), 83)
        # An edit that attests no convention of the set (a person named in words, or nothing) changed none.
        self.assertEqual(cr.edit_touched([], ["target"], cases, [])["conventions"], set())
        self.assertEqual(cr.siblings_of(["target"], cases, cr.edit_touched([], ["target"], cases, [])), [])
        # A convention the edit attests and no target rests on is not what it changed for these questions.
        self.assertEqual(cr.edit_touched([], ["target"], cases, ["region"])["conventions"], set())

    def test_what_an_edit_changed(self):
        self.assertEqual(self.touched(), {"fields": {("order_items", "delivered_customer_count")},
                                          "conventions": {"customer"}})

    def test_a_question_rests_on_the_edit_by_a_field_it_added_or_a_convention_it_defines(self):
        by = {c["qid"]: c for c in self.CASES}
        t = self.touched()
        self.assertEqual(cr.rests_on_edit(by["by-region"], None, t), ["the definition customer"])
        self.assertEqual(cr.rests_on_edit(by["repeat"], self.ROUTES["repeat"], t),
                         ["the field delivered_customer_count"])
        # The same name on another source is another field; a model definition the edit did not add is not it.
        self.assertEqual(cr.rests_on_edit(by["per-customer"], self.ROUTES["per-customer"], t), [])
        added = {**by["per-customer"], "golden": {"definitions": [{
            "source": "model", "field": "measure:order_items:delivered_customer_count"}]}}
        self.assertEqual(cr.rests_on_edit(added, None, t), ["the field delivered_customer_count"])

    def test_a_sibling_shares_a_pattern_in_another_family_and_rests_on_the_edit(self):
        # With nothing said of the edit: the questions that share a pattern, in another family.
        self.assertEqual(cr.siblings_of(["count"], self.CASES), ["by-region", "per-customer", "repeat"])
        self.assertEqual(cr.siblings_of(["count"], self.CASES, self.touched(), self.ROUTES), ["by-region", "repeat"])

    def test_each_note(self):
        note = lambda readings, kind="define", targets=("count",): cr.overfit_note(  # noqa: E731
            kind, list(targets), self.CASES, readings, self.touched(), self.ROUTES)
        right = {"by-region": "steady_right", "repeat": "steady_other_route", "per-customer": "steady_right"}
        self.assertEqual(note(right), ("held", ["by-region", "repeat"]))
        self.assertEqual(note({**right, "repeat": "some_tries"}), ("overfit", ["repeat"]))
        # Not asked at the final check, or no sibling that rests on the edit: not checked. Paid run 6, item
        # 7: nine questions shared a pattern with the edit's targets, none used what it added, and the note
        # read "a sibling question was right".
        self.assertEqual(note({}), ("not_checked", []))
        self.assertEqual(note({"per-customer": "steady_right"}), ("not_checked", []))
        self.assertEqual(note(right, targets=("other",)), ("not_checked", []))
        self.assertEqual(cr.OVERFIT_WORDS["not_checked"], "not checked for overfit")
        # A describe, index or curate edit kept for what search gained gets no overfit check, and the note
        # says so. One whose kind was never stated is checked.
        for kind in ("describe", "index", "curate"):
            self.assertEqual(cr.overfit_note(kind, ["count"], self.CASES, right, self.touched(), self.ROUTES,
                                             kept_at="search"), ("no_check", []))
            # Paid run 7, part 8: the same kind of edit, aimed at a question's answer and kept at an answer
            # check (guide text written beside the question it had just failed), is checked like the others.
            self.assertEqual(note(right, kind=kind), ("held", ["by-region", "repeat"]))
            self.assertEqual(note({}, kind=kind), ("not_checked", []))
        why = cr.overfit_reason("not_checked", "describe", "answer", ["the definition summer"])
        self.assertEqual(why, "a describe edit aimed at a question's answer and kept at its answer check, which is "
                              "the easiest edit to fit to one question; no question asked at the final check rests "
                              "on what it changed (the definition summer)")
        self.assertEqual(cr.overfit_reason("not_checked", "define", "answer", []),
                         "no question asked at the final check rests on what it changed (no field it added and no "
                         "definition of the set)")
        self.assertIn("kept for what search gained", cr.overfit_reason("no_check", "describe", "search", []))
        self.assertEqual(cr.overfit_reason("held", "define", "answer", ["x"]), "")
        self.assertEqual(note(right, kind="structure")[0], "held")
        self.assertEqual(note(right, kind="")[0], "held")
        self.assertIn("no overfit check", cr.OVERFIT_WORDS["no_check"])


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
