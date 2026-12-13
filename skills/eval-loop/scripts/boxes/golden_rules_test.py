"""Golden's rules: the statuses, what can be scored, one number comparison and
one row comparison. And no second copy of any of them where one was."""
import pathlib
import unittest

import boxes  # noqa: F401
from boxes import golden_rules as k

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


class Statuses(unittest.TestCase):
    def test_one_list_with_a_meaning_for_each(self):
        self.assertEqual(k.STATUSES, ("provisional", "verified", "repaired", "needs_review", "invalid",
                                      "ambiguous", "verified_wrong"))
        # The judge's doubts are not statuses: a golden is never stored `suspect`.
        self.assertEqual({"suspect", "verified_benign"} & set(k.STATUSES), set())

    def test_only_verified_and_repaired_are_scored_and_no_status_reads_as_provisional(self):
        self.assertEqual([s for s in k.STATUSES if k.scorable(s)], ["verified", "repaired"])
        self.assertFalse(k.scorable(None))
        self.assertFalse(k.scorable(""))

    def test_the_unscorable_message_names_the_status_and_the_fix(self):
        self.assertIsNone(k.unscorable_message("q1", "verified"))
        self.assertEqual(k.unscorable_message("q1", None),
                         "q1: its golden has no status (read as 'provisional'), so it is not scored. Fix: "
                         "python3 skills/eval-answer/scripts/verify_goldens.py --set <set> --promote")
        self.assertEqual(k.unscorable_message("q1", "needs_review"),
                         "q1: its golden has 'needs_review', so it is not scored. Fix: R review --accept q1 (or "
                         "--reject), in the review-set workflow")


class Numbers(unittest.TestCase):
    def test_a_half_percent_key_does_not_match_one_point_six(self):
        self.assertFalse(k.close_enough(0.005, 0.016))

    def test_half_the_last_stated_place(self):
        self.assertEqual([k.stated_places(v) for v in (75.7, "75.70", 91, 75.0, "1,234", True)],
                         [1, 2, None, None, None, None])
        self.assertTrue(k.close_enough(75.7, 75.74))
        self.assertFalse(k.close_enough(75.7, 75.76))

    def test_two_query_results_compare_on_the_relative_part_alone(self):
        self.assertFalse(k.close_enough(12.5, 12.54, written=False))
        self.assertTrue(k.close_enough(12.5, 12.500001, written=False))


class Rows(unittest.TestCase):
    def test_values_are_never_sorted_inside_a_row(self):
        self.assertFalse(k.rows_agree([{"a": 1, "b": 2}], [{"a": 2, "b": 1}]))

    def test_columns_pair_by_name_and_rows_in_any_order(self):
        self.assertTrue(k.rows_agree([{"s": "x", "n": 1}, {"s": "y", "n": 2}],
                                     [{"s": "y", "n": 2.0, "id": 9}, {"s": "x", "n": 1, "id": 8}]))

    def test_a_required_column_must_be_named_on_both_sides(self):
        self.assertIn("value column(s) n", k.rows_disagreement([{"n": 1}], [{"count": 1}], ["n"]))
        self.assertTrue(k.rows_agree([{"n": 1}], [{"count": 1}]))   # no name shared: by position

    def test_a_different_row_count_or_width_does_not_agree(self):
        self.assertEqual(k.rows_disagreement([{"a": 1}], [{"a": 1}, {"a": 2}]), "1 rows against 2")
        self.assertFalse(k.rows_agree([{"a": 1}], [{"b": 1, "c": 2}]))


class NoSecondCopy(unittest.TestCase):
    """Each rule had a copy here before it had one home."""

    def test_the_old_copies_are_gone(self):
        gone = {
            "record.py": ["def rows_agree(", "MAX_REPAIRS = 2", "AUTO_REPAIR_WHY"],
            "set_store.py": ['GOLDEN_STATUSES = ("verified"'],
            "../../eval-answer/scripts/verify_goldens.py": ["def close_enough(", "def as_number(",
                                                            "def value_columns(", "0.011"],
            "../../eval-import/scripts/import_cases.py": ['STATUSES = ("verified"'],
        }
        for f, names in gone.items():
            text = (SCRIPTS / f).read_text()
            for n in names:
                self.assertNotIn(n, text, f"{f} keeps its own {n}")

    def test_the_judge_is_told_keys_tolerance(self):
        # The judge's rule 5 has to state the number in words; it states Golden's.
        rule5 = (SCRIPTS.parent.parent / "eval-judge" / "SKILL.md").read_text().split("5. **Tolerances.**")[1]
        rule5 = " ".join(rule5.split("6. **")[0].split())
        self.assertIn(f"relative {k.REL_TOLERANCE:.0e}".replace("e-0", "e-"), rule5)
        self.assertIn("half of the last decimal place", rule5)
        self.assertIn("no absolute floor", rule5)


class UnclearPolicy(unittest.TestCase):
    """A set states its policy for an unclear question; a question may override it."""

    def test_a_set_with_none_gets_the_default_and_a_note(self):
        self.assertEqual(k.unclear_policy(None), ("answer_and_state", k.DEFAULT_POLICY_NOTE))

    def test_the_question_wins_over_the_set(self):
        self.assertEqual(k.unclear_policy("ask", "every_reading"), ("every_reading", None))
        self.assertEqual(k.unclear_policy("ask"), ("ask", None))

    def test_an_unknown_policy_falls_back_and_says_so(self):
        policy, note = k.unclear_policy("guess")
        self.assertEqual(policy, "answer_and_state")
        self.assertIn("'guess'", note)


class SignOff(unittest.TestCase):
    def test_a_person_signs_anything(self):
        self.assertTrue(k.may_sign(None, "attest_value"))
        self.assertTrue(k.may_sign("person", "signer"))

    def test_the_review_agent_signs_a_repair_and_never_an_attestation(self):
        self.assertTrue(k.may_sign("review_agent", "repair"))
        for act in k.REVIEW_AGENT_MAY_NOT:
            self.assertFalse(k.may_sign("review_agent", act), act)
        self.assertFalse(k.may_sign("someone", "repair"))


if __name__ == "__main__":
    unittest.main()
