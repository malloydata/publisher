"""Decide's three outcomes, with their reasons."""
import dataclasses
import unittest

import boxes  # noqa: F401
from boxes import compare, decide
from boxes.fixtures import scorecard


def comparison(base_items, cand_items, base_ladder=None, cand_ladder=None):
    return compare.compare(scorecard(base_items, totals={"ladder": base_ladder}),
                           scorecard(cand_items, totals={"ladder": cand_ladder}, measurement_id="ms-2"))


def decided(base, cand, aims, hidden=(), **totals):
    return decide.decide(comparison(base, cand, **totals), decide.SEARCH_RULE, aims, "cd-1", hidden=hidden)


class TheSearchRule(unittest.TestCase):
    """Version 4, the owner's ruling of 2026-12-15 ("if it helps, keep it"): an edit is kept at the search
    check when any question moved up the ladder (never, a listing, a later search, the first search) and no
    question moved down, whether or not the questions it aimed at moved."""

    def test_kept_when_an_aimed_question_moved_up_and_none_moved_down(self):
        d = decided([("a", "listing", 1 / 3), ("b", "first_search", 1.0)],
                    [("a", "first_search", 1.0), ("b", "first_search", 1.0)], ["a"])
        self.assertEqual((d.result, d.lost, d.rule["version"]), ("kept", [], 4))
        self.assertEqual(d.reason, "kept: every item judged on both sides or neither; 1 question(s) moved up the "
                                   "ladder: a (1 of the 1 it aimed at); no question moved down the ladder")
        self.assertEqual(decide.reason_code(d), "search_rule_held")

    def test_kept_on_questions_it_did_not_aim_at_and_the_decision_says_so(self):
        # The storefront case: a change aimed at one question moved four others up and moved none down.
        # Under version 3 it was dropped. It helped, so it is kept, and the decision says what it was kept on.
        d = decided([("a", "never", 0.0), ("b", "listing", 1 / 3), ("c", "listing", 1 / 3)],
                    [("a", "never", 0.0), ("b", "first_search", 1.0), ("c", "later_search", 2 / 3)], ["a"])
        self.assertEqual((d.result, d.lost), ("kept", []))
        self.assertEqual(d.reason, "kept: every item judged on both sides or neither; moved up on questions it did "
                                   "not aim at: b, c; its aimed questions did not move; no question moved down the "
                                   "ladder")

    def test_still_dropped_when_it_helped_some_and_moved_one_down(self):
        d = decided([("a", "never", 0.0), ("b", "listing", 1 / 3), ("c", "first_search", 1.0)],
                    [("a", "never", 0.0), ("b", "first_search", 1.0), ("c", "listing", 1 / 3)], ["a"])
        self.assertEqual((d.result, d.lost), ("dropped", ["c"]))
        self.assertEqual(decide.reason_code(d), "no_question_moved_down")

    def test_a_held_out_question_that_moved_is_counted_and_never_named(self):
        base = [("a", "never", 0.0), ("h1", "listing", 1 / 3), ("h2", "first_search", 1.0), ("w", "listing", 1 / 3)]
        up = decided(base, [("a", "never", 0.0), ("h1", "first_search", 1.0), ("h2", "first_search", 1.0), ("w", "first_search", 1.0)],
                     ["a"], hidden={"h1", "h2"})
        self.assertEqual(up.result, "kept")
        self.assertIn("moved up on questions it did not aim at: w and 1 held out;", up.reason)
        self.assertNotIn("h1", up.reason)
        down = decided(base, [("a", "first_search", 1.0), ("h1", "listing", 1 / 3), ("h2", "never", 0.0), ("w", "listing", 1 / 3)],
                       ["a"], hidden={"h1", "h2"})
        self.assertEqual((down.result, down.lost), ("dropped", ["h2"]))
        self.assertEqual(down.reason, "dropped: 1 question(s) moved down the ladder: 1 held out; items lost (1): 1 held out")

    def test_each_step_up_the_ladder_is_an_improvement(self):
        ladder = ["never", "listing", "later_search", "first_search"]
        for was, now in zip(ladder, ladder[1:]):
            with self.subTest(was=was, now=now):
                self.assertEqual(decided([("a", was, 0.0)], [("a", now, 1.0)], ["a"]).result, "kept")
                d = decided([("a", now, 1.0), ("b", "never", 0.0)], [("a", was, 0.0), ("b", "first_search", 1.0)], ["b"])
                self.assertEqual((d.result, d.lost), ("dropped", ["a"]))

    def test_dropped_when_a_question_it_did_not_aim_at_moved_down_and_names_it(self):
        d = decided([("a", "never", 0.0), ("b", "first_search", 1.0)],
                    [("a", "first_search", 1.0), ("b", "listing", 1 / 3)], ["a"])
        self.assertEqual((d.result, d.lost), ("dropped", ["b"]))
        self.assertEqual(d.reason, "dropped: 1 question(s) moved down the ladder: b (first_search -> listing); "
                                   "items lost (1): b")

    def test_a_question_on_the_same_lowest_rung_moves_by_the_mean_of_its_tries(self):
        # Two stored tries. Its worse try stayed a listing; its other try went from a listing to the first
        # search: the question moved up. The reverse is a move down.
        up = decided([("a", "listing", 1 / 3)], [("a", "listing", 2 / 3)], ["a"])
        self.assertEqual(up.result, "kept")
        down = decided([("a", "listing", 2 / 3), ("b", "never", 0.0)], [("a", "listing", 1 / 3), ("b", "listing", 1 / 3)], ["b"])
        self.assertEqual((down.result, down.lost), ("dropped", ["a"]))

    def test_dropped_when_no_question_moved_up(self):
        items = [("a", "never", 0.0), ("b", "first_search", 1.0)]
        d = decided(items, items, ["a"])
        self.assertEqual((d.result, d.reason), ("dropped", "dropped: no question moved up the ladder"))
        self.assertEqual(decide.reason_code(d), "a_question_moved_up")

    def test_an_aimed_question_that_stays_does_not_block_a_real_gain(self):
        d = decided([("spend", "never", 0.0), ("net", "never", 0.0)], [("spend", "later_search", 2 / 3), ("net", "never", 0.0)],
                    ["spend", "net"])
        self.assertEqual(d.result, "kept")

    def test_with_no_question_named_the_same_rule_holds(self):
        items = [("a", "listing", 1 / 3)]
        d = decided(items, [("a", "first_search", 1.0)], [])
        self.assertEqual((d.result, d.reason), ("kept", "kept: every item judged on both sides or neither; 1 question(s) "
                                                        "moved up the ladder: a; no question moved down the ladder"))
        d = decided(items, items, [])
        self.assertEqual((d.result, d.reason), ("dropped", "dropped: no question moved up the ladder"))

    def test_an_item_judged_on_one_side_only_is_undecided_whatever_else_failed(self):
        d = decided([("a", "undecided", None), ("b", "first_search", 1.0)],
                    [("a", "first_search", 1.0), ("b", "never", 0.0)], ["a"])
        self.assertEqual(d.result, "undecided")
        self.assertEqual(d.reason, "undecided: 1 item(s) judged on one side only: a; measure that side again")


class RoutesRewritten(unittest.TestCase):
    """A question has no route only when Golden's routes for that side's model version name something
    it lacks. So a move into or out of `no_route` means the routes were written again for the edit."""

    def test_the_model_gained_a_definition_and_the_first_search_finds_it_is_a_gain(self):
        d = decided([("a", "no_route", None), ("b", "first_search", 1.0)],
                    [("a", "first_search", 1.0), ("b", "first_search", 1.0)], ["a"])
        self.assertEqual(d.result, "kept")

    def test_the_model_gained_a_definition_search_does_not_return_yet_is_not_worse(self):
        d = decided([("a", "no_route", None)], [("a", "never", 0.0)], ["a"])
        self.assertEqual((d.result, d.lost), ("dropped", []))
        self.assertEqual(d.reason, "dropped: no question moved up the ladder; not found before or with it, and what "
                                   "there is to find changed with the model: a (no_route -> never)")

    def test_the_model_lost_a_definition_of_a_question_that_never_got_its_field_is_no_improvement(self):
        d = decided([("a", "never", 0.0), ("b", "first_search", 1.0)],
                    [("a", "no_route", None), ("b", "first_search", 1.0)], ["a"])
        self.assertEqual(d.result, "dropped")
        self.assertIn("what there is to find changed with the model: a (never -> no_route)", d.reason)

    def test_the_model_lost_a_definition_of_a_question_search_served_is_a_loss(self):
        for was in ("first_search", "later_search", "listing"):
            with self.subTest(was=was):
                d = decided([("a", was, 1.0), ("b", "never", 0.0)], [("a", "no_route", None), ("b", "first_search", 1.0)], ["b"])
                self.assertEqual((d.result, d.lost), ("dropped", ["a"]))


if __name__ == "__main__":
    unittest.main()


class NoComparison(unittest.TestCase):
    """A candidate with no Comparison to read is undecided, never kept, and says what is missing."""

    def test_the_latency_rule_reads_what_it_can_from_the_candidate_s_own_totals(self):
        rule = decide.replay_rule(0.2, 5.0)
        for totals, code in (({"status": "aborted"}, "aborted"), ({"simulated": True}, "simulated"),
                             ({"answered": {"a": "live"}}, "none_from_storage"),
                             ({"answered": {"a": "table"}}, "compare_unreadable"), (None, "compare_unreadable")):
            d = decide.without_comparison(rule, totals, ["a"], "cd-1", "its baseline replay is not here")
            self.assertEqual((d.result, decide.reason_code(d), d.comparison_id), ("undecided", code, ""), code)
            self.assertEqual(d.parents(), ["cd-1"])
        self.assertIn("its baseline replay is not here", d.reason)

    def test_every_other_rule_is_unread(self):
        d = decide.without_comparison(decide.SEARCH_RULE, None, ["q"], "cd-1", "the pair was refused")
        self.assertEqual((d.result, [x["held"] for x in d.conditions]),
                         ("undecided", [None] * len(decide.SEARCH_RULE["conditions"])))
        self.assertEqual(decide.reason_code(d), "every_item_judged")


class Stated(unittest.TestCase):
    """A candidate dropped or left undecided with no rule applied is a Decision too, and never a kept one."""

    def test_a_drop_by_hand_and_an_undecided_one_carry_their_reason_code(self):
        d = decide.stated("dropped", "trade", "it only traded which questions pass", "cd-1", "answer", ["q1"])
        self.assertEqual((d.result, decide.reason_code(d), d.comparison_id, d.aims), ("dropped", "trade", "", ["q1"]))
        self.assertEqual((d.rule["name"], [x["held"] for x in d.conditions]), (decide.STATED_RULE_NAME, [False]))
        u = decide.stated("undecided", "reruns_not_served", "nobody could serve each model", "cd-1", "answer")
        self.assertEqual((u.result, decide.reason_code(u), [x["held"] for x in u.conditions]),
                         ("undecided", "reruns_not_served", [None]))

    def test_nothing_is_kept_without_a_rule(self):
        with self.assertRaises(ValueError) as e:
            decide.stated("kept", "other", "because", "cd-1", "answer")
        self.assertIn("kept only by a keep rule", str(e.exception))


class Moves(unittest.TestCase):
    def test_each_item_timed_on_both_sides_gets_the_rules_word_and_the_rest_none(self):
        def card(ms, mid):
            sc = scorecard([(q, "first_search", None) for q in ms], measurement_id=mid)
            return dataclasses.replace(sc, items=[{**i, "median_ms": ms[i["qid"]]} for i in sc.items])
        base = card({"a": 100, "b": 100, "c": 100, "d": None, "e": 5}, "ms-1")
        cand = card({"a": 125, "b": 119, "c": 79, "d": 50, "e": 14}, "ms-2")
        c = decide.with_moves(compare.compare(base, cand), base, cand, 0.2, 10)
        self.assertEqual({i["qid"]: i.get("move") for i in c.items},
                         {"a": "slower", "b": "within", "c": "faster", "d": None, "e": "within"})

    def test_a_query_left_out_of_the_time_comparison_gets_no_move(self):
        # FeederWatch latency run 3: heavy-state-profile's rows differ from call to call, so the confirm left it
        # out of its comparison, and its item still read "within".
        def card(rows, mid):
            sc = scorecard([(q, s, None) for q, s, _ in rows], measurement_id=mid, instrument="replay",
                           statuses=["same", "unstable", "data_moved", "unverifiable", "changed", "failed",
                                     "missing", "undecided"])
            ms = {q: m for q, _, m in rows}
            return dataclasses.replace(sc, items=[{**i, "median_ms": ms[i["qid"]]} for i in sc.items])
        base = card([("same", "same", 100), ("unstable", "same", 100), ("moved", "same", 100),
                     ("unchecked", "same", 100), ("changed", "same", 100)], "ms-1")
        cand = card([("same", "same", 101), ("unstable", "unstable", 101), ("moved", "data_moved", 101),
                     ("unchecked", "unverifiable", 101), ("changed", "changed", 300)], "ms-2")
        c = decide.with_moves(compare.compare(base, cand), base, cand, 0.2, 10)
        self.assertEqual({i["qid"]: (i["candidate_status"], i.get("move")) for i in c.items},
                         {"same": ("same", "within"), "unstable": ("unstable", None), "moved": ("data_moved", None),
                          "unchecked": ("unverifiable", None), "changed": ("changed", "slower")})
