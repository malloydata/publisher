"""Decide's three outcomes, with their reasons."""
import dataclasses
import unittest

import boxes  # noqa: F401
from boxes import compare, decide
from boxes.fixtures import scorecard


def comparison(base_items, cand_items):
    return compare.compare(scorecard(base_items), scorecard(cand_items, measurement_id="ms-2"))


def decided(base, cand, aims, hidden=()):
    return decide.decide(comparison(base, cand), decide.SEARCH_RULE, aims, "cd-1", hidden=hidden)


class AnEditThatChangesOnlyDescriptions(unittest.TestCase):
    """Version 5. A replay of searches already sent cannot show what a better description does to an answer, so such
    an edit is dropped here only when a question's fields are no longer found at all. Otherwise answers decide."""
    FOUND = [("a", "never", 0.0), ("b", "first_search", 1.0), ("c", "first_search", 1.0)]

    def both(self, cand, base=None, hidden=()):
        """(the decision on an edit that changes only descriptions, the one on any other edit)."""
        c = comparison(base or self.FOUND, cand)
        return [decide.decide(c, decide.search_rule(only), ["a"], "cd-1", hidden=hidden) for only in (True, False)]

    def test_found_later_but_still_found_waits_for_answers(self):
        # The real case: no question got better, and one it did not aim at went from the first search to a listing.
        d, other = self.both([("a", "never", 0.0), ("b", "first_search", 1.0), ("c", "listing", 1 / 3)])
        self.assertEqual((d.result, decide.reason_code(d), d.lost), ("undecided", "answers_decide", ["c"]))
        self.assertIn("c (first_search -> listing)", d.reason)
        self.assertEqual((other.result, decide.reason_code(other)), ("dropped", "a_question_got_better"))

    def test_no_gain_waits_for_answers_and_is_never_kept_for_it(self):
        d, other = self.both(self.FOUND)
        self.assertEqual((d.result, decide.reason_code(d)), ("undecided", "answers_decide"))
        self.assertEqual(other.result, "dropped")

    def test_a_gain_with_a_later_find_waits_too(self):
        d, other = self.both([("a", "first_search", 1.0), ("b", "first_search", 1.0), ("c", "later_search", 2 / 3)])
        self.assertEqual((d.result, decide.reason_code(d)), ("undecided", "answers_decide"))
        self.assertEqual((other.result, decide.reason_code(other)), ("dropped", "no_question_got_worse"))

    def test_fields_no_longer_found_at_all_still_drop_it(self):
        for a in ("never", "first_search"):
            d, _ = self.both([("a", a, 0.0), ("b", "listing", 1 / 3), ("c", "never", 0.0)])
            self.assertEqual((d.result, decide.reason_code(d)), ("dropped", "no_question_got_worse"))
            self.assertIn("c (first_search -> never)", d.reason)

    def test_a_question_not_judged_on_both_sides_is_measured_again_not_held(self):
        c = comparison(self.FOUND, self.FOUND)
        c = dataclasses.replace(c, items=[{**i, "moved": "undecided"} if i["qid"] == "b" else i for i in c.items])
        d = decide.decide(c, decide.search_rule(True), ["a"], "cd-1")
        self.assertEqual((d.result, decide.reason_code(d)), ("undecided", "every_item_judged"))

    def test_a_gain_with_nothing_worse_is_kept_and_a_held_out_question_is_only_counted(self):
        d, _ = self.both([("a", "first_search", 1.0), *self.FOUND[1:]])
        self.assertEqual((d.result, d.rule["version"]), ("kept", 5))
        d, _ = self.both([("a", "never", 0.0), ("b", "first_search", 1.0), ("c", "listing", 1 / 3)], hidden={"c"})
        self.assertNotIn("c (", d.reason)
        self.assertIn("1 held out", d.reason)


class TheSearchRule(unittest.TestCase):
    """Since version 4, the owner's ruling of 2026-12-15 ("if it helps, keep it"): an edit is kept at the search
    check when a question's search outcome got better and no question's got worse, whether or not the
    questions it aimed at changed. From best to worst: the first search, a later search, a listing, never."""

    def test_kept_when_an_aimed_question_got_better_and_none_got_worse(self):
        d = decided([("a", "listing", 1 / 3), ("b", "first_search", 1.0)],
                    [("a", "first_search", 1.0), ("b", "first_search", 1.0)], ["a"])
        self.assertEqual((d.result, d.lost, d.rule["version"]), ("kept", [], 5))
        self.assertEqual(d.reason, "kept: every item judged on both sides or neither; 1 question(s) got a better "
                                   "search outcome: a (1 of the 1 it aimed at); no question's search outcome got worse")
        self.assertEqual(decide.reason_code(d), "search_rule_held")

    def test_kept_on_questions_it_did_not_aim_at_and_the_decision_says_so(self):
        # The storefront case: a change aimed at one question made four others better and none worse.
        # Under version 3 it was dropped. It helped, so it is kept, and the decision says what it was kept on.
        d = decided([("a", "never", 0.0), ("b", "listing", 1 / 3), ("c", "listing", 1 / 3)],
                    [("a", "never", 0.0), ("b", "first_search", 1.0), ("c", "later_search", 2 / 3)], ["a"])
        self.assertEqual((d.result, d.lost), ("kept", []))
        self.assertEqual(d.reason, "kept: every item judged on both sides or neither; search outcome got better on "
                                   "questions it did not aim at: b, c; its aimed questions stayed the same; no "
                                   "question's search outcome got worse")

    def test_an_aimed_question_the_check_does_not_hold_is_said(self):
        # The rule keeps on any question that got better, aimed at or not, so an aim outside the check does
        # not decide it. The decision still says the check held nothing of that question.
        d = decided([("a", "listing", 1 / 3)], [("a", "first_search", 1.0)], ["a", "z"])
        self.assertEqual(d.result, "kept")
        self.assertIn("1 question(s) got a better search outcome: a (1 of the 2 it aimed at); aimed at and not in "
                      "the check, so nothing is known of it: z", d.reason)

    def test_still_dropped_when_it_helped_some_and_made_one_worse(self):
        d = decided([("a", "never", 0.0), ("b", "listing", 1 / 3), ("c", "first_search", 1.0)],
                    [("a", "never", 0.0), ("b", "first_search", 1.0), ("c", "listing", 1 / 3)], ["a"])
        self.assertEqual((d.result, d.lost), ("dropped", ["c"]))
        self.assertEqual(decide.reason_code(d), "no_question_got_worse")

    def test_a_held_out_question_that_changed_is_counted_and_never_named(self):
        base = [("a", "never", 0.0), ("h1", "listing", 1 / 3), ("h2", "first_search", 1.0), ("w", "listing", 1 / 3)]
        up = decided(base, [("a", "never", 0.0), ("h1", "first_search", 1.0), ("h2", "first_search", 1.0), ("w", "first_search", 1.0)],
                     ["a"], hidden={"h1", "h2"})
        self.assertEqual(up.result, "kept")
        self.assertIn("search outcome got better on questions it did not aim at: w and 1 held out;", up.reason)
        self.assertNotIn("h1", up.reason)
        down = decided(base, [("a", "first_search", 1.0), ("h1", "listing", 1 / 3), ("h2", "never", 0.0), ("w", "listing", 1 / 3)],
                       ["a"], hidden={"h1", "h2"})
        self.assertEqual((down.result, down.lost), ("dropped", ["h2"]))
        self.assertEqual(down.reason, "dropped: 1 question(s) got a worse search outcome: 1 held out; items lost (1): 1 held out")

    def test_every_condition_that_lists_items_counts_a_held_out_one(self):
        c = comparison([("w", "found", 1.0), ("h1", "found", 1.0)], [("w", "lost", 0.0), ("h1", "lost", 0.0)])
        one_side = dataclasses.replace(c, items=[{**i, "moved": "undecided"} for i in c.items])
        for cond, got in (({"check": "no_move", "from": ["found"], "to": ["lost"]}, c),
                          ({"check": "no_status", "statuses": ["lost"]}, c), ({"check": "all_judged"}, one_side)):
            with self.subTest(cond["check"]):
                said = decide.evaluate(cond, got, [], None, {"h1"})[1]
                self.assertIn("w and 1 held out", said)
                self.assertNotIn("h1", said)

    def test_each_better_search_outcome_is_an_improvement(self):
        worst_first = ["never", "listing", "later_search", "first_search"]
        for was, now in zip(worst_first, worst_first[1:]):
            with self.subTest(was=was, now=now):
                self.assertEqual(decided([("a", was, 0.0)], [("a", now, 1.0)], ["a"]).result, "kept")
                d = decided([("a", now, 1.0), ("b", "never", 0.0)], [("a", was, 0.0), ("b", "first_search", 1.0)], ["b"])
                self.assertEqual((d.result, d.lost), ("dropped", ["a"]))

    def test_dropped_when_a_question_it_did_not_aim_at_got_worse_and_names_it(self):
        d = decided([("a", "never", 0.0), ("b", "first_search", 1.0)],
                    [("a", "first_search", 1.0), ("b", "listing", 1 / 3)], ["a"])
        self.assertEqual((d.result, d.lost), ("dropped", ["b"]))
        self.assertEqual(d.reason, "dropped: 1 question(s) got a worse search outcome: b (first_search -> listing); "
                                   "items lost (1): b")

    def test_a_question_with_the_same_worst_search_outcome_changes_by_the_mean_of_its_tries(self):
        # Two stored tries. Its worse try stayed a listing; its other try went from a listing to the first
        # search: the question got better. The reverse is worse.
        up = decided([("a", "listing", 1 / 3)], [("a", "listing", 2 / 3)], ["a"])
        self.assertEqual(up.result, "kept")
        down = decided([("a", "listing", 2 / 3), ("b", "never", 0.0)], [("a", "listing", 1 / 3), ("b", "listing", 1 / 3)], ["b"])
        self.assertEqual((down.result, down.lost), ("dropped", ["a"]))

    def test_dropped_when_no_question_got_better(self):
        items = [("a", "never", 0.0), ("b", "first_search", 1.0)]
        d = decided(items, items, ["a"])
        self.assertEqual((d.result, d.reason), ("dropped", "dropped: no question's search outcome got better"))
        self.assertEqual(decide.reason_code(d), "a_question_got_better")

    def test_an_aimed_question_that_stays_does_not_block_a_real_gain(self):
        d = decided([("spend", "never", 0.0), ("net", "never", 0.0)], [("spend", "later_search", 2 / 3), ("net", "never", 0.0)],
                    ["spend", "net"])
        self.assertEqual(d.result, "kept")

    def test_a_status_the_instrument_does_not_know_is_refused_never_read_as_no_change(self):
        """A question that got worse, under a status from another version, was "the same", so the edit was kept."""
        rule = {**decide.SEARCH_RULE, "conditions": [{"name": "aimed", "check": "aimed_scores"}]}
        c = comparison([("a", "listing", 1 / 3), ("b", "first_search", 1.0)],
                       [("a", "first_search", 1.0), ("b", "never", 0.0)])
        for side in ("base_status", "candidate_status"):
            with self.subTest(side):
                odd = dataclasses.replace(c, items=[c.items[0], {**c.items[1], side: "found_somehow"}])
                with self.assertRaisesRegex(ValueError, f"Refused: b has {side} 'found_somehow'.*\\nFix: "):
                    decide.decide(odd, rule, ["a", "b"], "cd-1")

    def test_with_no_question_named_the_same_rule_holds(self):
        items = [("a", "listing", 1 / 3)]
        d = decided(items, [("a", "first_search", 1.0)], [])
        self.assertEqual((d.result, d.reason), ("kept", "kept: every item judged on both sides or neither; 1 question(s) "
                                                        "got a better search outcome: a; no question's search outcome got worse"))
        d = decided(items, items, [])
        self.assertEqual((d.result, d.reason), ("dropped", "dropped: no question's search outcome got better"))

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
        self.assertEqual(d.reason, "dropped: no question's search outcome got better; not found before or with it, and what "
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
