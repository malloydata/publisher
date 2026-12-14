"""Decide's three outcomes, with their reasons."""
import dataclasses
import unittest

import boxes  # noqa: F401
from boxes import compare, decide
from boxes.fixtures import scorecard


def comparison(base_items, cand_items, base_recall, cand_recall):
    return compare.compare(scorecard(base_items, totals={"recall_exact": base_recall}),
                           scorecard(cand_items, totals={"recall_exact": cand_recall}, measurement_id="ms-2"))


class Outcomes(unittest.TestCase):
    def test_kept_when_the_aimed_item_improved_nothing_found_was_lost_and_recall_held(self):
        c = comparison([("a", "miss", 0.5), ("b", "ready", 1.0)], [("a", "shaky", 1.0), ("b", "ready", 1.0)],
                       0.75, 1.0)
        d = decide.decide(c, decide.SEARCH_RULE, ["a"], "cd-1")
        self.assertEqual(d.result, "kept")
        self.assertEqual(d.reason, "kept: every item judged on both sides or neither; no aimed item got "
                                   "worse, and 1 of 1 improved: a; no item search found before is not found with it; "
                                   "recall exact held (0.750 -> 1.000)")
        self.assertEqual(d.lost, [])

    def test_dropped_names_each_failed_condition_and_every_item_lost(self):
        c = comparison([("a", "miss", 0.5), ("b", "shaky", 1.0), ("c", "ready", 1.0)],
                       [("a", "shaky", 1.0), ("b", "miss", 0.5), ("c", "shaky", 1.0)], 0.833, 0.833)
        d = decide.decide(c, decide.SEARCH_RULE, [], "cd-1")
        self.assertEqual(d.result, "dropped")
        self.assertEqual(d.reason, "dropped: no aimed items, so recall exact did not rise (0.833 -> 0.833); "
                                   "1 item(s) search found before not found with it: missed, a field it needs did not "
                                   "come back: b; items lost (1): b")
        # Lost is a question search found before and misses now: ready to shaky is still found.
        self.assertEqual(d.lost, ["b"])

    def test_undecided_says_what_is_missing(self):
        c = comparison([("a", "miss", 0.0)], [("a", "ready", 1.0)], 0.0, None)
        d = decide.decide(c, decide.SEARCH_RULE, ["a"], "cd-1")
        self.assertEqual(d.result, "undecided")
        self.assertEqual(d.reason, "undecided: recall exact is missing on the candidate")

    def test_an_item_judged_on_one_side_only_is_undecided_whatever_else_failed(self):
        c = comparison([("a", "undecided", None), ("b", "ready", 1.0)], [("a", "ready", 1.0), ("b", "miss", 0.0)],
                       1.0, 0.0)
        d = decide.decide(c, decide.SEARCH_RULE, [], "cd-1")
        self.assertEqual(d.result, "undecided")
        self.assertEqual(d.reason, "undecided: 1 item(s) judged on one side only: a; measure that side again")


class AimedScores(unittest.TestCase):
    """The search keep rule: no aimed item got worse, and at least one improved."""

    def test_kept_when_an_aimed_item_still_misses_a_second_field(self):
        # Storefront, as the search check scored it: two aimed questions went from miss to
        # shaky at the same exact recall; the third needs a second field the candidate did
        # not address, and stays a miss at the same score.
        base = [("spend", "miss", 0.5), ("cohort", "miss", 0.5), ("net", "miss", 0.0), ("region", "shaky", 1.0)]
        cand = [("spend", "shaky", 0.5), ("cohort", "shaky", 0.5), ("net", "miss", 0.0), ("region", "shaky", 1.0)]
        d = decide.decide(comparison(base, cand, 0.818, 0.818), decide.SEARCH_RULE, ["spend", "cohort", "net"], "cd")
        self.assertEqual((d.result, d.conditions[1]),
                         ("kept", {"name": "aimed_items_improve", "held": True,
                                   "detail": "no aimed item got worse, and 2 of 3 improved: spend, cohort"}))

    def test_dropped_when_one_aimed_item_improves_and_another_worsens(self):
        base = [("a", "miss", 0.5), ("b", "miss", 0.5)]
        cand = [("a", "shaky", 1.0), ("b", "miss", 0.0)]
        d = decide.decide(comparison(base, cand, 0.5, 0.5), decide.SEARCH_RULE, ["a", "b"], "cd")
        # b got worse (fewer of its fields came back) and was missed on both sides: worse, and not lost.
        self.assertEqual((d.result, d.reason, d.lost),
                         ("dropped", "dropped: aimed items got worse: b (miss 0.500 -> miss 0.000)", []))

    def test_dropped_when_nothing_changes(self):
        items = [("a", "miss", 0.5), ("b", "ready", 1.0)]
        d = decide.decide(comparison(items, items, 0.75, 0.75), decide.SEARCH_RULE, ["a"], "cd")
        self.assertEqual((d.result, d.reason), ("dropped", "dropped: no aimed item improved (1 aimed)"))


class FoundItemLost(unittest.TestCase):
    """The outside review of 2026-12-14, P2-b: the search rule kept an edit after a question went from
    ready to nothing to find, with that question in its own lost list. A found question that is no longer
    found is a loss, whatever it became (score_rules.SEARCH_FOUND, SEARCH_NOT_FOUND)."""

    def lost(self, base, cand, aims=("a",), recalls=(0.5, 1.0)):
        d = decide.decide(comparison(base, cand, *recalls), decide.SEARCH_RULE, list(aims), "cd")
        return d, {x["name"]: x for x in d.conditions}["no_found_item_lost"]

    def test_the_reviewers_case_ready_to_nothing_to_find_beside_miss_to_ready(self):
        d, cond = self.lost([("a", "miss", 0.0), ("b", "ready", 1.0)], [("a", "ready", 1.0), ("b", "nothing_to_find", None)])
        self.assertEqual((d.result, d.lost, cond["held"]), ("dropped", ["b"], False))
        self.assertEqual(d.reason, "dropped: 1 item(s) search found before not found with it: nothing to find, "
                                   "the routes written for the edited model say it lacks a definition the "
                                   "question rests on: b; items lost (1): b")

    def test_each_found_status_to_each_not_found_status_is_a_loss(self):
        from boxes import score_rules
        self.assertEqual((score_rules.SEARCH_FOUND, score_rules.SEARCH_NOT_FOUND),
                         (("ready", "shaky", "copy"), ("nothing_to_find", "miss", "undecided")))
        for was in score_rules.SEARCH_FOUND:
            for now in score_rules.SEARCH_NOT_FOUND:
                d, cond = self.lost([("a", "miss", 0.0), ("b", was, 1.0)], [("a", "ready", 1.0), ("b", now, None)])
                self.assertIs(cond["held"], False, (was, now))
                # A question that could not be checked with the edit leaves the decision undecided (the rule's
                # first condition asks for it to be measured again), and the loss is still named.
                self.assertEqual(d.result, "undecided" if now == "undecided" else "dropped", (was, now))
        # Still found, in another way, is no loss.
        d, cond = self.lost([("a", "miss", 0.0), ("b", "ready", 1.0)], [("a", "ready", 1.0), ("b", "copy", 1.0)])
        self.assertEqual((d.result, cond["held"], cond["detail"]),
                         ("kept", True, "no item search found before is not found with it"))

    def test_a_question_the_candidate_did_not_measure_is_not_found(self):
        d, cond = self.lost([("a", "miss", 0.0), ("b", "ready", 1.0)], [("a", "ready", 1.0)])
        self.assertEqual((d.result, cond["held"]), ("undecided", False))
        self.assertIn("not judged, the search failed or the edited model has no routes yet or a field came back "
                      "only where its route could not be checked: b", cond["detail"])

    def test_the_words_say_why_each_was_lost(self):
        d, cond = self.lost([("a", "miss", 0.0), ("b", "ready", 1.0), ("c", "shaky", 1.0)],
                            [("a", "ready", 1.0), ("b", "miss", 0.5), ("c", "nothing_to_find", None)])
        self.assertEqual(cond["detail"], "2 item(s) search found before not found with it: nothing to find, the "
                                         "routes written for the edited model say it lacks a definition the "
                                         "question rests on: c; missed, a field it needs did not come back: b")


class RoutesRewritten(unittest.TestCase):
    """A question's status is `nothing_to_find` only when Golden's routes for that side's model version name
    a definition the model lacks (score_rules.lacks). So a move into or out of it is a change of the routes,
    which the rule reads from the status, with no guess."""

    def decide(self, base, cand, aims, recalls=(0.5, 0.5)):
        return decide.decide(comparison(base, cand, *recalls), decide.SEARCH_RULE, aims, "cd")

    def test_the_model_gained_a_definition_and_search_finds_it_is_a_gain(self):
        d = self.decide([("a", "nothing_to_find", None), ("b", "ready", 1.0)], [("a", "ready", 1.0), ("b", "ready", 1.0)],
                        ["a"], (1.0, 1.0))
        self.assertEqual((d.result, d.conditions[1]["detail"]),
                         ("kept", "no aimed item got worse, and 1 of 1 improved: a"))

    def test_the_model_gained_a_definition_search_does_not_find_yet_is_not_worse(self):
        # Nothing to find ranked above a miss, so an edit that defined the term read "aimed items got worse".
        d = self.decide([("a", "nothing_to_find", None)], [("a", "miss", 0.5)], ["a"])
        self.assertEqual((d.result, d.conditions[1]["detail"]),
                         ("dropped", "no aimed item improved (1 aimed); not found before or with it, and what "
                                     "there is to find changed with the model: a (nothing_to_find -> miss)"))

    def test_the_model_lost_a_definition_of_a_missed_question_is_no_improvement(self):
        # A miss that became nothing to find read as an aimed item that improved: taking the definition
        # away is no gain.
        d = self.decide([("a", "miss", 0.5), ("b", "ready", 1.0)], [("a", "nothing_to_find", None), ("b", "ready", 1.0)],
                        ["a"], (0.75, 1.0))
        self.assertEqual((d.result, d.conditions[1]["held"], d.lost), ("dropped", False, []))
        self.assertIn("what there is to find changed with the model: a (miss -> nothing_to_find)",
                      d.conditions[1]["detail"])

    def test_the_model_lost_a_definition_of_a_found_question_is_a_loss(self):
        d = self.decide([("a", "ready", 1.0)], [("a", "nothing_to_find", None)], ["a"])
        self.assertEqual((d.result, d.lost), ("dropped", ["a"]))
        self.assertIn("the routes written for the edited model say it lacks a definition", d.reason)


if __name__ == "__main__":
    unittest.main()


class Moves(unittest.TestCase):
    def test_each_item_timed_on_both_sides_gets_the_rules_word_and_the_rest_none(self):
        def card(ms, mid):
            sc = scorecard([(q, "ready", None) for q in ms], measurement_id=mid)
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
