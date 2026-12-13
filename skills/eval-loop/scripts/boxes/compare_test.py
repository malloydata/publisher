"""Compare pairs items and refuses a pair measured differently."""
import unittest

import boxes  # noqa: F401
from boxes import compare
from boxes.fixtures import scorecard


class Refuses(unittest.TestCase):
    def test_a_pair_from_two_workload_versions_and_search_modes_is_refused_by_name(self):
        base = scorecard([("q", "ready", 1.0)])
        cand = scorecard([("q", "ready", 1.0)], workload_version="v2", search_mode="semantic")
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(base, cand)
        self.assertEqual(str(e.exception),
                         "Refused: these scorecards were not measured the same way, so they are not "
                         "compared: workload version (base 'v1', candidate 'v2'); search mode (base "
                         "'lexical', candidate 'semantic') differ.")

    def test_a_pair_from_two_instruments_is_refused(self):
        with self.assertRaisesRegex(compare.CompareRefused, r"instrument \(base 'search', candidate 'answer'\)"):
            compare.compare(scorecard([]), scorecard([], instrument="answer"))


class Moves(unittest.TestCase):
    def test_a_search_item_moved_only_when_it_became_found_or_stopped_being_found(self):
        # Paid run 6, item 6: the search decision said "gained 3, lost 1" for questions missed on both sides
        # with more of their fields returned, and one with nothing to find on both sides. Two lines later the
        # statuses said gained 1, lost 0. A search item's move is now read from found (ready, shaky) alone.
        base = scorecard([("up", "miss", 0.5), ("down", "ready", 1.0), ("closer", "miss", 0.0),
                          ("still", "shaky", 1.0), ("unjudged", "undecided", None), ("both", "undecided", None),
                          ("nothing", "nothing_to_find", 0.5), ("gone", "shaky", 1.0),
                          ("defined", "nothing_to_find", 0.0)])
        cand = scorecard([("up", "shaky", 1.0), ("down", "shaky", 1.0), ("closer", "miss", 0.5),
                          ("still", "shaky", 1.0), ("unjudged", "ready", 1.0), ("both", "undecided", None),
                          ("nothing", "nothing_to_find", 0.0), ("gone", "miss", 0.5), ("defined", "ready", 1.0)],
                         subject_id="sb-2", measurement_id="ms-2")
        c = compare.compare(base, cand)
        self.assertEqual({i["qid"]: i["moved"] for i in c.items},
                         {"up": "gained", "down": "same", "closer": "same", "still": "same",
                          "unjudged": "undecided", "both": "same", "nothing": "same", "gone": "lost",
                          "defined": "gained"})
        self.assertEqual((compare.moves(c, "gained"), compare.moves(c, "lost")), (["up", "defined"], ["gone"]))
        self.assertEqual((c.base_subject_id, c.candidate_subject_id), ("sb-1", "sb-2"))
        self.assertEqual(c.parents(), [base.id, cand.id])

    def test_with_no_found_statuses_a_better_status_is_gained_and_then_a_higher_score(self):
        order = ["ready", "shaky", "miss"]
        v = lambda status, score: {"status": status, "score": score}  # noqa: E731
        self.assertEqual([compare.moved(v("miss", 0.0), v("miss", 0.5), order),
                          compare.moved(v("ready", 1.0), v("shaky", 1.0), order),
                          compare.moved(v("miss", 0.5), v("miss", 0.5), order),
                          compare.moved(v("miss", 0.5), None, order)], ["gained", "lost", "same", "undecided"])


class Noise(unittest.TestCase):
    """Two scorecards of the unchanged model: what each item moved with nothing changed."""

    def test_each_item_s_noise_from_every_replay_of_the_model_and_each_side_s_calls(self):
        # A replay's score is minus a time in ms; `spread_ms` is the range of
        # a query's timed calls in that replay.
        def sc(items, **kw):
            c = scorecard([(q, "ready", x) for q, x, _ in items], instrument="replay", **kw)
            for v, (_, _, s) in zip(c.items, items):
                v["spread_ms"] = s
            return c
        base = sc([("a", -155.0, 28.0), ("b", -40.0, 5.0), ("c", None, None)])
        others = [sc([("a", -331.0, 650.0), ("b", -27.0, 2.0), ("c", -9.0, 1.0)], measurement_id="ms-2"),
                  sc([("a", -177.0, 17.0), ("b", -30.0, 1.0)], measurement_id="ms-3")]
        cand = sc([("a", -192.0, 38.0), ("b", -6.0, 60.0)], subject_id="sb-2", measurement_id="ms-4")
        cand.totals["answered"] = {"a": "live", "b": "table"}
        got = compare.noise(base, others, cand)
        # a: its medians ranged 155 to 331 ms over the three base replays (176);
        # its base replay's calls 28, the confirm's 38: the largest is 176.
        self.assertEqual(got, {"across": {"a": 176.0, "b": 13.0}, "base_calls": {"a": 28.0, "b": 5.0},
                               "confirm_calls": {"a": 38.0, "b": 60.0}, "moves": {"a": 176.0, "b": 60.0}})
        c = compare.with_noise(compare.compare(base, cand), base, others, cand, runs=["l-1", "l-3"])
        # The allowance each query was given: only a query answered live.
        self.assertEqual(c.base_totals["noise"], {**got, "runs": ["l-1", "l-3"],
                                                  "scorecard_ids": [o.id for o in others],
                                                  "allowed": {"a": 176.0}, "control": {}})

    def test_two_measurements_of_different_models_measure_no_noise(self):
        base = scorecard([("a", "ready", -155.0)], instrument="replay")
        edited = scorecard([("a", "ready", -15.0)], instrument="replay", subject_id="sb-2")
        with self.assertRaisesRegex(compare.CompareRefused, "measurements of one model"):
            compare.noise(base, [edited])


if __name__ == "__main__":
    unittest.main()


class QuestionChangeTest(unittest.TestCase):
    """How a question changed with a candidate, as the change's page shows it (compare_rules.question_change)."""

    def test_each_change(self):
        from boxes.compare_rules import REGRESSION_TRIES, question_change
        self.assertEqual(question_change("regression", (3, 0, 3), (1, 2, 3)), "regressed")
        self.assertEqual(question_change("target", (0, 2, 2), (2, 0, 2)), "fixed")
        # an unstable base is fixed only by enough clean tries with the candidate
        self.assertEqual(question_change("unstable", (1, 1, 2), (REGRESSION_TRIES, 0, REGRESSION_TRIES)), "fixed")
        self.assertEqual(question_change("unstable", (1, 1, 2), (2, 0, 2)), "unstable")
        self.assertEqual(question_change("other", (2, 0, 2), (1, 1, 2)), "unstable")
        # a near match is neither: no fail, so nothing changed
        self.assertEqual(question_change("other", (0, 0, 2), (2, 0, 2)), "same")
        self.assertEqual(question_change("target", None, None), "same")
