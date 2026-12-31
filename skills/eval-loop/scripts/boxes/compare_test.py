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

    def test_two_servers_with_an_unreported_search_mode_are_refused(self):
        # A hosted answer names no retriever, so its Scorecard's mode is "". Across two servers the difference
        # could be the engine's, and nothing says which.
        def on(server, mode):
            return scorecard([("q", "first_search", 1.0)], search_mode=mode,
                             totals={"search_outcome_score": 1.0, "settings": {"server": server}})
        with self.assertRaisesRegex(compare.CompareRefused, r"different engines .*base reported no mode"):
            compare.compare(on("https://host/mcp", ""), on("http://localhost:4040/mcp", ""))
        # One server: compared. Two servers that both say how they ranked: compared.
        self.assertIsNone(compare.same_way(on("https://host/mcp", ""), on("https://host/mcp", "")))
        self.assertIsNone(compare.same_way(on("https://host/mcp", "semantic"), on("http://l/mcp", "semantic")))

    def test_two_releases_of_the_server_are_refused_and_an_unknown_one_is_not(self):
        def on(release, n, subject="sb-base", instrument="search"):
            kw = {} if instrument == "search" else {"instrument": "answer", "statuses": ["pass", "unsure", "fail"]}
            return scorecard([("q", "first_search" if instrument == "search" else "pass", None)],
                             measurement_id=f"ms-{n}", subject_id=subject,
                             totals={"settings": {"timeout": 9, **({"serverRelease": release} if release else {})}}, **kw)
        for instrument in ("search", "answer"):
            with self.subTest(instrument):
                a = lambda release, n, subject="sb-base": on(release, n, subject, instrument)  # noqa: E731
                with self.assertRaisesRegex(compare.CompareRefused, "0.30.0.*0.31.0.*not the model's alone"):
                    compare.compare(a("0.30.0", 1), a("0.31.0", 2, "sb-edit"))
                # A server that changed release while it was measured answered as neither.
                with self.assertRaises(compare.CompareRefused):
                    compare.compare(a("0.30.0", 1), a("0.30.0 then 0.31.0", 2, "sb-edit"))
                # Nor does it match one that changed the same way, or one that does not say.
                for other in ("0.30.0 then 0.31.0", None):
                    with self.assertRaises(compare.CompareRefused):
                        compare.compare(a("0.30.0 then 0.31.0", 1), a(other, 2, "sb-edit"))
                self.assertIsNone(compare.same_way(a("0.30.0", 1), a("0.30.0", 2)))
                self.assertIsNone(compare.same_way(a("0.30.0", 1), a(None, 2)))
        # In a pool too: an answer check's tries on either side.
        with self.assertRaisesRegex(compare.CompareRefused, "not the model's alone"):
            compare.pool([on("0.30.0", n, instrument="answer") for n in (1, 2)],
                         [on("0.30.0", 3, "sb-edit", "answer"), on("0.31.0", 4, "sb-edit", "answer")])
        # One try whose server did not say keeps the side's settings.
        got = compare.pool([on("0.30.0", 1, instrument="answer"), on(None, 2, instrument="answer")],
                           [on("0.30.0", 3, "sb-edit", "answer")])
        self.assertIsNotNone(got.base_totals["settings"])
        # A first try whose server did not say hides nothing: the side keeps the release the others said, and
        # another release on the other side is refused.
        first = [on(None, 1, instrument="answer"), on("0.30.0", 2, instrument="answer")]
        got = compare.pool(first, [on("0.30.0", 3, "sb-edit", "answer")])
        self.assertEqual(got.base_totals["settings"]["serverRelease"], "0.30.0")
        with self.assertRaisesRegex(compare.CompareRefused, "not the model's alone"):
            compare.pool(first, [on("0.31.0", n, "sb-edit", "answer") for n in (3, 4)])


class Moves(unittest.TestCase):
    def test_a_search_item_moves_by_its_search_outcome_then_by_the_mean_of_its_tries(self):
        # A question's status is the worst search outcome of its tries, and its score the mean score of them. It
        # moved when its status did, or its score on the same status. Never and no route are not ranked
        # against each other: what there is to find changed with the model.
        base = scorecard([("up", "never", 0.0), ("down", "first_search", 1.0), ("closer", "listing", 1 / 3),
                          ("still", "later_search", 2 / 3), ("unjudged", "undecided", None), ("both", "undecided", None),
                          ("nothing", "no_route", None), ("gone", "listing", 1 / 3), ("defined", "no_route", None),
                          ("undefined", "never", 0.0)])
        cand = scorecard([("up", "later_search", 2 / 3), ("down", "later_search", 2 / 3), ("closer", "listing", 2 / 3),
                          ("still", "later_search", 2 / 3), ("unjudged", "first_search", 1.0), ("both", "undecided", None),
                          ("nothing", "no_route", None), ("gone", "never", 0.0), ("defined", "first_search", 1.0),
                          ("undefined", "no_route", None)],
                         subject_id="sb-2", measurement_id="ms-2")
        c = compare.compare(base, cand)
        self.assertEqual({i["qid"]: i["moved"] for i in c.items},
                         {"up": "gained", "down": "lost", "closer": "gained", "still": "same",
                          "unjudged": "undecided", "both": "same", "nothing": "same", "gone": "lost",
                          "defined": "gained", "undefined": "same"})
        self.assertEqual((compare.moves(c, "gained"), compare.moves(c, "lost")), (["up", "closer", "defined"], ["down", "gone"]))
        self.assertEqual((c.base_subject_id, c.candidate_subject_id), ("sb-1", "sb-2"))
        self.assertEqual(c.parents(), [base.id, cand.id])

    def test_with_no_found_statuses_a_better_status_is_gained_and_then_a_higher_score(self):
        order = ["ready", "shaky", "miss"]
        v = lambda status, score: {"status": status, "score": score}  # noqa: E731
        self.assertEqual([compare.moved(v("miss", 0.0), v("miss", 0.5), order),
                          compare.moved(v("ready", 1.0), v("shaky", 1.0), order),
                          compare.moved(v("miss", 0.5), v("miss", 0.5), order),
                          compare.moved(v("miss", 0.5), None, order)], ["gained", "lost", "same", "undecided"])


class UnpickedTries(unittest.TestCase):
    """A try the server's picking step did not answer for was measured another way than its pair. Its
    question is set aside from the comparison, with its own reason, and the rest is compared: it is never
    a wrong answer or a worse search outcome. Too many such tries, and the run is no measurement under its
    mode: the pair is refused."""

    def cards(self, n=40, marked=("q1",), total=None):
        base = scorecard([(f"q{i}", "first_search", 1.0) for i in range(n)], search_mode="semantic+model")
        items = [(f"q{i}", "undecided" if f"q{i}" in marked else "first_search" if i else "later_search",
                  None if f"q{i}" in marked else 1.0) for i in range(n)]
        cand = scorecard(items, search_mode="semantic+model", measurement_id="ms-2")
        for v in cand.items:
            v["unpicked"] = 1 if v["qid"] in marked else 0
        cand.totals.update(unpicked_tries=len(marked), unpicked=sorted(marked), try_count=total or n)
        return base, cand

    def test_the_question_is_set_aside_and_the_rest_is_compared(self):
        from boxes import compare_rules
        base, cand = self.cards()
        c = compare.compare(base, cand)
        by = {i["qid"]: i for i in c.items}
        self.assertEqual((by["q1"]["moved"], by["q1"]["why"]),
                         ("set_aside", f"{compare_rules.UNPICKED_TRY} (1 of the candidate's tries)"))
        self.assertEqual((by["q0"]["moved"], by["q2"]["moved"]), ("lost", "same"))
        self.assertEqual(c.candidate_totals["set_aside"], 1)
        # Without the mark, the same question reads as judged on one side only, which stops the whole rule.
        for v in cand.items:
            v["unpicked"] = 0
        self.assertEqual({i["qid"]: i["moved"] for i in compare.compare(base, cand).items}["q1"], "undecided")

    def test_a_pooled_question_with_one_such_try_on_either_side_is_set_aside(self):
        from boxes import compare_rules

        def card(verdicts, n, subject):
            return scorecard([(q, v, None) for q, v in verdicts.items()], instrument="answer",
                             statuses=["pass", "unsure", "fail"], measurement_id=f"ms-{n}", subject_id=subject,
                             search_mode="semantic+model", totals={})
        bases = [card({"q1": "pass", "q2": "fail"}, n, "sb-base") for n in (1, 2)]
        cands = [card({"q1": "fail", "q2": "pass"}, n, "sb-edit") for n in (3, 4)]
        cands[1].items[0]["unpicked"] = 1  # q1's second try with the edit: its fields were served unpicked
        c = compare.pool(bases, cands)
        by = {i["qid"]: i for i in c.items}
        self.assertEqual((by["q1"]["moved"], by["q2"]["moved"]), ("set_aside", "gained"))
        self.assertIn(compare_rules.UNPICKED_TRY, by["q1"]["why"])
        # Not marked, the same tries read as a lost question.
        cands[1].items[0]["unpicked"] = 0
        self.assertEqual({i["qid"]: i["moved"] for i in compare.pool(bases, cands).items}["q1"], "lost")

    def test_too_many_and_the_run_is_no_measurement_under_its_mode(self):
        base, cand = self.cards(n=40, marked=("q1", "q2", "q3"))  # 3 of 40 tries: 7.5%
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(base, cand)
        self.assertEqual(str(e.exception),
                         "Refused: 3 of the candidate's 40 tries had their fields served unpicked: the server's "
                         "picking step did not answer for them. That is more than 5% and more than 2 tries, so it "
                         "is no measurement under semantic+model. Fix: check the model's key and the server's "
                         "log, then measure it again.")
        # The real counts are compared: 3 of 88 tries.
        base, cand = self.cards(n=88, marked=("q1", "q2", "q3"))
        self.assertEqual(len([i for i in compare.compare(base, cand).items if i["moved"] == "set_aside"]), 3)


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
                               "confirm_calls": {"a": 38.0, "b": 60.0}, "moves": {"a": 176.0, "b": 60.0},
                               # Each query's time in each replay of the unchanged model, the base first.
                               "times": {"a": [155.0, 331.0, 177.0], "b": [40.0, 27.0, 30.0],
                                         "c": [None, 9.0, None]}})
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
