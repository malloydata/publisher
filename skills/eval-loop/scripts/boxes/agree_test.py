"""Agreement reduces two Scorecards of the same items to pass, fail or undecided and counts how they meet."""
import dataclasses
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import agree
from boxes.fixtures import scorecard
from boxes.store import Store


def card(instrument, statuses, items, **over):
    sc = scorecard([], **{"instrument": instrument, "statuses": statuses, "items_version": "iv", **over})
    return dataclasses.replace(sc, items=[{"qid": q, "status": s, "score": None, **x} for q, s, x in items])


SEARCH = ["first_search", "later_search", "listing", "never", "no_route"]
ANSWER = ["pass", "unsure", "fail"]


class Agree(unittest.TestCase):
    def test_the_search_check_against_the_answer_run(self):
        s = card("search", SEARCH, [("a", "first_search", {}), ("b", "first_search", {}), ("c", "never", {}),
                                    ("d", "listing", {}),
                                    ("e", "undecided", {})])
        a = card("answer", ANSWER, [("a", "pass", {}), ("b", "unsure", {}), ("c", "fail", {}), ("d", "pass", {}),
                                    ("e", "pass", {})], measurement_id="ms-2")
        g = agree.agree(s, a)
        self.assertEqual((g.a_reading, g.b_reading), ("found", "passed"))
        self.assertEqual(g.counts, {"both_pass": 1, "both_fail": 1, "only_a": 1, "only_b": 1,
                                    "undecided_a": 1, "undecided_b": 0})
        self.assertEqual(g.agree_share, 0.5)
        self.assertEqual(agree.line(g), f"agreed {g.id}: search (found) and answer (passed) agree on 2 of 4 items "
                                        "decided on both (50%); both pass 1, both fail 1, only A 1, only B 1; "
                                        "undecided on A 1, on B 0")
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            st.write_agreement(g)
            self.assertEqual(st.agreement(g.id), g)

    def test_the_simulations_forecast_against_a_replay_of_the_built_tables(self):
        sim = card("simulation", ["stored", "live", "fails"], [("q1", "stored", {}), ("q2", "live", {}),
                                                                ("q3", "stored", {})])
        rep = card("replay", ["same", "changed"], [
            ("q1", "same", {"served_by": "rollup", "finished": True}),
            ("q2", "same", {"served_by": "rollup", "finished": True}),
            ("q3", "failed", {"served_by": None, "finished": False, "error": "boom"})], measurement_id="ms-2")
        g = agree.agree(sim, rep, b_reading="stored")
        self.assertEqual([(i["qid"], i["a"], i["b"]) for i in g.items],
                         [("q1", "pass", "pass"), ("q2", "fail", "pass"), ("q3", "pass", "undecided")])
        self.assertEqual((g.agree_share, g.counts["only_b"]), (0.5, 1))

    def test_refuses_another_workload_and_an_unknown_reading(self):
        a = card("search", SEARCH, [("a", "first_search", {})])
        with self.assertRaises(agree.AgreeRefused) as e:
            agree.agree(a, card("search", SEARCH, [("a", "first_search", {})], items_version="other", measurement_id="x"))
        self.assertEqual(str(e.exception), f"Refused: scorecards {a.id} and "
                         f"{card('search', SEARCH, [('a', 'first_search', {})], items_version='other', measurement_id='x').id}"
                         " are of different items (items version iv and other). Fix: agree two scorecards of one "
                         "workload.")
        with self.assertRaises(agree.AgreeRefused) as e:
            agree.agree(a, card("search", SEARCH, [], measurement_id="x"), a_reading="stored")
        self.assertEqual(str(e.exception), "Refused: the search instrument has no reading 'stored'. Fix: one of found.")


if __name__ == "__main__":
    unittest.main()
