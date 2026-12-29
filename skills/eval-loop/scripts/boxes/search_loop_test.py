"""The search loop's accounting: when it goes on, stops, or goes to the answer check."""
import unittest

import boxes  # noqa: F401
from boxes import compare, search_loop, values
from boxes.fixtures import scorecard

QIDS = [f"q{i}" for i in range(10)]
WORK = set(QIDS)


def card(n_found: int, tag: str, lose: str | None = None) -> values.Scorecard:
    """Ten working items, the first `n_found` found by the first search and the rest never; `lose` is never
    whatever its place."""
    found = lambda i, q: i < n_found and q != lose  # noqa: E731
    return scorecard([(q, "first_search" if found(i, q) else "never", 1.0 if found(i, q) else 0.0)
                      for i, q in enumerate(QIDS)], measurement_id=f"ms-{tag}", totals={"search_outcome_score": 0.5})


def step(base: values.Scorecard, cand: values.Scorecard, result: str, cid: str):
    c = compare.compare(base, cand)
    return values.Decision(comparison_id=c.id, candidate_id=cid, result=result, rule={}, aims=["q9"],
                           conditions=[], lost=[], reason=f"{result}: r"), c


class Account(unittest.TestCase):
    def test_two_changes_in_a_row_that_helped_no_question_stall_it_and_the_gain_was_not_reached(self):
        base = card(5, "base")
        steps = [step(base, card(5, f"c{n}"), "dropped", f"cd-{n}") for n in range(2)]
        a = search_loop.account(base, steps, {}, WORK)
        self.assertEqual((a["tried"], a["dropped"], a["no_gain_in_a_row"], a["next"]), (2, 2, 2, "stop"))
        self.assertEqual(a["why"], "stalled: 2 changes in a row gave no question a better search outcome; the gain "
                                   "did not reach the bar (found share +0.0 points, "
                                   "+0 items, 0 lost; the bar is +5 points and +2 items with none lost), so report "
                                   "what is still missed for a person")
        # A wrong answer nobody aimed at keeps it going, up to the most candidates and no further.
        on = search_loop.go_past_stall(a, ["q7"])
        self.assertEqual((on["next"], search_loop.aims_tried(a)), ("go_on", {"q9": 2}))
        self.assertIn("the phase goes on: q7 is answered wrongly, and no search change has aimed at it yet", on["why"])
        self.assertEqual(search_loop.go_past_stall(a, []), a)
        full = search_loop.account(base, steps, {}, WORK, {"max_candidates": 2})
        self.assertEqual(search_loop.go_past_stall(full, ["q7"])["next"], "stop")
        # One change that gave no question a better search outcome does not stall it.
        self.assertEqual(search_loop.account(base, steps[:1], {}, WORK)["next"], "go_on")

    def test_a_change_dropped_for_a_worse_outcome_that_also_gave_a_better_one_is_not_no_gain(self):
        """Stalled counts changes that helped no question. One that helped a question and hurt another is
        dropped by the keep rule, and it did show a way to help: it does not count."""
        base = card(5, "base")
        mixed = card(6, "mixed", lose="q0")  # q5 found, q0 lost
        steps = [step(base, card(5, "c0"), "dropped", "cd-0"), step(base, mixed, "dropped", "cd-1")]
        a = search_loop.account(base, steps, {}, WORK)
        self.assertEqual((a["dropped"], a["no_gain_in_a_row"], a["next"]), (2, 0, "go_on"))
        self.assertEqual([s["better"] for s in a["steps"]], [0, 1])

    def test_a_kept_gain_over_the_bar_is_reported_and_the_loop_goes_on(self):
        base, kept = card(5, "base"), card(7, "kept")
        steps = [step(base, kept, "kept", "cd-k")]
        # The gain is reached by the first kept candidate: the loop says so and goes on
        # (it used to go to the paid answer check at once); its phase ends by its own rule.
        a = search_loop.account(base, steps, {kept.id: kept}, WORK)
        self.assertEqual((a["tried"], a["kept"], a["next"], a["gain_reached"]), (1, 1, "go_on", True))
        self.assertEqual(a["why"], "try candidate 2 of up to 10; 0 in a row gave no question a better search "
                                   "outcome (stalled at 2); the gain reached "
                                   "the bar (found share +20.0 points, +2 items, 0 lost; the bar is +5 points and "
                                   "+2 items with none lost)")
        # Later candidates are compared with the kept one; an undecided one is
        # tried, and neither adds to a run of changes that helped no question nor breaks it.
        steps += [step(kept, card(7, "d0"), "dropped", "cd-0"), step(kept, card(7, "u"), "undecided", "cd-u")]
        a = search_loop.account(base, steps, {kept.id: kept}, WORK)
        self.assertEqual((a["tried"], a["kept"], a["undecided"], a["no_gain_in_a_row"], a["next"]),
                         (3, 1, 1, 1, "go_on"))
        self.assertEqual((a["gained"], a["rise_points"], a["gain_reached"]), (["q5", "q6"], 20.0, True))
        a = search_loop.account(base, steps, {kept.id: kept}, WORK, {"max_candidates": 3})
        self.assertTrue(a["why"].startswith("3 candidates tried, the most it may; the gain reached the bar"))

    def test_a_gain_that_lost_a_found_item_or_rose_by_one_item_is_not_reached(self):
        base = card(5, "base")
        lost = card(8, "lost", lose="q0")  # +2 items net, q0 lost
        a = search_loop.account(base, [step(base, lost, "kept", "cd-l")], {lost.id: lost}, WORK)
        self.assertEqual((a["lost"], a["gain_reached"]), (["q0"], False))
        one = card(6, "one")  # +10 points but one item
        a = search_loop.account(base, [step(base, one, "kept", "cd-o")], {one.id: one}, WORK)
        self.assertEqual((a["rise_points"], a["gain_reached"]), (10.0, False))
        # A decision on another base is not this loop's.
        a = search_loop.account(base, [step(card(5, "other"), one, "kept", "cd-x")], {one.id: one}, WORK)
        self.assertEqual(a["tried"], 0)



class Report(unittest.TestCase):
    def test_each_finding_names_the_candidates_aimed_at_its_items(self):
        base = card(5, "base")
        d, c = step(base, card(5, "c"), "dropped", "cd-1")
        f = values.Finding(instrument="search", scorecard_id=base.id, measurement_id="ms-base",
                           need="measure:s:total", cause="no_trace", code="NOT-RETURNED", owner="model",
                           items=[{"qid": "q9", "status": "never", "searches": [], "siblings": []}], model={})
        other = values.Finding(instrument="search", scorecard_id=base.id, measurement_id="ms-base",
                               need="dimension:s:state", cause="no_trace", code="NOT-RETURNED", owner="model",
                               items=[{"qid": "q8", "status": "never", "searches": [], "siblings": []}], model={})
        cand = values.Candidate(base_subject_id="sb-1", diff="", aims=["q9"], title="say total")
        r = search_loop.report(search_loop.account(base, [(d, c)], {}, WORK), base, [f, other], {"cd-1": cand})
        self.assertEqual(r["recommendations"][0]["candidates"],
                         [{"candidate_id": "cd-1", "title": "say total", "decision": "dropped", "decision_id": d.id}])
        self.assertEqual(r["recommendations"][1]["candidates"], [])
        self.assertEqual((r["recommendations"][0]["owner"], r["recommendations"][0]["items"]), ("model", ["q9"]))
        self.assertEqual(r["still_missed"], QIDS[5:])


class Phase(unittest.TestCase):
    """The run's order: search edits, then the edits that need an answer run, stacked on the ones kept at
    search, with one answer check over all of them. The search phase's own rule is tested with the rule
    (loop_rules_test.SearchPhase)."""

    def phase(self, **kw):
        from boxes import loop_rules
        args = dict(open_loop=True, next_step="go_on", next_why="", not_found=2, not_left=2, ended="", reconfirm=0)
        return loop_rules.search_phase(**{**args, **kw})

    def test_the_bar_does_not_end_the_search_phase(self):
        self.assertEqual(self.phase(next_why="try candidate 3; the gain reached the bar"), ("search", ""))
        # Edits kept at search do not hold the run in a paid check of their own: the answer phase is next,
        # and its answer check covers them.
        self.assertEqual(self.phase(next_step="answer_check", next_why="10 tried; bar"), ("answer", "10 tried; bar"))

    def test_after_the_search_loop_closed_the_answer_phase_follows(self):
        self.assertEqual(self.phase(open_loop=False)[0], "answer")
        # Unless the conductor reopened an edit a check dropped with others: its own check is next.
        self.assertEqual(self.phase(open_loop=False, reconfirm=1)[0], "confirm")
        self.assertEqual(self.phase(reconfirm=1)[0], "confirm")


class Bar(unittest.TestCase):
    """What a search decision stores of the loop's standing: the history app reads it, never works it out."""

    def test_a_kept_change_stores_the_bar_and_any_other_decision_stores_not_reached(self):
        a = {"before": {"found": 7, "items": 10}, "lost": ["q3"], "gain_reached": False}
        self.assertEqual(search_loop.bar(a, True), {"loop_base_found": 7, "loop_base_items": 10, "loop_lost": 1,
                                                    "bar_reached": False})
        self.assertTrue(search_loop.bar({**a, "lost": [], "gain_reached": True}, True)["bar_reached"])
        self.assertEqual(search_loop.bar({**a, "gain_reached": True}, False),
                         {"loop_base_found": None, "loop_base_items": None, "loop_lost": None, "bar_reached": False})


if __name__ == "__main__":
    unittest.main()
