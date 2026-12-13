"""The search loop's accounting: when it goes on, stops, or goes to the answer check."""
import unittest

import boxes  # noqa: F401
from boxes import compare, search_loop, values
from boxes.fixtures import scorecard

QIDS = [f"q{i}" for i in range(10)]
WORK = set(QIDS)


def card(n_found: int, tag: str, lose: str | None = None) -> values.Scorecard:
    """Ten working items, the first `n_found` shaky and the rest missed; `lose` is missed whatever its place."""
    return scorecard([(q, "shaky" if i < n_found and q != lose else "miss", 0.5) for i, q in enumerate(QIDS)],
                     measurement_id=f"ms-{tag}", totals={"recall_exact": 0.5})


def step(base: values.Scorecard, cand: values.Scorecard, result: str, cid: str):
    c = compare.compare(base, cand)
    return values.Decision(comparison_id=c.id, candidate_id=cid, result=result, rule={}, aims=["q9"],
                           conditions=[], lost=[], reason=f"{result}: r"), c


class Account(unittest.TestCase):
    def test_three_dropped_in_a_row_stops_and_says_the_gain_was_not_reached(self):
        base = card(5, "base")
        steps = [step(base, card(5, f"c{n}"), "dropped", f"cd-{n}") for n in range(3)]
        a = search_loop.account(base, steps, {}, WORK)
        self.assertEqual((a["tried"], a["dropped"], a["dropped_in_a_row"], a["next"]), (3, 3, 3, "stop"))
        self.assertEqual(a["why"], "3 dropped in a row; the gain did not reach the bar (found share +0.0 points, "
                                   "+0 items, 0 lost; the bar is +5 points and +2 items with none lost), so report "
                                   "what is still missed for a person")

    def test_a_kept_gain_over_the_bar_is_reported_and_the_loop_goes_on(self):
        base, kept = card(5, "base"), card(7, "kept")
        steps = [step(base, kept, "kept", "cd-k")]
        # The gain is reached by the first kept candidate: the loop says so and goes on
        # (it used to go to the paid answer check at once); its phase ends on open findings.
        a = search_loop.account(base, steps, {kept.id: kept}, WORK)
        self.assertEqual((a["tried"], a["kept"], a["next"], a["gain_reached"]), (1, 1, "go_on", True))
        self.assertEqual(a["why"], "try candidate 2 of up to 10; 0 dropped in a row (stop at 3); the gain reached "
                                   "the bar (found share +20.0 points, +2 items, 0 lost; the bar is +5 points and "
                                   "+2 items with none lost)")
        # Later candidates are compared with the kept one; an undecided one is
        # tried, not dropped, and does not break a run of drops either.
        steps += [step(kept, card(7, "d0"), "dropped", "cd-0"), step(kept, card(7, "u"), "undecided", "cd-u"),
                  step(kept, card(7, "d1"), "dropped", "cd-1")]
        a = search_loop.account(base, steps, {kept.id: kept}, WORK)
        self.assertEqual((a["tried"], a["kept"], a["undecided"], a["dropped_in_a_row"], a["next"]),
                         (4, 1, 1, 2, "go_on"))
        self.assertEqual((a["gained"], a["rise_points"], a["gain_reached"]), (["q5", "q6"], 20.0, True))
        a = search_loop.account(base, steps, {kept.id: kept}, WORK, {"max_candidates": 4})
        self.assertTrue(a["why"].startswith("4 candidates tried, the budget; the gain reached the bar"))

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
                           need="measure:s:total", cause="not returned", code="NOT-RETURNED", owner="model",
                           items=[{"qid": "q9", "status": "miss", "searches": [], "siblings": []}], model={})
        other = values.Finding(instrument="search", scorecard_id=base.id, measurement_id="ms-base",
                               need="dimension:s:state", cause="not returned", code="NOT-RETURNED", owner="model",
                               items=[{"qid": "q8", "status": "miss", "searches": [], "siblings": []}], model={})
        cand = values.Candidate(base_subject_id="sb-1", diff="", aims=["q9"], title="say total")
        r = search_loop.report(search_loop.account(base, [(d, c)], {}, WORK), base, [f, other], {"cd-1": cand})
        self.assertEqual(r["recommendations"][0]["candidates"],
                         [{"candidate_id": "cd-1", "title": "say total", "decision": "dropped", "decision_id": d.id}])
        self.assertEqual(r["recommendations"][1]["candidates"], [])
        self.assertEqual((r["recommendations"][0]["owner"], r["recommendations"][0]["items"]), ("model", ["q9"]))
        self.assertEqual(r["still_missed"], QIDS[5:])


class Phase(unittest.TestCase):
    """The run's order: search edits, one answer check of the ones kept, then the edits that need an answer run."""

    def phase(self, **kw):
        from boxes import loop_rules
        args = dict(open_loop=True, next_step="go_on", next_why="", open_findings=2, ended="", waiting=0)
        return loop_rules.search_phase(**{**args, **kw})

    def test_the_search_phase_is_open_while_search_findings_are_open_and_the_loop_goes_on(self):
        self.assertEqual(self.phase(), ("search", ""))
        # Past the bar too: the bar does not end it while a finding is open.
        self.assertEqual(self.phase(next_why="try candidate 3; the gain reached the bar", waiting=2), ("search", ""))

    def test_it_ends_at_the_stop_rule_no_finding_left_open_or_the_conductors_reason(self):
        self.assertEqual(self.phase(next_step="answer_check", next_why="10 tried; bar", waiting=1),
                         ("confirm", "10 tried; bar"))
        self.assertEqual(self.phase(next_step="stop", next_why="3 dropped in a row"), ("answer", "3 dropped in a row"))
        self.assertEqual(self.phase(next_step="stop", next_why="3 dropped in a row", waiting=1),
                         ("confirm", "3 dropped in a row"))
        self.assertEqual(self.phase(open_findings=0, waiting=1),
                         ("confirm", "no search finding search can test is left open"))
        self.assertEqual(self.phase(ended="not worth it"), ("answer", "not worth it"))

    def test_after_the_answer_check_of_the_kept_edits_the_answer_phase_follows(self):
        self.assertEqual(self.phase(open_loop=False, open_findings=5)[0], "answer")
        # Unless the conductor reopened an edit that answer check dropped with others: its own check is next.
        self.assertEqual(self.phase(open_loop=False, waiting=1)[0], "confirm")


class GainSql(unittest.TestCase):
    def test_the_history_models_sql_reaches_the_bar_exactly_when_the_loop_does(self):
        """The history app marks a search check that reached the bar from SQL; it must agree with the loop."""
        import shutil
        import subprocess
        from boxes import loop_rules
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        cases = [(9, 12, 10, 12, 0), (7, 10, 10, 10, 0), (7, 10, 8, 10, 0), (7, 10, 10, 10, 1), (19, 20, 20, 20, 0),
                 (0, 0, 3, 10, 0), (40, 100, 45, 100, 0), (40, 100, 44, 100, 0)]
        rows = " union all ".join(f"select {i} as i, {loop_rules.search_gain_sql(*map(str, c))} as r"
                                  for i, c in enumerate(cases))
        out = subprocess.run(["duckdb", "-csv", "-noheader", "-c", f"select r from ({rows}) order by i"],
                             capture_output=True, text=True, check=True).stdout.split()
        self.assertEqual(out, [str(loop_rules.search_gain_reached(*c)).lower() for c in cases])
        self.assertEqual(out[:4], ["false", "true", "false", "false"])


if __name__ == "__main__":
    unittest.main()
