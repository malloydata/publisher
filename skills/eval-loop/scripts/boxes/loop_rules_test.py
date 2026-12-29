"""The loop's rules, from their one home (boxes/loop_rules.py)."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import unittest

from boxes import loop_rules as lr


class AllRight(unittest.TestCase):
    """"All right" means right on every try of the newest check (compare_rules.series_reading)."""

    def test_all_right_needs_every_question_right_on_every_try(self):
        self.assertTrue(lr.all_right({"a": "steady_right", "b": "changing_routes"}))
        self.assertFalse(lr.all_right({"a": "steady_right", "b": "some_tries"}))
        self.assertFalse(lr.all_right({"a": "steady_right", "b": None}))
        self.assertFalse(lr.all_right({}))

    def test_a_set_nearly_every_question_of_which_passes_is_said_to_be_too_easy(self):
        self.assertIn("19 of 20 pass, so this set is too easy to drive improvement", lr.too_easy_words(19, 20))
        self.assertIn("harder questions", lr.too_easy_words(18, 20))
        self.assertEqual([lr.too_easy_words(*x) for x in ((17, 20), (9, 9), (0, 0))], ["", "", ""])
        self.assertEqual(lr.STOP_WORDS["all_right"], "every working question was right on every try of the newest check")


class NotFoundFirst(unittest.TestCase):
    """The search phase's work: every working question the first search did not find."""

    ITEMS = [{"qid": "a", "status": "first_search"}, {"qid": "b", "status": "later_search"},
             {"qid": "c", "status": "listing"}, {"qid": "d", "status": "never"},
             {"qid": "e", "status": "no_route"}, {"qid": "f", "status": "undecided"},
             {"qid": "held", "status": "never"}]

    def test_it_is_every_working_question_with_a_route_whose_worst_search_outcome_is_not_the_first_search(self):
        got = lr.not_found_first(self.ITEMS, {"a", "b", "c", "d", "e", "f"})
        # A question with no field to search for, one not judged and a held-out one are not on it.
        self.assertEqual([v["qid"] for v in got], ["b", "c", "d"])

    def test_a_question_is_aimed_at_left_or_open(self):
        self.assertEqual(lr.not_found_first_state(aimed_by=["c1"], cannot=[""])[0], "aimed")
        self.assertEqual(lr.not_found_first_state(aimed_by=["c1"], cannot=[""])[1], "c1 aims at it")
        # Left: no cause of it is one a search change can act on, and the rule's own words say why.
        self.assertEqual(lr.not_found_first_state(aimed_by=[], cannot=["it is the server's", "it is the server's"]),
                         ("left", "it is the server's"))
        # One cause a search change can act on keeps it open.
        self.assertEqual(lr.not_found_first_state(aimed_by=[], cannot=["it is the server's", ""]), ("open", ""))
        # Left with a written reason: the reason the search phase was ended with.
        self.assertEqual(lr.not_found_first_state(aimed_by=[], cannot=[""], reason="a person will define it"),
                         ("left", "a person will define it"))
        # No cause named (the check was not diagnosed): open, never left by default.
        self.assertEqual(lr.not_found_first_state(aimed_by=[], cannot=[]), ("open", ""))
        # An edit held for the answer phase aims at it: only answers can say whether that edit helps.
        self.assertEqual(lr.not_found_first_state(aimed_by=[], cannot=[""], held=["c1"]),
                         ("left", "c1, which aims at it, waits for its answer check"))
        # Also once the answer candidate that makes it again is open: the search phase does not open again.
        self.assertEqual(lr.not_found_first_state(aimed_by=["c2"], cannot=[""], held=["c1"])[0], "left")
        self.assertEqual(lr.not_found_first_state(aimed_by=["c2"], cannot=["it is the server's"])[0], "left")
        self.assertEqual(set(lr.NOT_FOUND_FIRST_STATES), {"aimed", "left", "open"})
        # Aimed at is said of a change not decided yet: a decided one, kept or dropped, leaves the question open.
        self.assertIn("not decided yet", lr.NOT_FOUND_FIRST_STATES["aimed"])
        self.assertNotIn("kept", lr.NOT_FOUND_FIRST_STATES["aimed"])

    def test_two_changes_in_a_row_that_gave_no_question_a_better_search_outcome_stall_the_phase(self):
        self.assertEqual(lr.no_gain_in_a_row([1, 0, 0]), 2)
        self.assertEqual(lr.no_gain_in_a_row([0, 0, 2]), 0)
        # An undecided change (None) is tried, and neither adds to the count nor resets it.
        self.assertEqual(lr.no_gain_in_a_row([0, None, 0]), 2)
        self.assertEqual(lr.SEARCH["no_gain_in_a_row"], 2)
        self.assertEqual(lr.stops(tried=2, gains=[0, 0], max_no_gain=2), ["no_gain"])
        self.assertEqual(lr.stops(tried=2, gains=[0, 1], max_no_gain=2), [])
        self.assertIn("better search outcome", lr.STOP_WORDS["no_gain"])


class AimFirst(unittest.TestCase):
    """What the search phase aims at next, and what it must still try before a stall ends it."""

    def test_untried_then_wrong_then_tried_the_fewest_times(self):
        place = {"right_untried": lr.aim_order(wrong=False, tried=0), "wrong_untried": lr.aim_order(wrong=True, tried=0),
                 "wrong_twice": lr.aim_order(wrong=True, tried=2), "right_once": lr.aim_order(wrong=False, tried=1),
                 "wrong_once": lr.aim_order(wrong=True, tried=1)}
        self.assertEqual(sorted(place, key=place.get),
                         ["wrong_untried", "right_untried", "wrong_once", "wrong_twice", "right_once"])

    def test_a_wrong_answer_nobody_aimed_at_goes_past_a_stall_and_past_no_other_stop(self):
        ask = lambda q, state="open", cannot="": {"qid": q, "state": state, "causes": [{"cannot": cannot}]}  # noqa: E731
        listed = [ask("tried"), ask("right"), ask("new"), ask("aimed", "aimed"), ask("left", "left"), ask("no", cannot="x")]
        wrong = {"tried", "new", "aimed", "left", "no"}
        # The one an open change aims at still counts: opening that change must not end the phase under it.
        self.assertEqual(lr.untried_wrong(listed, wrong, {"tried": 1}), ["new", "aimed"])
        self.assertTrue(lr.past_stall(["no_gain"], ["new"]))
        self.assertFalse(lr.past_stall(["no_gain"], []))
        self.assertFalse(lr.past_stall(["candidates", "no_gain"], ["new"]))
        self.assertFalse(lr.past_stall([], ["new"]))


class SearchPhase(unittest.TestCase):
    def phase(self, **kw):
        args = dict(open_loop=True, next_step="go_on", next_why="", not_found=3, not_left=2, ended="", reconfirm=0)
        return lr.search_phase(**{**args, **kw})

    def test_it_goes_on_while_a_question_the_first_search_did_not_find_is_not_left(self):
        self.assertEqual(self.phase(), ("search", ""))
        self.assertEqual(self.phase(not_left=1), ("search", ""))

    def test_it_ends_when_every_question_is_found_every_one_left_is_left_or_the_stop_rule_holds(self):
        self.assertEqual(self.phase(not_found=0, not_left=0),
                         ("answer", "the first search finds every working question that has a route"))
        self.assertEqual(self.phase(not_left=0),
                         ("answer", "stalled: each of the 3 questions the first search did not find is left, with "
                                    "a cause no search change can act on"))
        why = "stalled: 2 changes in a row gave no question a better search outcome"
        self.assertEqual(self.phase(next_step="stop", next_why=why), ("answer", why))
        self.assertEqual(self.phase(ended="a person will define it"), ("answer", "a person will define it"))



class RightAnswersNext(unittest.TestCase):
    """What right answers do to a run: the one rule optimize.py and R show both read."""

    def after(self, objective, phase, waiting=(), all_right=True):
        return lr.right_answers_next(all_right=all_right, phase=phase, objective=objective, waiting=waiting)

    def test_they_end_the_run_in_every_phase_for_answer_quality(self):
        for phase in ("search", "answer", ""):
            self.assertEqual(self.after("answer_quality", phase), "end")
            self.assertEqual(self.after("answer_quality", phase, ["c1"]), "answer_check")
            self.assertEqual(self.after("answer_quality", phase, all_right=False), "go_on")

    def test_they_end_nothing_for_first_search_while_the_search_phase_is_open(self):
        self.assertEqual(self.after("first_search", "search"), "go_on")
        self.assertEqual(self.after("first_search", "search", ["c1"]), "go_on")
        # Once the phase has ended, or with no search check, they do.
        self.assertEqual(self.after("first_search", "answer", ["c1"]), "answer_check")
        self.assertEqual((self.after("first_search", "answer"), self.after("first_search", "")), ("end", "end"))


class LostSteps(unittest.TestCase):
    def test_a_run_is_lost_by_its_last_row_not_by_when_it_started(self):
        rows = [{"seq": 1, "event": "started", "at": "2026-01-01T10:00:00+00:00", "task": "improve-latency"},
                {"seq": 2, "event": "started", "at": "2026-01-01T14:00:00+00:00", "task": "improve-latency", "command": True},
                {"seq": 2, "event": "ended", "at": "2026-01-01T14:30:00+00:00", "status": "done", "command": True}]
        self.assertEqual(lr.step_readings(rows, "2026-01-01T15:00:00+00:00")[1], "running")
        self.assertEqual(lr.step_readings(rows, "2026-01-01T16:31:00+00:00")[1], "lost")
        self.assertEqual(lr.running_until(rows, "2026-01-01T15:00:00+00:00"), "2026-01-01T16:30:00+00:00")

    def test_a_command_that_failed_as_commands_do_blocks_nothing(self):
        rows = [{"seq": 1, "event": "started", "at": "2026-01-01T10:00:00+00:00", "task": "improve-latency"},
                {"seq": 2, "event": "ended", "at": "2026-01-01T10:01:00+00:00", "status": "stopped", "command": True,
                 "reason": "exit 1"}]
        self.assertEqual(lr.step_readings(rows)[1], "running")
        rows[1]["reason"] = lr.CRASHED
        self.assertEqual(lr.step_readings(rows)[1], "blocked")
        got = lr.run_numbers([], [], rows, "2026-01-01T10:02:00+00:00")
        self.assertEqual((got["steps_stopped"], got["steps_running"]), (1, 0))
        rows.append({"seq": 2, "event": "voided", "at": "2026-01-01T10:03:00+00:00"})
        self.assertEqual(lr.step_readings(rows)[1], "running")

    def test_a_lost_step_counts_as_stopped_in_the_runs_numbers(self):
        steps = [{"seq": 1, "event": "started", "at": "2026-01-01T10:00:00+00:00", "task": "improve-quality"}]
        self.assertEqual(lr.step_readings(steps, "2026-01-01T15:00:00+00:00"), {1: "lost"})
        got = lr.run_numbers([], [], steps, "2026-01-01T15:00:00+00:00")
        self.assertEqual((got["steps_stopped"], got["steps_running"]), (1, 0))
        got = lr.run_numbers([], [], steps, "2026-01-01T10:30:00+00:00")
        self.assertEqual((got["steps_stopped"], got["steps_running"]), (0, 1))


if __name__ == "__main__":
    unittest.main()
