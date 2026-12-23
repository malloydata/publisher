"""The homes of Compare's and Decide's rules, and the loop's stops: each rule once, and no second copy."""
import json
import pathlib
import re
import unittest

import boxes  # noqa: F401
from boxes import compare_rules as cr
from boxes import decide_rules as dr
from boxes import loop_rules as lr

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


def src(name: str) -> str:
    return (SCRIPTS / name).read_text()


class CompareRules(unittest.TestCase):
    def test_a_stable_pass_and_a_regression(self):
        self.assertTrue(cr.stable_pass((3, 0, 3)))
        self.assertFalse(cr.stable_pass((2, 0, 2)))       # too few base tries
        self.assertFalse(cr.stable_pass((3, 0, 4)))       # one try was neither
        self.assertTrue(cr.regression((3, 0, 3), (1, 2, 3)))
        self.assertFalse(cr.regression((3, 0, 3), (1, 1, 3)))      # one fail is noise
        self.assertFalse(cr.regression((3, 0, 3), (0, 0, 3)))      # neither is no fail
        self.assertTrue(cr.went_neither((3, 0, 3), (0, 0, 3)))
        self.assertFalse(cr.went_neither((3, 0, 3), (0, 2, 3)))    # a regression, not "neither"

    def test_neither_is_in_no_rate(self):
        self.assertEqual(cr.tally(["pass", "neither", "fail", None]), (1, 1, 3))
        self.assertEqual(cr.share((1, 1, 3)), 0.5)
        self.assertIsNone(cr.share((0, 0, 2)))
        self.assertEqual((cr.moved((1, 1, 2), (2, 0, 3)), cr.moved((0, 0, 2), (1, 0, 1))), ("gained", ""))

    def test_a_query_on_a_moved_source_is_set_aside(self):
        self.assertEqual(cr.set_aside({"a": "orders", "b": "users", "c": None}, {"orders": [1, 2]}), ["a"])


class LatencyKeep(unittest.TestCase):
    # Every answer held, nothing slower, and the aimed query `a` got faster: the comparison a kept change has.
    FASTER_A = {"qid": "a", "before_ms": 200.0, "after_ms": 50.0, "noise_ms": 0.0, "ratio": 0.25}
    OK = {"compared": 3, "measured": ["a", "b", "c"], "rows_changed": [], "broke": [], "slower": [], "missing": [],
          "rows_unverifiable": [],
          "faster": [FASTER_A], "typical": {"before_ms": 200.0, "after_ms": 50.0, "noise_ms": 0.0, "move": "faster"}}
    TABLE = {"a": "table", "b": "live"}

    def test_each_branch_in_order(self):
        k = dr.latency_keep
        cases = [
            (k(self.OK, answered=self.TABLE, aimed=["a"], aborted=True), ("undecided", "aborted")),
            (k(self.OK, answered=self.TABLE, simulated=True), ("undecided", "simulated")),
            (k(self.OK, answered={"a": "live"}, aimed=["a"]), ("undecided", "none_from_storage")),
            # The owner's ruling L1: changed rows are read first, so an all-live
            # replay whose answers changed is dropped, not undecided. U5: so is
            # one where a query now fails, whatever its data did.
            (k({**self.OK, "rows_changed": ["a"]}, answered={"a": "live"}, aimed=["a"]), ("dropped", "rows_changed")),
            (k({**self.OK, "broke": ["b"]}, answered={"a": "live"}, aimed=["a", "b"]), ("dropped", "query_failed")),
            (k({}, answered=self.TABLE), ("undecided", "compare_unreadable")),
            (k({**self.OK, "rows_changed": ["a"], "slower": [1]}, answered=self.TABLE), ("dropped", "rows_changed")),
            (k({**self.OK, "broke": ["a"]}, answered=self.TABLE), ("dropped", "query_failed")),
            (k({**self.OK, "slower": [{"qid": "b"}], "missing": ["c"]}, answered=self.TABLE), ("dropped", "slower")),
            (k({**self.OK, "missing": ["c"]}, answered=self.TABLE), ("undecided", "answers_unchecked")),
            (k({**self.OK, "rows_capped": ["c"]}, answered=self.TABLE), ("undecided", "answers_unchecked")),
            (k({**self.OK, "table_unchecked": ["a"]}, answered=self.TABLE), ("undecided", "answers_unchecked")),
            (k({**self.OK, "set_aside": ["a"]}, answered=self.TABLE, aimed=["a"]), ("undecided", "data_moved")),
            (k({**self.OK, "set_aside": ["b"]}, answered=self.TABLE, aimed=["a"]), ("kept", dr.LATENCY_HELD)),
            (k({**self.OK, "compared": 0}, answered=self.TABLE), ("undecided", "nothing_compared")),
            (k(self.OK, answered={"a": None}, aimed=["a"]), ("undecided", "answerer_unknown")),
            (k(self.OK, answered={"a": "table", "b": None}, aimed=["a", "b"]), ("undecided", "answerer_unknown")),
            (k(self.OK, answered={"a": "table", "b": None}), ("kept", dr.LATENCY_HELD)),
            # Kept carries a reason too: the rule's conditions that held.
            (k(self.OK, answered=self.TABLE, aimed=["a"]), ("kept", dr.LATENCY_HELD)),
        ]
        for got, want in cases:
            self.assertEqual(got, want)

    def test_kept_only_with_a_measured_gain_where_it_aimed(self):
        # The owner's choice of 2026-12-14 (the outside review: the design kept an edit with nothing faster,
        # and the pull request said otherwise). The same answers from a stored table, with nothing slower and
        # nothing faster, is undecided, with its own reason.
        k = dr.latency_keep
        flat = {**self.OK, "faster": [], "typical": {"before_ms": 200.0, "after_ms": 198.0, "noise_ms": 0.0,
                                                     "move": "within"}}
        self.assertEqual(k(flat, answered=self.TABLE, aimed=["a"]), ("undecided", "no_measured_gain"))
        self.assertEqual(dr.REASONS["no_measured_gain"][0], "undecided")
        # A gain on a query it was not aimed at is not the gain it was made for.
        other = {**flat, "faster": [{**self.FASTER_A, "qid": "b"}]}
        self.assertEqual(k(other, answered=self.TABLE, aimed=["a"]), ("undecided", "no_measured_gain"))
        self.assertEqual(k({**flat, "faster": [self.FASTER_A]}, answered=self.TABLE, aimed=["a"]),
                         ("kept", dr.LATENCY_HELD))
        # With no query named, the workload's typical query decides, and one faster query does not.
        self.assertEqual(k({**flat, "faster": [self.FASTER_A]}, answered=self.TABLE), ("undecided", "no_measured_gain"))
        self.assertEqual(k({**flat, "typical": {**flat["typical"], "after_ms": 50.0, "move": "faster"}},
                           answered=self.TABLE), ("kept", dr.LATENCY_HELD))
        self.assertEqual(k({k_: v for k_, v in flat.items() if k_ != "typical"}, answered=self.TABLE),
                         ("undecided", "no_measured_gain"))
        self.assertEqual((dr.measured_gain(self.OK, ["a"]), dr.measured_gain(self.OK), dr.measured_gain(flat, ["a"])),
                         (["a"], [dr.TYPICAL], []))

    def test_the_order_of_the_tests_stays(self):
        # Aborted or simulated first; changed answers before anything about speed; slower before the gain.
        k = dr.latency_keep
        gain = self.OK
        self.assertEqual(k(gain, answered=self.TABLE, aimed=["a"], aborted=True, simulated=True), ("undecided", "aborted"))
        self.assertEqual(k({**gain, "rows_changed": ["a"]}, answered=self.TABLE, aimed=["a"], simulated=True),
                         ("undecided", "simulated"))
        self.assertEqual(k({**gain, "rows_changed": ["b"]}, answered=self.TABLE, aimed=["a"]), ("dropped", "rows_changed"))
        self.assertEqual(k({**gain, "slower": [{"qid": "b"}]}, answered=self.TABLE, aimed=["a"]), ("dropped", "slower"))
        # No gain is read last: every other reason a candidate is undecided is said before it.
        flat = {**gain, "faster": []}
        self.assertEqual(k({**flat, "missing": ["c"]}, answered=self.TABLE, aimed=["a"]), ("undecided", "answers_unchecked"))
        self.assertEqual(k(flat, answered={"a": None}, aimed=["a"]), ("undecided", "answerer_unknown"))
        self.assertEqual(k(flat, answered={"a": "live"}, aimed=["a"]), ("undecided", "none_from_storage"))

    def test_a_query_is_faster_only_beyond_its_noise_whatever_answered_it(self):
        # A stored table gets no allowance for being slower. A gain is held to the query's noise all the
        # same: 400 -> 250 ms is beyond the band and the floor, and no gain for a query that moves 176 ms
        # with nothing changed.
        self.assertEqual(dr.query_move(400, 250, 0.2, 30, 176.0, "table"), ("within", 176.0))
        self.assertEqual(dr.query_move(400, 155, 0.2, 30, 176.0, "table"), ("faster", 176.0))
        self.assertEqual(dr.query_move(400, 250, 0.2, 30, None, "table"), ("faster", 0.0))
        self.assertEqual(dr.query_move(155, 192, 0.2, 30, 176.0, "table"), ("slower", 0.0))
        self.assertEqual(dr.query_move(155, 192, 0.2, 30, 176.0, "live"), ("within", 176.0))
        self.assertEqual(dr.LATENCY_RULE_VERSION, 4)

    def test_the_speed_test(self):
        # Beyond the band (20%) and the floor (30 ms, the owner's ruling L4) both.
        self.assertEqual(dr.MIN_DELTA_MS, 30.0)
        self.assertEqual([dr.speed(200, 250), dr.speed(100, 125), dr.speed(200, 230), dr.speed(200, 150)],
                         ["slower", "within", "within", "faster"])
        # An old time of 0 has no share to move by: the floor decides alone.
        self.assertEqual([dr.speed(0, 5000), dr.speed(0, 30), dr.speed(0, 0)], ["slower", "within", "within"])
        # A set may set its own floor: 100 ms suits a warehouse.
        self.assertEqual(dr.speed(200, 290, min_delta_ms=100), "within")

    def test_a_move_must_pass_the_noise_measured_on_that_query(self):
        # FeederWatch run 1: drill-CA-ON moved 155 -> 192 ms with the tables,
        # and 155 -> 331 ms between two replays of the unchanged model.
        self.assertEqual(dr.speed(155, 192, 0.2, 30), "slower")
        self.assertEqual(dr.speed(155, 192, 0.2, 30, noise_ms=176), "within")
        self.assertEqual(dr.speed(155, 400, 0.2, 30, noise_ms=176), "slower")
        self.assertEqual(dr.speed(400, 155, 0.2, 30, noise_ms=176), "faster")

    def test_only_a_query_answered_live_is_allowed_its_noise(self):
        # The noise was measured on the live path, so it says nothing about a
        # stored table's: a query a table answered is held to the band and
        # the floor alone, as before.
        self.assertEqual(dr.noise_allowance(176.0, "live"), 176.0)
        self.assertEqual(dr.noise_allowance(176.0, "table"), 0.0)
        self.assertEqual(dr.noise_allowance(176.0, None), 0.0)
        self.assertEqual(dr.noise_allowance(None, "live"), 0.0)
        self.assertEqual(dr.REASONS[dr.LATENCY_HELD][0], "kept")

    def test_only_a_live_query_with_the_same_sql_on_both_sides_is_untouched(self):
        # The owner's ruling L5. No SQL recorded on a side (None) is not
        # assumed the same.
        self.assertTrue(dr.untouched("live", "live", True))
        self.assertEqual([dr.untouched("live", "live", False), dr.untouched("live", "live", None),
                          dr.untouched("live", "table", True), dr.untouched("table", "live", True),
                          dr.untouched(None, "live", True)], [False] * 5)
        totals = {"base_answered": {"a": "live", "b": "live", "c": "live"},
                  "answered": {"a": "live", "b": "table", "c": "live"}, "sql_same": {"a": True, "b": True, "c": None}}
        self.assertEqual(dr.untouched_queries(totals), ["a"])
        self.assertEqual(dr.control_words({"a": 623.0, "c": -40.0}),
                         "2 queries the change cannot have touched moved by up to 623 ms: the machine's noise")
        self.assertIsNone(dr.control_words({}))
        from boxes import decide
        self.assertEqual(decide.replay_rule()["version"], dr.LATENCY_RULE_VERSION)

    def test_every_query_left_out_of_the_comparison_is_named_with_why(self):
        # FeederWatch run 3: heavy-state-profile's rows differ from call to call, so it was neither untouched nor
        # compared, and nothing said so.
        cmp_ = {"unstable": ["heavy-state-profile"], "set_aside": ["a"], "rows_unverifiable": ["b"],
                "query_changed": ["c"], "fixed": ["d"], "not_timed": ["e"]}
        self.assertEqual(dr.left_out(cmp_), {"heavy-state-profile": "unstable", "a": "data_moved",
                                             "b": "unverifiable", "c": "undecided", "d": "undecided",
                                             "e": "not_timed"})
        self.assertEqual(dr.left_out_words({"heavy-state-profile": "unstable"}),
                         "1 query left out of the comparison: heavy-state-profile (its rows differ from call to "
                         "call: the query is not deterministic)")
        self.assertEqual(dr.left_out_words({"x": "unstable", "a": "data_moved", "y": "unstable"}),
                         "3 queries left out of the comparison: x, y (its rows differ from call to call: the query "
                         "is not deterministic); a (its source's data moved between the replays)")
        self.assertIsNone(dr.left_out_words({}))
        # The app reads the same words.
        self.assertEqual(dr.app_rules()["left_out"], dr.LEFT_OUT_WORDS)


    def test_the_app_reads_the_latency_objective_from_the_simulator(self):
        # FeederWatch run 3: the Options card said the simulator cut the slowest 5% most, while its first aim
        # is the share of runs over one second.
        import simulate
        self.assertEqual(dr.app_rules()["latency_objective"],
                         {"aims": list(simulate.LATENCY_AIMS), "slow_query_ms": simulate.SLOW_QUERY_MS})
        self.assertEqual(simulate.LATENCY_AIMS, ("slow_share", "p95", "p50"))

    def test_a_query_s_noise_is_the_largest_move_measured_with_nothing_changed(self):
        # FeederWatch run 2: state-season-top3 moved 968 ms between two base
        # replays, but its three timed calls in the confirm ranged 7487 to
        # 10421 ms: one pair of replays was too few samples.
        s = dr.spread
        self.assertEqual(dr.query_noise(s([5406, 6374]), s([6301, 6423, 6374]), s([8529, 7487, 10421])), 2934)
        # Every replay of the unchanged model counts, not the newest pair.
        self.assertEqual(dr.query_noise(s([2311, 2124, 2202]), s([2124, 2065, 2660]), s([2810, 2670, 2747])), 595)
        # One timed call, or one replay, has no spread: it adds nothing.
        self.assertEqual(dr.query_noise(s([155]), s([155]), s([192])), 0.0)
        self.assertEqual(dr.query_noise(None, None, 40.0), 40.0)
        self.assertEqual(dr.spread([135, 155, 163]), 28)
        self.assertIsNone(dr.spread([155]))


class ReplaysAgree(unittest.TestCase):
    """The scheduled routine's rule over the Decisions of its replays of one edit."""

    def test_kept_only_when_every_one_of_two_replays_kept_it(self):
        kept, short = ("kept", dr.LATENCY_HELD), ("undecided", "no_measured_gain")
        self.assertEqual(dr.replays_agree([kept, kept]), ("kept", dr.LATENCY_HELD, None))
        self.assertEqual(dr.replays_agree([kept]), ("undecided", "more_runs", None))
        self.assertEqual(dr.replays_agree([]), ("undecided", "more_runs", None))
        self.assertEqual(dr.replays_agree([kept, short]), ("undecided", "no_measured_gain", 2))

    def test_a_drop_on_either_replay_drops_it_whatever_the_other_said(self):
        kept, unsure, drop = ("kept", dr.LATENCY_HELD), ("undecided", "simulated"), ("dropped", "rows_changed")
        self.assertEqual(dr.replays_agree([kept, drop]), ("dropped", "rows_changed", 2))
        self.assertEqual(dr.replays_agree([unsure, drop]), ("dropped", "rows_changed", 2))
        self.assertEqual(dr.replays_agree([drop]), ("dropped", "rows_changed", 1))

    def test_a_replay_is_decided_by_the_band_and_floor_it_compared_with(self):
        self.assertEqual(dr.bounds_of({"latencyBand": 0.3, "minDeltaMs": 9}), (0.3, 9.0))
        self.assertEqual(dr.bounds_of({}), (dr.LATENCY_BAND, dr.MIN_DELTA_MS))
        self.assertEqual(dr.bounds_of(None), (dr.LATENCY_BAND, dr.MIN_DELTA_MS))


RULES_HOLD = {k: {"ok": True, "detail": "holds"} for k in (
    "twice", "targets tried", "regressions", "score rises", "no held-out question broke", "both splits", "one change")}


def quality(r, explanation="", earlier=None, final=False, covers=None):
    """One quality candidate decided as every caller decides it: the answer rule (decide.answer_rule) over
    the keep rule's reading `r` of a pooled Comparison. Returns what a caller reads of the Decision."""
    from boxes import decide, keep_answer, values
    c = values.Comparison(instrument="answer", workload_version="", search_mode="", base_scorecard_id="",
                          candidate_scorecard_id="", base_subject_id="", candidate_subject_id="", items=[],
                          base_totals={}, candidate_totals={})
    rule = decide.answer_rule(final, explanation, earlier, covers, keep_answer.extra_rules(r))
    d = decide.decide(c, rule, [], "cd-1", keep=r)
    want = {"dropped": False, "undecided": None}.get(d.result, True)
    return {"result": d.result, "reason": decide.reason_code(d), "failed": keep_answer.failed_codes(d.conditions),
            "detail": "; ".join(x["detail"] for x in d.conditions if x["held"] is want),
            "explain": keep_answer.fired(r, rule["conditions"][0]["params"])[0]}


class DecideQuality(unittest.TestCase):
    KEPT = {"result": "kept", "reason": "keep_rule_held", "rules": RULES_HOLD, "explain": {}}

    def test_each_branch(self):
        d = quality
        self.assertEqual((d(self.KEPT)["result"], d(self.KEPT)["reason"]), ("kept", "keep_rule_held"))
        rej = {"result": "dropped", "reason": "score_rises",
               "rules": {**RULES_HOLD, "score rises": {"ok": False, "detail": "net 0"}}}
        self.assertEqual((d(rej)["result"], d(rej)["reason"], d(rej)["failed"]), ("dropped", "score_rises", ["score_rises"]))
        # A rule the reading holds beside accept's own (the replay's) is a condition too: it is never left out.
        more_rules = {**rej, "rules": {**rej["rules"], "rows held": {"ok": False, "detail": "1 changed"}}}
        self.assertEqual(d(more_rules)["failed"], ["score_rises", "rows_held"])
        halt = {"result": "undecided", "reason": "doubted_golden", "doubtedGoldens": ["q7"], "haltWhy": "it hinges",
                "rules": {**RULES_HOLD, "score rises": {"ok": None, "detail": "hinges on a doubted golden"}}}
        self.assertEqual((d(halt)["result"], d(halt)["reason"]), ("undecided", "doubted_golden"))
        self.assertIn("it hinges", d(halt)["detail"])
        more = {"result": "undecided", "reason": "more_runs",
                "rules": {**RULES_HOLD, "targets tried": {"ok": None, "detail": "x"}}}
        self.assertEqual((d(more)["result"], d(more)["reason"]), ("undecided", "more_runs"))
        self.assertEqual(d(more, final=True)["reason"], "targets_tried")
        # A rule the reading does not hold could not be read: never read as held.
        self.assertEqual(d({"result": "kept", "rules": {"twice": {"ok": True, "detail": "2"}}})["result"], "undecided")
        fired = {**self.KEPT, "explain": {"easy_lost": ["q3"]}}
        self.assertEqual(d(fired)["reason"], "needs_reason")                       # nobody to write it
        self.assertEqual(d(fired, explanation="too short")["reason"], "needs_reason")
        self.assertEqual(d(fired, explanation="the loss is a judge that flips on that one")["result"], "kept")
        # The owner's ruling Q1: a lot of movement asks for judgement, not a
        # sentence. The reason defends each lost question, by its id.
        moved = {**self.KEPT, "explain": {"movement": ["q3", "q12"]}}
        got = d(moved, explanation="it reads the fiscal year everywhere now; the losses are calendar readings")
        self.assertEqual(got["reason"], "needs_reason")
        self.assertIn("name each lost question by its id: q3, q12", got["detail"])
        self.assertIn("not named: q3, q12", got["detail"])
        self.assertEqual(d(moved, explanation="q3 and q12 read the calendar year, which the golden "
                                              "does not ask for")["result"], "kept")
        self.assertEqual(d(moved, explanation="q3 read the calendar year, as q12 does not")["result"], "kept")
        self.assertEqual(d(moved, explanation="q30 and q120 read the calendar year everywhere")["reason"],
                         "needs_reason")                                         # q3 is not q30
        # The flip trigger: an earlier kept edit gained q1, and this one fails it on every try.
        flipped = {**self.KEPT, "questions": [{"qid": "q1", "candidateAttempts": 3, "candidateFails": 3,
                                               "candidateFailures": 3}]}
        self.assertEqual(d(flipped, earlier={"gained": {"q1": "c1"}, "lost": {}})["explain"], {"flip": ["q1"]})
        self.assertEqual(d(flipped, earlier={"gained": {"q1": "c1"}, "lost": {}})["reason"], "needs_reason")
        self.assertEqual(d(flipped)["reason"], "keep_rule_held")

    def test_an_edit_kept_at_search_beneath_it_that_lost_a_question_drops_it_too(self):
        # Its answer check measured the edits kept at search too, and nothing tells which edit lost a question.
        lost = {**self.KEPT, "score": {"gained": ["q1", "q2"], "lost": ["q3"], "net": 1}}
        got = quality(lost, covers=["c1"])
        self.assertEqual((got["result"], got["reason"], got["failed"]),
                         ("dropped", "lost_with_search_edits", ["lost_with_search_edits"]))
        self.assertEqual(quality(lost)["result"], "kept")                # with no edit beneath it, its own rule
        self.assertEqual(quality({**self.KEPT, "score": {"lost": []}}, covers=["c1"])["result"], "kept")
        # Its own rule dropped it first: that is its reason.
        both = {**lost, "result": "dropped", "rules": {**RULES_HOLD, "score rises": {"ok": False, "detail": "net 0"}}}
        self.assertEqual(quality(both, covers=["c1"])["reason"], "score_rises")
        # While the keep rule waits for reruns, the edits beneath it are not read.
        waiting = {**lost, "result": "undecided", "rules": {**RULES_HOLD, "targets tried": {"ok": None, "detail": "x"}}}
        self.assertEqual((quality(waiting, covers=["c1"])["result"], quality(waiting, covers=["c1"])["reason"]),
                         ("undecided", "more_runs"))

    def reviewers_case(self, base_h=(2, 0, 2), cand_h=(0, 2, 2), **kw):
        """Working 0 of 2 -> 2 of 2, and a held-out question h, read as a confirm check reads it (final)."""
        from boxes import keep_answer
        return keep_answer.keep({"w": "dev", "h": "holdout"}, {"w": (0, 2, 2), "h": base_h},
                                {"w": (2, 0, 2), "h": cand_h}, ["w", "h"], ["w"], candidates=2, final=True, **kw)

    def test_an_unresolved_held_out_question_is_undecided_at_confirm_never_kept(self):
        # The outside review of 2026-12-14, P1-1: held-out 2 of 2 before and 0 of 2 with the edits. The
        # holdout rule could not say (a stable pass needs three base tries) and the confirm said KEPT, for
        # edits kept at search and for any other: an unread condition read as passed.
        from boxes import keep_answer
        r = self.reviewers_case()
        self.assertIsNone(r["rules"][keep_answer.HOLDOUT_RULE]["ok"])
        self.assertEqual(r["heldOutShort"], {"h": 1})
        for search_kept in (True, False):
            d = dr.confirm_quality(r, search_kept=search_kept)
            self.assertEqual((d["result"], d["reason"], d["rerun"]),
                             ("undecided", "held_out_short", {"baseline": {"h": 1}}), search_kept)
            self.assertEqual(d["detail"], "1 held-out question passed every try before and failed with the edits, "
                                          "and had too few tries before to say it always passed: 1 more try of it "
                                          "on the model before the edits would settle it")
        self.assertEqual(dr.REASONS["held_out_short"][0], "undecided")

    def test_a_held_out_question_with_no_verdict_with_the_edits_is_undecided_never_kept(self):
        # It passed every try before and every try with the edits was void (out of turns, say): nothing says
        # it held. The holdout rule read "none failed", and a confirm of edits kept at an answer check said kept.
        from boxes import keep_answer
        r = self.reviewers_case(base_h=(3, 0, 3), cand_h=(0, 0, 0), measured={"w": 2, "h": 2})
        self.assertIs(r["rules"][keep_answer.HOLDOUT_RULE]["ok"], True)
        self.assertEqual(r["heldOutUnmeasured"], ["h"])
        for search_kept in (True, False):
            d = dr.confirm_quality(r, search_kept=search_kept)
            self.assertEqual((d["result"], d["reason"]), ("undecided", "held_out_unmeasured"), search_kept)
            self.assertEqual(d["detail"], "1 held-out question passed every try before and got no verdict on any "
                                          "try with the edits, so nothing says it held: an agent reads why "
                                          "each try was void, then the confirm check is measured again")
        self.assertEqual(dr.REASONS["held_out_unmeasured"][0], "undecided")
        # A held-out question that broke still drops them, whatever else was not measured.
        both = {**r, "rules": {**r["rules"], keep_answer.HOLDOUT_RULE: {"ok": False, "detail": "h2"}}}
        self.assertEqual(dr.confirm_quality(both, search_kept=False)["result"], "dropped")

    def test_an_aimed_question_with_no_verdict_with_the_edits_is_undecided_at_confirm_never_kept(self):
        # The second review: a decision says kept only when the evidence holds what the edits aimed at. The
        # confirm check read the score and the holdout, never the aims: an aimed question with no verdict
        # on any try with the edits (void on each, or left out of the selection) was confirmed with the rest.
        from boxes import keep_answer
        split = {"w": "dev", "v": "dev", "h": "holdout"}
        base = {"w": (0, 2, 2), "v": (0, 2, 2), "h": (3, 0, 3)}
        void = keep_answer.keep(split, base, {"w": (2, 0, 2), "v": (0, 0, 0), "h": (2, 0, 2)}, ["w", "v", "h"],
                                ["w", "v"], candidates=2, final=True, measured={"w": 2, "v": 2, "h": 2})
        left_out = keep_answer.keep(split, base, {"w": (2, 0, 2), "h": (2, 0, 2)}, ["w", "h"], ["w", "v"],
                                    candidates=2, final=True, measured={"w": 2, "h": 2})
        for r in (void, left_out):
            for search_kept in (True, False):
                d = dr.confirm_quality(r, search_kept=search_kept, aims=["w", "v"])
                self.assertEqual((d["result"], d["reason"]), ("undecided", "aimed_unmeasured"), search_kept)
                self.assertEqual(d["detail"], "1 question the edits aimed at got no verdict on any try with them, "
                                              "so nothing says how they answer it (v): an agent reads why each "
                                              "try was void or left out, then the confirm check is measured again")
        # Every aimed question measured: decided as before.
        self.assertEqual(dr.confirm_quality(void, search_kept=True, aims=["w"])["reason"], "search_gain_held")
        # A condition that failed still drops them, whatever was not measured.
        lost = {**void, "score": {**void["score"], "lost": ["x"]}}
        self.assertEqual(dr.confirm_quality(lost, search_kept=True, aims=["w", "v"])["result"], "dropped")
        # An aimed question set aside (its golden changed) is not aimed.
        aside = {**void, "setAside": ["v"]}
        self.assertEqual(dr.confirm_quality(aside, search_kept=True, aims=["w", "v"])["result"], "kept")

    def test_the_missing_tries_settle_it_either_way(self):
        # One more base try: a third pass makes it a stable pass that broke; a fail shows it was never stable.
        broke = dr.confirm_quality(self.reviewers_case(base_h=(3, 0, 3)), search_kept=False)
        self.assertEqual((broke["result"], broke["reason"]), ("dropped", "no_held_out_question_broke"))
        fine = dr.confirm_quality(self.reviewers_case(base_h=(2, 1, 3)), search_kept=False)
        self.assertEqual((fine["result"], fine["reason"], fine.get("rerun")), ("kept", "confirm_held", None))

    def test_every_condition_the_confirm_reads_is_three_valued(self):
        ok, no = {"ok": True, "detail": ""}, {"ok": None, "detail": "could not be read"}
        full = {"score rises": ok, "no held-out question broke": ok, "regressions": ok}
        cq = lambda rules_, score=None, **kw: dr.confirm_quality(  # noqa: E731
            {"rules": rules_, "score": score or {"lost": [], "net": 1}, **kw.pop("more", {})}, **kw)
        # An unread score: kept neither for a gain it did not show nor for no harm.
        d = cq({**full, "score rises": no}, search_kept=False)
        self.assertEqual((d["result"], d["reason"], d.get("rerun")), ("undecided", "score_unread", None))
        self.assertIn("could not be read", d["detail"])
        # Edits kept at search are kept when no question was lost: a question that passed before and got no
        # verdict with them (the regressions rule, unread) may have been lost.
        self.assertEqual(cq({**full, "regressions": no}, search_kept=True)["reason"], "regressions")
        self.assertEqual(cq({**full, "regressions": no}, search_kept=False)["result"], "kept")
        # A doubted golden the holdout or the score hinges on: a person repairs it first.
        for rule in ("no held-out question broke", "score rises"):
            d = cq({**full, rule: no}, search_kept=False, more={"doubtedGoldens": ["h"], "haltWhy": "hinges"})
            self.assertEqual((d["result"], d["reason"]), ("undecided", "doubted_golden"), rule)
        # A rule the result does not hold was not read either.
        d = cq({"score rises": ok}, search_kept=False)
        self.assertEqual((d["result"], d["reason"]), ("undecided", "held_out_short"))
        # A failed condition still drops it, whatever else is unread.
        d = cq({**full, "score rises": {"ok": False, "detail": "net +0"}, "no held-out question broke": no},
               search_kept=False)
        self.assertEqual((d["result"], d["reason"]), ("dropped", "score_rises"))
        for code in ("held_out_short", "score_unread"):
            self.assertEqual(dr.REASONS[code][0], "undecided")

    def test_rerun_plan_is_one_for_both_paths(self):
        self.assertEqual(dr.rerun_plan({"a": 4, "b": 1}), [["a", "b"], ["a"], ["a"]])
        self.assertEqual(dr.rerun_plan({}), [])

    def test_the_confirm_check_asks_search_kept_edits_for_no_harm_and_others_for_a_gain(self):
        # The paid run's confirm check: net 0, nothing lost, no holdout.
        rules = {"score rises": {"ok": False, "detail": "net +0"}, "no held-out question broke": {"ok": True}}
        flat = {"gained": [], "lost": [], "net": 0}
        cq = lambda rules_, score, **kw: dr.confirm_quality({"rules": rules_, "score": score}, **kw)  # noqa: E731
        kept = cq(rules, flat, search_kept=True)
        self.assertEqual((kept["result"], kept["reason"]), ("kept", "search_gain_held"))
        self.assertEqual(cq(rules, flat, search_kept=False)["reason"], "score_rises")
        lost = cq(rules, {**flat, "lost": ["q3"]}, search_kept=True)
        self.assertEqual((lost["result"], lost["reason"], lost["detail"]), ("dropped", "lost_at_confirm", "lost q3"))
        held = {**rules, "no held-out question broke": {"ok": False, "detail": "h1"}}
        self.assertEqual(cq(held, flat, search_kept=True)["reason"], "no_held_out_question_broke")
        self.assertEqual(cq({"score rises": {"ok": True}, "no held-out question broke": {"ok": True}}, {"net": 2},
                            search_kept=False),
                         {"result": "kept", "reason": "confirm_held",
                          "detail": "the score rises and no held-out question broke"})
        # Every decision ends with a reason, a kept one too, and each kept code is a kept reason with words.
        for code in dr.KEPT_REASON.values():
            self.assertEqual(dr.REASONS[code][0], "kept", code)
        self.assertEqual(quality(self.KEPT)["reason"], "keep_rule_held")
        self.assertIn("lost no question", dr.words("kept", "search_gain_held"))


class LoopRules(unittest.TestCase):
    def test_undecided_is_tried_and_not_a_drop(self):
        self.assertEqual(lr.dropped_in_a_row(["dropped", "undecided", "dropped"]), 2)
        self.assertEqual(lr.dropped_in_a_row(["dropped", "kept", "dropped"]), 1)
        self.assertEqual(lr.stops(tried=3, results=["dropped"] * 3, max_candidates=3, max_dropped=3),
                         ["candidates", "dropped"])
        self.assertEqual(lr.stops(tried=1, findings=[{"owner": "retrieval"}]), ["nothing_left"])
        self.assertEqual(lr.stops(tried=1, findings=[{"owner": "model"}], spent=5, cap=5), ["cost"])


class OneHome(unittest.TestCase):
    def test_no_second_copy_of_a_rule_or_its_numbers(self):
        # Each pattern was a copy that now lives in the home: it must not come back.
        gone = {"query_replay.py": [r"DEFAULT_MIN_DELTA_MS", r"--repeats 5", r"repeats, 5"],
                "improve_mode.py": [r"RERUN_TRIES_MAX", r"total_ratio.*band", r"or 0\.2"],
                "flip_table.py": [r"or 0\.2\b"],
                "record.py": [r"^MAX_TRIES = ", r"^RERUNS = ", r"^MAX_RERUN_ROUNDS = ", r"^EXPLAIN_WORDS",
                              r"def accept_reasons"],
                "record_schema.py": [r"^EXPLAIN_WORDS"],
                "refusals.py": [r"^MAX_TRIES = "],
                "optimize.py": [r">= 20\b"],
                "routine.py": [r"default=3,", r"default=1,"],
                "boxes/keep_answer.py": [r"^MIN_ATTEMPTS", r"^REGRESSION_", r"^CHURN_LOST_PER_NET", r"^NUMBERS ="],
                "boxes/decide.py": [r"def speed\(", r"0\.2, 10\.0"],
                "boxes/search_loop.py": [r'"max_candidates": 10'],
                "boxes/loop_rules.py": [r"MODEL_OWNERS"],
                "../../eval-transcript-review/scripts/review_transcripts.py": [r'"platform"\)$'],
                "../../eval-answer/scripts/score_retrieval.py": [r'"(agent-skill|model)", "']}
        for f, patterns in gone.items():
            text = src(f)
            for pat in patterns:
                self.assertIsNone(re.search(pat, text, re.M), f"{f} holds a second copy: {pat}")

    def test_no_band_floor_or_tries_typed_outside_their_home(self):
        # Any script that mentions the band or the floor next to the built-in
        # 0.2 or 10 retyped it (box.py, build_speed_package.py and run_index.py
        # once did); and the app says the keep rule's tries from rules.json.
        literal = re.compile(r"(?<![\w.])(0\.2|10(\.0)?)(?![\w.])")
        files = [f for f in [*SCRIPTS.glob("*.py"), *SCRIPTS.glob("boxes/*.py")]
                 if not f.name.endswith("_test.py") and f.name not in ("decide_rules.py", "set_audit.py")]
        found = [f"{f.name}:{i}" for f in files for i, line in enumerate(f.read_text().splitlines(), 1)
                 if re.search(r"(?i)latency_?band|min_?delta", line) and literal.search(line)]
        self.assertEqual(found, [], "the band or the floor is typed outside boxes/decide_rules.py")
        public = SCRIPTS.parent / "templates" / "history-package" / "public"
        for name in ("app.js", "words.js", "guide.js"):
            text = (public / name).read_text()
            self.assertIsNone(re.search(r"\d+ tries a side|\(\d+ for a single target\)|\d+ tries here", text),
                              f"{name} types the keep rule's tries: read rule('min_tries')")

    def test_the_app_shows_the_numbers_the_set_uses(self):
        class Cfg:
            def get(self, section, key):
                return {"repeats": 5, "latency_band": 0.3, "min_delta_ms": 25}.get(key)
        got = dr.app_rules(Cfg())["numbers"]
        self.assertEqual((got["timed_repeats"], got["latency_band"], got["min_delta_ms"]), (5, 0.3, 25.0))
        plain = dr.app_rules()["numbers"]
        self.assertEqual((plain["latency_band"], plain["min_delta_ms"]), (dr.LATENCY_BAND, dr.MIN_DELTA_MS))

    def test_the_app_reads_the_rules_the_homes_write(self):
        committed = SCRIPTS.parent / "templates" / "history-package" / "public" / dr.APP_RULES_FILE
        self.assertEqual(committed.read_text(), dr.app_rules_text(),
                         "templates/history-package/public/rules.json is stale: write it again from "
                         "boxes/decide_rules.app_rules_text()")
        got = json.loads(committed.read_text())
        self.assertEqual((got["numbers"]["latency_band"], got["numbers"]["min_delta_ms"]),
                         (dr.LATENCY_BAND, dr.MIN_DELTA_MS))
        self.assertEqual(set(got["outcomes"]), set(dr.OUTCOMES))

    def test_the_app_looks_a_series_reading_up_and_the_table_is_the_rule(self):
        """The app holds no copy of compare_rules.series_reading: it looks a question's reading up by the
        outcomes its tries had. That is the rule only while the reading depends on which outcomes occurred and
        not on their order or count, so every sequence of up to four tries is held to the table."""
        import itertools
        from boxes import compare_rules, golden_rules, score_rules
        f = dr.app_rules()["framework"]
        # A try the judges left for a person is a try too; tries that were all left for one have no reading,
        # and no row in the table.
        names = [o["name"] for o in score_rules.TRY_OUTCOMES.values()] + [compare_rules.UNSURE_TRY]
        self.assertEqual(f["unsure_try"], compare_rules.UNSURE_TRY)
        for n in range(1, 5):
            for xs in itertools.product(names, repeat=n):
                self.assertEqual(f["series_of"].get("+".join(sorted(set(xs)))), compare_rules.series_reading(xs), xs)
        self.assertEqual(set(f["series_of"].values()), set(compare_rules.SERIES_READINGS))
        # Every label the answer page shows has its words here, from its home.
        self.assertEqual(f["awaiting_signoff"], compare_rules.AWAITING_SIGNOFF)
        self.assertEqual(f["route_checks"], score_rules.ROUTE_CHECKS)
        self.assertEqual(set(f["answer_search"]), {"complete", "short", "nothing_to_find", "not_checkable",
                                                   "stale_routes"})
        self.assertEqual(f["answer_search"]["nothing_to_find"], score_rules.SEARCH_OUTCOME_WORDS[score_rules.NO_ROUTE])
        self.assertEqual(f["rests_on"], golden_rules.RESTS_ON_WORDS)

    def test_the_app_says_the_search_rule_in_its_homes_words(self):
        from boxes import decide, loop_rules, score_rules, search_loop
        got = dr.app_rules()
        # Every condition of the search rule a decision can stop at has words, as R's events store its name.
        for cond in decide.SEARCH_RULE["conditions"]:
            self.assertIn(cond["name"], got["reasons"])
        self.assertEqual(got["reasons"]["search_undecided"]["result"], "undecided")
        s = got["search"]
        self.assertEqual(s["bar"], {k: loop_rules.SEARCH[k] for k in ("gain_points", "gain_items")})
        self.assertEqual((s["max_candidates"], s["no_gain_in_a_row"]),
                         (loop_rules.SEARCH["max_candidates"], loop_rules.SEARCH["no_gain_in_a_row"]))
        self.assertEqual(s["not_found_first_states"], loop_rules.NOT_FOUND_FIRST_STATES)
        self.assertEqual(s["found"], list(score_rules.SEARCH_FOUND))
        self.assertEqual(s["statuses"], score_rules.SEARCH_STATUS_WORDS)
        # Where a candidate was settled: every condition the search rule can stop at, its own kept reason and
        # the one an answer check leaves on an edit kept at search, each a reason with words. A reason the
        # keep rule or a latency check gives is never one of them.
        self.assertEqual(s["settled_at_search"], list(dr.SETTLED_AT_SEARCH))
        for cond in decide.SEARCH_RULE["conditions"]:
            self.assertIn(cond["name"], dr.SETTLED_AT_SEARCH)
        self.assertIn(dr.KEPT_REASON["search"], dr.SETTLED_AT_SEARCH)
        self.assertTrue(set(dr.SETTLED_AT_SEARCH) <= set(dr.REASONS))
        for code in ("keep_rule_held", "confirm_held", "score_rises", "lost_at_confirm", "latency_rule_held"):
            self.assertNotIn(code, dr.SETTLED_AT_SEARCH)
        self.assertEqual(s["settled"], dr.SETTLED_WORDS)
        # The parts of a run the app names, as the loop's rules say them.
        self.assertEqual(s["phases"], loop_rules.APP_PHASES)
        self.assertEqual(list(s["phases"]), ["start", "search", "answer"])



class ReviewedRules(unittest.TestCase):
    """What a review of the facts found (PR #2686)."""

    def test_the_tenth_change_of_a_run_is_numbered_after_the_second(self):
        got = dr.kind_numbers([{"candidate_id": f"261201_ab12_c{n}", "target": "t", "kind": "quality"}
                               for n in (10, 2, 1)])
        self.assertEqual(got, {"261201_ab12_c1": 1, "261201_ab12_c2": 2, "261201_ab12_c10": 3})

    def test_a_question_over_its_tries_is_read_one_way(self):
        for outcomes in (["pass"], ["pass", "fail"], ["fail"], ["unsure"], ["pass", "unsure"], [None, "pass"]):
            self.assertEqual(dr.question_reading(iter(outcomes)), cr.check_reading(list(outcomes))["reading"], outcomes)
        # A generator is read once: the reading of one right try is `every`, not `none`.
        self.assertEqual(cr.check_reading(o for o in ["pass"])["reading"], "every")

    def test_events_in_one_second_have_one_order_for_every_reader(self):
        es = [{"candidate_id": "c", "event": "dropped", "at": "2026-01-01T10:00:00"},
              {"candidate_id": "c", "event": "kept", "at": "2026-01-01T10:00:00"},
              {"candidate_id": "c", "event": "open", "at": "2026-01-01T10:00:00"}]
        ordered = sorted(es, key=dr.event_order)
        self.assertEqual([e["event"] for e in ordered], ["open", "kept", "dropped"])
        self.assertEqual((dr.standing(e["event"] for e in ordered), dr.newest_event(es)["event"]), ("dropped", "dropped"))
        self.assertEqual(dr.kept_changes(es), [])


if __name__ == "__main__":
    unittest.main()
