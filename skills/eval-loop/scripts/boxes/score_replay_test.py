"""The replay through the boxes: R measure --confirm's outcome on each referee
case (Compare, then decide_rules.latency_keep over the lists decide.replay_lists
reads back), with its result and reason code, and its rows kept when stored.
The outcomes are the ones query_replay.compare gave before it was removed."""
import dataclasses
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, decide_rules, measure_replay, score_replay, values
from boxes.store import Store, decision_reason

from query_replay_test import result  # noqa: E402

BAND, FLOOR = 0.2, 10.0


def row(qid, ms, sha="s1", source="orders", by="live", **kw):
    """query_replay_test's replay row, with what a real row also carries:
    what answered it (`by`: live, a table kind such as rollup, or None when
    the server did not say)."""
    return result(qid, ms, sha, source=source, served_by={"kind": by} if by else None,
                  served_from=(["none"] if by == "live" else ["storage"] if by else []), **kw)


def items_of(rows):
    return [{"qid": r["qid"], "query": r["query"], "givens": r["givens"], "modelPath": "m.malloy", "count": 1}
            for r in rows]


def boxes_outcome(old, new, before=None, after=None, readable=True, aims=(), rewritten=None, expected=None,
                  noise=None):
    """Measure (from the rows), Score, Compare and Decide: (result, reason code), and the Decision.
    `noise`: the rows of other replays of the base's model (one list, or a list of lists)."""
    w = values.Workload(set_name="t", version="v1", items=items_of(old))
    base = measure_replay.measurement_of(w.items, old, before or {}, "sb-base", w.id, "t0", "t1")
    cand = measure_replay.measurement_of(items_of(new), new, after or {}, "sb-cand", w.id, "t2", "t3")
    k = score_replay.goldens(base if readable else None, w.id)
    bsc = score_replay.score(base, k, w)
    c = compare.compare(bsc, score_replay.score(cand, k, w, rewritten=rewritten, expected=expected))
    if noise is not None:
        lists = noise if noise and isinstance(noise[0], list) else [noise]
        others = [score_replay.score(measure_replay.measurement_of(w.items, rows, before or {}, "sb-base", w.id,
                                                                   f"t{4 + n}", f"t{5 + n}"), k, w)
                  for n, rows in enumerate(lists)]
        csc = score_replay.score(cand, k, w, rewritten=rewritten, expected=expected)
        c = compare.with_noise(c, bsc, others, csc, runs=[f"n{n}" for n in range(len(lists))])
    d = decide.decide(c, decide.replay_rule(BAND, FLOOR, False), list(aims), "cd-1")
    return (d.result, decision_reason(d) or None), d


BASE = [row("a", 100), row("b", 200), row("c", 300, source="users")]
T = "rollup"  # a stored table answered it
CASES = {
    # No query is named in these, so the gain the keep rule asks for is the typical query's (b, the middle one).
    "confirmed": (BASE, [row("a", 50, by=T), row("b", 100, by=T), row("c", 300, source="users")], None, None),
    # The same answers from a stored table, nothing slower, and the typical query no faster.
    "no measured gain": (BASE, [row("a", 50, by=T), row("b", 205), row("c", 300, source="users")], None, None),
    "slower": (BASE, [row("a", 50, by=T), row("b", 400), row("c", 300, source="users")], None, None),
    "answers changed, and slower": (BASE, [row("a", 50, "s2", by=T), row("b", 400), row("c", 300, source="users")],
                                    None, None),
    "a query now fails": (BASE, [row("a", None, None, error="HTTP 500"), row("b", 200, by=T),
                                 row("c", 300, source="users")], None, None),
    "a query went missing": (BASE, [row("a", 100, by=T), row("b", 200)], None, None),
    # a's source moved: a is set aside, and b, on a source that did not
    # move, is still found slower.
    "data moved under one query, and another slower": (
        [row("a", 100), row("b", 200, source="users"), row("c", 300, source="users")],
        [row("a", 50, "s2", by=T), row("b", 400, source="users"), row("c", 300, source="users")],
        {"orders": 500, "users": 9}, {"orders": 520, "users": 9}),
    # a's source moved and its rows held: a is still set aside, so its slower
    # time is not read (Score marks it data_moved).
    "data moved under a query whose rows held": (
        [row("a", 100), row("b", 200, source="users"), row("c", 300, source="users")],
        [row("a", 400, by=T), row("b", 200, source="users"), row("c", 300, source="users")],
        {"orders": 500, "users": 9}, {"orders": 520, "users": 9}),
    # Every query ran live: no stored table answered anything.
    "no stored table answered": (BASE, [row("a", 50), row("b", 200), row("c", 300, source="users")], None, None),
    # The server said nothing about what answered.
    "the server did not say what answered": (
        BASE, [row("a", 50, by=None), row("b", 200, by=None), row("c", 300, source="users", by=None)], None, None),
}
# Cases with more inputs: (old, new, before, after, aims, rewritten, expected).
MORE = {
    # The candidate rewrote a's caller on purpose: compared across the rewrite.
    "a declared rewrite": (BASE, [{**row("a", 50, by=T), "query": "run: s -> a_stored"}, row("b", 200),
                                  row("c", 300, source="users")], None, None, ("a",), {"a"}, None),
    # The same rewrite, not declared: its answer cannot be compared.
    "an undeclared rewrite": (BASE, [{**row("a", 50, by=T), "query": "run: s -> a_stored"}, row("b", 200),
                                     row("c", 300, source="users")], None, None, (), None, None),
    # A replay narrowed to a and b: c, which it did not set out to run, is not missing.
    "a narrowed replay": (BASE, [row("a", 50, by=T), row("b", 200)], None, None, (), None, {"a", "b"}),
    # Aimed at b, which ran live: no stored table answered what it was aimed at.
    "aimed at a query that ran live": (BASE, [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")],
                                       None, None, ("b",), None, None),
    "aimed at a query a table answered": (BASE, [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")],
                                          None, None, ("a",), None, None),
}


class Referee(unittest.TestCase):
    def test_each_case_reaches_todays_outcome(self):
        got = {}
        for name, (old, new, before, after) in CASES.items():
            got[name] = boxes_outcome(old, new, before, after)[0]
        new = [row("a", 50, by=T), *BASE[1:]]
        got["undecided: the comparison could not be read"] = boxes_outcome(BASE, new, readable=False)[0]
        for name, (old, new, before, after, aims, rewritten, expected) in MORE.items():
            got[name] = boxes_outcome(old, new, before, after, aims=aims, rewritten=rewritten, expected=expected)[0]
        want = {
            "confirmed": ("kept", "latency_rule_held"),
            "no measured gain": ("undecided", "no_measured_gain"),
            "slower": ("dropped", "slower"),
            "answers changed, and slower": ("dropped", "rows_changed"),
            "a query now fails": ("dropped", "query_failed"),
            "a query went missing": ("undecided", "answers_unchecked"),
            "data moved under one query, and another slower": ("dropped", "slower"),
            # a is set aside, so its slower time is not read. Nothing else got faster: no gain to keep.
            "data moved under a query whose rows held": ("undecided", "no_measured_gain"),
            "no stored table answered": ("undecided", "none_from_storage"),
            "the server did not say what answered": ("undecided", "answerer_unknown"),
            "undecided: the comparison could not be read": ("undecided", "compare_unreadable"),
            "a declared rewrite": ("undecided", "needs_approval"),  # its gain needs callers to change
            # Its text changed (query_changed), so it was never compared, and a
            # stored table answered it: the owner's ruling L3, undecided.
            "an undeclared rewrite": ("undecided", "answers_unchecked"),
            "a narrowed replay": ("kept", "latency_rule_held"),
            "aimed at a query that ran live": ("undecided", "none_from_storage"),
            "aimed at a query a table answered": ("kept", "latency_rule_held")}
        self.assertEqual(got, want)

    def test_the_comparison_carries_what_answered_the_rewrite_and_the_narrowing(self):
        old, new = MORE["a declared rewrite"][:2]
        w = values.Workload(set_name="t", version="v1", items=items_of(old))
        base = measure_replay.measurement_of(w.items, old, {}, "sb-base", w.id, "t0", "t1")
        k = score_replay.goldens(base, w.id)

        def cand(rows, **kw):
            m = measure_replay.measurement_of(items_of(rows), rows, {}, "sb-cand", w.id, "t2", "t3")
            return compare.compare(score_replay.score(base, k, w), score_replay.score(m, k, w, **kw))
        c = cand(new, rewritten={"a"})
        self.assertEqual((c.candidate_totals["answered"], c.candidate_totals["rewritten"],
                          c.candidate_totals["narrowed_to"]),
                         ({"a": "table", "b": "live", "c": "live"}, ["a"], None))
        c = cand(MORE["a narrowed replay"][1], expected={"a", "b"})
        self.assertEqual(([(i["qid"], i["candidate_status"]) for i in c.items], c.candidate_totals["narrowed_to"]),
                         ([("a", "same"), ("b", "same"), ("c", "undecided")], ["a", "b"]))

    def test_a_rewritten_query_that_was_named_counts_as_an_aim_and_one_that_was_not_is_set_aside(self):
        was = {**row("a", 900), "query": "run: s -> { group_by: g }"}
        new = [{**row("a", 50, by=T), "query": "run: per_g -> { select: g }"}, *BASE[1:]]
        for rewritten, want, moved in (({"a"}, ("undecided", "needs_approval"), "gained"), (set(), None, "set_aside")):
            c = self.with_shas([was, *BASE[1:]], new, rewritten)
            self.assertEqual(next(i["moved"] for i in c.items if i["qid"] == "a"), moved)
            d = decide.decide(c, decide.replay_rule(BAND, FLOOR, False), ["a"], "cd-1")
            if want:
                self.assertEqual((d.result, decision_reason(d)), want)
            else:
                self.assertNotEqual(d.result, "kept")

    @staticmethod
    def with_shas(old, new, rewritten):
        """The Comparison of two replays whose items carry a hash of their text, as a run's do."""
        def sha(sc, rows):
            text = {r["qid"]: r["query"] for r in rows}
            return dataclasses.replace(sc, items_version="v", items=[{**v, "item_sha": text[v["qid"]]} for v in sc.items])
        w = values.Workload(set_name="t", version="v1", items=items_of(old))
        base = measure_replay.measurement_of(w.items, old, {}, "sb-base", w.id, "t0", "t1")
        cand = measure_replay.measurement_of(items_of(new), new, {}, "sb-cand", w.id, "t2", "t3")
        k = score_replay.goldens(base, w.id)
        return compare.compare(sha(score_replay.score(base, k, w), old),
                               sha(score_replay.score(cand, k, w, rewritten=rewritten), new))

    def test_a_failed_or_simulated_replay_is_undecided_on_the_box_path_too(self):
        # The owner's ruling U6: as R measure --confirm decides it.
        broke = [row(q, None, None, error="HTTP 500") for q in ("a", "b")] + [row("c", 300, source="users", by=T)]
        self.assertEqual(boxes_outcome(BASE, broke)[0], ("undecided", "aborted"))
        sim = [{**row("a", 50, by=T), "served_by": {"kind": T, "mode": "simulated", "measuredOn": "live"}},
               row("b", 200), row("c", 300, source="users")]
        self.assertEqual(boxes_outcome(BASE, sim)[0], ("undecided", "simulated"))

    def test_a_replay_whose_run_says_simulated_is_simulated_whatever_its_rows_say(self):
        # A server simulating materialization can route no query to a table. The run's own pin says the mode
        # (query_replay's materializationMode), Measure keeps it, and Score's total is the one test of it.
        w = values.Workload(set_name="t", version="v1", items=items_of(BASE))
        rows = [row("a", 50, by=T), *BASE[1:]]
        for settings, want in (({measure_replay.MATERIALIZATION_MODE: "simulated"}, True),
                               ({measure_replay.MATERIALIZATION_MODE: "published"}, False), ({}, False)):
            m = measure_replay.measurement_of(w.items, rows, {}, "sb", w.id, "t0", "t1", settings)
            self.assertIs(score_replay.score(m, score_replay.goldens(m, w.id), w).totals["simulated"], want)

    def test_a_live_query_moving_less_than_its_own_noise_is_not_slower(self):
        # FeederWatch run 1: a query no table answered moved 155 -> 192 ms
        # with the tables, and 155 -> 331 ms between two replays of the
        # unchanged model. It dropped a 25x speedup.
        old = [row("a", 5000), row("drill", 155), row("c", 300, source="users")]
        new = [row("a", 20, by=T), row("drill", 192), row("c", 300, source="users")]
        noise = [row("a", 5200), row("drill", 331), row("c", 290, source="users")]
        self.assertEqual(boxes_outcome(old, new)[0], ("dropped", "slower"))
        got, d = boxes_outcome(old, new, noise=noise, aims=("a",))
        self.assertEqual(got, ("kept", "latency_rule_held"))
        self.assertEqual(d.lost, [])
        # Beyond its noise it is still slower.
        self.assertEqual(boxes_outcome(old, [*new[:1], row("drill", 600), new[2]], noise=noise, aims=("a",))[0],
                         ("dropped", "slower"))

    def test_a_query_s_noise_counts_every_base_replay_and_each_side_s_timed_calls(self):
        # FeederWatch run 2, candidate 1: state-season-top3 moved 6374 -> 8529
        # ms with the tables, 968 ms between the two base replays, and its
        # three timed calls in the confirm ranged 7487 to 10421 ms.
        def calls(qid, ms, lo, hi, **kw):
            return row(qid, ms, min_ms=lo, max_ms=hi, **kw)
        old = [row("a", 5000), calls("top3", 6374, 6301, 6423), row("c", 300, source="users")]
        new = [row("a", 20, by=T), calls("top3", 8529, 7487, 10421), row("c", 300, source="users")]
        first = [row("a", 5200), calls("top3", 5406, 5009, 5822), row("c", 290, source="users")]
        got, d = boxes_outcome(old, new, noise=first, aims=("a",))
        self.assertEqual(got, ("kept", "latency_rule_held"))
        # widespread-species: 2124 -> 2747 ms, base calls 2065 to 2660 (595),
        # replays 2311 and 2124 (187): slower than all of them by 28 ms.
        old = [row("a", 5000), calls("wide", 2124, 2065, 2660), row("c", 300, source="users")]
        new = [row("a", 20, by=T), calls("wide", 2747, 2670, 2810), row("c", 300, source="users")]
        first = [row("a", 5200), calls("wide", 2311, 2263, 2331), row("c", 290, source="users")]
        self.assertEqual(boxes_outcome(old, new, noise=first)[0], ("dropped", "slower"))
        # A third replay of the unchanged model that ran it at 2830 ms widens it.
        third = [row("a", 5100), calls("wide", 2830, 2800, 2860), row("c", 300, source="users")]
        self.assertEqual(boxes_outcome(old, new, noise=[first, third], aims=("a",))[0], ("kept", "latency_rule_held"))

    def test_a_query_a_table_answered_gets_no_noise_allowance(self):
        # The guard against a table making an answered query slower is the
        # band and the floor alone: noise measured live says nothing of it.
        old = [row("a", 100), row("b", 200), row("c", 300, source="users")]
        new = [row("a", 50, by=T), row("b", 300, by=T), row("c", 300, source="users")]
        noise = [row("a", 100), row("b", 400), row("c", 300, source="users")]
        self.assertEqual(boxes_outcome(old, new, noise=noise)[0], ("dropped", "slower"))
        # Nor does the spread of its own timed calls.
        new[1] = row("b", 300, by=T, min_ms=100, max_ms=500)
        self.assertEqual(boxes_outcome(old, new, noise=noise)[0], ("dropped", "slower"))

    def test_items_lost_are_the_queries_the_rule_counted(self):
        # Run 1 said "items lost (5)" when one query was slower beyond the band:
        # Compare's raw moves counted every query a few ms slower.
        new = [row("a", 50, by=T), row("b", 400), row("c", 320, source="users")]
        d = boxes_outcome(BASE, new)[1]
        self.assertEqual(d.lost, ["b"])
        self.assertTrue(d.reason.endswith("items lost (1): b"), d.reason)

    def test_each_decision_says_why(self):
        reasons = {name: boxes_outcome(*case)[1].reason for name, case in CASES.items()}
        self.assertEqual(reasons["no stored table answered"],
                         "undecided: no stored table answered the calls it was aimed at: a, b, c")
        self.assertEqual(reasons["slower"],
                         "dropped: a call the change could touch was slower with its tables by more than the band "
                         "and the floor and its own measured noise (20% and 10 ms; noise not measured): b 200 -> "
                         "400 ms; no SQL recorded on a side, so counted as touched: b; items lost (1): b")
        self.assertEqual(reasons["answers changed, and slower"],
                         "dropped: a call returned other rows with its tables: a; items lost (2): a, b")
        self.assertEqual(reasons["a query went missing"],
                         "undecided: an answer could not be checked: a call was missing or cut off or hashed at "
                         "another precision or answered by a stored table and never compared: c")
        self.assertEqual(boxes_outcome(BASE, [row("a", 50, by=T), *BASE[1:]], readable=False)[1].reason,
                         "undecided: there was no comparison with its baseline replay to read")


class MeasuredGain(unittest.TestCase):
    """The owner's choice of 2026-12-14: a latency change is kept only with a measured gain where it aimed.
    Before, the same answers from a stored table with nothing slower was kept, with nothing faster."""
    OLD = [row("a", 200), row("b", 200), row("c", 300, source="users")]

    def test_a_table_answers_the_aimed_query_no_faster_is_undecided(self):
        new = [row("a", 195, by=T), row("b", 200), row("c", 300, source="users")]
        got, d = boxes_outcome(self.OLD, new, aims=("a",))
        self.assertEqual(got, ("undecided", "no_measured_gain"))
        self.assertEqual(d.reason, "undecided: a stored table answered the calls it was aimed at and every answer "
                                   "held and nothing got slower but no call it was aimed at got faster beyond the "
                                   "band and the floor and its own measured noise: none of a")
        self.assertEqual(d.rule["version"], 5)

    def test_a_measured_gain_on_the_aimed_query_is_kept_and_named(self):
        new = [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")]
        got, d = boxes_outcome(self.OLD, new, aims=("a",))
        self.assertEqual(got, ("kept", "latency_rule_held"))
        self.assertEqual(d.reason, "kept: no answer changed, every answer checked, faster: a 200 -> 50 ms; no query "
                                   "slower; a move counts beyond 20% and 10 ms; noise not measured")

    def test_a_gain_within_the_band_or_the_floor_is_no_gain(self):
        for after in (170, 195):  # 15% is inside the band; 5 ms is under the floor
            new = [row("a", after, by=T), row("b", 200), row("c", 300, source="users")]
            self.assertEqual(boxes_outcome(self.OLD, new, aims=("a",))[0], ("undecided", "no_measured_gain"), after)

    def test_a_gain_within_the_query_s_own_noise_is_no_gain_though_a_table_answered_it(self):
        # a ran 200 and 330 ms on two replays of the unchanged model: 200 -> 120 ms shows nothing.
        new = [row("a", 120, by=T), row("b", 200), row("c", 300, source="users")]
        noise = [row("a", 330), row("b", 200), row("c", 300, source="users")]
        self.assertEqual(boxes_outcome(self.OLD, new, aims=("a",))[0], ("kept", "latency_rule_held"))
        got, d = boxes_outcome(self.OLD, new, aims=("a",), noise=noise)
        self.assertEqual(got, ("undecided", "no_measured_gain"))
        self.assertIn("a 200 -> 120 ms is within its noise of 130 ms", d.reason)
        # Beyond that noise it is a gain.
        self.assertEqual(boxes_outcome(self.OLD, [row("a", 20, by=T), *new[1:]], aims=("a",), noise=noise)[0],
                         ("kept", "latency_rule_held"))

    def test_a_gain_on_another_query_is_not_the_one_it_aimed_at(self):
        new = [row("a", 195, by=T), row("b", 50, by=T), row("c", 300, source="users")]
        self.assertEqual(boxes_outcome(self.OLD, new, aims=("a",))[0], ("undecided", "no_measured_gain"))
        self.assertEqual(boxes_outcome(self.OLD, new, aims=("a", "b"))[0], ("kept", "latency_rule_held"))

    def test_with_none_named_the_typical_query_decides(self):
        # One faster query of three does not move the typical one (the middle of 50, 200 and 300 is 200).
        one = [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")]
        got, d = boxes_outcome(self.OLD, one)
        self.assertEqual(got, ("undecided", "no_measured_gain"))
        self.assertTrue(d.reason.endswith("no query was named and the typical query the change could touch went 200 -> 200 ms"),
                        d.reason)
        two = [row("a", 50, by=T), row("b", 60, by=T), row("c", 300, source="users")]
        got, d = boxes_outcome(self.OLD, two)
        self.assertEqual(got, ("kept", "latency_rule_held"))
        self.assertIn("the typical query the change could touch 200 -> 60 ms", d.reason)

    def test_the_typical_query_counts_each_query_as_often_as_it_runs_over_the_same_queries(self):
        # b runs 10 times a day: it is the typical query, and it got faster.
        old = [row("a", 200), {**row("b", 400), "count": 10}, row("c", 300, source="users")]
        new = [row("a", 200), {**row("b", 100, by=T), "count": 10}, row("c", 300, source="users")]
        d = boxes_outcome(old, new)[1]
        self.assertEqual((d.result, decision_reason(d)), ("kept", "latency_rule_held"))
        self.assertIn("the typical query the change could touch 400 -> 100 ms", d.reason)

    def test_changed_answers_still_come_before_anything_about_speed(self):
        new = [row("a", 50, "s2", by=T), row("b", 200), row("c", 300, source="users")]
        self.assertEqual(boxes_outcome(self.OLD, new, aims=("a",))[0], ("dropped", "rows_changed"))


class MeasuredTheSameWay(unittest.TestCase):
    """Two replays are compared only when the settings that change a time or an answer are the same on both
    (compare_rules.SETTING_RULES). The reviewer's case: a cold baseline and a warm candidate, compared
    through box.py, gave a keep: the warm replay timed the cache. query_replay.py refused that pair itself
    (unlike_baseline); the shared comparison did not, so every other caller took it."""
    OLD = [row("a", 400), row("b", 200), row("c", 300, source="users")]
    NEW = [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")]

    def scored(self, base_settings, cand_settings, base_status=None):
        w = values.Workload(set_name="t", version="v1", items=items_of(self.OLD))
        base = measure_replay.measurement_of(w.items, self.OLD, {}, "sb-base", w.id, "t0", "t1", base_settings)
        cand = measure_replay.measurement_of(w.items, self.NEW, {}, "sb-cand", w.id, "t2", "t3", cand_settings)
        k = score_replay.goldens(base, w.id)
        bsc, csc = score_replay.score(base, k, w), score_replay.score(cand, k, w)
        if base_status:
            bsc = __import__("dataclasses").replace(bsc, totals={**bsc.totals, "status": base_status})
        return bsc, csc

    def test_a_cold_baseline_and_a_warm_candidate_are_not_compared(self):
        bsc, csc = self.scored({"cold": True, "repeats": 3}, {"cold": False, "repeats": 3})
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(bsc, csc)
        self.assertEqual(str(e.exception),
                         "Refused: these scorecards were not measured the same way, so they are not compared: "
                         "cold (base True, candidate False: a cold replay times the warehouse and a warm one may "
                         "time its cache) differ. Fix: measure the candidate with the baseline's settings, or the "
                         "baseline again with the candidate's.")
        # The same setting on both sides is compared, and decided.
        bsc, csc = self.scored({"cold": True, "repeats": 3}, {"cold": True, "repeats": 3})
        d = decide.decide(compare.compare(bsc, csc), decide.replay_rule(BAND, FLOOR, False), ["a"], "cd-1")
        self.assertEqual((d.result, decision_reason(d)), ("kept", "latency_rule_held"))

    def test_each_setting_that_changes_the_result_refuses_the_pair(self):
        for name, (was, now) in {"cold": (False, True), "repeats": (3, 1),
                                 "as_of": ("2026-12-01T00:00:00Z", None)}.items():
            bsc, csc = self.scored({"cold": True, "repeats": 3, "as_of": None, name: was},
                                   {"cold": True, "repeats": 3, "as_of": None, name: now})
            with self.assertRaisesRegex(compare.CompareRefused, f"not measured the same way.*{name} \\(base"):
                compare.compare(bsc, csc)

    def test_a_setting_a_side_never_recorded_is_not_counted_as_different(self):
        # A replay recorded before a setting was kept says nothing of it: the pair is compared, as the
        # direct command compares it.
        for base, cand in (({}, {"cold": True, "repeats": 3}), ({"cold": None, "repeats": None}, {"cold": True}),
                           ({"cold": True}, {"cold": True, "as_of": "2026-12-01T00:00:00Z"})):
            bsc, csc = self.scored(base, cand)
            self.assertIsNone(compare.refusal(bsc, csc), (base, cand))

    def test_a_setting_score_or_decide_reads_does_not_refuse_the_pair(self):
        # How many rows were kept and the hash's digits are read by Score, answer by answer; simulated
        # materialization and a narrowed replay are read by the keep rule.
        from boxes import compare_rules
        allowed = {"rows_kept": (500, 50), "rows_sha_digits": (12, 6), "timeout": (60, 120),
                   measure_replay.MATERIALIZATION_MODE: (None, "simulated"), measure_replay.NARROWED: (None, True)}
        self.assertEqual({k for k, (way, _) in compare_rules.SETTING_RULES["replay"].items() if way == "allow"},
                         set(allowed))
        for name, (was, now) in allowed.items():
            bsc, csc = self.scored({"cold": True, name: was}, {"cold": True, name: now})
            self.assertIsNone(compare.refusal(bsc, csc), name)

    def test_a_baseline_that_did_not_finish_is_no_baseline(self):
        bsc, csc = self.scored({}, {}, base_status="incomplete")
        with self.assertRaisesRegex(compare.CompareRefused, "the baseline replay is incomplete: too many of its "
                                                            "queries errored"):
            compare.compare(bsc, csc)

    def test_a_noise_replay_measured_another_way_is_refused_as_noise(self):
        # A warm replay of the unchanged model beside a cold base is not that base's noise.
        bsc, _ = self.scored({"cold": True}, {"cold": True})
        other, _ = self.scored({"cold": False}, {"cold": True})
        self.assertIn("cold (base True, candidate False", compare.same_way(bsc, other))
        with self.assertRaises(compare.CompareRefused):
            compare.noise(bsc, [other])

    def test_the_direct_command_asks_the_same_rule(self):
        # query_replay.py refuses before it spends a replay, in its own flags' words, by the shared rule.
        import argparse
        import json
        import query_replay
        with tempfile.TemporaryDirectory() as t:
            base = pathlib.Path(t) / "base"
            base.mkdir()
            (base / "run.json").write_text(json.dumps({"status": "complete", "cold": True, "asOf": None, "repeats": 3}))
            a = argparse.Namespace(baseline=base, cold=False, as_of=None, repeats=3)
            self.assertIn("--cold True there and False here", query_replay.unlike_baseline(a))
            a = argparse.Namespace(baseline=base, cold=True, as_of=None, repeats=1)
            self.assertIn("--repeats 3 there and 1 here", query_replay.unlike_baseline(a))
            self.assertIsNone(query_replay.unlike_baseline(argparse.Namespace(baseline=base, cold=True, as_of=None,
                                                                                repeats=3)))
            (base / "run.json").write_text(json.dumps({"status": "incomplete", "cold": True}))
            self.assertIn("its status is 'incomplete', not complete", query_replay.unlike_baseline(a))


class EveryAimMeasured(unittest.TestCase):
    """A change is kept only when the evidence holds every query it aimed at: each ran in both replays and
    its answer was compared. An aimed query the confirm did not measure is unknown, and unknown is
    undecided, never kept. The reviewer's case: aimed at a and b, confirmed on a replay narrowed to a,
    and kept on a alone."""
    OLD = [row("a", 200), row("b", 200), row("c", 300, source="users")]

    def test_a_narrowed_replay_that_left_out_an_aimed_query_is_undecided(self):
        new = [row("a", 50, by=T)]
        got, d = boxes_outcome(self.OLD, new, aims=("a", "b"), expected={"a"})
        self.assertEqual(got, ("undecided", "aim_not_measured"))
        self.assertEqual(d.reason, "undecided: a call it was aimed at was not measured in both replays so nothing "
                                   "shows how it answered or moved: b (the replay was narrowed and did not run it)")
        # Narrowed to every query it aimed at, it is decided: the queries it left out were not its aim.
        self.assertEqual(boxes_outcome(self.OLD, [row("a", 50, by=T), row("b", 200)], aims=("a", "b"),
                                       expected={"a", "b"})[0], ("kept", "latency_rule_held"))

    def test_each_way_an_aimed_query_is_not_in_the_evidence(self):
        gain = row("a", 50, by=T)
        cases = {
            # The base replay did not run b: there is no answer of the base's to compare b's with.
            "the base replay did not run it": ([self.OLD[0], self.OLD[2]], [gain, row("b", 20), self.OLD[2]]),
            # Neither replay holds b: an aim that names no query of the workload.
            "neither replay holds it": ([self.OLD[0], self.OLD[2]], [gain, self.OLD[2]]),
            # b's text changed and it ran live, so its answer was not compared.
            "its text changed, or it failed before the change, so its answer was not compared": (
                self.OLD, [gain, {**row("b", 20), "query": "run: s -> other"}, self.OLD[2]]),
            # b failed on the base, so there is no answer to compare with.
            "its text changed, or it failed before the change, so its answer was not compared ": (
                [self.OLD[0], row("b", None, None, error="HTTP 500"), self.OLD[2]],
                [gain, row("b", 20), self.OLD[2]]),
        }
        # A stored table answered b and its answer was never compared: said first, and undecided too.
        self.assertEqual(boxes_outcome([self.OLD[0], self.OLD[2]], [gain, row("b", 20, by=T), self.OLD[2]],
                                       aims=("a", "b"))[0], ("undecided", "answers_unchecked"))
        for why, (old, new) in cases.items():
            got, d = boxes_outcome(old, new, aims=("a", "b"))
            self.assertEqual(got, ("undecided", "aim_not_measured"), why)
            self.assertTrue(d.reason.endswith(f": b ({why.strip()})"), d.reason)

    def test_a_failed_condition_still_comes_first(self):
        # A changed answer or a slower query drops it, whatever was left out: nothing unread can undo that.
        self.assertEqual(boxes_outcome(self.OLD, [row("a", 50, "s2", by=T)], aims=("a", "b"), expected={"a"})[0],
                         ("dropped", "rows_changed"))
        self.assertEqual(boxes_outcome(self.OLD, [row("a", 900, by=T)], aims=("a", "b"), expected={"a"})[0],
                         ("dropped", "slower"))

    def test_an_aimed_query_that_ran_and_was_compared_is_in_the_evidence_though_it_shows_no_gain(self):
        # b ran live and held its answer: measured, with no gain. The gain on a keeps the change, as before.
        new = [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")]
        self.assertEqual(boxes_outcome(self.OLD, new, aims=("a", "b"))[0], ("kept", "latency_rule_held"))

    def test_the_rule_never_reads_a_comparison_that_does_not_say_what_was_measured(self):
        ok = {"compared": 2, "faster": [{"qid": "a"}], "slower": [], "rewritten": []}
        self.assertEqual(decide_rules.latency_keep(ok, aimed=["a"]), ("undecided", "aim_not_measured"))
        self.assertEqual(decide_rules.latency_keep({**ok, "measured": ["a"]}, aimed=["a"], changes_code=False),
                         ("kept", "latency_rule_held"))
        self.assertEqual(decide_rules.latency_keep({**ok, "measured": ["a"]}, aimed=["a", "b"]),
                         ("undecided", "aim_not_measured"))
        self.assertEqual(decide_rules.REASONS["aim_not_measured"][0], "undecided")


class ControlOutOfEveryAggregate(unittest.TestCase):
    """A query answered live before and with the change, with the same SQL, is the control: its move is the
    machine's noise. It never counts for or against a change, in one query's move or in a number over many.
    The reviewer's case: no query named, the query a table answers stayed at 50 ms, and a control went
    400 -> 100 ms. The typical query read 400 -> 100 ms, and the change was kept on the control's move."""

    def test_a_control_does_not_move_the_typical_query(self):
        # b runs ten times as often as a, so over both of them b is the typical query.
        old = [row("a", 50, sql_sha="qa"), {**row("b", 400, sql_sha="qb"), "count": 10}]
        new = [row("a", 50, by=T, sql_sha="qa"), {**row("b", 100, sql_sha="qb"), "count": 10}]
        got, d = boxes_outcome(old, new, noise=[])
        self.assertEqual(got, ("undecided", "no_measured_gain"))
        self.assertIn("no query was named and the typical query the change could touch went 50 -> 50 ms", d.reason)
        self.assertIn("1 query the change cannot have touched moved by up to 300 ms: the machine's noise", d.reason)
        # The same move on a query with no SQL recorded is not a control: it counts as any live query does.
        bare = [row("a", 50, by=T, sql_sha="qa"), {**row("b", 100), "count": 10}]
        self.assertEqual(boxes_outcome(old, bare, noise=[])[0], ("kept", "latency_rule_held"))

    def test_with_only_controls_timed_there_is_no_typical_query_to_gain(self):
        old = [row("a", 400, sql_sha="qa"), row("b", 400, sql_sha="qb")]
        new = [row("a", 100, sql_sha="qa"), row("b", 100, sql_sha="qb")]
        lists = decide.replay_lists(self.comparison(old, new), BAND, FLOOR)
        self.assertNotIn("typical", lists)
        self.assertEqual(decide_rules.measured_gain(lists), [])

    def comparison(self, old, new, others=()):
        w = values.Workload(set_name="t", version="v1", items=items_of(old))
        base = measure_replay.measurement_of(w.items, old, {}, "sb-base", w.id, "t0", "t1")
        cand = measure_replay.measurement_of(items_of(new), new, {}, "sb-cand", w.id, "t2", "t3")
        k = score_replay.goldens(base, w.id)
        bsc, csc = score_replay.score(base, k, w), score_replay.score(cand, k, w)
        more = [score_replay.score(measure_replay.measurement_of(w.items, rows, {}, "sb-base", w.id, f"t{4 + n}",
                                                                 f"t{5 + n}"), k, w) for n, rows in enumerate(others)]
        return compare.with_noise(compare.compare(bsc, csc), bsc, more, csc, runs=["n"] * len(more))

    def test_the_typical_query_s_noise_is_measured_over_the_queries_it_is_read_over(self):
        # Three steady controls and one query a table answers. That query ran 300 and 520 ms on two replays
        # of the unchanged model: its typical time moves 220 ms with nothing changed, so 300 -> 140 ms shows
        # no gain. The whole workload's typical time is a control's, which never moved: read over that, the
        # noise was 0 and the change was kept.
        ctl = [row(q, 100, sql_sha=f"q{q}") for q in ("c1", "c2", "c3")]
        old = [row("a", 300, sql_sha="qa"), *ctl]
        new = [row("a", 140, by=T, sql_sha="qa"), *ctl]
        other = [row("a", 520, sql_sha="qa"), *ctl]
        lists = decide.replay_lists(self.comparison(old, new, [other]), BAND, FLOOR)
        self.assertEqual(lists["typical"], {"before_ms": 300.0, "after_ms": 140.0, "noise_ms": 220.0,
                                            "move": "within", "over": ["a"]})
        self.assertEqual(boxes_outcome(old, new, noise=other)[0], ("undecided", "no_measured_gain"))
        # Beyond that noise it is a gain.
        self.assertEqual(boxes_outcome(old, [row("a", 20, by=T, sql_sha="qa"), *ctl], noise=other)[0],
                         ("kept", "latency_rule_held"))

    def test_a_control_is_in_no_list_a_keep_reads(self):
        old = [row("a", 300, sql_sha="qa"), row("b", 400, sql_sha="qb")]
        new = [row("a", 100, by=T, sql_sha="qa"), row("b", 900, sql_sha="qb")]
        lists = decide.replay_lists(self.comparison(old, new), BAND, FLOOR)
        self.assertEqual(([s["qid"] for s in lists["faster"]], lists["slower"], [u["qid"] for u in lists["untouched"]],
                          lists["typical"]["over"]), (["a"], [], ["b"], ["a"]))
        # It was measured, so an aim on it is in the evidence; it is never the gain.
        self.assertIn("b", lists["measured"])
        self.assertEqual(decide_rules.measured_gain(lists, ["b"]), [])


class Untouched(unittest.TestCase):
    """The owner's ruling L5: a query answered live whose compiled SQL is the
    same before and with the change cannot drop it; its move is the noise.
    FeederWatch run 2, candidate 1: widespread-species, answered live, ran
    2124 -> 2747 ms with the tables and dropped a 300x speedup."""
    OLD = [row("a", 5000, sql_sha="qa"), row("wide", 2124, sql_sha="qw", min_ms=2065, max_ms=2660),
           row("c", 300, source="users", sql_sha="qc")]

    def new(self, wide_sql="qw", wide_by="live", wide_sha="s1"):
        return [row("a", 20, by=T, sql_sha="qa-table"),
                row("wide", 2747, wide_sha, by=wide_by, sql_sha=wide_sql, min_ms=2670, max_ms=2810),
                row("c", 300, source="users", sql_sha="qc")]

    def test_a_live_query_with_the_same_sql_that_reads_slower_is_the_noise(self):
        got, d = boxes_outcome(self.OLD, self.new(), noise=[], aims=("a",))
        self.assertEqual(got, ("kept", "latency_rule_held"))
        self.assertEqual(d.lost, [])
        self.assertTrue(d.reason.endswith("; 2 queries the change cannot have touched moved by up to 623 ms: "
                                          "the machine's noise"), d.reason)

    def test_the_control_is_stored_with_the_noise_and_never_moves(self):
        w = values.Workload(set_name="t", version="v1", items=items_of(self.OLD))
        base = measure_replay.measurement_of(w.items, self.OLD, {}, "sb-base", w.id, "t0", "t1")
        cand = measure_replay.measurement_of(items_of(self.new()), self.new(), {}, "sb-cand", w.id, "t2", "t3")
        k = score_replay.goldens(base, w.id)
        bsc, csc = score_replay.score(base, k, w), score_replay.score(cand, k, w)
        c = compare.with_noise(compare.compare(bsc, csc), bsc, [], csc)
        self.assertEqual(c.base_totals["noise"]["control"], {"wide": 623.0, "c": 0.0})
        c = decide.with_moves(c, bsc, csc, BAND, FLOOR)
        self.assertEqual({i["qid"]: i["move"] for i in c.items}, {"a": "faster", "wide": "within", "c": "within"})

    def test_the_same_query_with_changed_sql_still_counts(self):
        self.assertEqual(boxes_outcome(self.OLD, self.new(wide_sql="qw-2"), noise=[])[0], ("dropped", "slower"))

    def test_a_query_a_table_answered_that_got_slower_still_drops_it(self):
        old = [*self.OLD[:1], row("wide", 200, sql_sha="qw"), self.OLD[2]]
        new = [*self.new()[:1], row("wide", 300, by=T, sql_sha="qw"), self.new()[2]]
        self.assertEqual(boxes_outcome(old, new, noise=[])[0], ("dropped", "slower"))

    def test_a_changed_answer_still_drops_it(self):
        self.assertEqual(boxes_outcome(self.OLD, self.new(wide_sha="s2"), noise=[])[0], ("dropped", "rows_changed"))

    def test_with_no_sql_recorded_on_a_side_a_live_query_counts_as_before(self):
        # A replay from before rows kept their SQL: nothing says the SQL is
        # the same, so the query is not assumed untouched.
        old = [{k: v for k, v in r.items() if k != "sql_sha"} for r in self.OLD]
        got, d = boxes_outcome(old, self.new(), noise=[])
        self.assertEqual(got, ("dropped", "slower"))
        self.assertIn("no SQL recorded on a side, so counted as touched: wide", d.reason)


class Verdicts(unittest.TestCase):
    def test_each_query_is_judged_against_its_key_row_and_timed(self):
        w = values.Workload(set_name="t", version="v1", items=items_of(BASE))
        base = measure_replay.measurement_of(w.items, BASE, {}, "sb", w.id, "t0", "t1")
        new = [row("a", 50, "s2"), row("b", 200, result_cache="every call")]
        cand = measure_replay.measurement_of(items_of(new), new, {}, "sb2", w.id, "t2", "t3")
        sc = score_replay.score(cand, score_replay.goldens(base, w.id), w)
        self.assertEqual([(v["qid"], v["status"], v["score"]) for v in sc.items],
                         [("a", "changed", None), ("b", "same", None), ("c", "missing", None)])
        self.assertEqual({k: sc.totals[k] for k in ("items", "same", "changed", "missing", "compared",
                                                    "weighted_ms", "goldens_from")},
                         {"items": 3, "same": 1, "changed": 1, "missing": 1, "compared": 2, "weighted_ms": 250.0,
                          "goldens_from": base.id})

    def test_a_scorecard_and_its_measurement_read_back_equal(self):
        w = values.Workload(set_name="t", version="v1", items=items_of(BASE))
        m = measure_replay.measurement_of(w.items, [{**r, "rows": [{"n": 1}]} for r in BASE], {"orders": 5}, "sb",
                                          w.id, "t0", "t1")
        sc = score_replay.score(m, score_replay.goldens(m, w.id), w)
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            s = values.Subject(content_hash="c", environment="e", package="p", model_path="m.malloy", mcp_url="",
                               publisher="http://localhost:1", search_mode="")
            st.write_measurement(m, s, w)
            st.write_scorecard(sc)
            self.assertEqual(st.measurement(m.id), m)
            self.assertEqual(st.scorecard(sc.id), sc)
            self.assertEqual(st.rows("measurement", run_id=m.id)[0]["kind"], "latency")


class GoldensProvenance(unittest.TestCase):
    """The outside review of 2026-12-14, P1-2: a candidate replay whose rows changed was dropped when it
    was scored against the baseline's rows, and kept when it was scored against its own. Compare now
    refuses a baseline and candidate pair unless the candidate's goldens are the baseline measurement's
    rows (compare_rules.goldens_refusal)."""

    NEW = [row("a", 50, "s2", by=T), row("b", 200), row("c", 300, source="users")]  # a's rows changed

    def setUp(self):
        # A query file, so `box.py score` can check the workload has not moved since it was pinned.
        from boxes import pin_replay
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        f = pathlib.Path(self.dir.name) / "workload.jsonl"
        f.write_text("the query file\n")
        self.w = values.Workload(set_name="t", version=pin_replay.workload_sha(f), items=items_of(BASE),
                                 set_dir=str(f))
        self.subjects = [values.Subject(content_hash=h, environment="e", package="p", model_path="m.malloy",
                                        mcp_url="", publisher="http://localhost:1", search_mode="")
                         for h in ("base", "cand")]
        self.base = measure_replay.measurement_of(self.w.items, BASE, {}, self.subjects[0].id, self.w.id, "t0", "t1")
        self.cand = measure_replay.measurement_of(items_of(self.NEW), self.NEW, {}, self.subjects[1].id, self.w.id,
                                                  "t2", "t3")
        self.bsc = score_replay.score(self.base, score_replay.goldens(self.base, self.w.id), self.w)

    def test_scored_against_the_baseline_the_changed_rows_drop_it(self):
        csc = score_replay.score(self.cand, score_replay.goldens(self.base, self.w.id), self.w)
        d = decide.decide(compare.compare(self.bsc, csc), decide.replay_rule(BAND, FLOOR, False), [], "cd-1")
        self.assertEqual((d.result, decision_reason(d)), ("dropped", "rows_changed"))

    def test_a_candidate_scored_against_itself_is_refused(self):
        own = score_replay.score(self.cand, score_replay.goldens(self.cand, self.w.id), self.w)
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(self.bsc, own)
        self.assertEqual(str(e.exception),
                         f"Refused: the candidate's answers were checked against the rows of measurement "
                         f"{self.cand.id}, not the baseline's ({self.base.id}), so a changed answer would not "
                         f"show. Fix: score the candidate against the baseline's rows (box.py score "
                         f"--measurement {self.cand.id} --goldens-from {self.base.id}), then compare.")

    def test_a_baseline_scored_against_another_measurement_is_refused(self):
        other = score_replay.score(self.base, score_replay.goldens(self.cand, self.w.id), self.w)
        csc = score_replay.score(self.cand, score_replay.goldens(self.base, self.w.id), self.w)
        with self.assertRaisesRegex(compare.CompareRefused,
                                    "the baseline's answers were checked against the rows of measurement "
                                    f"{self.cand.id}, not its own"):
            compare.compare(other, csc)

    def test_a_pair_with_no_goldens_is_compared_and_decides_nothing(self):
        # A baseline that could not be read: nothing was checked on either side, and the rule says so.
        none = score_replay.goldens(None, self.w.id)
        c = compare.compare(score_replay.score(self.base, none, self.w), score_replay.score(self.cand, none, self.w))
        d = decide.decide(c, decide.replay_rule(BAND, FLOOR, False), [], "cd-1")
        self.assertEqual((d.result, decision_reason(d)), ("undecided", "compare_unreadable"))

    def test_the_noise_replays_of_the_baseline_s_model_are_not_a_pair(self):
        # Each is a replay of the unchanged model scored against its own rows: no baseline and candidate.
        other = measure_replay.measurement_of(self.w.items, BASE, {}, self.subjects[0].id, self.w.id, "t4", "t5")
        osc = score_replay.score(other, score_replay.goldens(other, self.w.id), self.w)
        self.assertIsNone(compare.same_way(self.bsc, osc))
        self.assertEqual(set(compare.noise(self.bsc, [osc])), {"across", "base_calls", "confirm_calls", "moves", "times"})

    def test_the_standalone_box_command_refuses_the_reviewers_case(self):
        import contextlib
        import io
        import box as box_cli
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            st.write_workload(self.w)
            for s, m in zip(self.subjects, (self.base, self.cand)):
                st.write_subject(s)
                st.write_measurement(m, s, self.w)

            def box(*args):
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    code = box_cli.main([args[0], "--record", t, *args[1:]])
                return code, out.getvalue()
            ids = {}
            for name, m, frm in (("base", self.base, self.base), ("own", self.cand, self.cand),
                                 ("paired", self.cand, self.base)):
                code, said = box("score", "--measurement", m.id, "--goldens-from", frm.id)
                self.assertEqual(code, 0, said)
                ids[name] = said.split()[1].rstrip(":")
            code, said = box("compare", "--base", ids["base"], "--candidate", ids["own"])
            self.assertEqual(code, 1, said)
            self.assertIn("not the baseline's", said)
            self.assertEqual(st.rows("comparison"), [])
            code, said = box("compare", "--base", ids["base"], "--candidate", ids["paired"])
            self.assertEqual(code, 0, said)


if __name__ == "__main__":
    unittest.main()
