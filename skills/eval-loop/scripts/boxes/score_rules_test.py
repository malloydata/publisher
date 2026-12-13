"""Score's rules (boxes/score_rules.py): one pass rate in every reader, and
each rule in one home."""
import json
import pathlib
import re
import shutil
import tempfile
import unittest

from boxes import score_rules as R

HERE = pathlib.Path(__file__).resolve().parent.parent
SKILLS = HERE.parent.parent

# Two passes, a fail, a near match, judges not sure, and a pass against a golden
# the judge says is wrong. Before score_rules, the run summary read 2 of 3, the
# check 3 of 6, the history model 3 of 6 and the flip table 3 of 4.
ROWS = [("q1", "match", None), ("q2", "match", None), ("q3", "no_match", None),
        ("q4", "near_match", None), ("q5", "needs_human", None), ("q6", "match", "verified_wrong")]
ONE_RATE = (2, 3)


class OneRate(unittest.TestCase):
    """The same rows give the same pass rate in every reader."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.run = self.tmp / "run-1"
        self.run.mkdir()
        (self.run / "run.json").write_text(json.dumps({"label": "run-1"}))
        ev = []
        for q, v, g in ROWS:
            ev.append({"kind": "attempt", "qid": q, "sample": None, "phase": "baseline", "answer_text": "a"})
            ev.append({"kind": "score", "qid": q, "sample": None, "phase": "baseline", "verdict": v,
                       "reason": "r", **({"judge_doubt": g} if g else {})})
        (self.run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        self.set = self.tmp / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "question": "?", "split": "dev", "tags": ["t"]}) + "\n" for q, _, _ in ROWS))
        self.verdicts = {q: {"verdict": v, **({"judge_doubt": g} if g else {})} for q, v, g in ROWS}

    def test_score_rules_itself(self):
        t = R.tally(self.verdicts.values())
        self.assertEqual((t["passed"], t["decided"]), ONE_RATE)
        self.assertEqual((t["near"], t["unsure"], t["not_counted"], t["no_verdict"]), (1, 1, 1, 0))
        self.assertEqual(R.pass_rate(self.verdicts.values()), 2 / 3)

    def test_the_run_summary_and_its_tags(self):
        import run_baseline as rb
        t = rb.score_totals(self.verdicts)
        self.assertEqual((t["passed"], t["decided"]), ONE_RATE)
        self.assertEqual(rb.tag_breakdown([{"qid": q, "tags": ["t"]} for q, _, _ in ROWS], self.verdicts),
                         {"t": ONE_RATE})

    def test_the_check(self):
        import record
        q = record.quality_summary(self.run, self.set)
        self.assertEqual((q["splits"]["all"]["passed"], q["splits"]["all"]["scored"]), ONE_RATE)
        # Every answer has a verdict: none is unscored.
        self.assertEqual(q["scored"], 6)

    def test_the_flip_table(self):
        import flip_table
        v = flip_table.verdicts(self.run)
        self.assertEqual((sum(r["passed"] is True for r in v.values()),
                          sum(r["passed"] is not None for r in v.values())), ONE_RATE)

    def test_the_history_model_and_the_stored_outcome(self):
        import history_model
        import record
        scored = set(re.findall(r"'(\w+)'", history_model.SCORED))
        outs = [record.answer_outcome(v, R.counts({"judge_doubt": g})) for _, v, g in ROWS]
        self.assertEqual(outs, ["pass", "pass", "fail", "near", "unsure", "not_counted"])
        self.assertEqual((outs.count("pass"), sum(o in scored for o in outs)), ONE_RATE)

    def test_the_run_package(self):
        import build_run_package as brp
        rows = [{"outcome": brp.outcome(v), "counts": brp.counts({"judge_doubt": g})} for _, v, g in ROWS]
        decided = [r for r in rows if r["outcome"] in ("pass", "fail") and r["counts"]]
        self.assertEqual((sum(r["outcome"] == "pass" for r in decided), len(decided)), ONE_RATE)

    def test_the_frames_answer_score(self):
        from boxes import score_answer
        vs = [{"status": "x", "verdict": v, "judge_doubt": g, "split": "dev"} for _, v, g in ROWS]
        r = score_answer.rate(vs, "working")
        self.assertEqual((r["working_passes"], r["working_tries"]), ONE_RATE)


class Outcome(unittest.TestCase):
    def test_each_verdict(self):
        # The judge's retired words `wrong` and `refused_wrongly` are no fail now: convert_record.py rewrites them.
        self.assertEqual([R.outcome(v) for v in ("match", "no_match", "wrong", "refused_wrongly", "near_match",
                                                 "needs_human", None, "made_up")],
                         ["pass", "fail", "neither", "neither", "neither", "neither", "neither", "neither"])
        self.assertEqual([R.passed(v) for v in ("match", "no_match", "near_match")], [True, False, None])

    def test_counts(self):
        self.assertTrue(R.counts({}))
        self.assertTrue(R.counts({"judge_doubt": "suspect"}))       # doubted: flagged, still counted
        self.assertFalse(R.counts({"judge_doubt": "verified_wrong"}))
        self.assertFalse(R.counts({"golden_status": "provisional"}))
        self.assertTrue(R.counts({"golden_status": "verified"}))

    def test_no_decided_answer_has_no_rate(self):
        self.assertIsNone(R.pass_rate([{"verdict": "near_match"}, {"verdict": None}]))

    def test_mixed_is_by_outcome(self):
        self.assertTrue(R.mixed(["match", "near_match"]))
        self.assertFalse(R.mixed(["near_match", "needs_human"]))
        self.assertFalse(R.mixed(["match", None, "match"]))


class ScoreLine(unittest.TestCase):
    """The one line R, the run summary and the app print for a measurement's answers."""

    def test_the_live_storefront_run(self):
        # 8 right, 2 near matches and 2 wrong of 12: what R and the app both say.
        rows = [{"verdict": "match"}] * 8 + [{"verdict": "near_match"}] * 2 + [{"verdict": "no_match"}] * 2
        p = R.score_parts(R.tally(rows), asked=12)
        self.assertEqual(p, {"right": 8, "asked": 12, "decided": 10, "rate": 0.8, "near": 2, "unsure": 0})
        self.assertEqual(R.score_line(p), "8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2 near match, 0 unsure")

    def test_a_rate_said_another_way_and_none_decided(self):
        p = R.score_parts(R.tally([{"verdict": "needs_human"}]), asked=1)
        self.assertEqual(R.score_line(p), "0 of 1 right; no answer was right or wrong, so no rate; left out of the rate: 0 near match, 1 unsure")
        p = R.score_parts(R.tally([{"verdict": "match"}, {"verdict": "no_match"}]), asked=2)
        self.assertEqual(R.score_line(p, rate="withheld"), "1 of 2 right; the rate is 1 of 2 (withheld); "
                         "left out of the rate: 0 near match, 0 unsure")

    def test_a_number_averaged_over_tries_says_the_rest_in_whole_answers(self):
        # Two tries, 87 and 86 right of 88, one near match in the second: nobody has half a near match.
        p = {"right": 173, "asked": 176, "decided": 175, "rate": 173 / 175, "near": 1, "unsure": 0}
        self.assertEqual(R.score_line(p, tries=2), "over its two tries, 1 near match and 0 unsure were left out of the rate")
        self.assertEqual(R.score_line(p, tries=1), "173 of 176 right; the rate is 173 of 175 (99%); left out of the rate: 1 near match, 0 unsure")

    def test_the_app_reads_the_same_words(self):
        from boxes import decide_rules
        self.assertEqual(decide_rules.app_rules()["score_line"],
                         {"parts": list(R.SCORE_LINE), "none_decided": R.NONE_DECIDED, "tries": R.SCORE_TRIES})


class Rejudge(unittest.TestCase):
    def test_each_branch(self):
        self.assertIsNone(R.rejudge_reason({"raw_verdict": None, "confidence": 2}, "pass"))
        self.assertEqual(R.rejudge_reason({"raw_verdict": "match", "confidence": R.LOW_CONFIDENCE}, None),
                         "low_confidence")
        self.assertIsNone(R.rejudge_reason({"raw_verdict": "match", "confidence": R.LOW_CONFIDENCE + 1}, "pass"))
        # pass, fail or neither, compared with the last run's.
        self.assertEqual(R.rejudge_reason({"raw_verdict": "near_match", "confidence": 9}, "pass"), "verdict_changed")
        self.assertEqual(R.rejudge_reason({"raw_verdict": "match", "confidence": 9}, "neither"), "verdict_changed")
        self.assertIsNone(R.rejudge_reason({"raw_verdict": "needs_human", "confidence": 9}, "neither"))


class Delivered(unittest.TestCase):
    NEED = "measure:orders:total_sales"

    def test_each_route(self):
        self.assertEqual(R.delivered(self.NEED, {self.NEED}), "exact")
        self.assertEqual(R.delivered(self.NEED, {"measure:returns:total_sales"}), "alias")
        # Same name, another kind: not a sibling.
        self.assertEqual(R.delivered(self.NEED, {"dimension:returns:total_sales"}), "missing")
        self.assertEqual(R.delivered(self.NEED, set(), {"total_sales"}), "in_docs")
        self.assertEqual(R.delivered(self.NEED, set(), {"gross_sales"}), "missing")
        self.assertEqual(R.best_route(["missing", "in_docs", "alias"]), "alias")

    def test_why_a_need_was_missed(self):
        self.assertEqual(R.miss_cause("derivable", {"measure"}, set()), "no_coverage")
        self.assertEqual(R.miss_cause("covered", {"measure"}, {"dimension"}), "never_asked")
        self.assertEqual(R.miss_cause(None, {"measure"}, set()), "never_asked")
        self.assertEqual(R.miss_cause("MODELLED", {"measure"}, {"measure"}), "not_returned")
        self.assertEqual(R.miss_cause(None, {"measure"}, {"measure"}), "coverage_unknown")


class SearchSplit(unittest.TestCase):
    """Whether search delivered does not depend on the verdict: every answer
    with one is in the search totals, a near match and an unsure one too."""

    def test_each_answer_lands_in_one_group(self):
        g = R.search_group
        self.assertEqual([g(1.0, "pass"), g(1.0, "fail"), g(1.0, "neither")],
                         ["found_right", "found_wrong", "found_neither"])
        self.assertEqual([g(0.5, "pass"), g(0.0, "fail"), g(0.5, "neither")],
                         ["missed_right", "missed_wrong", "missed_neither"])
        # A golden that names nothing, or no search recorded: not checked, whatever the verdict.
        self.assertEqual([g(None, "pass"), g(None, "neither")], ["not_checkable", "not_checkable"])
        # No verdict, or one that does not count: outside the split.
        self.assertEqual(g(1.0, None), "not_scored")
        self.assertEqual(list(R.SEARCH_SPLIT), ["found_right", "found_wrong", "found_neither",
                                                "missed_right", "missed_wrong", "missed_neither"])

    def test_the_stored_words_read_as_the_same_group(self):
        g = R.answer_search_group
        self.assertEqual([g("complete", "pass"), g("short", "fail"), g("complete", "near"), g("short", "unsure")],
                         ["found_right", "missed_wrong", "found_neither", "missed_neither"])
        self.assertEqual([g(None, "pass"), g("", "fail"), g("not_checkable", "near")], ["not_checkable"] * 3)
        self.assertEqual([g("complete", "none"), g("complete", "not_counted"), g("short", None)], ["not_scored"] * 3)


class SameRows(unittest.TestCase):
    def test_floats_within_the_tolerance_in_any_order(self):
        self.assertTrue(R.rows_close([{"a": 1.0}, {"a": 2.0}], [{"a": 2.0 * (1 + 1e-10)}, {"a": 1.0}]))
        self.assertFalse(R.rows_close([{"a": 1.0}], [{"a": 1.0 + 1e-6}]))
        self.assertFalse(R.rows_close([{"a": 1.0}], []))


class OneHome(unittest.TestCase):
    """A second copy of a Score rule, retyped where it used to live, fails here."""

    GONE = {
        "eval-loop/scripts/run_baseline.py": ["JUDGE_VOTES = 3", "LOW_CONFIDENCE = 7", "CODE_SCORE_MAX_VALUES = 12",
                                              "conf <= 5", '"verified_wrong")\n'],
        "eval-loop/scripts/record.py": ["MAX_UNSCORED_SHARE = 0.05", "MAX_DOUBTED = 2", "JUDGE_MIXED_MAX = 0.10",
                                        "more than 10% of answers"],
        "eval-loop/scripts/flip_table.py": ["def outcome(", 'PASS = {"match"}', "EXCLUDED_GOLD"],
        "eval-loop/scripts/boxes/score_replay.py": ["FLOAT_REL_TOL = 1e-9", "def rows_close("],
        "eval-loop/scripts/boxes/measure_replay.py": ["ROWS_SHA_DIGITS = 12"],
        "eval-loop/scripts/retrieval_replay.py": ["def recall_exact("],
        "eval-loop/scripts/search_rows.py": ['("exact", "alias", "in_docs")'],
        "eval-answer/scripts/score_retrieval.py": ["PASSING = ", "def delivery(", "def split_entity("],
        "eval-answer/scripts/score_targets.py": ["PASSING", '("match", "no_match")'],
    }

    def test_no_second_copy(self):
        for rel, needles in self.GONE.items():
            text = (SKILLS / rel).read_text()
            for n in needles:
                with self.subTest(file=rel, copy=n):
                    self.assertNotIn(n, text)


class CheckFailures(unittest.TestCase):
    """R check's tests, one function for R check and improve mode."""

    def test_each_test_at_its_boundary(self):
        ok = dict(items=40, unscored=2, doubted=2, voided=0, run_failed_flips=0)
        self.assertEqual(R.check_failures(**ok), [])
        self.assertEqual(R.check_failures(**{**ok, "unscored": 3}), ["unscored"])  # 3 > 5% of 40
        self.assertEqual(R.check_failures(**{**ok, "doubted": 3}), ["doubted_goldens"])
        self.assertEqual(R.check_failures(**{**ok, "voided": 1, "run_failed_flips": 1}), ["run_failed", "voided"])
        # No item with a golden: one unscored answer is already over the share.
        self.assertEqual(R.check_failures(items=0, unscored=1, doubted=0, voided=0), ["unscored"])


class TryOutcomes(unittest.TestCase):
    def test_every_judge_verdict_reads_as_an_outcome_and_a_known_tag(self):
        names = {o["name"] for o in R.TRY_OUTCOMES.values()}
        self.assertEqual(set(R.VERDICT_TRY_OUTCOME), set(R.JUDGE_VERDICTS))
        for verdict, (outcome, tag) in R.VERDICT_TRY_OUTCOME.items():
            self.assertTrue(outcome is None or outcome in names, verdict)
            self.assertTrue(tag is None or tag in R.WRONG_TAGS, verdict)

    def test_a_near_match_is_wrong_just_outside_the_tolerance(self):
        self.assertEqual(R.VERDICT_TRY_OUTCOME["near_match"], ("wrong", "outside_tolerance"))
        self.assertNotIn("wrong", R.RIGHT_OUTCOMES)


if __name__ == "__main__":
    unittest.main()
