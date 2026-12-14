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

# Two passes, two fails, judges not sure, and a pass against a golden the
# judge says is wrong. Before score_rules, the run summary, the check, the
# history model and the flip table each read a different rate.
ROWS = [("q1", "match", None), ("q2", "match", None), ("q3", "no_match", None),
        ("q4", "no_match", None), ("q5", "needs_human", None), ("q6", "match", "verified_wrong")]
ONE_RATE = (2, 4)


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
        self.assertEqual((t["unsure"], t["not_counted"], t["no_verdict"]), (1, 1, 0))
        self.assertEqual(R.pass_rate(self.verdicts.values()), 2 / 4)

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
        self.assertEqual(outs, ["pass", "pass", "fail", "fail", "unsure", "not_counted"])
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


class OnePassOneUnsure(unittest.TestCase):
    """The outside review of 2026-12-14, P2-a: one pass and one unsure try of a question gave 50% in
    Compare's pooled totals and 100% in Score. An unsure try is neither a pass nor a fail, so every
    reader says 1 of 1: the one rate is `score_rules.rate`."""

    def card(self, subject, status, n):
        from boxes import values
        return values.Scorecard(instrument="answer", measurement_id=f"ms{n}", golden_id="ky", workload_id="wl",
                                workload_version="v1", subject_id=subject, search_mode="lexical",
                                statuses=["pass", "unsure", "fail"],
                                items=[{"qid": "q", "status": status, "score": None, "split": "dev"}],
                                totals={"settings": {}})

    def test_the_same_rate_in_every_reader(self):
        from boxes import compare, compare_rules, score_answer
        rows = [{"verdict": "match"}, {"verdict": R.UNSURE}]
        self.assertEqual(R.rate(1, 0), 1.0)
        self.assertEqual(R.pass_rate(rows), 1.0)
        self.assertEqual(R.score_parts(R.tally(rows), 2)["rate"], 1.0)
        got = score_answer.rate([{"status": "x", "verdict": r["verdict"], "judge_doubt": None} for r in rows], "working")
        self.assertEqual((got["working_passes"], got["working_tries"], got["working_pass_rate"]), (1, 1, 1.0))
        self.assertEqual(compare_rules.share((1, 0, 2)), 1.0)
        c = compare.pool([self.card("sb-a", "pass", 1), self.card("sb-a", "unsure", 2)],
                         [self.card("sb-b", "pass", 3), self.card("sb-b", "pass", 4)])
        t = c.base_totals
        # Compare's pooled totals: the rate over passes and fails, with the unsure tries counted beside it.
        self.assertEqual((t["passes"], t["fails"], t["unsure"], t["tries"], t["pass_rate"]), (1, 0, 1, 2, 1.0))
        self.assertEqual((t["working_passes"], t["working_unsure"], t["working_pass_rate"]), (1, 1, 1.0))
        self.assertEqual((t["held_out_tries"], t["held_out_pass_rate"]), (0, None))
        # The item's score is the same share: the base passed every try that was a pass or a fail.
        self.assertEqual((c.items[0]["base_score"], c.items[0]["candidate_score"], c.items[0]["moved"]),
                         (1.0, 1.0, "same"))

    def test_nothing_passed_or_failed_has_no_rate(self):
        from boxes import compare
        self.assertIsNone(R.rate(0, 0))
        c = compare.pool([self.card("sb-a", "unsure", 1)], [self.card("sb-b", "pass", 2)])
        self.assertEqual((c.base_totals["unsure"], c.base_totals["pass_rate"], c.items[0]["base_score"]),
                         (1, None, None))

    def test_no_second_copy_of_the_arithmetic(self):
        # Every Python reader of a pass rate asks score_rules.rate: none divides passes by a count of its own.
        own = re.compile(r"(passes|passed|\bp[bc]_?|\bp)(\"\])? / (len\(|\(p \+ f\)|decided|d[bc]_?\b|s\[\"decided\"\])")
        for f in ("boxes/compare.py", "boxes/compare_rules.py", "boxes/keep_answer.py", "routine.py",
                  "predictions.py", "convert_record.py"):
            hits = [line.strip() for line in (HERE / f).read_text().splitlines() if own.search(line)]
            self.assertEqual(hits, [], f)


class Outcome(unittest.TestCase):
    def test_each_verdict(self):
        # The judge's retired words `wrong` and `refused_wrongly` are no fail now: convert_record.py rewrites them.
        # The retired near_match is no verdict now: convert_record.py rewrites it as no_match.
        self.assertEqual([R.outcome(v) for v in ("match", "no_match", "wrong", "refused_wrongly", "near_match",
                                                 "needs_human", None, "made_up")],
                         ["pass", "fail", "neither", "neither", "neither", "neither", "neither", "neither"])
        self.assertEqual([R.passed(v) for v in ("match", "no_match", "needs_human")], [True, False, None])
        self.assertEqual(R.JUDGE_VERDICTS, ("match", "no_match", "needs_human"))

    def test_counts(self):
        self.assertTrue(R.counts({}))
        self.assertTrue(R.counts({"judge_doubt": "suspect"}))       # doubted: flagged, still counted
        self.assertFalse(R.counts({"judge_doubt": "verified_wrong"}))
        self.assertFalse(R.counts({"golden_status": "provisional"}))
        self.assertTrue(R.counts({"golden_status": "verified"}))

    def test_no_decided_answer_has_no_rate(self):
        self.assertIsNone(R.pass_rate([{"verdict": "needs_human"}, {"verdict": None}]))

    def test_mixed_is_by_outcome(self):
        self.assertTrue(R.mixed(["match", "needs_human"]))
        self.assertFalse(R.mixed(["needs_human", "needs_human"]))
        self.assertFalse(R.mixed(["match", None, "match"]))


class ScoreLine(unittest.TestCase):
    """The one line R, the run summary and the app print for a measurement's answers."""

    def test_the_live_storefront_run(self):
        # 8 right, 2 left for a person and 2 wrong of 12: what R and the app both say.
        rows = [{"verdict": "match"}] * 8 + [{"verdict": "needs_human"}] * 2 + [{"verdict": "no_match"}] * 2
        p = R.score_parts(R.tally(rows), asked=12)
        self.assertEqual(p, {"right": 8, "asked": 12, "decided": 10, "rate": 0.8, "unsure": 2})
        self.assertEqual(R.score_line(p), "8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2 unsure")

    def test_a_rate_said_another_way_and_none_decided(self):
        p = R.score_parts(R.tally([{"verdict": "needs_human"}]), asked=1)
        self.assertEqual(R.score_line(p), "0 of 1 right; no answer was right or wrong, so no rate; left out of the rate: 1 unsure")
        p = R.score_parts(R.tally([{"verdict": "match"}, {"verdict": "no_match"}]), asked=2)
        self.assertEqual(R.score_line(p, rate="withheld"), "1 of 2 right; the rate is 1 of 2 (withheld); "
                         "left out of the rate: 0 unsure")

    def test_a_number_averaged_over_tries_says_the_rest_in_whole_answers(self):
        # Two tries, 87 and 86 right of 88, one unsure in the second: nobody has half an unsure answer.
        p = {"right": 173, "asked": 176, "decided": 175, "rate": 173 / 175, "unsure": 1}
        self.assertEqual(R.score_line(p, tries=2), "over its two tries, 1 unsure were left out of the rate")
        self.assertEqual(R.score_line(p, tries=1), "173 of 176 right; the rate is 173 of 175 (99%); left out of the rate: 1 unsure")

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
        self.assertEqual(R.rejudge_reason({"raw_verdict": "no_match", "confidence": 9}, "pass"), "verdict_changed")
        self.assertEqual(R.rejudge_reason({"raw_verdict": "match", "confidence": 9}, "neither"), "verdict_changed")
        self.assertIsNone(R.rejudge_reason({"raw_verdict": "needs_human", "confidence": 9}, "neither"))


class Delivered(unittest.TestCase):
    NEED = "measure:orders:total_sales"

    def test_only_the_field_on_its_own_source(self):
        self.assertEqual(R.delivered(self.NEED, {self.NEED}), "exact")
        # The same name on another source is not delivered (SC2): it hides the wrong population.
        self.assertEqual(R.delivered(self.NEED, {"measure:returns:total_sales"}), "missing")
        # A need read inside an expression has the kind `field`: the source and path decide.
        self.assertEqual(R.delivered("field:orders:total_sales", {self.NEED}), "exact")
        self.assertEqual(R.delivered(self.NEED, set()), "missing")

    def test_why_a_need_was_missed(self):
        self.assertEqual(R.miss_cause("derivable", {"measure"}, set()), "no_coverage")
        self.assertEqual(R.miss_cause("covered", {"measure"}, {"dimension"}), "never_asked")
        self.assertEqual(R.miss_cause(None, {"measure"}, set()), "never_asked")
        self.assertEqual(R.miss_cause("MODELLED", {"measure"}, {"measure"}), "not_returned")
        self.assertEqual(R.miss_cause(None, {"measure"}, {"measure"}), "coverage_unknown")


class SearchSplit(unittest.TestCase):
    """Whether search delivered does not depend on the verdict: every answer
    with one is in the search totals, an unsure one too."""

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
        self.assertEqual([g("complete", "pass"), g("short", "fail"), g("complete", "unsure"), g("short", "unsure")],
                         ["found_right", "missed_wrong", "found_neither", "missed_neither"])
        self.assertEqual([g(None, "pass"), g("", "fail"), g("nothing_to_find", "unsure")], ["not_checkable"] * 3)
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
    """SC1: the judge decides the value and the policy; a script decides the route."""
    ROUTES = {"qid": "q", "routes": [{"source": "orders", "fields": ["category", "total_sales"],
                                      "needs": ["dimension:orders:category", "measure:orders:total_sales"],
                                      "state": "reproduces"}], "missing": []}

    def test_the_route(self):
        final = {"source": "orders", "fields": ["category", "status", "total_sales"]}
        self.assertEqual(R.route_check(final, self.ROUTES)[0], "expected")
        self.assertEqual(R.route_check({"source": "orders", "fields": ["category", "sale_price"]}, self.ROUTES)[0],
                         "other")
        # The same fields on another source are another route.
        self.assertEqual(R.route_check({**final, "source": "customers"}, self.ROUTES)[0], "other")
        self.assertEqual(R.route_check(final, self.ROUTES, ["gross_sales"])[0], "forbidden")
        # No routes for this model version: never guessed; the note asks for the golden agent.
        check, _, note = R.route_check(final, None)
        self.assertEqual(check, "unchecked")
        self.assertIn("golden agent", note)
        self.assertEqual(R.route_check(None, self.ROUTES)[0], "unchecked")

    def test_a_question_the_model_lacks_a_definition_for_has_no_route(self):
        # Paid run 7, summer sales on the base: the routes line held a hand-built June to August window
        # beside `missing: summer`, so a wrong answer over the same fields read "route expected". With a
        # definition missing there is no route: nothing is compared, whatever the final query read.
        lacking = {**self.ROUTES, "missing": [{"term": "summer", "why": "no season field"}]}
        final = {"source": "orders", "fields": ["category", "total_sales"]}
        self.assertEqual(R.route_check(final, lacking),
                         ("no_route", None, "no route to check: the model lacks summer"))
        self.assertEqual(R.route_check(None, {"qid": "q", "routes": [], "missing": [{"term": "summer"},
                                                                                    {"term": "customer"}]}),
                         ("no_route", None, "no route to check: the model lacks summer; customer"))
        self.assertEqual(R.lacks(self.ROUTES), [])
        self.assertEqual(R.lacks(None), [])
        # A forbidden field is still wrong whatever the routes say.
        self.assertEqual(R.route_check(final, lacking, ["gross_sales"])[0], "forbidden")
        # The value decides, and a right value is plain right: there is no definition to go around.
        self.assertEqual(R.try_outcome("match", route="no_route"), ("right", None))
        self.assertEqual(R.try_outcome("no_match", route="no_route", tag="another_definition"),
                         ("wrong", "another_definition"))
        self.assertIn("no_route", R.ROUTE_CHECKS)
        # Search reads the same rule: nothing to find, and no need of any route.
        got = R.route_search(lacking, ["dimension:orders:category"])
        self.assertEqual((got["status"], got["route"], got["needs"], got["missing"]), ("nothing_to_find", None, [], []))

    def test_each_outcome(self):
        t = R.try_outcome
        self.assertEqual(t("match", route="expected"), ("right", None))
        self.assertEqual(t("match", route="other"), ("right_other_route", None))
        self.assertEqual(t("match", route="unchecked"), ("right", None))
        self.assertEqual(t("match", route="forbidden"), ("wrong", "another_definition"))
        self.assertEqual(t("no_match", tag="outside_tolerance"), ("wrong", "outside_tolerance"))
        self.assertEqual(t("no_match", tag="made_up"), ("wrong", None))
        self.assertEqual(t("match", policy_applies=True, policy="followed"), ("followed_policy", None))
        self.assertEqual(t("match", policy_applies=True, policy="not_followed"), ("wrong", "statement_left_out"))
        # Left for a person, no verdict, a golden that does not count: no outcome.
        self.assertEqual([t("needs_human"), t(None), t("match", counts=False)], [(None, None)] * 3)
        names = {o["name"] for o in R.TRY_OUTCOMES.values()}
        self.assertEqual(set(R.RIGHT_OUTCOMES) | {"wrong"}, names)

    def test_search_by_route(self):
        rs = R.route_search
        both = ["dimension:orders:category", "measure:orders:total_sales"]
        self.assertEqual(rs(self.ROUTES, both)["status"], "found")
        # The measure came back on another source only: missed.
        got = rs(self.ROUTES, ["dimension:orders:category", "measure:returns:total_sales"])
        self.assertEqual((got["status"], got["missing"]), ("miss", ["measure:orders:total_sales"]))
        self.assertEqual(rs({**self.ROUTES, "missing": [{"term": "summer", "why": "x"}]}, both)["status"],
                         "nothing_to_find")
        self.assertEqual(rs(None, both)["status"], "no_routes")
        stale = {**self.ROUTES, "routes": [{**self.ROUTES["routes"][0], "state": "fails"}]}
        self.assertEqual(rs(stale, both)["status"], "no_routes")

    def test_a_right_answer_whose_fields_came_back(self):
        final = {"source": "orders", "fields": ["delivered_customer_count"]}
        self.assertTrue(R.found_by_answer(final, ["measure:orders:delivered_customer_count"]))
        self.assertFalse(R.found_by_answer(final, ["measure:customers:delivered_customer_count"]))
        self.assertFalse(R.found_by_answer({"source": None, "fields": []}, []))


class TheRowsAJudgeIsShown(unittest.TestCase):
    """score_rules.rerun_is_another_query: when the rows run again are not the answer's result."""
    OTHER = [{"query": "run: a -> model", "rows": [{"total_sales": 267422.5299999996}]}]

    def test_rows_that_do_not_hold_the_leading_figure_while_another_query_s_did(self):
        got = R.rerun_is_another_query("267422.53", [{"total_sales": 243317.77}], self.OTHER)
        self.assertEqual(got["query"], "run: a -> model")

    def test_nothing_is_said_when_the_rows_hold_it_or_nothing_else_did(self):
        self.assertIsNone(R.rerun_is_another_query("267422.53", [{"total_sales": 267422.53}], self.OTHER))
        # A figure the answer worked out itself is in no result: the rows run again are still its own.
        self.assertIsNone(R.rerun_is_another_query("12.70", [{"total_sales": 243317.77}], []))
        self.assertIsNone(R.rerun_is_another_query("12.70", [{"total_sales": 243317.77}], self.OTHER))
        # No leading figure, or nothing run again (it failed, or the result was cut).
        self.assertIsNone(R.rerun_is_another_query(None, [{"total_sales": 243317.77}], self.OTHER))
        self.assertIsNone(R.rerun_is_another_query("267422.53", None, self.OTHER))


class FoundOnACopy(unittest.TestCase):
    """A field that came back only on a published source built on the route's source."""
    SALES, DATE = "measure:order_items:total_sales", "dimension:order_items:created_at"

    def routes(self, *copies):
        return {"routes": [{"state": "reproduces", "needs": [self.SALES, self.DATE],
                            "copies": [{"source": s, "state": state} for s, state in copies]}]}

    def test_on_a_copy_that_gives_the_golden_s_value_it_is_found_on_a_copy(self):
        got = ["measure:overview:total_sales", self.DATE]
        rs = R.route_search(self.routes(("overview", "reproduces"), ("scoped", "differs")), got)
        self.assertEqual((rs["status"], rs["missing"]), ("copy", []))
        self.assertEqual(rs["on_copy"], {self.SALES: "measure:overview:total_sales"})
        self.assertEqual(rs["copies"], ["overview", "scoped"])
        # Back on both, the copy that reproduces is the one read.
        both = R.route_search(self.routes(("scoped", "differs"), ("overview", "reproduces")),
                              ["measure:scoped:total_sales", "measure:overview:total_sales", self.DATE])
        self.assertEqual(both["on_copy"], {self.SALES: "measure:overview:total_sales"})

    def test_on_a_copy_that_gives_another_value_it_is_a_miss_and_a_hazard(self):
        rs = R.route_search(self.routes(("scoped", "differs")), ["measure:scoped:total_sales", self.DATE])
        self.assertEqual((rs["status"], rs["missing"], rs["on_copy"]), ("miss", [self.SALES], {}))
        self.assertEqual(rs["hazards"], {self.SALES: {"copy": "measure:scoped:total_sales", "source": "scoped",
                                                     "state": "differs"}})

    def test_the_same_name_on_a_source_that_is_no_copy_is_still_a_miss(self):
        # SC2 stands: `customers` is not built on `order_items`, so its total_sales is another field.
        rs = R.route_search(self.routes(("overview", "reproduces")), ["measure:customers:total_sales", self.DATE])
        self.assertEqual((rs["status"], rs["on_copy"], rs["hazards"]), ("miss", {}, {}))
        # A route nobody checked for copies reads as before.
        old = {"routes": [{"state": "reproduces", "needs": [self.SALES]}]}
        self.assertEqual(R.route_search(old, ["measure:overview:total_sales"])["status"], "miss")

    def test_a_route_found_whole_is_taken_before_one_found_on_a_copy(self):
        routes = {"routes": [{"state": "reproduces", "needs": [self.SALES],
                              "copies": [{"source": "overview", "state": "reproduces"}]},
                             {"state": "reproduces", "needs": [self.DATE]}]}
        rs = R.route_search(routes, ["measure:overview:total_sales", self.DATE])
        self.assertEqual((rs["status"], rs["route"]), ("found", 1))

    def test_the_status_has_its_words_and_counts_as_found(self):
        from boxes import score_search, search_loop
        self.assertEqual(R.SEARCH_STATUS_WORDS["copy"]["label"], "found on a copy")
        self.assertIn("copy", search_loop.FOUND)
        self.assertEqual(score_search.STATUSES, ["ready", "shaky", "copy", "nothing_to_find", "miss"])
        self.assertIn("copy", R.ROUTE_SEARCH)


if __name__ == "__main__":
    unittest.main()
