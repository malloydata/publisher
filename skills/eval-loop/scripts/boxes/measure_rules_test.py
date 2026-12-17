"""Tests for boxes/measure_rules.py: Measure's rules, each with one home."""
import pathlib
import unittest

from boxes import measure_rules as M

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


class VoidKind(unittest.TestCase):
    def test_each_kind(self):
        self.assertIsNone(M.void_kind({"qid": "q"}))
        self.assertEqual(M.void_kind({"error": "error_max_turns", "breaches": ["Read touched evals/"]}),
                         "truncated")
        self.assertEqual(M.void_kind({"error": "server_dead",
                                      "breaches": ["server unreachable before the attempt"]}), "failed")
        self.assertEqual(M.void_kind({"breaches": ["mcp server 'publisher' failed"]}), "failed")
        self.assertEqual(M.void_kind({"breaches": ["earlier turn 1: mcp server 'publisher' pending"]}), "failed")
        self.assertEqual(M.void_kind({"breaches": ["mcp server 'publisher' failed",
                                                   "host tool available to the answerer: Bash"]}),
                         "contaminated")

    def test_a_recorded_score_reads_back_to_its_kind(self):
        self.assertEqual([M.void_kind_of_score(r) for r in (
            "answerer_truncated", "contaminated", "environment_failure: server_dead",
            "environment_failure", "golden_missing", None, "judge_error: x")],
            ["truncated", "contaminated", "failed", "failed", None, None, None])

    def test_a_run_json_names_its_void_items(self):
        self.assertEqual(M.voided_in_run({"truncated": ["a"], "contaminated": ["b"], "failed": ["c"]}),
                         {"a": "truncated", "b": "contaminated", "c": "failed"})
        self.assertEqual(M.voided_in_run({}), {})


class RunStatus(unittest.TestCase):
    def test_each_branch(self):
        st = M.run_status
        self.assertEqual(st(stopped=True, moved=None, items=3, void=0), "aborted")
        self.assertEqual(st(stopped=False, moved="1.1.0", items=3, void=0), "incomplete")
        self.assertEqual(st(stopped=False, moved=None, items=3, void=3), "incomplete")
        self.assertEqual(st(stopped=False, moved=None, items=4, void=2), "complete")  # half is not more
        self.assertEqual(st(stopped=False, moved=None, items=4, void=1, unretried=1), "incomplete")
        self.assertEqual(st(stopped=False, moved=None, items=4, void=0), "complete")
        self.assertEqual(st(stopped=False, moved=None, items=0, void=0), "complete")

    def test_a_replay_with_more_than_a_tenth_of_its_queries_unanswered_is_incomplete(self):
        # Run 2: replay 1 had 8 of its 32 queries fail with 503 and still counted, under the half that
        # an answer run is held to. A replay's number is the typical query's time, which a few lost
        # queries already move. A query the change broke is a result, not a lost query.
        self.assertEqual(M.REPLAY_VOID_SHARE_LIMIT, 0.1)
        rows = lambda n, k, err: [{"error": err if i < k else None} for i in range(n)]  # noqa: E731
        self.assertEqual(M.replay_status(rows(32, 8, "HTTP 503: out of memory"), 8), "incomplete")
        self.assertEqual(M.replay_status(rows(32, 4, "HTTP 503"), 4), "incomplete")
        self.assertEqual(M.replay_status(rows(30, 3, "HTTP 503"), 3), "complete")  # a tenth is not more
        self.assertEqual(M.replay_status(rows(32, 4, "<urlopen error timed out>"), 4), "incomplete")
        self.assertEqual(M.replay_status(rows(3, 1, "HTTP 500: no such field"), 1), "complete")
        self.assertEqual(M.replay_status(rows(4, 3, "HTTP 403"), 3), "incomplete")  # past the half, as before


class Timing(unittest.TestCase):
    def test_the_share_of_runs_over_a_second_counts_each_run(self):
        # The report gives the share of runs over 1 s; run 1's R measure never printed it.
        rows = [{"median_ms": 2000.0, "count": 1}, {"median_ms": 50.0, "count": 3},
                {"median_ms": None, "count": 9}, {"median_ms": 5000.0, "error": "HTTP 500", "count": 9}]
        self.assertEqual(M.share_over(rows, 1000.0), 0.25)
        self.assertIsNone(M.share_over([], 1000.0))

    def test_the_typical_time_counts_each_query_as_often_as_it_runs(self):
        rows = [{"median_ms": 100.0, "count": 19}, {"median_ms": 5000.0, "count": 1},
                {"error": "x", "median_ms": None}]
        self.assertEqual(M.typical_ms(rows), 100.0)
        self.assertEqual(M.typical_ms(rows, 0.95), 100.0)
        self.assertEqual(M.typical_ms([{"median_ms": 10.0}, {"median_ms": 30.0}]), 10.0)
        self.assertIsNone(M.typical_ms([]))

    def test_repeats_come_from_config(self):
        class Cfg:
            def get(self, section, key):
                return 7 if (section, key) == ("performance", "repeats") else None
        self.assertEqual(M.repeats(Cfg()), 7)
        self.assertEqual(M.repeats(), 3)

    def test_the_cost_cap(self):
        self.assertEqual(M.cost_cap(10, 0.25), 3.75)
        self.assertEqual(M.cost_cap(1, 0.25), M.CAP_FLOOR_USD)


class OverCap(unittest.TestCase):
    def test_paid_work_past_its_cap_is_refused_with_a_sample_that_fits_or_a_cap_that_does(self):
        # The second paid run's judge check: 15 answers, about $4.01, cap $2.
        why, fixes = M.over_cap(4.01, 2, 15, "answer")
        self.assertEqual(why, "expects about $4.01 for 15 answer(s), past its cost cap $2, so it would stop part "
                              "way and store nothing")
        self.assertEqual(fixes, ["--sample 7", "--max-cost-usd 7"])
        self.assertIsNone(M.over_cap(4.01, 6.03, 15, "answer"))


class OneHome(unittest.TestCase):
    """A second copy of a Measure rule fails here."""

    def test_the_old_copies_are_gone(self):
        record = (SCRIPTS / "record.py").read_text()
        for gone in ("CAP_MARGIN = ", "CAP_FLOOR_USD = ", "DEFAULT_ANSWER_USD = 0.25", '"--repeats", "3"',
                     "VOID_REASONS = "):
            self.assertNotIn(gone, record, gone)
        rb = (SCRIPTS / "run_baseline.py").read_text()
        for gone in ("def voided_reason(", "strikes >= 4", "2 * len(todo) > len(cases)",
                     'default=30)', "default=900)"):
            self.assertNotIn(gone, rb, gone)
        rules = (SCRIPTS / "rules.py").read_text()
        self.assertNotIn("def weighted_percentile(", rules)
        qr = (SCRIPTS / "query_replay.py").read_text()
        self.assertNotIn('summary["errors"] == summary["queries"]', qr)
        rr = (SCRIPTS / "retrieval_replay.py").read_text()
        self.assertNotIn('summary["errors"] == summary["cases"]', rr)


class QueryRecord(unittest.TestCase):
    """ME1: one reader for each query that was run, from a query response's path report or an access record."""
    PATH = {"servedBy": {"kind": "live"}, "query": {
        "sourceName": "order_items", "groupedBy": ["customers.customer_id"], "filteredBy": ["status"],
        "measures": ["total_sales"]}}

    def test_a_query_response(self):
        from boxes import measure_rules as mr
        r = mr.query_record({"path": self.PATH}, query="run: x", seq=2, model_path="m.malloy", final=True)
        self.assertEqual({k: r[k] for k in ("seq", "source", "view", "joins", "fields", "failed", "final", "known")},
                         {"seq": 2, "source": "order_items", "view": None, "joins": ["customers"],
                          "fields": ["customers.customer_id", "status", "total_sales"], "failed": False,
                          "final": True, "known": True})
        self.assertEqual(list(r), list(mr.QUERY_RECORD))

    def test_an_access_record_reads_the_same_way(self):
        from boxes import measure_rules as mr
        logged = {"source": "order_items", "outcome": "ok",
                  "shape": {"dimensions": ["customers.customer_id"], "measures": ["count()"],
                            "filteredDimensions": ["status"]},
                  "fieldsRead": [{"path": "customers.customer_id"}, {"path": "status"}, {"path": "sale_price"}]}
        r = mr.query_record(logged)
        # An expression is left out; the field it reads comes from fieldsRead.
        self.assertEqual((r["source"], r["fields"]), ("order_items", ["customers.customer_id", "status", "sale_price"]))

    def test_no_report_is_unknown_and_an_error_is_a_failure(self):
        from boxes import measure_rules as mr
        r = mr.query_record({}, query="run: x", error="HTTP 400: no such field")
        self.assertEqual((r["known"], r["source"], r["fields"], r["failed"]), (False, None, [], True))
        self.assertEqual(mr.final_record([r, {**r, "final": True, "seq": 9}])["seq"], 9)


class TheQueryAnAnswerRestsOn(unittest.TestCase):
    """measure_rules.rests_on: the figure the answer leads with settles a choice of queries."""

    def test_the_leading_figure_skips_a_year_and_a_printed_query(self):
        self.assertEqual(M.lead_figure("Summer 2025 sales were $267,422.53, over 1,392 orders."), "267422.53")
        # A query printed before the prose holds a date and a limit: neither is what the answer found.
        self.assertEqual(M.lead_figure("```malloy\nrun: o -> { where: d > @2025-05-25; limit: 500 }\n```\n"
                                       "That gives 1,392 orders."), "1392.00")
        self.assertIsNone(M.lead_figure("Outerwear is the top category in 2025, of 4."))

    def test_a_result_holds_a_figure_to_two_places(self):
        rows = [{"total_sales": 267422.5299999996, "order_count": 1392}]
        self.assertTrue(M.holds_figure(rows, "267422.53"))
        self.assertTrue(M.holds_figure([{"by": [{"n": 1392}]}], "1392.00"))
        self.assertFalse(M.holds_figure(rows, "243317.77"))
        self.assertFalse(M.holds_figure(None, "267422.53"))
        self.assertFalse(M.holds_figure(rows, None))

    def test_two_printed_queries_the_one_whose_result_holds_the_figure(self):
        # Paid run 8: "Final query (model figure)" printed first, "Realised-revenue version" second.
        self.assertEqual(M.rests_on(["model", "realised"], ["probe", "realised", "model"], {"model"}),
                         ("model", "lead_figure"))
        # Both hold it: the one printed last of them, and the figure still settled it.
        self.assertEqual(M.rests_on(["a", "b"], ["a", "b"], {"a", "b"}), ("b", "lead_figure"))

    def test_one_printed_query_stands_whatever_it_holds(self):
        # A probe after the answer: the answer printed its query, and the probe is not a choice.
        self.assertEqual(M.rests_on(["answer"], ["answer", "probe"], {"answer"}), ("answer", "declared"))
        # It printed one query and another holds the figure: the answerer said which, and Score tells the judge.
        self.assertEqual(M.rests_on(["answer"], ["other", "answer"], {"other"}), ("answer", "declared"))

    def test_no_printed_query_the_answered_one_that_holds_the_figure(self):
        self.assertEqual(M.rests_on([], ["answer", "probe"], {"answer"}), ("answer", "lead_figure"))
        self.assertEqual(M.rests_on([], ["answer"], {"answer"}), ("answer", "last_ok"))

    def test_a_figure_in_no_result_leaves_the_order_to_decide(self):
        self.assertEqual(M.rests_on(["a", "b"], ["a", "b"], set()), ("b", "declared"))
        self.assertEqual(M.rests_on([], ["a", "b"], set()), ("b", "last_ok"))
        self.assertEqual(M.rests_on([], [], set()), (None, None))
        self.assertEqual(set(M.FINAL_QUERY_SOURCES), {"lead_figure", "declared", "last_ok", "last"})


class WhoPickedTheFields(unittest.TestCase):
    """The owner, 2026-12-14: every search number so far was measured with no model configured, and no number
    said so. A get_context answer says whether the server's model picked its fields. That is read from the
    answer, never from what was configured."""

    def test_an_answer_says_whether_the_servers_model_picked_its_fields(self):
        from boxes import measure_rules as mr
        base = {"retrieval": "semantic", "ranking": "relevance", "sources": [{"entities": [{"entity_id": "measure:s:f"}]}]}
        self.assertEqual(mr.picked({**base, "judge_model": "anthropic/claude-haiku"}), "model")
        # No model configured: the server serves each target's top hits. `ranking` still reads relevance.
        self.assertEqual(mr.picked({**base, "judge_model": "off"}), "none")
        self.assertEqual(mr.picked(base), "none")
        # A model is configured and its ranking step did not answer, in whole or for one source.
        on = {**base, "judge_model": "anthropic/claude-haiku"}
        # The model picked every field and its one call that orders the sources did not answer, so the
        # sources came back in search's order (`ranking: search`, no warning). The fields are the model's
        # picks: five of the six marks in the paid proof run's two search checks were this, and were read as
        # fields served without a pick. The call says the order apart (ordered_by_search).
        self.assertEqual(mr.picked({**on, "ranking": "search"}), "model")
        self.assertEqual([mr.ordered_by_search(x) for x in ({**on, "ranking": "search"}, on, None)], [True, False, False])
        self.assertEqual(mr.picked({**on, "warnings": ["The final ranking step was unavailable, so these results are "
                                                       "the top few search matches without it."]}), "degraded")
        self.assertEqual(mr.picked({**on, "warnings": ["Source orders was not ranked because this request reached its "
                                                       "limit on model calls, so ..."]}), "degraded")
        unchecked = {**on, "sources": [{"entities": [{"entity_id": "measure:s:total", "matched_targets": [
            {"search_text": "revenue", "match_reason": "A top search match for \"revenue\", served without the final "
                                                       "ranking step's check."}]}]}]}
        self.assertEqual(mr.picked(unchecked), "degraded")
        # An answer that ranked nothing says nothing about a picker.
        self.assertEqual(mr.picked({"retrieval": "indexing"}), "")
        self.assertEqual(mr.picked(None), "")

    def test_the_mode_of_a_check_is_what_its_answers_said(self):
        from boxes import measure_rules as mr
        self.assertEqual(mr.search_mode_said([("lexical", "none")] * 3), "lexical")
        self.assertEqual(mr.search_mode_said([("semantic", "model")] * 3), "semantic+model")
        self.assertEqual(mr.search_mode_said([("semantic", "model"), ("lexical", "model")]), "mixed+model")
        # The paid proof run: the server's picking step did not answer for 3 of 88 tries, and the whole run
        # was labelled "in part", which no other run is compared with. A run's mode is what the server was
        # set to and answered with: an answer it could not pick for is one try measured another way.
        self.assertEqual(mr.search_mode_said([("semantic", "model")] * 85 + [("semantic", "degraded")] * 3),
                         "semantic+model")
        self.assertEqual(mr.search_mode_said([("semantic", "model"), ("semantic", "none")]), "semantic+model")
        self.assertEqual(mr.search_mode_said([("semantic", "degraded")]), "semantic+model")
        self.assertEqual(mr.search_mode_said([]), "")
        self.assertEqual(mr.ranking_of("semantic+model"), "semantic")
        self.assertEqual((mr.picker_of("semantic+model"), mr.picker_of("lexical"), mr.picker_of("lexical+model-in-part")),
                         ("model", "none", "degraded"))

    def test_a_try_served_unpicked_is_one_try_measured_another_way(self):
        from boxes import measure_rules as mr
        # In a run whose server picks: a try an answer says was not picked for, or that names no model.
        self.assertEqual([mr.unpicked("semantic+model", x) for x in ("model", "degraded", "none", "")],
                         [False, True, True, False])
        # With no model set, top hits are how every try was measured.
        self.assertEqual([mr.unpicked("semantic", x) for x in ("none", "")], [False, False])
        # One attempt's calls, shaped as the paid run's were. A call whose answer names the model and says
        # its picking step did not answer (26 fields came back, as top hits):
        got = lambda n: {"entityIds": [f"measure:s:f{i}" for i in range(n)], "resultCount": n}  # noqa: E731
        call = lambda picked, n=5: {"tool": "get_context", "picked": picked, "rankedSummary": got(n)}  # noqa: E731
        self.assertTrue(mr.attempt_unpicked({"calls": [call("degraded", 26)]}))
        self.assertTrue(mr.attempt_unpicked({"calls": [call("model"), call("degraded")]}))
        # Two of that run's three marked tries were this instead: a search scoped to one field that returned
        # nothing, so the server had nothing to pick and named no model ("off"). Nothing was served
        # unpicked: the call says nothing of who picked.
        empty = {"tool": "get_context", "picked": "none", "judge_model": "off", "rankedSummary": got(0)}
        self.assertEqual(mr.call_picked(empty), "")
        self.assertFalse(mr.attempt_unpicked({"calls": [call("model"), empty, call("model"), empty]}))
        self.assertFalse(mr.attempt_unpicked({"calls": [call("model"), empty]}, run_picks=True))
        # An answer that returned fields and names no model, beside one a model picked: served unpicked.
        self.assertTrue(mr.attempt_unpicked({"calls": [call("model"), call("none")]}))
        self.assertFalse(mr.attempt_unpicked({"calls": [call("model"), call("model"), {"tool": "execute_query"}]}))
        # Alone, it is unpicked only in a run whose other answers a model picked (`run_picks`).
        self.assertFalse(mr.attempt_unpicked({"calls": [call("none")]}))
        self.assertTrue(mr.attempt_unpicked({"calls": [call("none")]}, run_picks=True))
        self.assertFalse(mr.attempt_unpicked({"calls": []}))
        # The answer itself: no model named and no source returned is nothing to pick from.
        self.assertEqual(mr.picked({"retrieval": "semantic", "judge_model": "off", "sources": []}), "")
        self.assertEqual(mr.picked({"retrieval": "semantic", "judge_model": "off", "sources": [{"entities": [{}]}]}), "none")
        self.assertEqual(mr.picked({"retrieval": "semantic", "judge_model": "a/b", "sources": []}), "model")
        # A call stored before `picked` was kept is read by the model its answer named.
        self.assertEqual([mr.call_picked({"judge_model": m, "rankedSummary": got(2)}) for m in ("a/b", "off")],
                         ["model", "none"])
        self.assertEqual(mr.call_picked({"rankedSummary": None, "judge_model": "a/b"}), "")
        self.assertEqual(mr.call_picked({"rankedSummary": got(2)}), "")

    def test_too_many_unpicked_tries_and_the_run_is_no_measurement_under_its_mode(self):
        from boxes import measure_rules as mr
        # The real counts stand: 3 of 88 and 1 of 88 (an answer check), 4 of 176 and 2 of 176 (search checks).
        for n, of in ((3, 88), (1, 88), (4, 176), (2, 176)):
            self.assertFalse(mr.too_unpicked(n, of), (n, of))
        self.assertEqual(mr.UNPICKED_SHARE_LIMIT, 0.05)
        self.assertTrue(mr.too_unpicked(5, 88))
        self.assertTrue(mr.too_unpicked(9, 176))
        # One or two flaky calls never refuse a run, however small it is.
        self.assertFalse(mr.too_unpicked(2, 10))
        self.assertTrue(mr.too_unpicked(3, 10))
        self.assertFalse(mr.too_unpicked(0, 0))


class TheServersOwnTrace(unittest.TestCase):
    """The owner asked to see each failed search as the server ranked it: every candidate with its cosine,
    its keyword score, and what cut it. The server says all of it in its trace
    (`X-Publisher-Retrieval-Trace: full`). The fixture is two real answers to one call ("average number of
    feeders"), the first six candidates of each target: one with no model configured, one with a model.
    Each holds the ids its response carried (`response_ids`): served is read from them, never from the picks."""

    def setUp(self):
        import json, pathlib
        self.fx = json.loads((pathlib.Path(__file__).parent / "trace_fixture.json").read_text())

    def test_with_no_model_the_needed_field_is_a_candidate_cut_by_the_top_two(self):
        from boxes import measure_rules as mr
        t = mr.trace_of(self.fx["no_model"], self.fx["no_model"]["response_ids"])
        self.assertEqual((t["picking"], t["kept_sources"][:2]), ("unjudged", ["checklists", "sites"]))
        target = t["targets"][0]
        self.assertEqual((target["type"], target["text"], target["on_cosine_list"], target["on_keyword_list"]),
                         ("measure", "average number of feeders", 18, 18))
        rows = {c["id"]: c for c in target["candidates"]}
        need = rows["measure:sites:avg_feeders"]
        # The best cosine of every measure, fifth on the keyword list, third after fusing: not served.
        self.assertEqual((need["rank"], need["cosine"], need["facet"], need["cosine_rank"], need["bm25"], need["keyword_rank"]),
                         (3, 0.6976, "derived", 1, 1.9788, 5))
        self.assertEqual((need["kept"], need["served"], need["picked_by_model"], need["cut_by"]), (True, False, None, "top_hits"))
        top = rows["measure:checklists:avg_birds_per_checklist"]
        self.assertEqual((top["rank"], top["served"], top["cut_by"]), (1, True, ""))
        self.assertEqual([c["rank"] for c in target["candidates"]], [1, 2, 3, 4, 5, 6])

    def test_with_a_model_each_candidate_says_whether_the_model_picked_it(self):
        from boxes import measure_rules as mr
        t = mr.trace_of(self.fx["model"], self.fx["model"]["response_ids"])
        self.assertEqual((t["picking"], t["model_calls"], t["tokens_in"] > 0), ("judged", 5, True))
        rows = {c["id"]: c for c in t["targets"][0]["candidates"]}
        self.assertEqual((rows["measure:sites:avg_feeders"]["served"], rows["measure:sites:avg_feeders"]["picked_by_model"],
                          rows["measure:sites:avg_feeders"]["cut_by"]), (True, True, ""))
        other = rows["measure:checklists:avg_birds_per_checklist"]
        self.assertEqual((other["kept"], other["served"], other["picked_by_model"], other["cut_by"]),
                         (True, False, False, "not_picked"))

    def test_an_answer_with_no_trace_has_none(self):
        from boxes import measure_rules as mr
        self.assertIsNone(mr.trace_of({"retrieval": "lexical", "sources": []}, []))
        self.assertIsNone(mr.trace_of(None, []))
        self.assertEqual(set(mr.CUT_WORDS), {"top_hits", "not_picked", "source_not_kept", "not_offered",
                                             "later_source", "target_limit", "left_out"})

    def test_served_is_what_the_response_held_not_what_the_model_picked(self):
        # A real answer (FeederWatch base, "season" beside two other targets). The model picked three season
        # fields on `observations`. `sites` was ordered first, and a source after the first keeps its best
        # pick for a target and one more, so the response held two of the three and left out
        # `observations.season`, the one the answer reads. Served says what the response held.
        from boxes import measure_rules as mr
        fx = self.fx["model_cut"]
        t = mr.trace_of(fx, fx["response_ids"])
        season = next(x for x in t["targets"] if x["text"] == "season")
        rows = {c["id"]: c for c in season["candidates"]}
        lost = rows["dimension:observations:season"]
        self.assertEqual((lost["picked_by_model"], lost["served"], lost["cut_by"]), (True, False, "later_source"))
        for kept in ("dimension:observations:season_label", "dimension:observations:sites.season", "dimension:sites:season"):
            self.assertEqual((rows[kept]["picked_by_model"], rows[kept]["served"], rows[kept]["cut_by"]), (True, True, ""), kept)
        # Read without the response, the picks alone would have called it served: the reader has no such form.
        with self.assertRaises(TypeError):
            mr.trace_of(fx)

    @staticmethod
    def _answer(sources, n=12):
        """A small judged answer: one dimension target, `sources` as [(source, [picked field names])]."""
        ids = [f"dimension:{s}:{f}" for s, fs in sources for f in fs]
        return {"retrieval_trace_full": {"fcj": {
            "search": [{"target_index": 0, "target_type": "dimension", "text": "x",
                        "candidates": [{"rank": i + 1, "id": x} for i, x in enumerate(ids)]}],
            "group": {"kept": [{"source": s, "offers": {"0": [{"id": f"dimension:{s}:{f}"} for f in fs]}} for s, fs in sources]},
            "rerank": {"mode": "judged", "sources": [{"source": s, "picks": [{"target_index": 0, "ids": [f"dimension:{s}:{f}" for f in fs]}]}
                                                     for s, fs in sources]}}}}

    def test_a_target_returns_eight_fields_at_most(self):
        # The server's other cut (format.ts FIELDS_PER_TARGET): the first source keeps every pick, here seven,
        # the second its best two, and the eighth place is the last a target has.
        from boxes import measure_rules as mr
        a = self._answer([("a", [f"f{i}" for i in range(7)]), ("b", ["g0", "g1", "g2"])])
        held = [f"dimension:a:f{i}" for i in range(7)] + ["dimension:b:g0"]
        rows = {c["id"]: c for c in mr.trace_of(a, held)["targets"][0]["candidates"]}
        self.assertEqual((rows["dimension:b:g0"]["served"], rows["dimension:b:g0"]["cut_by"]), (True, ""))
        self.assertEqual((rows["dimension:b:g1"]["served"], rows["dimension:b:g1"]["cut_by"]), (False, "target_limit"))
        self.assertEqual((rows["dimension:b:g2"]["served"], rows["dimension:b:g2"]["cut_by"]), (False, "later_source"))

    def test_a_pick_the_response_left_out_for_no_cut_this_reader_knows_says_only_that(self):
        from boxes import measure_rules as mr
        a = self._answer([("a", ["f0", "f1"])])
        rows = {c["id"]: c for c in mr.trace_of(a, ["dimension:a:f0"])["targets"][0]["candidates"]}
        self.assertEqual((rows["dimension:a:f1"]["picked_by_model"], rows["dimension:a:f1"]["served"], rows["dimension:a:f1"]["cut_by"]),
                         (True, False, "left_out"))

    def test_a_field_another_target_put_in_the_response_is_served(self):
        # Served is of the call: a field this target's pick did not choose, and the response holds because
        # another target's did, was in front of the answerer.
        from boxes import measure_rules as mr
        a = self._answer([("a", ["f0"])])
        a["retrieval_trace_full"]["fcj"]["search"][0]["candidates"].append({"rank": 2, "id": "dimension:a:f9"})
        a["retrieval_trace_full"]["fcj"]["group"]["kept"][0]["offers"]["0"].append({"id": "dimension:a:f9"})
        rows = {c["id"]: c for c in mr.trace_of(a, ["dimension:a:f0", "dimension:a:f9"])["targets"][0]["candidates"]}
        self.assertEqual((rows["dimension:a:f9"]["picked_by_model"], rows["dimension:a:f9"]["served"], rows["dimension:a:f9"]["cut_by"]),
                         (False, True, ""))
        # The row says so: the response holds it, and not for this target. The one this target got says that.
        self.assertEqual((rows["dimension:a:f9"]["for_target"], rows["dimension:a:f0"]["for_target"]), (False, True))

    def test_for_this_target_holds_with_no_model_too(self):
        # With no model the picks are each target's top hits. A field served for another target of the call,
        # and ranked below this target's top hits, is not this target's.
        from boxes import measure_rules as mr
        fx = self.fx["no_model"]
        rows = {c["id"]: c for c in mr.trace_of(fx, fx["response_ids"] + ["measure:sites:avg_feeders"])["targets"][0]["candidates"]}
        self.assertEqual((rows["measure:sites:avg_feeders"]["served"], rows["measure:sites:avg_feeders"]["for_target"]), (True, False))
        top = rows["measure:checklists:avg_birds_per_checklist"]
        self.assertEqual((top["served"], top["for_target"]), (True, True))

    def test_a_server_that_reports_its_index_says_which_sentences_it_does_not_hold(self):
        """A server that reports what it indexed (`fcj.indexed`) is read for the sentences of a doc it left
        out. No released server sends it yet, so its shape is read loosely; one that sends none has no entry."""
        from boxes import measure_rules as mr
        self.assertNotIn("not_indexed", mr.trace_of(self.fx["no_model"], self.fx["no_model"]["response_ids"]))
        said = "Number of distinct checklists, valid rows only."
        for indexed in ([{"id": "measure:o:checklist_count", "text": "checklist count", "rule_sentences": [said]},
                         {"id": "measure:o:birds", "text": "birds", "rule_sentences": []}],
                        {"measure:o:checklist_count": {"text": "checklist count", "rules": [{"sentence": said}]},
                         "measure:o:birds": {"text": "birds"}}):
            fx = {**self.fx["no_model"], "retrieval_trace_full": {"fcj": {
                **self.fx["no_model"]["retrieval_trace_full"]["fcj"], "indexed": indexed}}}
            t = mr.trace_of(fx, fx["response_ids"])
            self.assertEqual(t["not_indexed"], {"measure:o:checklist_count": said})
        self.assertEqual(mr.not_indexed_of("not a list"), {})

    def test_the_two_cuts_are_the_server_s_numbers(self):
        # Copies of the server's constants. In this repository the server's file is beside the skills.
        import pathlib, re
        from boxes import measure_rules as mr
        server = pathlib.Path(__file__).resolve().parents[4] / "packages/server/src/retrieval/search/format.ts"
        if not server.exists():
            self.skipTest("no server source beside the skills")
        text = server.read_text()
        self.assertEqual(mr.FIELDS_PER_PICK_AFTER_FIRST, int(re.search(r"FIELDS_PER_PICK_AFTER_FIRST = (\d+);", text).group(1)))
        self.assertEqual(mr.FIELDS_PER_TARGET, int(re.search(r"FIELDS_PER_TARGET = (\d+);", text).group(1)))


class WhatASearchCheckCosts(unittest.TestCase):
    """A search check pays for no answer run. Where the server's model picks the fields, it costs the model
    calls the server makes for each search. Each answer says how many, and the check keeps the count."""

    def setUp(self):
        import json, pathlib
        self.fx = json.loads((pathlib.Path(__file__).parent / "trace_fixture.json").read_text())

    def test_an_answer_says_its_model_calls_and_tokens(self):
        from boxes import measure_rules as mr
        self.assertEqual(mr.model_use(self.fx["model"]), {"model_calls": 5, "tokens_in": 5521, "tokens_out": 297})
        self.assertEqual(mr.model_use(self.fx["no_model"]), {"model_calls": 0, "tokens_in": 0, "tokens_out": 0})
        # An answer that reports nothing (an older server, a listing): not known, never zero.
        self.assertIsNone(mr.model_use({"retrieval": "semantic", "sources": []}))
        self.assertIsNone(mr.model_use(None))

    def test_a_check_s_count_is_the_sum_over_its_answers_and_unknown_when_none_reported(self):
        from boxes import measure_rules as mr
        events = [{"model_use": {"model_calls": 5, "tokens_in": 100, "tokens_out": 10}},
                  {"model_use": {"model_calls": 4, "tokens_in": 50, "tokens_out": None}}, {"tool": "get_context"}]
        self.assertEqual(mr.model_use_total(events), {"model_calls": 9, "model_tokens_in": 150, "model_tokens_out": 10,
                                                      "model_use_reported": 2})
        self.assertEqual(mr.model_use_total([{"tool": "get_context"}]),
                         {"model_calls": None, "model_tokens_in": None, "model_tokens_out": None, "model_use_reported": 0})

    def test_the_line_says_no_answer_run_was_paid_for_and_what_the_model_did(self):
        from boxes import measure_rules as mr
        self.assertEqual(mr.cost_line({"model_calls": 914, "model_tokens_in": 1324215, "model_tokens_out": 67073}),
                         "no answer run was paid for this check; the server's model made 914 calls for it "
                         "(1,324,215 tokens in, 67,073 out)")
        self.assertEqual(mr.cost_line({"model_calls": 0, "model_tokens_in": 0, "model_tokens_out": 0}),
                         "no answer run was paid for this check, and the server made no model call for it")
        self.assertEqual(mr.cost_line({"model_calls": None}),
                         "no answer run was paid for this check; its answers did not say how many model calls the "
                         "server made")
        self.assertEqual(mr.cost_line({"model_calls": 1, "model_tokens_in": None, "model_tokens_out": None}),
                         "no answer run was paid for this check; the server's model made 1 call for it")


if __name__ == "__main__":
    unittest.main()
