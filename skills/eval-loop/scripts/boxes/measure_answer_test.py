"""Measure, answer instrument: how a transcript becomes an attempt (which query
is credited, what was searched, what a tool call returned), with no model call."""
import argparse
import json
import pathlib
import shutil
import tempfile
import unittest
from unittest import mock

import boxes  # noqa: F401
from boxes import measure_answer as ma



class NamedQuery(unittest.TestCase):
    def test_view_on_a_source(self):
        self.assertEqual(
            ma.named_query({"sourceName": "order_items", "queryName": "yoy"}),
            "run: order_items -> yoy")

    def test_model_level_query_has_no_source(self):
        self.assertEqual(ma.named_query({"queryName": "top_categories"}),
                         "run: top_categories")

    def test_snake_case_keys_are_the_same_call(self):
        self.assertEqual(
            ma.named_query({"source_name": "s", "query_name": "v"}),
            "run: s -> v")

    def test_ad_hoc_call_names_nothing(self):
        self.assertIsNone(ma.named_query({"query": "run: x -> y"}))


class FinalQuery(unittest.TestCase):
    def setUp(self):
        self.qs = ["run: a -> answer", "run: a -> probe"]
        # The two queries ran against DIFFERENT model files, which is the case
        # that matters: a package holds many, and the probe is the last call.
        self.calls = [
            {"tool": "execute_query", "query": "run: a -> answer",
             "modelPath": "answer.malloy", "error": None},
            {"tool": "execute_query", "query": "run: a -> probe",
             "modelPath": "probe.malloy", "error": None},
        ]

    def test_the_answer_names_its_query(self):
        text = "The total is 4744743.45.\n\n```malloy\nrun: a -> answer\n```"
        self.assertEqual(ma.pick_final_query(self.qs, self.calls, text),
                         ("run: a -> answer", "declared", "answer.malloy"))

    def test_the_file_follows_the_query_not_the_transcript(self):
        # The last modelPath in the transcript is the probe's. Sending the
        # answer's query to that file is `Reference to undefined object` for a
        # source that plainly exists, and the case scores as a model failure.
        text = "```malloy\nrun: a -> answer\n```"
        self.assertEqual(ma.pick_final_query(self.qs, self.calls, text)[2],
                         "answer.malloy")

    def test_a_retry_is_credited_to_the_file_that_answered(self):
        # One query, two files: the retry is how an answerer recovers from
        # naming the wrong one, and re-executing the failed call reproduces
        # the error rather than the answer.
        calls = [
            {"tool": "execute_query", "query": "run: a -> answer",
             "modelPath": "wrong.malloy",
             "error": "Reference to undefined object"},
            {"tool": "execute_query", "query": "run: a -> answer",
             "modelPath": "answer.malloy", "error": None},
        ]
        text = "```malloy\nrun: a -> answer\n```"
        self.assertEqual(
            ma.pick_final_query(["run: a -> answer"] * 2, calls, text)[2],
            "answer.malloy")

    def test_a_semicolon_inside_a_literal_is_not_a_separator(self):
        # Two queries that both ran, one filtering on 'Books;Media' and one on
        # 'Books Media', must stay two queries, or the declared block resolves
        # to whichever ran later.
        a = "run: t -> { where: cat = 'Books;Media'; aggregate: n }"
        b = "run: t -> { where: cat = 'Books Media'; aggregate: n }"
        self.assertNotEqual(ma._norm(a), ma._norm(b))
        self.assertEqual(ma._norm("run: t -> { where: x = 1; aggregate: n }"),
                         ma._norm("run: t -> {\n  where: x = 1\n  aggregate: n\n}"))

    def test_an_escaped_quote_does_not_end_the_string(self):
        # `'O\'Brien'`: the loop used to read the escaped quote as the end of
        # the string, the real closing quote opened one that never closed, and
        # a later `;` was kept as quoted text -- so the printed form (newlines)
        # and the executed form (semicolons) normalised differently.
        ran = "run: customers -> { where: last_name = 'O\\'Brien'; aggregate: n is count() }"
        printed = "run: customers -> {\n  where: last_name = 'O\\'Brien'\n  aggregate: n is count()\n}"
        self.assertEqual(ma._norm(ran), ma._norm(printed))

    def test_an_apostrophe_in_a_comment_opens_no_string(self):
        ran = "run: t -> { // it's the filtered one\n where: x = 1; aggregate: n }"
        printed = "run: t -> { // it's the filtered one\n where: x = 1\n aggregate: n }"
        self.assertEqual(ma._norm(ran), ma._norm(printed))
        dashed = "run: t -> { -- don't\n where: x = 1; aggregate: n }"
        self.assertEqual(ma._norm(dashed), ma._norm("run: t -> { -- don't\n where: x = 1\n aggregate: n }"))

    def test_double_quotes_and_backticks_are_strings_too(self):
        self.assertNotEqual(ma._norm('run: t -> { where: cat = "Books;Media"; aggregate: n }'),
                            ma._norm('run: t -> { where: cat = "Books Media"; aggregate: n }'))
        self.assertNotEqual(ma._norm("run: t -> { group_by: `a;b`; aggregate: n }"),
                            ma._norm("run: t -> { group_by: `a b`; aggregate: n }"))

    def test_a_declared_query_matches_however_it_was_laid_out(self):
        # The executed query is one line with semicolons; the answer prints the
        # same query on several lines. Before, they never compared equal and
        # the harness graded the probe that ran last.
        ran = "run: a -> { where: x = 1; aggregate: n is count() }"
        calls = [
            {"tool": "execute_query", "query": ran,
             "modelPath": "m.malloy", "error": None},
            {"tool": "execute_query", "query": "run: a -> probe",
             "modelPath": "p.malloy", "error": None},
        ]
        text = ("The filtered total.\n\n```malloy\nrun: a -> {\n  where: x = 1\n"
                "  aggregate: n is count()\n}\n```")
        self.assertEqual(
            ma.pick_final_query([ran, "run: a -> probe"], calls, text),
            (ran, "declared", "m.malloy"))

    def test_a_call_that_named_no_file_reports_none(self):
        # The server resolved the file from its own default, so the run's
        # default is the closer guess than a file another call named.
        calls = [{"tool": "execute_query", "query": "run: a -> answer",
                  "error": None},
                 {"tool": "execute_query", "query": "run: a -> probe",
                  "modelPath": "probe.malloy", "error": None}]
        text = "```malloy\nrun: a -> answer\n```"
        self.assertIsNone(ma.pick_final_query(self.qs, calls, text)[2])

    def test_a_fenced_block_it_never_ran_is_not_credited(self):
        text = "```malloy\nrun: a -> invented\n```"
        q, how, mp = ma.pick_final_query(self.qs, self.calls, text)
        self.assertEqual(how, "last_ok")

    def test_whitespace_does_not_defeat_the_match(self):
        text = "```\nrun:   a\n  -> answer\n```"
        self.assertEqual(ma.pick_final_query(["run: a -> answer"],
                                             self.calls[:1], text)[1],
                         "declared")

    def test_the_last_error_is_skipped(self):
        calls = [self.calls[0],
                 {"tool": "execute_query", "query": "run: a -> probe",
                  "modelPath": "probe.malloy", "error": "no such field"}]
        self.assertEqual(ma.pick_final_query(self.qs, calls, "no fence"),
                         ("run: a -> answer", "last_ok", "answer.malloy"))

    def test_with_no_results_it_falls_back_to_the_last_query(self):
        self.assertEqual(ma.pick_final_query(self.qs, [], "no fence"),
                         ("run: a -> probe", "last", None))

    def test_no_queries_at_all(self):
        self.assertEqual(ma.pick_final_query([], [], ""), (None, None, None))


class DeriveAttemptFromATranscript(unittest.TestCase):
    """`derive_attempt` is the entry point a transcript uses, whoever made it.

    It calls no model and no server, so a transcript rebuilt from a host's
    request logs is scored by exactly the code that scores a spawned one. These
    pin the seam: what the provenance line changes, and what it does not.
    """

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.a = argparse.Namespace(
            target="local", hosted_tools=(), set_dir=self.tmp / "set",
            answerer_skills=[])

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def transcript(self, *, prov=None, text="42 orders."):
        events = []
        if prov is not None:
            events.append(prov)
        events.append({"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": "t1",
             "name": "mcp__publisher__execute_query",
             "input": {"query": "run: orders -> by_month",
                       "modelPath": "m.malloy"}}]}})
        events.append({"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "t1",
             "content": [{"type": "text", "text": "{}"}]}]}})
        if text:
            events.append({"type": "assistant", "message": {"content": [
                {"type": "text", "text": text}]}})
        return events

    def derive(self, events):
        return ma.derive_attempt(events, {"qid": "q"}, self.a, self.tmp, 1.0)

    def test_a_spawned_transcript_defaults_to_captured_and_logged(self):
        att = self.derive(self.transcript())
        self.assertTrue(att["answer_captured"])
        self.assertTrue(att["host_log"])
        self.assertEqual(att["answer_text"], "42 orders.")

    def test_a_follow_up_s_earlier_turns_are_checked_and_costed(self):
        d = self.tmp / "q"
        d.mkdir(parents=True, exist_ok=True)
        init = {"type": "system", "subtype": "init", "tools": [], "mcp_servers": []}
        earlier = [{"type": "prior_question", "index": 1, "question": "q1"}, init,
                   {"type": "assistant", "message": {"content": [
                       {"type": "tool_use", "id": "r1", "name": "Read",
                        "input": {"file_path": str(self.a.set_dir.resolve() / "cases.jsonl")}}]}},
                   {"type": "result", "session_id": "S", "total_cost_usd": 0.25}]
        (d / "prior.jsonl").write_text("".join(json.dumps(e) + "\n" for e in earlier))
        events = [init, *self.transcript(), {"type": "result", "total_cost_usd": 0.5}]
        with mock.patch.object(ma, "answer_tools", lambda a: ()):
            att = self.derive(events)
        self.assertEqual(att["cost_usd"], 0.75)
        self.assertTrue(any(b.startswith("earlier turn 1: ") for b in att["breaches"]), att["breaches"])

    def test_a_rebuilt_transcript_declares_what_its_source_lacked(self):
        att = self.derive(self.transcript(
            prov={"type": "provenance", "answer_captured": False,
                  "host_log": False},
            text=""))
        self.assertFalse(att["answer_captured"])
        self.assertFalse(att["host_log"])

    def test_the_tool_calls_survive_the_missing_prose(self):
        # The whole point of the tier: no answer, but the query and the model
        # path are there, so retrieval and construction are still scorable.
        att = self.derive(self.transcript(
            prov={"type": "provenance", "answer_captured": False,
                  "host_log": False},
            text=""))
        self.assertTrue(att["submitted"])
        self.assertEqual(att["final_query"], "run: orders -> by_month")
        self.assertEqual(att["final_model_path"], "m.malloy")
        self.assertEqual(att["n_execute"], 1)

    def test_no_host_log_means_no_breaches_rather_than_a_clean_bill(self):
        # Running the isolation checks over a transcript that has no init
        # event reported "no init event: cannot verify what the answerer held"
        # as a BREACH -- which is the opposite of what it says. It landed in
        # the contamination histogram beside real breaches, voided the verdict
        # with reason `contaminated`, and printed "isolation breached" about a
        # session where nothing was breached and nothing was checked.
        att = self.derive(self.transcript(
            prov={"type": "provenance", "answer_captured": False,
                  "host_log": False}, text=""))
        self.assertEqual(att["breaches"], [])
        self.assertFalse(att["host_log"])

    def test_a_spawned_transcript_still_reports_a_missing_init_event(self):
        # The check above must not weaken the spawned case, where an absent
        # init event really does mean the granted toolset is unverifiable.
        att = self.derive(self.transcript())
        self.assertTrue(any("init event" in b for b in att["breaches"]))

    def test_the_provenance_line_is_not_counted_as_a_turn(self):
        with_prov = self.derive(self.transcript(
            prov={"type": "provenance", "answer_captured": True,
                  "host_log": True}))
        without = self.derive(self.transcript())
        self.assertEqual(with_prov["host_tool_uses"],
                         without["host_tool_uses"])


class TheQueryAnAnswerRestsOn(unittest.TestCase):
    """Which query is re-run for the judge, from a transcript: each query's own
    stored result says which one holds the figure the answer leads with."""

    MODEL = "run: order_items -> {\n  where: is_summer_season and year(created_at) = 2025\n  aggregate: total_sales, order_count\n}"
    REALISED = ("run: order_items -> {\n  where: is_summer_season and year(created_at) = 2025 and status != 'Cancelled' "
                "and status != 'Returned'\n  aggregate: total_sales, order_count\n}")
    # Paid run 8, the rerun of the summer sales question: the answer as it was stored.
    ANSWER = ("**Summer 2025 sales were $267,422.53.** That is the model's `total_sales` across 1,392 orders.\n\n"
              "If you want realised revenue, the figure is **$243,317.77** across 1,260 orders.\n\n"
              "**Final query (model figure, all statuses):**\n```malloy\nrun: order_items -> {\n"
              "  where: is_summer_season and year(created_at) = 2025\n  aggregate: total_sales, order_count\n}\n```\n\n"
              "**Realised-revenue version:**\n```malloy\nrun: order_items -> {\n"
              "  where: is_summer_season and year(created_at) = 2025\n    and status != 'Cancelled' and status != 'Returned'\n"
              "  aggregate: total_sales, order_count\n}\n```")

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.a = argparse.Namespace(target="local", hosted_tools=(), set_dir=self.tmp / "set", answerer_skills=[])

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    @staticmethod
    def ran(n, query, rows=None, error=None):
        body = error or ("[Resource from publisher at malloy://environment/e/package/p/models/m.malloy#result] "
                         + json.dumps({"rows": rows}))
        return [{"type": "assistant", "message": {"content": [
                    {"type": "tool_use", "id": f"t{n}", "name": "mcp__publisher__execute_query",
                     "input": {"query": query, "modelPath": "m.malloy"}}]}},
                {"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": f"t{n}", **({"is_error": True} if error else {}),
                     "content": [{"type": "text", "text": body}]}]}}]

    def derive(self, runs, text):
        events = [e for r in runs for e in r] + [{"type": "assistant", "message": {"content": [
            {"type": "text", "text": text}]}}]
        return ma.derive_attempt(events, {"qid": "q"}, self.a, self.tmp, 1.0)

    def test_two_printed_queries_and_the_first_holds_the_leading_figure(self):
        # The harness took the block printed last, re-ran it, and handed the judges 243,317.77 as the
        # result of an answer that leads with 267,422.53.
        att = self.derive([self.ran(1, self.MODEL + " broken", error="line 3:64 something is missing"),
                           self.ran(2, self.REALISED, [{"total_sales": 243317.7699999998, "order_count": 1260}]),
                           self.ran(3, self.MODEL, [{"total_sales": 267422.5299999996, "order_count": 1392}])],
                          self.ANSWER)
        self.assertEqual((att["final_query"], att["final_query_source"]), (self.MODEL, "lead_figure"))
        self.assertEqual(att["final_model_path"], "m.malloy")
        # The other query's result does not hold the leading figure, so nothing is kept of it.
        self.assertEqual(att["lead_queries"], [])

    def test_a_probe_after_the_answer_s_query_is_still_passed_over(self):
        text = "The total is 4,744,743.45.\n\n```malloy\nrun: a -> answer\n```"
        att = self.derive([self.ran(1, "run: a -> answer", [{"total": 4744743.45}]),
                           self.ran(2, "run: a -> probe", [{"first": "2023-01-01"}])], text)
        self.assertEqual((att["final_query"], att["final_query_source"]), ("run: a -> answer", "declared"))
        # With no query printed, the one that holds the figure, not the probe that ran last.
        att = self.derive([self.ran(1, "run: a -> answer", [{"total": 4744743.45}]),
                           self.ran(2, "run: a -> probe", [{"first": "2023-01-01"}])], "The total is 4,744,743.45.")
        self.assertEqual((att["final_query"], att["final_query_source"]), ("run: a -> answer", "lead_figure"))

    def test_a_leading_figure_in_no_result_falls_back_to_the_order(self):
        # The answer leads with a figure it worked out itself (a share): no result holds it.
        text = ("Summer was 12.7% of the year.\n\n```malloy\nrun: a -> summer\n```\n\n"
                "```malloy\nrun: a -> year\n```")
        runs = [self.ran(1, "run: a -> summer", [{"total": 267422.53}]),
                self.ran(2, "run: a -> year", [{"total": 2098177.97}])]
        att = self.derive(runs, text)
        self.assertEqual((att["final_query"], att["final_query_source"]), ("run: a -> year", "declared"))
        self.assertEqual(att["lead_queries"], [])
        att = self.derive(runs, "Summer was 12.7% of the year.")
        self.assertEqual((att["final_query"], att["final_query_source"]), ("run: a -> year", "last_ok"))

    def test_one_printed_query_that_does_not_hold_the_figure_keeps_the_one_that_does(self):
        # The answerer said which query is its own, so that is re-run; the query whose result holds
        # the leading figure is kept with its rows, for Score to show the judge beside the re-run.
        text = "Sales were $267,422.53.\n\n```malloy\nrun: a -> realised\n```"
        att = self.derive([self.ran(1, "run: a -> model", [{"total_sales": 267422.53}]),
                           self.ran(2, "run: a -> realised", [{"total_sales": 243317.77}])], text)
        self.assertEqual((att["final_query"], att["final_query_source"]), ("run: a -> realised", "declared"))
        self.assertEqual(att["lead_queries"], [{"query": "run: a -> model", "rows": [{"total_sales": 267422.53}]}])

    def test_a_result_shaped_as_rest_sends_it_is_read_too(self):
        self.assertEqual(ma.result_rows({"result": json.dumps([{"n": 1}])}), [{"n": 1}])
        self.assertIsNone(ma.result_rows({"result": "not json"}))
        self.assertIsNone(ma.result_rows(None))


class GuidesTheAnswererFetched(unittest.TestCase):
    """Paid run 8, storefront: all 15 answerers fetched the package's guide with get_skill, and it names
    `total_sales`. No search returned that field, and 8 right answers read it. The ledger kept only searches
    and queries, so the search measure read those tries as "never got it" with nothing to say how."""

    def test_the_field_names_a_fetched_guide_spells_out_are_kept(self):
        import tempfile
        lines = [
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "t1", "name": "mcp__publisher__get_skill",
                 "input": {"skill_name": "storefront-conventions"}},
                {"type": "tool_use", "id": "t2", "name": "mcp__publisher__get_context", "input": {}}]}},
            {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text":
                    "## total_sales includes cancelled lines\nUse `status` to leave them out, and `order_count` for orders."}]},
                {"type": "tool_result", "tool_use_id": "t2", "content": [{"type": "text", "text": "gross_margin is elsewhere"}]}]}},
            "not json at all"]
        with tempfile.TemporaryDirectory() as t:
            f = pathlib.Path(t) / "answerer.jsonl"
            f.write_text("".join((json.dumps(x) if isinstance(x, dict) else x) + "\n" for x in lines))
            # Snake-case words and backticked names of the guide's text, and nothing of another tool's result.
            self.assertEqual(ma.guide_tokens(f), ["total_sales", "order_count", "status"])
            self.assertEqual(ma.guide_tokens(pathlib.Path(t) / "none.jsonl"), [])


class UsageFields(unittest.TestCase):
    """The ledger must be able to reprice a run from its own token columns."""

    def test_all_four_token_counts_are_captured(self):
        u = {"input_tokens": 224, "output_tokens": 31507,
             "cache_read_input_tokens": 2435273,
             "cache_creation_input_tokens": 900000}
        self.assertEqual(ma.usage_fields(u), {
            "input_tokens": 224, "output_tokens": 31507,
            "cache_read_tokens": 2435273, "cache_write_tokens": 900000})

    def test_cache_writes_were_the_missing_column(self):
        # The one the ledger never held. On one analysed run it was 44% of the
        # agent's cost; cost_usd carried it and the breakdown could not.
        self.assertIn("cache_write_tokens", ma.usage_fields({}))

    def test_absent_usage_is_all_null_not_a_crash(self):
        self.assertEqual(set(ma.usage_fields(None).values()), {None})


class QueriedPackages(unittest.TestCase):
    """What an attempt actually queried, read off its calls."""

    def test_each_answered_package_once_in_first_use_order(self):
        calls = [
            {"tool": "execute_query", "environment": "samples",
             "package": "storefront", "error": None},
            {"tool": "get_context", "error": None},
            {"tool": "execute_query", "environment": "samples",
             "package": "ecommerce", "version": "0.0.58", "error": None},
            {"tool": "execute_query", "environment": "samples",
             "package": "storefront", "error": None}]
        self.assertEqual(ma.queried_packages(calls),
                         ["samples/storefront", "samples/ecommerce@0.0.58"])

    def test_a_failed_query_measured_nothing_there(self):
        calls = [{"tool": "execute_query", "environment": "samples",
                  "package": "orders", "error": "compile_error"}]
        self.assertEqual(ma.queried_packages(calls), [])

    def test_derive_attempt_reads_where_each_query_ran(self):
        events = [
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "q1",
                 "name": "mcp__publisher__execute_query",
                 "input": {"environment": "samples", "package": "storefront",
                           "model_path": "m.malloy", "query": "run: x -> {}"}}]}},
            {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "q1",
                 "content": [{"type": "text", "text": "{}"}]}]}}]
        with tempfile.TemporaryDirectory() as d:
            a = argparse.Namespace(target="local", hosted_tools=(),
                                   set_dir=pathlib.Path(d) / "set",
                                   answerer_skills=[])
            att = ma.derive_attempt(events, {"qid": "c1"}, a,
                                    pathlib.Path(d), None)
        self.assertEqual(att["queried_packages"], ["samples/storefront"])
        self.assertEqual(att["calls"][0]["package"], "storefront")


class AnswerPromptNamesThePackage(unittest.TestCase):
    """A local answerer is voided for querying another package
    (check_contamination's off-package check). Before, its prompt never said
    not to; the platform prompt did."""

    def test_the_local_prompt_says_to_query_this_package_only(self):
        p = ma.ANSWER_PROMPT.format(environment="examples", package="storefront", question="?")
        self.assertIn('Query only package "storefront" in environment "examples"', p)
        self.assertIn("Do not query any other package, even\nif get_context suggests one.", p)

    def test_the_answerer_is_told_the_questions_givens_and_only_those(self):
        said = ma.givens_line({"givens": {"STORES": ["north"]}})
        self.assertIn('{"STORES": ["north"]}', said)
        self.assertIn("as `givens`, unchanged, on every call", said)
        self.assertEqual(ma.givens_line({"qid": "q"}), "")


class OffloadedToolResult(unittest.TestCase):
    """A response spilled to a file is not an empty response.

    A get_context result too large for the model's context is written to a
    file and replaced by a notice naming the path. The answerer reads the file
    and is unaffected; the ledger used to parse the notice, find no JSON, and
    record an empty entity list -- a total retrieval miss on a call that
    returned in full. One arm printed 86.4% recall against an actual 95%, and
    diagnose then explained the phantom miss with an index-readiness story
    that was false.
    """

    def test_the_body_is_read_back_from_the_named_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / "big.txt"
            p.write_text(json.dumps({"sources": [], "retrieval": "semantic"}))
            out = ma.offloaded_json(
                f"Error: result exceeds maximum allowed tokens. "
                f"Output has been saved to {p}")
        self.assertEqual(out, {"sources": [], "retrieval": "semantic"})

    def test_an_unreadable_path_is_none_not_empty(self):
        self.assertIsNone(ma.offloaded_json("saved to /nope/does-not-exist.txt"))

    def test_an_ordinary_result_is_not_mistaken_for_an_offload(self):
        self.assertIsNone(ma.offloaded_json('{"sources": []}'))


class FollowUpCutOff(unittest.TestCase):
    """An earlier turn of a follow-up that hit the turn cap is flagged on the
    attempt: it is never judged, but the judged turn resumed its session."""

    def test_the_cut_off_turns_are_named(self):
        done = [{"type": "result", "subtype": "success"}]
        cut = [{"type": "result", "subtype": "error_max_turns", "is_error": True}]
        self.assertEqual(ma.prior_cut_off([done, cut, done]), [2])
        self.assertEqual(ma.prior_cut_off([]), [])
        line = ma.progress_line(1, 2, ".", "q", {"prior_truncated": [2]})
        self.assertTrue(line.endswith("! earlier turn 2 hit the turn cap"), line)


class PersistedStubIsTheResult(unittest.TestCase):
    """Above a size the CLI decides, a tool result reaches the answerer as a
    stub naming a file. Reading the stub as the payload scored 14 of 74
    get_context calls on one arm as zero entities delivered."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def block(self, text):
        return {"content": [{"type": "text", "text": text}]}

    def test_the_persisted_output_stub_resolves_to_the_saved_blocks(self):
        saved = self.tmp / "r.json"
        saved.write_text(json.dumps([{"type": "text", "text": "ranked: a, b, c"}]))
        stub = (f"<persisted-output>\nFull output saved to: {saved}\n\n"
                f"Preview (first 2KB):\nranked: a")
        self.assertEqual(ma.result_text(self.block(stub)), "ranked: a, b, c")

    def test_the_token_cap_spelling_resolves_to_the_saved_text(self):
        saved = self.tmp / "r.txt"
        saved.write_text("ranked: a, b, c")
        stub = ("Error: result (68,820 characters across 1 line) exceeds maximum "
                f"allowed tokens. Output has been saved to {saved}.")
        self.assertEqual(ma.result_text(self.block(stub)), "ranked: a, b, c")

    def test_a_stub_whose_file_is_gone_is_left_as_it_was(self):
        stub = f"<persisted-output>\nFull output saved to: {self.tmp / 'gone.json'}\n"
        self.assertEqual(ma.result_text(self.block(stub)), stub)

    def test_a_missing_file_is_reported_as_unmeasured_not_zero(self):
        # A rebuild after the CLI's temporary file is gone: both spellings,
        # with the colon and with the trailing period, name a file, and the
        # caller must record no summary rather than an empty one.
        for note, named in (
                (f"<persisted-output>\nFull output saved to: {self.tmp / 'gone.json'}\n\nPreview", "gone.json"),
                (f"Error: result exceeds maximum allowed tokens. Output has been saved to {self.tmp / 'gone.txt'}.", "gone.txt")):
            with self.subTest(note=note[:30]):
                path, body = ma.saved_result(note)
                self.assertEqual(path, self.tmp / named)
                self.assertIsNone(body)
                self.assertIsNone(ma.offloaded_json(note))

    def test_the_colon_spelling_is_read_back_too(self):
        saved = self.tmp / "r.json"
        saved.write_text(json.dumps({"sources": [], "retrieval": "semantic"}))
        self.assertEqual(ma.offloaded_json(f"<persisted-output>\nFull output saved to: {saved}\n"),
                         {"sources": [], "retrieval": "semantic"})

    def test_a_result_that_mentions_a_real_path_is_left_alone(self):
        # A source doc inside an ordinary JSON result says a file is written
        # somewhere real. That is a result, not a note: it comes back as it is,
        # and the file is never read in its place.
        real = self.tmp / "extract.txt"; real.write_text("not the result")
        result = json.dumps({"sources": [{"docs": f"Nightly extract is written to {real} for downstream jobs."}], "retrieval": "semantic"})
        self.assertEqual(ma.result_text(self.block(result)), result)
        self.assertIsNone(ma.saved_result(f"Nightly extract is written to {real}")[0])

    def test_only_the_clis_own_note_names_a_saved_result(self):
        saved = self.tmp / "r.json"; saved.write_text(json.dumps([{"type": "text", "text": "body"}]))
        self.assertEqual(ma.result_text(self.block(f"see {saved} for details")), f"see {saved} for details")
        self.assertEqual(ma.result_text(self.block(f"<persisted-output>\nFull output saved to: {saved}\n")), "body")

    def test_an_unreadable_file_is_not_read_twice(self):
        # The path is a directory: the read raises OSError, and the note comes
        # back as it was instead of a second read raising out of the handler.
        stub = f"<persisted-output>\nFull output saved to: {self.tmp}\n"
        self.assertEqual(ma.result_text(self.block(stub)), stub)

    def test_an_ordinary_result_is_unchanged(self):
        self.assertEqual(ma.result_text(self.block("{\"sources\": []}")), "{\"sources\": []}")


class AnErroredGetContextIsUnmeasured(unittest.TestCase):
    """A get_context call the server refused (an answerer that left out
    `scopes` gets an MCP validation error) is no ranking at all. Recorded as
    an empty rankedSummary it scored as a search that found nothing, and the
    retrieval score counted a refusal as a miss the run never observed."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set_dir = self.tmp / "set"
        self.set_dir.mkdir()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def rebuild(self, blocks, finished=True):
        d = self.tmp / "art" / "q1"
        d.mkdir(parents=True)
        events = [{"type": kind, "message": {"content": content}}
                  for kind, content in blocks]
        if finished:
            events.append({"type": "result", "subtype": "success",
                           "is_error": False, "usage": {}, "num_turns": 1})
        (d / "answerer.jsonl").write_text(
            "\n".join(json.dumps(e) for e in events) + "\n")
        a = argparse.Namespace(rebuild=True, target="local",
                               set_dir=self.set_dir)
        return ma.run_answerer({"qid": "q1", "question": "how many?"},
                               a, self.tmp / "art")

    def use(self, tid):
        return {"type": "tool_use", "id": tid,
                "name": "mcp__publisher__get_context",
                "input": {"searchTerms": ["orders"]}}

    def res(self, tid, text, err):
        return {"type": "tool_result", "tool_use_id": tid,
                "content": text, "is_error": err}

    def test_a_refused_call_carries_no_summary_and_its_error(self):
        got = self.rebuild([
            ("assistant", [self.use("t1")]),
            ("user", [self.res("t1", "MCP error -32602: scopes required", True)]),
            ("assistant", [{"type": "text", "text": "I could not search."}])])
        self.assertEqual(got["n_get_context"], 1)
        [call] = got["calls"]
        self.assertIsNone(call["rankedSummary"])
        self.assertIn("scopes required", call["error"])

    def test_a_call_that_answered_still_ranks(self):
        # The guard on the errored path must not swallow the ordinary one.
        body = json.dumps({"sources": [{"name": "orders", "relevance": 0.9}]})
        got = self.rebuild([
            ("assistant", [self.use("t1")]),
            ("user", [self.res("t1", body, False)]),
            ("assistant", [{"type": "text", "text": "Orders it is."}])])
        [call] = got["calls"]
        self.assertIsNotNone(call["rankedSummary"])
        self.assertIsNone(call["error"])

    def test_a_call_keeps_the_stored_values_as_the_search_check_does(self):
        from boxes.measure_search_test import FLIGHTS
        got = self.rebuild([
            ("assistant", [self.use("t1")]), ("user", [self.res("t1", json.dumps(FLIGHTS), False)]),
            ("assistant", [{"type": "text", "text": "Done."}])])
        self.assertEqual(got["calls"][0]["rankedSummary"]["values"]["dimension:flights:arrives_at"][1],
                         ["Denver International (DIA)", "Denver"])

    def test_a_call_keeps_the_place_it_was_sent_in(self):
        # Two calls sent together: what came back first says nothing about which was sent first, and a
        # call with no response keeps its place, unmeasured. First-call search is read off that place.
        from boxes import score_answer, search_outcome_test
        from boxes.measure_search_test import FLIGHTS
        listing = {**self.use("list"), "input": {"search_targets": [{"target_type": "source"}]}}
        search = {**self.use("search"), "input": {
            "search_targets": [{"target_type": "dimension", "search_text": "arrival"}]}}
        body = {"list": json.dumps({"sources": []}), "search": json.dumps(FLIGHTS)}
        routes = search_outcome_test.routes(search_outcome_test.route("flights", ["arrives_at"]))
        ok = lambda *ids: [self.res(x, body[x], False) for x in ids]  # noqa: E731
        for why, sent, came, want in (
                ("in order", (listing, search), ok("list", "search"), "failed"),
                ("reversed", (listing, search), ok("search", "list"), "failed"),
                ("the listing has no response", (listing, search), ok("search"), "failed"),
                ("the listing errored", (listing, search), [*ok("search"), self.res("list", "refused", True)], "failed"),
                ("a whole search first, reversed", (search, listing), ok("list", "search"), "passed"),
                ("the search has no response", (search, listing), ok("list"), "unknown"),
                ("the search errored", (search, listing), [*ok("list"), self.res("search", "refused", True)], "unknown"),
                ("nothing came back", (search,), [], "unknown")):
            with self.subTest(why):
                shutil.rmtree(self.tmp / "art", ignore_errors=True)
                att = self.rebuild([("assistant", list(sent)), ("user", came)])
                self.assertEqual([bool((c["search_targets"][0]).get("search_text")) for c in att["calls"]],
                                 [u is search for u in sent])
                self.assertEqual(att["n_get_context"], len(att["calls"]))
                self.assertEqual(score_answer.retrieval({"qid": "q1"}, att, routes)[0]["first_call_complete"], want)

    def test_a_transcript_cut_off_before_its_end_does_not_say_there_was_no_search(self):
        from boxes import score_answer, search_outcome_test
        routes = search_outcome_test.routes(search_outcome_test.route("flights", ["arrives_at"]))
        said = ("assistant", [{"type": "text", "text": "Let me look."}])
        for finished, want in ((False, "unknown"), (True, "failed")):
            with self.subTest(want):
                shutil.rmtree(self.tmp / "art", ignore_errors=True)
                att = self.rebuild([said], finished)
                self.assertEqual(score_answer.retrieval({"qid": "q1"}, att, routes)[0]["first_call_complete"], want)

    def test_a_query_with_no_response_keeps_its_place_and_is_not_read_as_answered(self):
        q = lambda tid, text: {"type": "tool_use", "id": tid, "name": "mcp__publisher__execute_query",  # noqa: E731
                               "input": {"query": text, "modelPath": f"{tid}.malloy"}}
        att = self.rebuild([("assistant", [q("a", "run: a"), q("b", "run: b"), q("c", "run: c")]),
                            ("user", [self.res("b", '{"result": "[]"}', False), self.res("a", '{"result": "[]"}', False)])])
        self.assertEqual([(c["query"], c["error"]) for c in att["calls"]],
                         [("run: a", None), ("run: b", None), ("run: c", ma.NO_RESPONSE)])
        self.assertEqual((att["final_query"], att["final_query_source"], att["final_model_path"]),
                         ("run: b", "last_ok", "b.malloy"))

    def test_the_targets_are_recorded_as_sent(self):
        # `targets` alone drops the bare target and the type of each one
        # becomes part of a string.
        use = self.use("t1")
        use["input"] = {"search_targets": [
            {"target_type": "measure", "search_text": "revenue"},
            {"target_type": "source"}]}
        body = json.dumps({"sources": [{"name": "orders", "relevance": 0.9}]})
        got = self.rebuild([("assistant", [use]),
                            ("user", [self.res("t1", body, False)])])
        [call] = got["calls"]
        self.assertEqual(call["search_targets"], [
            {"target_type": "measure", "search_text": "revenue"},
            {"target_type": "source", "search_text": None}])


class QueryRecords(unittest.TestCase):
    """ME1: each query the answerer ran is run again over REST for what it reads, once, and kept."""

    def test_each_query_is_read_once_and_the_final_one_is_marked(self):
        from boxes import fixtures
        sent = []

        def send(base, env, pkg, model, q, givens=None):
            sent.append(q)
            return {"rows": [], "path": {"query": {"sourceName": "order_items", "groupedBy": [],
                                                   "filteredBy": [], "measures": [q.split()[-1]]}}}
        att = {"final_query": "run: b", "calls": [
            {"tool": "execute_query", "query": "run: a", "modelPath": "m.malloy", "error": "HTTP 400: bad"},
            {"tool": "get_context"},
            {"tool": "execute_query", "query": "run: b", "modelPath": "m.malloy", "error": None}]}
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        with mock.patch.object(ma, "SEND", send):
            got = ma.query_records(att, fixtures.SUBJECT, d, None)
            again = ma.query_records(att, fixtures.SUBJECT, d, "the server did not answer")
        self.assertEqual(sent, ["run: a", "run: b"])
        self.assertEqual(got, again)
        self.assertEqual([(r["seq"], r["fields"], r["failed"], r["final"]) for r in got],
                         [(1, ["a"], True, False), (2, ["b"], False, True)])

    def test_a_server_that_serves_another_model_is_not_asked(self):
        from boxes import fixtures
        att = {"final_query": "run: a", "calls": [{"tool": "execute_query", "query": "run: a", "error": None}]}
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        with mock.patch.object(ma, "SEND", lambda *a, **k: self.fail("asked")):
            (r,) = ma.query_records(att, fixtures.SUBJECT, d, "the server serves model version x")
        self.assertEqual((r["known"], r["final"]), (False, True))


class ProgressLine(unittest.TestCase):
    """A rebuilt attempt has no wall time; the line must not read `Nones`."""

    def test_no_wall_time_prints_no_time(self):
        line = ma.progress_line(1, 7, ".", "q1", {"n_get_context": 1, "n_execute": 1,
                                                  "wall_seconds": None})
        self.assertEqual(line, "  [1/7] . q1 (1gc/1eq)")

    def test_a_wall_time_is_printed(self):
        line = ma.progress_line(2, 7, "!", "q2", {"n_get_context": 3, "n_execute": 0,
                                                  "wall_seconds": 12.6})
        self.assertEqual(line, "  [2/7] ! q2 (3gc/0eq 12.6s)")


if __name__ == "__main__":
    unittest.main()


class ItemSummary(unittest.TestCase):
    """What the history reads of an answer, stored beside its item."""

    def test_tool_calls_are_the_hosts_count_else_searches_and_queries(self):
        self.assertEqual(ma.item_summary({"host_tool_uses": 3, "n_get_context": 9})["tool_calls"], 3)
        self.assertEqual(ma.item_summary({"n_get_context": 2, "n_execute": 1})["tool_calls"], 3)
        self.assertIsNone(ma.item_summary({})["tool_calls"])

    def test_tokens_read_count_the_cache_and_none_is_unknown(self):
        got = ma.item_summary({"input_tokens": 10, "cache_read_tokens": 5, "output_tokens": 7})
        self.assertEqual((got["input_tokens"], got["output_tokens"]), (15, 7))
        self.assertEqual(ma.item_summary(None), {"final_query": None, "answer_text": None, "seconds": None,
                                                 "turns": None, "tool_calls": None, "cost_usd": None,
                                                 "input_tokens": None, "output_tokens": None})
