#!/usr/bin/env python3
"""Tests for run_baseline's recording decisions: which query an attempt is
credited with, which retriever answered, what was actually re-executed, and
when an attempt is unjudgeable."""
import argparse
import contextlib
import io
import json
import time
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import run_baseline as rb  # noqa: E402
from boxes import pin_rules  # noqa: E402
import agent_harness  # noqa: E402
from boxes import measure_answer as ma  # noqa: E402
from boxes import score_answer as sa  # noqa: E402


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


class Retrieval(unittest.TestCase):
    def att(self, *modes):
        return {"calls": [{"tool": "get_context", "retrieval_mode": m}
                          for m in modes]}

    def test_all_semantic(self):
        mode, tally = rb.retrieval_summary([self.att("semantic", "semantic")])
        self.assertEqual(mode, "semantic")
        self.assertEqual(tally["semantic"], 2)

    def test_a_provider_that_fell_over_partway_is_mixed(self):
        self.assertEqual(
            rb.retrieval_summary([self.att("semantic", "lexical")])[0], "mixed")

    def test_no_provider_is_unreported_not_lexical(self):
        # An unrecorded retriever is not evidence that it was lexical.
        self.assertEqual(rb.retrieval_summary([self.att(None)])[0],
                         "unreported")

    def test_a_call_that_did_not_rank_does_not_dilute_semantic(self):
        # Only a ranking call names a retriever. An enumeration or a targeted
        # lookup comes back without one on a fully semantic server, and reading
        # that as a partial fall-back tripped the gate on runs where nothing
        # fell back -- suppressing the discoverability findings they paid for.
        self.assertEqual(
            rb.retrieval_summary([self.att("semantic", None)])[0], "semantic")

    def test_an_unranked_call_does_not_dilute_lexical_either(self):
        self.assertEqual(
            rb.retrieval_summary([self.att("lexical", None)])[0], "lexical")

    def test_execute_query_is_not_retrieval(self):
        att = {"calls": [{"tool": "execute_query", "retrieval_mode": None}]}
        self.assertEqual(rb.retrieval_summary([att]),
                         ("unreported", {"semantic": 0, "lexical": 0,
                                         "indexing": 0, "error": 0,
                                         "unreported": 0}))

    def test_a_call_answered_indexing_makes_the_run_unavailable(self):
        mode, tally = rb.retrieval_summary([self.att("semantic", "indexing")])
        self.assertEqual(mode, "unavailable")
        self.assertEqual((tally["semantic"], tally["indexing"]), (1, 1))

    def test_a_call_answered_error_makes_the_run_unavailable(self):
        mode, tally = rb.retrieval_summary([self.att("error")])
        self.assertEqual((mode, tally["error"]), ("unavailable", 1))

    def test_unavailable_wins_over_mixed(self):
        self.assertEqual(
            rb.retrieval_summary([self.att("semantic", "lexical", "error")])[0],
            "unavailable")


class ReExecution(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def pred(self, qid: str, query, rendered: str) -> None:
        d = self.tmp / qid
        d.mkdir(parents=True)
        (d / "prediction.json").write_text(
            json.dumps({"query": query, "rendered": rendered}))

    def test_counts_separate_a_failure_from_an_absent_query(self):
        self.pred("ok1", "run: a", "| total |\n| 1 |")
        self.pred("bad", "run: b", "(re-execution failed: no such field)")
        self.pred("none", None, "(the answerer ran no query, so there is "
                                "nothing to re-execute)")
        self.pred("skip", "run: d", "(not re-executed: the server is not "
                                    "serving the model)")
        got = rb.reexecution_summary(self.tmp,
                                     ["ok1", "bad", "none", "skip", "absent"])
        self.assertEqual(got, {"attempted": 2, "ok": 1, "failed": 1,
                               "noQuery": 1, "notReExecuted": 1, "notJudged": 0,
                               "missing": 1})

    def test_every_case_lands_in_exactly_one_bucket(self):
        # The denominator. `notReExecuted` and `missing` used to `continue`
        # without counting, so summing the buckets against the case count was
        # short by however many cases took those two paths, with nothing
        # naming them.
        self.pred("ok1", "run: a", "| total |\n| 1 |")
        self.pred("bad", "run: b", "(re-execution failed: no such field)")
        self.pred("none", None, "(nothing to re-execute)")
        self.pred("skip", "run: d", "(not re-executed: the server is not "
                                    "serving the model)")
        qids = ["ok1", "bad", "none", "skip", "absent"]
        got = rb.reexecution_summary(self.tmp, qids)
        self.assertEqual(
            got["ok"] + got["failed"] + got["noQuery"]
            + got["notReExecuted"] + got["notJudged"] + got["missing"],
            len(qids))
        # `attempted` is the derived one, outside the partition.
        self.assertEqual(got["attempted"], got["ok"] + got["failed"])

    def test_unreadable_prediction_counts_as_missing(self):
        d = self.tmp / "junk"
        d.mkdir(parents=True)
        (d / "prediction.json").write_text("{not json")
        got = rb.reexecution_summary(self.tmp, ["junk"])
        self.assertEqual(got["missing"], 1)

    def test_a_case_the_judge_never_saw_is_not_a_missing_artifact(self):
        # A freshly imported set is `provisional` throughout, so every case is
        # refused before the judge and no prediction file exists. That read as
        # N corrupt artifacts beside `predictionsReExecuted: true`.
        self.pred("ok1", "run: a", "| total |\n| 1 |")
        got = rb.reexecution_summary(self.tmp, ["ok1", "prov", "prov2"],
                                     judged={"ok1"})
        self.assertEqual((got["ok"], got["notJudged"], got["missing"]),
                         (1, 2, 0))

    def test_without_the_judged_set_the_old_partition_holds(self):
        got = rb.reexecution_summary(self.tmp, ["absent"])
        self.assertEqual((got["notJudged"], got["missing"]), (0, 1))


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


class RunProvenance(unittest.TestCase):
    """A run is only as quotable as its poorest source."""

    def test_all_spawned_is_spawned_t3(self):
        self.assertEqual(rb.run_provenance([{}, {}]), ("spawned", "T3"))

    def test_one_logged_attempt_makes_the_run_logs(self):
        # A mixed run cannot be read as a spawned one.
        src, tier = rb.run_provenance(
            [{}, {"host_log": False, "answer_captured": True}])
        self.assertEqual(src, "logs")

    def test_the_tier_is_the_weakest_not_the_most_common(self):
        # Reporting T2 for a set where one session kept no prose puts a pass
        # rate on a denominator that silently excluded it.
        _src, tier = rb.run_provenance([
            {"host_log": False, "answer_captured": True},
            {"host_log": False, "answer_captured": True},
            {"host_log": False, "answer_captured": False}])
        self.assertEqual(tier, "T1")

    def test_logged_with_prose_throughout_is_t2(self):
        _src, tier = rb.run_provenance([
            {"host_log": False, "answer_captured": True}])
        self.assertEqual(tier, "T2")

    def test_no_attempts_at_all_does_not_claim_a_logged_run(self):
        self.assertEqual(rb.run_provenance([]), ("spawned", "T3"))


class JudgeGate(unittest.TestCase):
    """The gate decides what is unjudgeable, and it is not `submitted`."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        # rebuild without rejudge returns before any model call, so reaching
        # `no_saved_verdict` proves the attempt got past the gate.
        self.a = argparse.Namespace(rebuild=True, rejudge=False)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def judge(self, att, golden=None):
        # A verified golden, so this class tests the submission gate alone. An
        # empty `golden` is its own refusal now (GoldenStatusGate below), and
        # leaving it empty here made these tests pass through the wrong gate.
        case = {"qid": "q", "question": "?",
                "golden": golden if golden is not None
                else {"status": "verified", "value": 1}}
        return sa.run_judge(case, att, self.a, self.tmp, "", "", False)

    def test_neither_text_nor_query_is_not_submitted(self):
        v = self.judge({"answer_text": "", "submitted": False})
        self.assertEqual(v["reason"], "not_submitted")
        self.assertIsNone(v["verdict"])

    def test_a_source_that_recorded_no_prose_is_refused_not_judged(self):
        # The agent may have answered perfectly; the logs simply did not keep
        # it. Judging the empty string against the golden would score a limit
        # of the measurement as a wrong answer.
        v = self.judge({"answer_text": "", "submitted": True,
                        "answer_captured": False})
        self.assertEqual(v["reason"], "no_answer_captured")
        self.assertIsNone(v["verdict"])

    def test_that_refusal_outranks_an_unestablished_golden(self):
        # Establishing the golden would not make this attempt judgeable, so the
        # reason names the blocker that cannot be cleared.
        v = self.judge({"answer_text": "", "submitted": True,
                        "answer_captured": False},
                       golden={"status": "provisional", "value": 1})
        self.assertEqual(v["reason"], "no_answer_captured")

    def test_an_agent_that_said_nothing_is_still_judged(self):
        # `answer_captured` absent is the spawned case: the transcript COULD
        # have carried prose and carried none, which is a result about the
        # agent and belongs to the judge.
        v = self.judge({"answer_text": "", "submitted": True})
        self.assertEqual(v["reason"], "no_saved_verdict")

    def test_prose_with_no_query_is_still_judged(self):
        # A confident refusal on an answerable case has to be scorable, or the
        # answerable-sounds-unanswerable cases measure nothing.
        v = self.judge({"answer_text": "I cannot answer that.",
                        "submitted": False})
        self.assertEqual(v["reason"], "no_saved_verdict")

    def test_a_query_with_no_prose_is_still_judged(self):
        v = self.judge({"answer_text": "", "submitted": True})
        self.assertEqual(v["reason"], "no_saved_verdict")

    def test_an_unstamped_golden_is_provisional_and_takes_no_verdict(self):
        # Golden's rule (golden_rules.status_of): a golden with no status reads as
        # provisional, and a provisional golden is not scored.
        v = self.judge({"answer_text": "1830000", "submitted": True},
                       golden={"value": 1830000})
        self.assertEqual(v["reason"], "golden_provisional")


class VerdictObject(unittest.TestCase):
    """Finding the judge's verdict in a reply that holds other braces.

    The old read spanned from the FIRST brace in the document to the last, so a
    judge that quoted a Malloy snippet on its way to deciding handed
    `json.loads` a blob starting mid-query. The case then counted in no bucket
    at all and left the denominator the pass rate is printed over.
    """

    GOOD = '{"why": "the figures agree", "verdict": "match", "confidence": 9}'

    def test_a_quoted_malloy_query_does_not_break_the_read(self):
        # The reproduction: a fenced query, then the verdict.
        text = ("```malloy\nrun: orders -> { aggregate: n is count() }\n```\n"
                f"Looks right.\n{self.GOOD}")
        self.assertEqual(sa.parse_verdict(text)["verdict"], "match")

    def test_the_last_verdict_object_wins(self):
        # The judge is told to end with the object, and prose reasoning toward
        # it may quote a draft on the way.
        text = ('{"why": "draft", "verdict": "near_match", "confidence": 6}\n'
                f"On reflection:\n{self.GOOD}")
        v = sa.parse_verdict(text)
        self.assertEqual(v["verdict"], "match")
        self.assertEqual(v["reason"], "the figures agree")

    def test_a_nested_object_still_parses(self):
        text = ('{"why": "a", "verdict": "match", "confidence": 9, '
                '"column_pairing": {"gold": "pred"}}')
        self.assertEqual(sa.parse_verdict(text)["column_pairing"],
                         {"gold": "pred"})

    def test_prose_around_the_object_is_fine(self):
        self.assertEqual(
            sa.parse_verdict(f"Here you go:\n{self.GOOD}\nHope that helps"
                             )["verdict"], "match")

    def test_a_reply_with_no_object_is_unparseable(self):
        # The shape five cases across three runs actually produced: the judge
        # reasons to the point of deciding and the process ends.
        v = sa.parse_verdict("I have what I need to decide.")
        self.assertIsNone(v["verdict"])
        self.assertEqual(v["reason"], "judge_unparseable")

    def test_braces_without_a_verdict_are_not_a_verdict(self):
        v = sa.parse_verdict('{"note": "no verdict here"}')
        self.assertEqual(v["reason"], "judge_unparseable")

    def test_model_gap_keeps_a_few_short_distinct_terms(self):
        text = ('{"why": "a", "verdict": "match", "confidence": 9, "model_gap": '
                '["summer, on orders", "summer, on orders", 7, "", "' + "x" * 200 + '",'
                ' "b", "c", "d", "e"]}')
        gaps = sa.parse_verdict(text)["model_gap"]
        self.assertEqual(gaps[0], "summer, on orders")
        self.assertEqual(len(gaps), sa.MODEL_GAP_MAX)
        self.assertEqual(len(gaps[1]), sa.MODEL_GAP_CHARS)

    def test_no_model_gap_writes_no_field(self):
        self.assertNotIn("model_gap", sa.parse_verdict(self.GOOD))
        self.assertNotIn("model_gap", sa.parse_verdict(
            '{"why": "a", "verdict": "match", "confidence": 9, "model_gap": "summer"}'))

    def test_the_retry_predicate_agrees_with_the_parser(self):
        # `judge_unusable` reuses `parse_verdict` rather than re-deciding what
        # parseable means, so a reply this now reads must not be re-rolled.
        text = f"```malloy\nrun: x -> {{ aggregate: n is count() }}\n```\n{self.GOOD}"
        self.assertFalse(sa.judge_unusable([{"type": "assistant"}], text))


class JudgePrompt(unittest.TestCase):
    """What the judge is SHOWN, and whether a run can say which version of it.

    The tests cover the code paths; the defect that ran for three arms was in
    the text the model reads. These are about that text.
    """

    def test_the_prompt_is_pinned_separately_from_the_skill(self):
        # `rubricSha` hashes eval-judge/SKILL.md. The prompt template lives
        # here and carries the golden rendering and the tie-breaking rules, so
        # a run that names only the skill cannot say which judge it ran.
        import ledger
        self.assertIn("judgePromptSha", ledger.RUN_OPTIONAL)

    def test_a_stale_rubric_figure_loses_to_the_golden(self):
        # An answer holding the golden's own figures was failed against a
        # rubric still quoting the previous morning's. Stated as a rule the
        # judge applies at any precision, rather than a regex over prose.
        self.assertIn("Where the CASE RUBRIC quotes a figure that the GOLDEN "
                      "contradicts", sa.JUDGE_PROMPT)
        self.assertIn("the rubric's figure is stale prose", sa.JUDGE_PROMPT)


class JudgeCostAcrossARebuild(unittest.TestCase):
    """A rebuild spends nothing on judging and must not erase what judging cost.

    Found by writing a report off a rebuilt run: its cost line read $0.00 judge
    for verdicts the original arm had paid $0.78 for.
    """

    def test_a_run_that_judged_records_what_it_spent(self):
        self.assertEqual(rb.carry_judge_cost(0.78, None), (0.78, False))

    def test_a_rebuild_keeps_the_earlier_figure_and_marks_it(self):
        self.assertEqual(rb.carry_judge_cost(0.0, 0.78), (0.78, True))

    def test_a_rejudge_wins_over_the_earlier_figure(self):
        # It really did judge again, so the new spend is this run's own.
        self.assertEqual(rb.carry_judge_cost(0.91, 0.78), (0.91, False))

    def test_a_first_run_with_nothing_before_it_records_zero(self):
        self.assertEqual(rb.carry_judge_cost(0.0, None), (0.0, False))

    def test_a_prior_of_zero_is_not_carried(self):
        # --no-judge then rebuild: there is no earlier spend to protect, and
        # marking it carried would claim a judging that never happened.
        self.assertEqual(rb.carry_judge_cost(0.0, 0.0), (0.0, False))

    def test_the_prior_is_read_before_run_json_is_rewritten(self):
        # The whole defect: read after `run_config` writes, it is always None
        # and the fix silently does nothing.
        src = pathlib.Path(rb.__file__).read_text()
        self.assertLess(src.index("prior_judge = prior_judge_cost(a.out)"),
                        src.index("pin_rules.write_pins(a.out"))

    def test_a_missing_or_unreadable_run_json_is_none(self):
        tmp = pathlib.Path(tempfile.mkdtemp())
        try:
            self.assertIsNone(rb.prior_judge_cost(tmp))
            (tmp / "run.json").write_text("{not json")
            self.assertIsNone(rb.prior_judge_cost(tmp))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class HeldOutKeysAreScored(unittest.TestCase):
    """A holdout or test golden lives in the set's sealed folder, not its working
    copy (ledger.seal_set), and is still scored with its golden."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set = self.tmp / "set"
        (self.set / "rows").mkdir(parents=True)
        (self.set / "rows" / "q-rows.csv").write_text("region,n\nNorth,1830001\n")
        cases = [{"qid": "q-hold", "question": "How many?", "split": "holdout",
                  "golden": {"kind": "scalar", "status": "verified", "value": {"n": 4711931}}},
                 {"qid": "q-rows", "question": "By region?", "split": "test",
                  "golden": {"kind": "rows", "status": "verified", "path": "rows/q-rows.csv"}}]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        rb.ledger.seal_set(self.set)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_a_holdout_question_is_still_scored_with_its_key(self):
        working = (self.set / "cases.jsonl").read_text()
        self.assertNotIn("4711931", working)
        self.assertFalse((self.set / "rows" / "q-rows.csv").exists())
        cases = {c["qid"]: c for c in rb.ledger.read_cases(self.set)}  # as main() reads the set
        self.assertIn("4711931", sa.golden_for_judge(cases["q-hold"]["golden"], self.set, "q-hold"))
        self.assertIn("1830001", sa.golden_for_judge(cases["q-rows"]["golden"], self.set, "q-rows"))
        # The saved verdict is reached, so the golden passed the golden gate.
        art = self.tmp / "art"
        (art / "q-hold").mkdir(parents=True)
        (art / "q-hold" / "judge.md").write_text('{"why": "same", "verdict": "match", "confidence": 9}')
        v = sa.run_judge(cases["q-hold"], {"answer_text": "4,711,931", "submitted": True},
                         argparse.Namespace(rebuild=True, rejudge=False, set_dir=self.set), art, "", "", False)
        self.assertEqual(v["verdict"], "match")
        # main() reads the set through ledger.read_cases, never the raw file.
        src = (pathlib.Path(__file__).resolve().parent / "run_baseline.py").read_text()
        self.assertNotIn('read_jsonl(a.set_dir / "cases.jsonl")', src)


class TruncatedAttempt(unittest.TestCase):
    """An attempt the turn cap cut off is not judged.

    Measured on a 29-case customer arm: four attempts ended at exactly 31 turns
    with `error_max_turns`, and each went to the judge as a complete answer.
    One of them was a planning fragment -- "Let me build the correct monthly
    trend query" -- which the judge scored `no_match` at confidence 9, where it
    counted in the pass rate as if the model had got the question wrong.
    """

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def judge(self, att, *, rebuild=True, rejudge=False, golden=None):
        a = argparse.Namespace(rebuild=rebuild, rejudge=rejudge)
        return sa.run_judge(
            {"qid": "q", "question": "?",
             "golden": golden if golden is not None else {"status": "verified",
                                                          "value": 1}},
            att, a, self.tmp, "", "", False)

    def test_a_truncated_attempt_is_refused_and_says_so(self):
        v = self.judge({"answer_text": "Let me build the correct query.",
                        "submitted": True, "error": "error_max_turns"})
        self.assertIsNone(v["verdict"])
        self.assertEqual(v["reason"], "answerer_truncated")

    def test_it_is_decided_before_a_saved_verdict_is_reused(self):
        # The point of putting it first: `--rebuild` over the runs that
        # motivated this re-derives the right ledger from their transcripts,
        # rather than restoring the verdict the truncated attempt was given.
        (self.tmp / "q").mkdir(parents=True)
        (self.tmp / "q" / "judge.md").write_text(
            '{"why": "trails off", "verdict": "no_match", "confidence": 9}')
        v = self.judge({"answer_text": "frag", "submitted": True,
                        "error": "error_max_turns"})
        self.assertEqual(v["reason"], "answerer_truncated")
        self.assertIsNone(v["verdict"])

    def test_it_is_decided_before_the_golden_gate(self):
        # Order matters the other way too: a truncated attempt against a
        # provisional golden is truncated. Both refuse, and the one that names
        # the harness's own setting is the one a conductor can act on.
        v = self.judge({"answer_text": "frag", "submitted": True,
                        "error": "error_max_turns"},
                       golden={"status": "provisional", "value": 1})
        self.assertEqual(v["reason"], "answerer_truncated")

    def test_any_other_harness_failure_is_also_refused(self):
        # The four-strikes abort does NOT cover this: it stops the arm and
        # still judges what it collected. Measured on a live run, four attempts
        # whose text was the CLI's own "model not found" message were scored
        # `no_match` for $0.29, and the run printed `passed 0 of 4 decided
        # (0%)` about a model no answerer had reached.
        v = self.judge({"answer_text": "Error: model not found",
                        "submitted": False, "error": "error_during_execution"})
        self.assertIsNone(v["verdict"])
        self.assertTrue(v["reason"].startswith("environment_failure"))
        # The cap keeps its own word, because the remedy differs: re-run those
        # cases at a higher cap, versus fix the environment and re-run the arm.
        self.assertNotIn("truncated", v["reason"])

    def test_the_cli_reporting_subtype_success_on_an_error_still_refuses(self):
        # Observed exactly: `is_error` true with subtype "success", so the
        # attempt carried `run_error: "success"`. Testing the VALUE would have
        # let every one of those through; the test is that an error was
        # reported at all.
        v = self.judge({"answer_text": "Error: model not found",
                        "submitted": False, "error": "success"})
        self.assertIsNone(v["verdict"])
        self.assertTrue(v["reason"].startswith("environment_failure"))

    def test_a_clean_attempt_is_unaffected(self):
        v = self.judge({"answer_text": "4.2M", "submitted": True,
                        "error": None})
        self.assertEqual(v["reason"], "no_saved_verdict")


class ContaminatedVerdict(unittest.TestCase):
    """A voided verdict says why, and keeps what the judge said.

    Nulling in silence left a score event carrying a correct `reason` and
    `confidence` beside `verdict: null`, which is indistinguishable from the
    field being dropped on the write path -- and was read as exactly that in a
    real run report, where nine "lost" verdicts were recovered by re-parsing
    the stored judge replies. They had been voided on purpose.
    """

    def void(self, verdict, breaches, *, vetoed=False):
        """The real nulling, not a copy of it: `main` calls this same
        function, so a change there cannot pass these tests by drifting."""
        v = sa.vetoed(["X"]) if vetoed else dict(verdict)
        return sa.void_contaminated(v, breaches)

    def test_a_voided_verdict_names_contamination(self):
        v = self.void({"verdict": "match", "reason": "the figures agree",
                       "confidence": 9},
                      ["host tool available to the answerer: Bash"])
        self.assertIsNone(v["verdict"])
        self.assertEqual(v["reason"], "contaminated")
        # The schema documents this reason; before, the judge's own prose sat
        # here and the null looked like a bug.
        self.assertEqual(v["judge_verdict"], "match")

    def test_a_veto_that_is_also_contaminated_names_no_judge(self):
        # The veto decides before any judge is asked, so there is no judge's
        # read to keep: `judge_verdict` stays empty rather than taking the
        # veto's own `no_match`.
        v = self.void({}, ["mcp server 'malloy' failed"], vetoed=True)
        self.assertIsNone(v["verdict"])
        self.assertEqual(v["reason"], "contaminated")
        self.assertIsNone(v["judge_verdict"])

    def test_a_clean_attempt_keeps_its_verdict_and_reason(self):
        v = self.void({"verdict": "match", "reason": "the figures agree",
                       "confidence": 9}, [])
        self.assertEqual(v["verdict"], "match")
        self.assertEqual(v["reason"], "the figures agree")

    def test_every_null_verdict_reason_is_in_the_documented_set(self):
        # The generalisation of the report's own ask ("a score event with a
        # reason also has a verdict, or an explicit unreadable marker"): a null
        # verdict must always name which of the known causes it was, so no
        # future nulling can be silent the way contamination was.
        reference = (pathlib.Path(rb.__file__).parent.parent.parent
                     / "eval-answer" / "reference")
        schema = "".join((reference / name).read_text() for name in
                         ("ledger-schema.md", "ledger-schema-events.md"))
        for reason in ("not_submitted", "contaminated", "answerer_truncated",
                       "judge_unparseable", "no_saved_verdict"):
            with self.subTest(reason):
                self.assertIn(reason, schema)


class GoldenStatusGate(unittest.TestCase):
    """A verdict is refused against a golden nobody has established.

    `skill:eval-answer` has said since it was written that no verdict issues
    "when the golden is missing, provisional, invalid, or ambiguous". Only the
    attempt half of that sentence was implemented: `golden.status` was read
    once, into a COPY of the verdict, so the set's own word never reached the
    aggregate. Every such case was judged in full and counted in the rate.
    """

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.a = argparse.Namespace(rebuild=True, rejudge=False)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def judge(self, golden):
        return sa.run_judge({"qid": "q", "question": "?", "golden": golden},
                            {"answer_text": "4.2M", "submitted": True},
                            self.a, self.tmp, "", "", False)

    def test_provisional_is_refused_and_says_so(self):
        # The one that matters now: eval-import writes `provisional` on every
        # imported golden and enforces it on write, so the importer
        # manufactures exactly the sets this would have scored.
        v = self.judge({"status": "provisional", "value": 4200000})
        self.assertIsNone(v["verdict"])
        self.assertEqual(v["reason"], "golden_provisional")
        # The golden's own status goes in `golden_status`, never in `judge_doubt`,
        # which holds only the judge's word about the golden.
        self.assertEqual(v["golden_status"], "provisional")
        self.assertNotIn("judge_doubt", v)

    def test_invalid_and_ambiguous_are_refused(self):
        for st in ("invalid", "ambiguous"):
            with self.subTest(st):
                v = self.judge({"status": st, "value": 1})
                self.assertIsNone(v["verdict"])
                self.assertEqual(v["reason"], f"golden_{st}")

    def test_a_key_the_set_marks_wrong_is_refused(self):
        v = self.judge({"status": "verified_wrong", "value": 1})
        self.assertIsNone(v["verdict"])
        self.assertEqual(v["reason"], "golden_verified_wrong")

    def test_no_golden_at_all_is_refused(self):
        for g in ({}, None):
            with self.subTest(g):
                v = self.judge(g)
                self.assertIsNone(v["verdict"])
                self.assertEqual(v["reason"], "golden_missing")

    def test_verified_passes_the_gate(self):
        v = self.judge({"status": "verified", "value": 1})
        self.assertEqual(v["reason"], "no_saved_verdict")

    def test_a_criteria_golden_with_no_value_passes_the_gate(self):
        # `criteria` holds no value by design; its clauses are the comparison.
        # Refusing a value-less golden would drop every such case, and every
        # deliberately-unanswerable case with it.
        # The clauses live in `rubric`, which is the documented field
        # (reference/case-format.md); this fixture said `criteria` and nothing
        # read it, so the drift was invisible until a renderer had to find them.
        v = self.judge({"status": "verified", "kind": "criteria",
                        "rubric": "breaks the total out by region"})
        self.assertEqual(v["reason"], "no_saved_verdict")


    def test_refusal_is_decided_before_a_saved_verdict_is_reused(self):
        # `--rebuild` without `--rejudge` returns the saved judge.md. A saved
        # verdict against an unestablished key is not evidence either.
        (self.tmp / "q").mkdir(parents=True)
        (self.tmp / "q" / "judge.md").write_text("VERDICT: match\n")
        v = self.judge({"status": "provisional", "value": 1})
        self.assertEqual(v["reason"], "golden_provisional")

    def test_the_refusals_are_exactly_the_documented_five(self):
        # Pinned against the contract's own sentence rather than restated.
        skill = (pathlib.Path(rb.__file__).parent.parent.parent
                 / "eval-answer" / "SKILL.md").read_text()
        self.assertIn("missing, provisional, invalid, ambiguous,\nor needs review", skill)
        # Golden's one rule: every status but the scored ones is refused.
        from boxes import golden_rules
        self.assertEqual({s for s in golden_rules.STATUSES if sa.golden_refusal({"status": s})},
                         {"provisional", "invalid", "ambiguous", "needs_review", "verified_wrong"})
        self.assertEqual(sa.golden_refusal({"value": 1}), "golden_provisional")

    def test_a_call_past_the_package_voids_the_attempt(self):
        import tempfile
        events = [{"type": "assistant", "message": {"content": [
            {"type": "tool_use", "name": "mcp__publisher__get_context",
             "input": {"scopes": [{"environment": "box", "package": "feederwatch"}]}},
            {"type": "tool_use", "name": "mcp__publisher__execute_query",
             "input": {"packageName": "feederwatch-opt", "query": "run: goldens -> {select: *}"}}]}}]
        d = pathlib.Path(tempfile.mkdtemp())
        self.assertEqual(ma.path_breaches(events, d, "feederwatch"),
                         ["mcp__publisher__execute_query named package feederwatch-opt, not feederwatch"])
        self.assertEqual(ma.path_breaches(events, d), [])

    def test_a_key_that_needs_review_is_not_scored(self):
        self.assertEqual(sa.golden_refusal({"kind": "scalar", "value": {"n": 1}, "status": "needs_review"}),
                         "golden_needs_review")


class GoldenForJudge(unittest.TestCase):
    """What the GOLDEN line of the judge prompt says, per kind.

    A `criteria` golden rendered as "unanswerable" is a contradiction the judge
    can see, and one called it rather than scoring the case.
    """

    def test_criteria_never_says_unanswerable(self):
        line = sa.golden_for_judge(
            {"kind": "criteria", "rubric": "names the channels"})
        self.assertNotIn("unanswerable", line)
        self.assertIn("CASE RUBRIC", line)

    def test_unanswerable_says_so(self):
        self.assertIn("unanswerable",
                      sa.golden_for_judge({"kind": "unanswerable"}))

    def test_a_scalar_renders_its_value(self):
        self.assertEqual(
            sa.golden_for_judge({"kind": "scalar", "value": {"total": 12.5}}),
            '{"total": 12.5}')

    def test_rows_render_the_list(self):
        self.assertEqual(
            sa.golden_for_judge({"kind": "rows", "value": [{"a": 1}]}),
            '[{"a": 1}]')

    def test_an_explicit_null_value_is_a_refusal_case(self):
        # How the ecommerce set's four refusal cases say there is no number.
        self.assertIn("unanswerable",
                      sa.golden_for_judge({"kind": "scalar", "value": None}))

    def test_a_golden_with_no_kind_is_unchanged(self):
        # Sets predating the field must read exactly as they did.
        self.assertEqual(sa.golden_for_judge({"value": 7}), "7")
        self.assertIn("unanswerable", sa.golden_for_judge({}))
        self.assertIn("unanswerable", sa.golden_for_judge(None))


class AnUnreadableVerdictIsNotLost(unittest.TestCase):
    """A judge reply that will not parse carries no verdict, so it counts in
    none of match, no_match, near_match or needs_human. It therefore left the
    denominator without appearing anywhere, and the pass rate was printed over
    the remainder. Two cases went that way in one hosted run."""

    GOOD = '{"why":"y","verdict":"match","confidence":9}'

    def test_the_retry_predicate_reaches_run_cli(self):
        # `claude` accepted `retry_when` and then passed `no_events` literally,
        # so the judge's predicate never arrived and the judge never retried.
        with mock.patch.object(agent_harness, "run_cli",
                               return_value=([], "", "", 1, 0.0)) as run:
            agent_harness.claude("q", str(pathlib.Path(__file__).parent), "sonnet",
                      mcp=None, retry_when=sa.judge_unusable)
        self.assertIs(run.call_args.kwargs["retry_when"], sa.judge_unusable)

    def test_the_answerer_still_defaults_to_no_events(self):
        # Re-rolling a bad ANSWER would put a second sample where the run
        # records one. Only the default was ever meant to be the answerer's.
        with mock.patch.object(agent_harness, "run_cli",
                               return_value=([], "", "", 1, 0.0)) as run:
            agent_harness.claude("q", str(pathlib.Path(__file__).parent), "sonnet",
                      mcp=None)
        self.assertIs(run.call_args.kwargs["retry_when"], agent_harness.no_events)

    def test_builtins_become_the_only_cli_tools_and_lose_read_without_skills(self):
        def argv(**kw):
            with mock.patch.object(agent_harness, "run_cli",
                                   return_value=([], "", "", 1, 0.0)) as run:
                agent_harness.claude("q", str(pathlib.Path(__file__).parent), "sonnet",
                          mcp=None, **kw)
            cmd = run.call_args.args[0]
            return cmd[cmd.index("--tools") + 1:] if "--tools" in cmd else None
        self.assertIsNone(argv())
        got = argv(builtins=("Read", "Skill"))
        self.assertEqual(got[:2], ["Read", "Skill"])
        got = argv(builtins=("Read", "Skill"), skills=False)
        self.assertEqual(got[0], "Skill")
        self.assertNotIn("Read", got[:1])

    def test_unparseable_prose_is_retried(self):
        self.assertTrue(sa.judge_unusable([{"type": "assistant"}],
                                          "The answer looks right to me."))

    def test_no_text_at_all_is_retried(self):
        self.assertTrue(sa.judge_unusable([], ""))

    def test_a_good_verdict_is_not_retried(self):
        self.assertFalse(sa.judge_unusable([{"type": "assistant"}], self.GOOD))

    def test_a_verdict_wrapped_in_prose_is_not_retried(self):
        # `parse_verdict` finds the object inside prose, so this is readable
        # and re-rolling it would just cost a judge call.
        self.assertFalse(sa.judge_unusable(
            [{"type": "assistant"}], f"Here you go:\n{self.GOOD}\nHope that helps"))

    def summary(self, **kw):
        base = dict(out=pathlib.Path("r"), set_dir=pathlib.Path("s"),
                    events_n=0, attempted=10, decided=8, passed=4, near=0,
                    human=0, doubted=[], vetoed=[], alt_path=0, unscorable=0,
                    retrieval_mode="semantic",
                    tally={"semantic": 1, "lexical": 0, "unreported": 0},
                    rs={}, answerer_cost=0.0, judge_cost=0.0)
        return "\n".join(rb.summary_lines(**{**base, **kw}))

    def test_the_summary_names_the_cases_it_could_not_read(self):
        body = self.summary(unparseable=["cq-07", "cq-02"])
        self.assertIn("unreadable    2", body)
        self.assertIn("cq-02, cq-07", body)   # sorted, so a diff is stable

    def test_a_clean_run_still_says_zero(self):
        # Printed even at zero, for the reason `unscorable` is: a reader must
        # not have to know the line exists to notice it is missing.
        body = self.summary()
        self.assertIn("unreadable    0", body)

    def test_golden_search_targets_print_their_three_lines(self):
        import score_targets
        s = score_targets.summarise([])
        self.assertNotIn("search targets", self.summary(targets=s))
        s.update(attempts=1, golden_targets=2, covered=1, never_asked=1)
        body = self.summary(targets=s)
        self.assertIn("1. asked?     1 of 2 golden targets asked for", body)
        self.assertIn("3. correct?", body)

    def test_the_score_line_says_what_the_app_says(self):
        # Live storefront run: R printed "passed 8 of 10 decided (80%)" and the
        # app "Answers right: 8 of 12"; both now print one line.
        body = self.summary(attempted=12, decided=10, passed=8, near=2)
        self.assertIn("  score         8 right of 12 asked; 8 of 10 decided (80%); neither: 2 near match, 0 unsure\n",
                      body + "\n")
        self.assertIn("  score         4 right of 10 asked; 4 of 8 decided (no rate); neither: 0 near match, "
                      "0 unsure  -- INCOMPLETE: the arm ABORTED; no pass rate until re-run",
                      self.summary(aborted=True))

    def test_an_aborted_arm_suppresses_the_pass_rate(self):
        # The four-strikes abort fires, `run.json` says `aborted`, and the
        # headline still printed a percentage. Live: `passed 0 of 4 decided
        # (0%)` for an arm whose answerer never started.
        body = self.summary(aborted=True)
        self.assertIn("INCOMPLETE: the arm ABORTED", body)
        self.assertNotIn("(50%)", body)

    def test_a_truncated_case_suppresses_the_pass_rate(self):
        # The stop rule, made mechanical. A directive did not hold against an
        # arm that had already been paid for: on the run this comes from, the
        # truncation was known before the cases were judged and the rate was
        # quoted anyway.
        body = self.summary(truncated=["cq-01", "cq-05"], max_turns=30)
        self.assertIn("INCOMPLETE: 2 truncated", body)
        self.assertIn("no pass rate until re-run", body)
        self.assertNotIn("(50%)", body)   # 4 of 8 would have printed this

    def test_it_names_the_command_that_finishes_the_arm(self):
        # The answers already paid for are kept and only the voided cases are
        # answered again. The command this replaced (`--from ... --only ...
        # --max-turns 60`) re-scored the cut-off transcripts and answered
        # nothing: `--from` implies `--rebuild`.
        body = self.summary(truncated=["cq-05", "cq-01"], max_turns=30)
        self.assertIn("eval.py run --set s --label r --rebuild --recover", body)
        self.assertNotIn("--from", body)

    def test_the_command_carries_the_flags_run_json_records(self):
        body = self.summary(truncated=["cq-01"], max_turns=40,
                            rerun_flags="--max-turns 40 --effort high")
        self.assertIn("--rebuild --recover --max-turns 40 --effort high", body)

    def test_only_settings_moved_off_their_default_are_carried(self):
        argv = ["--set", "s", "--max-turns", "40", "--model", "opus",
                "--label", "r", "--parallel", "8", "--no-answerer-skills"]
        with mock.patch.object(rb, "resolve_config",
                               side_effect=SystemExit("stop")) as stop:
            with self.assertRaises(SystemExit):
                rb.main(argv)
        a = stop.call_args.args[0]
        self.assertEqual(a.rerun_flags, "--model opus --no-answerer-skills --max-turns 40")

    def test_cases_voided_after_a_second_attempt_are_left_out_and_the_rate_prints(self):
        body = self.summary(truncated=["cq-01"], left_out=True, recovered=["cq-01", "cq-02"])
        self.assertIn("(50%)", body)
        self.assertIn("1 voided after a second attempt, left out of the rate", body)
        self.assertNotIn("INCOMPLETE", body)
        self.assertIn("recovered     2 answered a second time", body)
        self.assertNotIn("--rebuild --recover", body)   # already tried

    def test_an_aborted_arm_is_never_left_out(self):
        self.assertIn("INCOMPLETE", self.summary(aborted=True, left_out=True))

    def test_a_contaminated_case_suppresses_it_too(self):
        body = self.summary(contaminated=["cq-03"])
        self.assertIn("INCOMPLETE: 1 contaminated", body)
        self.assertNotIn("(50%)", body)

    def test_both_are_named_when_both_happened(self):
        body = self.summary(truncated=["cq-01"], contaminated=["cq-03"])
        self.assertIn("INCOMPLETE: 1 truncated, 1 contaminated", body)

    def test_contamination_reasons_are_counted(self):
        # One breach across every case is a harness misconfiguration to fix
        # once; one breach on one case is that answerer going somewhere it
        # should not have. The count is what tells them apart.
        body = self.summary(
            contaminated=["cq-03", "cq-04"],
            contamination_reasons={"host tool available to the answerer: Bash": 2})
        self.assertIn("2x host tool available to the answerer: Bash", body)

    def test_a_complete_run_still_prints_its_rate(self):
        # The suppression is narrow: neither `unscorable` (a dataset state) nor
        # `unreadable` (which has a retry) withholds the number.
        body = self.summary(unscorable=3, unparseable=["cq-02"])
        self.assertIn("(50%)", body)
        self.assertNotIn("INCOMPLETE", body)

    def test_it_is_not_folded_into_unscorable(self):
        # `unscorable` is a DATASET state no answerer can change. This is the
        # harness failing to read its own judge. Counting them together would
        # send someone to fix goldens that are fine.
        body = self.summary(unscorable=3, unparseable=["cq-02"])
        self.assertIn("unscorable    3", body)
        self.assertIn("unreadable    1", body)


class HostedProbe(unittest.TestCase):
    """What the hosted reachability probe concludes from its transcript.

    Three outcomes that are three different problems: no tool granted (a login
    that was never done), a tool that answered with an error (reachable and
    authenticated, wrong call), and a payload.
    """

    TOOLS = ("mcp__hosted__get_context",)

    def events(self, *blocks):
        out = []
        for kind, content in blocks:
            out.append({"type": kind, "message": {"content": content}})
        return out

    def use(self, tid="t1", name="mcp__hosted__get_context"):
        return {"type": "tool_use", "id": tid, "name": name, "input": {}}

    def res(self, text, tid="t1", err=False):
        return {"type": "tool_result", "tool_use_id": tid,
                "content": text, "is_error": err}

    def test_no_tool_call_at_all_is_not_granted(self):
        ev = self.events(("assistant", [{"type": "text",
                                         "text": "I have no such tool."}]))
        self.assertEqual(rb.probe_outcome(ev, self.TOOLS)[0], "not_granted")

    def test_an_errored_result_is_rejected_not_reached(self):
        # The defect this replaces: a bare tool_use returned True without ever
        # looking at its result, so a refused call passed the gate.
        ev = self.events(("assistant", [self.use()]),
                         ("user", [self.res("search_targets is required",
                                            err=True)]))
        outcome, said, payload = rb.probe_outcome(ev, self.TOOLS)
        self.assertEqual(outcome, "rejected")
        self.assertIn("search_targets is required", said)
        self.assertIsNone(payload)

    def test_a_payload_is_reached_and_comes_back(self):
        ev = self.events(("assistant", [self.use()]),
                         ("user", [self.res(json.dumps(
                             {"retrieval": "semantic", "sources": []}))]))
        outcome, _said, payload = rb.probe_outcome(ev, self.TOOLS)
        self.assertEqual(outcome, "reached")
        self.assertEqual(payload["retrieval"], "semantic")

    def test_a_good_call_outweighs_an_earlier_refused_one(self):
        ev = self.events(
            ("assistant", [self.use("t1")]),
            ("user", [self.res("nope", "t1", err=True)]),
            ("assistant", [self.use("t2")]),
            ("user", [self.res(json.dumps({"retrieval": "indexing"}), "t2")]))
        self.assertEqual(rb.probe_outcome(ev, self.TOOLS)[0], "reached")

    def test_a_call_with_no_result_is_not_a_missing_login(self):
        ev = self.events(("assistant", [self.use()]))
        self.assertEqual(rb.probe_outcome(ev, self.TOOLS)[0], "rejected")

    def test_a_call_to_an_unallowed_tool_is_ignored(self):
        ev = self.events(("assistant", [self.use(name="Bash")]),
                         ("user", [self.res("ok")]))
        self.assertEqual(rb.probe_outcome(ev, self.TOOLS)[0], "not_granted")

    def test_the_probe_asks_for_the_arguments_the_tool_requires(self):
        # A get_context with no arguments is a validation error on any server
        # that enforces its required parameters, which is what the probe used
        # to ask for.
        a = argparse.Namespace(environment="examples", package="storefront")
        args = rb.probe_arguments(a)
        self.assertTrue(args["search_targets"])
        self.assertEqual(args["scopes"],
                         [{"environment": "examples", "package": "storefront"}])


class UnscorablePreflight(unittest.TestCase):
    """A set of bare questions is a supported set, not a set to refuse.

    `skill:eval-import`: "A question with no golden is a case, not a reject...
    the answers it produces are what the goldens get derived from." An earlier
    version of this guard refused to start on exactly that set, which broke the
    documented way to bootstrap keys.
    """

    def cases(self, *goldens):
        return [{"qid": f"q{i}", "golden": g}
                for i, g in enumerate(goldens, 1)]

    def refuse(self, *goldens):
        return rb.unscorable_preflight(self.cases(*goldens), "s")[2]

    def test_a_set_of_bare_questions_runs(self):
        self.assertIsNone(self.refuse(None, None, None))

    def test_one_bare_question_among_underived_keys_still_runs(self):
        # That one case gets an answer a golden can be derived from, which is the
        # whole reason not to refuse.
        prov = {"status": "provisional", "value": 1}
        self.assertIsNone(self.refuse(prov, prov, None))

    def test_a_set_of_wholly_underived_keys_is_warned_about(self):
        prov = {"status": "provisional", "value": 1}
        self.assertIsNotNone(self.refuse(prov, prov))

    def test_the_refusal_names_both_ways_forward(self):
        msg = self.refuse({"status": "provisional", "value": 1})
        self.assertIn("--promote", msg)
        self.assertIn("check_coverage.py", msg)

    def test_the_refusal_does_not_send_anyone_to_refresh(self):
        # `--refresh` rewrites a drifted VALUE and never touches status, so
        # naming it here was an instruction that could not work.
        msg = self.refuse({"status": "provisional", "value": 1})
        self.assertIn("does not change a golden's status", msg)

    def test_a_scorable_set_is_not_refused(self):
        self.assertIsNone(self.refuse({"status": "verified", "value": 1}))

    def test_an_empty_set_is_not_refused_here(self):
        self.assertIsNone(rb.unscorable_preflight([], "s")[2])

    def test_the_counts_separate_derivable_from_underived(self):
        unscorable, derivable, _ = rb.unscorable_preflight(
            self.cases(None, {"status": "provisional", "value": 1},
                       {"status": "verified", "value": 2}), "s")
        self.assertEqual(len(unscorable), 2)
        self.assertEqual(derivable, ["q1"])


class UnscorableSetWarns(unittest.TestCase):
    """A set of wholly underived keys is warned about, not refused: its
    answers and transcripts can still be what the run is for."""

    def test_it_warns_and_goes_ahead(self):
        prov = {"status": "provisional", "value": 1}
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            unscorable, derivable = rb.say_unscorable(
                [{"qid": "q1", "golden": prov}, {"qid": "q2", "golden": prov}], "s")
        self.assertEqual((unscorable, derivable), (["q1", "q2"], []))
        self.assertIn("warning: every one of the 2 goldens", out.getvalue())
        self.assertIn("goes ahead", out.getvalue())


class UnscorableCasesAreNotAnswered(unittest.TestCase):
    """A case whose golden cannot be scored is left out of a run, and counted.

    No answer to it can take a verdict, so answering it only spends an
    answerer: a provisional question was answered 13 times in one night.
    """

    def cases(self, *goldens):
        return [{"qid": f"q{i}", "golden": g}
                for i, g in enumerate(goldens, 1)]

    def test_each_kind_of_unscorable_key_is_left_out_with_its_reason(self):
        ok = {"status": "verified", "value": 1}
        kept, skipped = rb.skip_unscorable(self.cases(
            ok, {"status": "provisional", "value": 2}, {"status": "needs_review", "value": 3}, None,
            {"status": "invalid", "value": 4}, ok))
        self.assertEqual([c["qid"] for c in kept], ["q1", "q6"])
        self.assertEqual(skipped, {"q2": "golden_provisional", "q3": "golden_needs_review",
                                   "q4": "golden_missing", "q5": "golden_invalid"})

    def test_a_scorable_set_is_answered_whole(self):
        ok = {"status": "verified", "value": 1}
        cases = self.cases(ok, {"kind": "unanswerable", "status": "verified"}, {"status": "repaired", "value": 2})
        self.assertEqual(rb.skip_unscorable(cases), (cases, {}))

    def test_a_set_with_no_scorable_case_is_left_whole(self):
        # A set being bootstrapped is answered so its goldens can be derived, and
        # a set of wholly underived keys is refused by the preflight: neither
        # is a run with a few gaps.
        cases = self.cases(None, {"status": "provisional", "value": 1})
        self.assertEqual(rb.skip_unscorable(cases), (cases, {}))

    def test_the_run_says_how_many_it_skipped_and_a_flag_asks_for_them(self):
        src = pathlib.Path(rb.__file__).read_text()
        self.assertIn("--include-unscorable", src)
        self.assertIn("skippedUnscorable=skipped_unscorable", src)
        self.assertIn("case(s) whose golden cannot be scored", src)


class GoldenCheckDoesNotClaimZero(unittest.TestCase):
    """`goldenCheck` may not assert a clean result for a check that never ran.

    `run_baseline` calls `verify()` without `model=`, so verify_goldens' check
    5 returns `[]` on an empty model text and the manifest wrote
    "0 other finding(s)" -- while the run depressed its own recall by exactly
    the stale names it did not look for.
    """

    def test_the_stale_count_reaches_the_claim(self):
        self.assertIn(
            "2 stale entity name(s)",
            rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)",
                                 ["shipped_at", "total_sales_2021"], True))

    def test_a_clean_lint_says_zero_rather_than_nothing(self):
        # Silence would read the same as the bug: the point is that the field
        # now says which check produced the zero.
        self.assertIn(
            "0 stale entity name(s)",
            rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)",
                                 [], True))

    def test_the_rubric_audit_is_named_as_not_run(self):
        # The missing `--model` silences check 4 as well as check 5, and only
        # check 5 has an in-arm substitute. A zero must not stand for check 4.
        got = rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)",
                                   [], True)
        self.assertIn("rubric-claim audit not run", got)

    def test_no_model_text_says_neither_audit_ran(self):
        got = rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)",
                                   [], False)
        self.assertIn("model-text audits not run", got)
        self.assertNotIn("stale entity name(s)", got)

    def test_a_check_that_already_says_it_did_not_run_is_left_alone(self):
        for gc in ("skipped", "skipped by --skip-golden-check",
                   "not run (rebuild)"):
            with self.subTest(gc):
                self.assertEqual(rb.golden_check_note(gc, ["x"], True), gc)


class PredictionCacheKey(unittest.TestCase):
    """The cache is keyed on the query, because `--rebuild` changes the query.

    `--rebuild` re-derives `final_query` from the saved transcript, so a fix to
    the derivation is exactly a change that makes a recorded attempt's query go
    from null to a real one -- the named-view capture is that fix. Keyed on the
    qid alone the old file won, and the judge was handed "the answerer ran no
    query" for an attempt that now has one.
    """

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.a = argparse.Namespace(
            publisher="http://localhost:1", environment="e", package="p",
            model_path="model.malloy")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def cached(self, query, rendered):
        d = self.tmp / "q"
        d.mkdir(parents=True, exist_ok=True)
        (d / "prediction.json").write_text(
            json.dumps({"query": query, "rendered": rendered}))

    def ask(self, final_query, reexec=False):
        return sa.prediction_for({"qid": "q"}, {"final_query": final_query},
                                 self.a, self.tmp, reexec)

    def test_the_same_query_reuses_the_cache(self):
        # The reason the cache exists: a re-judge must not need the server up,
        # and re-running one query per rubric iteration is waste.
        self.cached("run: a", "| total |")
        self.assertEqual(self.ask("run: a"), "| total |")

    def test_a_newly_derived_query_does_not_reuse_a_no_query_file(self):
        self.cached(None, "(the answerer ran no query, so there is nothing "
                          "to re-execute)")
        got = self.ask("run: order_items -> sales_summary_yoy")
        self.assertNotIn("ran no query", got)
        self.assertIn("not re-executed", got)

    def test_a_changed_query_does_not_reuse_the_old_rows(self):
        self.cached("run: a", "| total |\n| 1 |")
        self.assertNotIn("| 1 |", self.ask("run: b"))

    def test_a_file_from_before_the_key_existed_is_not_reused(self):
        d = self.tmp / "q"
        d.mkdir(parents=True)
        (d / "prediction.json").write_text(json.dumps({"rendered": "| old |"}))
        self.assertNotIn("| old |", self.ask("run: a"))

    def test_no_query_either_side_still_reuses(self):
        self.cached(None, "(the answerer ran no query, so there is nothing "
                          "to re-execute)")
        self.assertIn("ran no query", self.ask(None))

    def test_the_rewritten_file_records_the_query_it_holds(self):
        self.cached(None, "(nothing to re-execute)")
        self.ask("run: a")
        c = json.loads((self.tmp / "q" / "prediction.json").read_text())
        self.assertEqual(c["query"], "run: a")


class PlatformMcpUrl(unittest.TestCase):
    """The three ways to run differ only in --mcp-url, so it must be set.

    A platform run left on the local default measures a local Publisher --
    a different model over different data than the run records. The
    reachability probe catches it, but reports it as "tools unreachable",
    which reads as an OAuth problem.
    """

    def test_a_platform_run_on_the_local_default_is_refused(self):
        err = rb.platform_url_error("platform", rb.LOCAL_MCP_URL, "hosted")
        self.assertIsNotNone(err)
        # Names the cause and both hosted routes, not just "wrong url".
        self.assertIn("LOCAL Publisher", err)
        self.assertIn("bridge", err)
        self.assertIn("OAuth", err)

    def test_a_platform_run_with_a_hosted_url_is_fine(self):
        for url in ("http://localhost:7777/mcp",      # extension bridge
                    "https://example.invalid/global"):  # hosted directly
            with self.subTest(url=url):
                self.assertIsNone(
                    rb.platform_url_error("platform", url, "hosted"))

    def test_a_local_run_keeps_the_default(self):
        self.assertIsNone(
            rb.platform_url_error("local", rb.LOCAL_MCP_URL, "hosted"))



class ResolveConfig(unittest.TestCase):
    """Unset flags come from the set's eval.toml, except on a platform run."""

    def ns(self, set_dir, **kw):
        base = dict(set_dir=set_dir, out=None, label=None, phase="baseline",
                    target="local", environment=None, package=None,
                    mcp_url=None, publisher=None, model_repo=None,
                    truth_publisher=None, truth_environment=None,
                    skills_root=None)
        return argparse.Namespace(**{**base, **kw})

    def set_dir(self, toml):
        d = pathlib.Path(tempfile.mkdtemp(prefix="rb-config-"))
        (d / "set.json").write_text(json.dumps({"name": "s"}))
        (d / "eval.toml").write_text(toml)
        return d

    def test_a_local_run_takes_its_servers_and_run_dir_from_the_file(self):
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n'
                         'port = 4000\nmcp_port = 4040\n[truth]\n[paths]\n'
                         'workdir = "w"\n')
        a = self.ns(d)
        with mock.patch("builtins.print"):
            rb.resolve_config(a)
        self.assertEqual((a.environment, a.package, a.publisher, a.mcp_url),
                         ("e", "p", "http://localhost:4000",
                          "http://localhost:4040/mcp"))
        self.assertEqual(a.truth_publisher, "http://localhost:4881")
        self.assertEqual(a.out, (d / "w" / "runs" / "s-baseline-01").resolve())

    def test_an_out_inside_a_package_is_refused(self):
        # The old tour README said `--out examples/storefront/evals/.../runs/x`,
        # and a cached copy of that command still drops a model.malloy there.
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n')
        (d / "publisher.json").write_text("{}")
        with self.assertRaises(SystemExit) as e:
            rb.resolve_config(self.ns(d, out=d / "runs" / "x"))
        self.assertIn(f"inside the Malloy package {d.resolve()}", str(e.exception))

    def test_no_truth_section_leaves_the_truth_server_unset(self):
        # Not a guessed 4881: nothing there would score every golden drifted.
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n')
        a = self.ns(d)
        with mock.patch("builtins.print"):
            rb.resolve_config(a)
        self.assertIsNone(a.truth_publisher)
        self.assertIsNone(a.truth_environment)

    def test_two_truth_servers_are_refused(self):
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n')
        with self.assertRaises(SystemExit) as e:
            rb.resolve_config(self.ns(d, out=d / "o",
                                      truth_publisher="http://localhost:4881",
                                      truth_mcp_url="https://h/mcp"))
        self.assertIn("--truth-mcp-url and --truth-publisher name two truth "
                      "servers", str(e.exception))

    def test_a_truth_server_from_eval_toml_also_counts(self):
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n[truth]\n')
        with self.assertRaises(SystemExit) as e:
            rb.resolve_config(self.ns(d, out=d / "o",
                                      truth_mcp_url="https://h/mcp"))
        self.assertIn("[truth] section of eval.toml", str(e.exception))

    def test_the_answerer_manifest_comes_from_the_file_and_reaches_the_workspace(self):
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n'
                         '[answerer]\nmanifest = "publisher-local#modeling"\n')
        a = self.ns(d, out=d / "o")
        rb.resolve_config(a)
        self.assertEqual(a.answerer_manifest, "publisher-local#modeling")
        skills = rb.manifest_skills(a.answerer_manifest, rb.REPO_ROOT)
        work = agent_harness.build_workspace(skills, rb.skills_roots(), None)
        try:
            installed = {p.name for p in (work / ".claude" / "skills").iterdir()}
        finally:
            shutil.rmtree(work, ignore_errors=True)
        self.assertIn("malloy-modeling", installed)
        self.assertFalse([n for n in installed if n.startswith("eval-")])
        # The flag wins over the file.
        a = self.ns(d, out=d / "o", answerer_manifest="publisher-local#analysis")
        rb.resolve_config(a)
        self.assertEqual(a.answerer_manifest, "publisher-local#analysis")

    def test_a_hosted_truth_alone_is_accepted(self):
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n')
        a = self.ns(d, out=d / "o", truth_mcp_url="https://h/mcp")
        rb.resolve_config(a)
        self.assertIsNone(a.truth_publisher)

    def test_a_platform_run_never_takes_its_organization_from_the_file(self):
        d = self.set_dir('[model]\nenvironment = "e"\npackage = "p"\n')
        with self.assertRaises(SystemExit) as e:
            rb.resolve_config(self.ns(d, target="platform", out=d / "o"))
        self.assertIn("--target platform needs --environment", str(e.exception))


class RetrievalPrecisionIsReportedHonestly(unittest.TestCase):
    """Precision was computed and thrown away; the run printed recall alone.

    It is worth printing, but it reads everything outside `acceptable` as
    noise, so a set that never authored one scores every legitimate extra as a
    miss. Measured on a real run: 3% to 11%, on a set whose eight cases all had
    an empty `acceptable`. The caveat ships with the number.
    """

    def rs(self, **over):
        base = {"retrieval_scored": 8, "mean_recall": 0.938,
                "complete_retrievals": 7, "mean_precision": 0.073,
                "mean_returned": 25.6, "mean_required": 1.8,
                "cases_with_acceptable": 0, "failures_by_where_to_fix": {}}
        base.update(over)
        return base

    def test_precision_prints_with_its_caveat_when_nothing_authored_acceptable(self):
        text = "\n".join(self.lines(rs=self.rs()))
        self.assertIn("entity precision mean 7.3%", text)
        self.assertIn("no case authored `acceptable`", text)
        # 0% read as a finding is the misreading this guards against.
        self.assertIn("precision is not meaningful for this set", text)
        self.assertIn("not a finding", text)
        text = "\n".join(self.lines(rs=self.rs(mean_precision=0.0)))
        self.assertIn("entity precision mean 0.0%", text)
        self.assertIn("precision is not meaningful for this set", text)

    def test_breadth_does_not_depend_on_authoring(self):
        text = "\n".join(self.lines(rs=self.rs()))
        self.assertIn("26 returned per attempt for 2 the answer named", text)

    def test_a_fully_authored_set_gets_the_number_without_the_caveat(self):
        text = "\n".join(self.lines(rs=self.rs(cases_with_acceptable=8)))
        self.assertIn("entity precision mean 7.3%", text)
        self.assertNotIn("no case authored", text)
        self.assertNotIn("only 8 of 8", text)

    def test_a_partly_authored_set_says_it_is_uneven(self):
        text = "\n".join(self.lines(rs=self.rs(cases_with_acceptable=3)))
        self.assertIn("only 3 of 8", text)

    def lines(self, **over):
        return RunSummary.lines(self, **over)


class SkillsActuallyOpened(unittest.TestCase):
    """A run names the skills it granted; only the ones opened shaped anything.

    Measured on a real run: every attempt invoked zero of its 11 skills, so an
    edit to one could not have changed the answers and nothing in the report
    said so.
    """

    def test_zero_says_the_run_does_not_measure_the_skills(self):
        lines = rb.skill_lines({"attempts": 8, "with_skill": 0, "skills": []})
        text = "\n".join(lines)
        self.assertIn("0 of 8", text)
        self.assertIn("cannot be credited or blamed", text)

    def test_some_usage_names_the_skills_and_does_not_warn(self):
        lines = rb.skill_lines({"attempts": 8, "with_skill": 3,
                                "skills": ["malloy-phrase-detection"]})
        text = "\n".join(lines)
        self.assertIn("3 of 8", text)
        self.assertIn("malloy-phrase-detection", text)
        self.assertNotIn("cannot be credited", text)

    def test_no_attempts_prints_nothing(self):
        self.assertEqual(rb.skill_lines({"attempts": 0, "with_skill": 0}), [])
        self.assertEqual(rb.skill_lines(None), [])


class NoLocalShadowsAnImportedModule(unittest.TestCase):
    """A local named after an imported module breaks every call to that module
    in the same function, and only at runtime.

    `ledger = verify_definitions.load_ledger(...)` in main() made `ledger` a
    local for the whole function, so `ledger.run_config(...)` 260 lines earlier
    raised UnboundLocalError on EVERY run. The unit tests all call helpers, so
    nothing noticed until a real arm was run end to end. This is the cheap
    structural guard that would have.
    """

    def test_no_function_rebinds_a_module_this_file_imports(self):
        import ast
        src = pathlib.Path(rb.__file__).read_text()
        tree = ast.parse(src)
        modules = {n.names[0].asname or n.names[0].name.split(".")[0]
                   for n in ast.walk(tree) if isinstance(n, ast.Import)}
        bad = []
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for node in ast.walk(fn):
                if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store) \
                        and node.id in modules:
                    bad.append(f"{fn.name}() rebinds the module name "
                               f"{node.id!r} at line {node.lineno}")
        self.assertEqual(bad, [], "; ".join(bad))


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


class RunSummary(unittest.TestCase):
    """The end-of-run report is three layers, and the order is the point.

    What the run scored, then anything that makes that score untrustworthy,
    then the two measurements you click into and the commands that open the
    run properly. Flat, these read as one list of equals and the reader has to
    already know which is which.
    """

    def lines(self, **over):
        args = dict(
            out=pathlib.Path("results/r1"), set_dir=pathlib.Path("evals/e"),
            events_n=10, attempted=69, decided=49, passed=36, near=10, human=3,
            doubted=[], vetoed=[], alt_path=0, unscorable=0,
            retrieval_mode="semantic",
            tally={"semantic": 5, "lexical": 0, "unreported": 2},
            rs={"retrieval_scored": 49, "mean_recall": 0.842,
                "complete_retrievals": 41,
                "failures_by_where_to_fix": {"model": 8}},
            answerer_cost=4.0, judge_cost=0.5)
        args.update(over)
        return rb.summary_lines(**args)

    def index_of(self, lines, needle):
        return next(i for i, l in enumerate(lines) if needle in l)

    def test_by_tag_counts_decided_verdicts_under_every_tag(self):
        cases = [{"qid": "a", "tags": ["join"]}, {"qid": "b", "tags": ["join", "rank"]},
                 {"qid": "c", "tags": ["rank"]}, {"qid": "d", "tags": ["join"]}]
        scored = {"a": {"verdict": "match"}, "b": {"verdict": "no_match"},
                  "c": {"verdict": "match"}, "d": {"verdict": "near_match"}}
        by_tag = rb.tag_breakdown(cases, scored)
        self.assertEqual(by_tag, {"join": (1, 2), "rank": (1, 2)})
        self.assertIn("  by tag        join 1/2, rank 1/2", self.lines(by_tag=by_tag))

    def test_by_tag_is_withheld_with_the_headline_on_an_incomplete_arm(self):
        body = "\n".join(self.lines(by_tag={"join": (1, 2)}, truncated=["q1"]))
        self.assertNotIn("by tag", body)

    def test_a_logged_run_does_not_blame_skills_it_never_granted(self):
        body = "\n".join(self.lines(
            source="logs", skill_uses={"attempts": 3, "with_skill": 0}))
        self.assertNotIn("none of the granted skills was read", body)
        self.assertIn("not measured  logged sessions ran with the host's skills",
                      body)

    def test_a_logged_run_names_the_packages_that_answered_it(self):
        body = "\n".join(self.lines(source="logs", queried={
            "samples/storefront": 2, "samples/ecommerce": 1}))
        self.assertIn("queried       samples/storefront (2), samples/ecommerce (1)",
                      body)
        self.assertIn("answered from more than one package", body)

    def test_a_logged_run_does_not_call_unreported_retrieval_lexical(self):
        body = "\n".join(self.lines(source="logs",
                                     retrieval_mode="unreported"))
        self.assertNotIn("Local retrieval degrades to lexical", body)
        self.assertIn("do not say which retriever ranked them", body)

    def test_a_spawned_run_keeps_both_warnings(self):
        body = "\n".join(self.lines(
            retrieval_mode="lexical",
            skill_uses={"attempts": 3, "with_skill": 0}))
        self.assertIn("none of the granted skills was read", body)
        self.assertIn("Local retrieval degrades to lexical", body)

    def test_a_doubted_golden_still_says_who_declared_it(self):
        # The loop variable once shared the name of the `source` parameter.
        body = "\n".join(self.lines(
            source="logs",
            doubted=[("q1", "verified_wrong", "set")]))
        self.assertIn("(the set declares)", body)
        self.assertIn("not measured  logged sessions", body)

    def test_a_consumed_coverage_report_is_named_not_pointed_at(self):
        # With a report given, "not measured here" is false and must not print.
        lines = self.lines(coverage_report={
            "path": "cov.json", "version": "0.0.58", "agentModel": "sonnet",
            "decided": 45, "cases": 49})
        text = "\n".join(lines)
        self.assertIn("cov.json", text)
        self.assertIn("45 of 49", text)
        self.assertNotIn("not measured here", text)
        # 4 undecided: the report did not settle every case, and the reader
        # has to know which rows fell back to what.
        self.assertIn("undecided cases fell back", text)

    def test_a_report_that_decided_everything_carries_no_fallback_warning(self):
        lines = self.lines(coverage_report={
            "path": "cov.json", "version": "1", "agentModel": "m",
            "decided": 49, "cases": 49})
        self.assertNotIn("undecided cases fell back", "\n".join(lines))

    def test_no_report_keeps_the_pointer(self):
        self.assertIn("not measured here", "\n".join(self.lines()))

    def rows(self, spec):
        """Cascade input built the way the harness builds it.

        The fixtures here were hand-written dicts, and a hand-written cascade
        can describe a state `cascade()` cannot produce -- which is how a
        display bug survived its own test. Build the rows, let `cascade()`
        count them.
        """
        out = []
        for coverage, recall, failed, n in spec:
            out += [{"coverage": coverage, "recall": recall, "failed": failed,
                     "verdict": "no_match" if failed else "match"}] * n
        return rb.cascade(out)

    def test_the_cascade_reads_as_a_funnel_with_owners(self):
        lines = self.lines(cascade=self.rows([
            ("absent", None, True, 6),       # a known coverage gap
            ("unknown", 1.0, True, 2),       # coverage never measured
            ("covered", 0.5, True, 5),       # retrieved short
            ("covered", 1.0, True, 6),       # delivered, wrong
            ("covered", 1.0, False, 30),     # delivered, right
        ]))
        text = "\n".join(lines)
        self.assertIn("cascade       49 cases", text)
        self.assertIn("covered?      41 yes, 6 no (model gap), 2 unmeasured", text)
        # 43 rows carried a recall (49 less the 6 coverage gaps), 5 fell short.
        # The rung counts what recall MEASURED, not what the funnel let through.
        self.assertIn("retrieved?    38 yes, 5 no (the entity exists and did "
                      "not come back", text)
        self.assertNotIn("(documentation", text)
        self.assertIn("correct?      30 yes, 6 no (delivered, wrong", text)
        self.assertIn("diagnose decides", text)
        self.assertLess(self.index_of(lines, "cascade"),
                        self.index_of(lines, "  retrieval "))


    def test_unmeasured_coverage_does_not_zero_the_retrieval_rung(self):
        """check_coverage is a separate spend, so most runs have none.

        `cascade()` is an elif chain: a row whose coverage was never measured
        stops at the first rung and never reaches the recall check, so
        `not retrieved` is structurally 0. A display that subtracted it from a
        denominator therefore reported EVERY retrieval as a success -- 12
        cases, three at recall 0.5, printing "retrieved? 12 yes, 0 no". The
        rung reads a tally kept outside the chain.
        """
        text = "\n".join(self.lines(cascade=self.rows([
            ("unknown", 1.0, False, 10),
            ("unknown", 0.5, False, 1),
            ("unknown", None, False, 1),
        ])))
        self.assertIn("covered?      0 yes, 0 no (model gap), 12 unmeasured", text)
        self.assertIn("retrieved?    10 yes, 1 no", text)
        self.assertNotIn("retrieved?    12 yes", text)
        self.assertNotIn("retrieved?    0 yes", text)


    def test_no_cascade_prints_nothing(self):
        self.assertNotIn("cascade", "\n".join(self.lines()))

    def test_the_three_layers_appear_in_order(self):
        lines = self.lines()
        self.assertLess(self.index_of(lines, "RESULTS"),
                        self.index_of(lines, "COVERAGE & RETRIEVAL"))
        self.assertLess(self.index_of(lines, "COVERAGE & RETRIEVAL"),
                        self.index_of(lines, "DEEP DIVE"))

    def test_what_search_found_comes_before_the_pass_rate(self):
        split = rb.split_counts([(1.0, "pass", 2, 2)] * 30 + [(1.0, "fail", 2, 2)] * 6
                                + [(0.5, "pass", 1, 2)] * 6 + [(0.0, "fail", 0, 2)] * 7)
        lines = self.lines(split=split)
        found = lines[self.index_of(lines, "Search found")]
        self.assertIn("Search found 80% of the entities the answers needed (78 of 98, over 49 cases). "
                      "It found every one for 36 cases; 30 of those were answered right.", found)
        self.assertLess(self.index_of(lines, "Search found"), self.index_of(lines, "  score  "))
        # Withheld with the pass rate when the arm did not finish.
        self.assertNotIn("Search found", "\n".join(self.lines(split=split, truncated=["q1"])))
        self.assertNotIn("Search found", "\n".join(self.lines()))

    def test_the_headline_carries_the_score(self):
        lines = self.lines()
        headline = lines[self.index_of(lines, "  score  ")]
        self.assertIn("36 of 49", headline)
        self.assertIn("73%", headline)

    def test_an_untrustworthy_score_is_flagged_above_the_detail(self):
        # A doubted golden is a DATASET problem. Read after the retrieval
        # numbers it looks like one more measurement.
        lines = self.lines(doubted=[("q7", "suspect", "judge")])
        self.assertLess(self.index_of(lines, "not believed"),
                        self.index_of(lines, "COVERAGE & RETRIEVAL"))
        self.assertIn("NOT model failures",
                      lines[self.index_of(lines, "not believed")])

    def test_each_doubted_golden_says_who_doubted_it(self):
        # A status the SET declared is a golden somebody already settled, not an
        # opinion the judge formed this run. Attributing both to the judge
        # claimed a judgement that never happened.
        judged = self.lines(doubted=[("q7", "suspect", "judge")])
        declared = self.lines(doubted=[("q7", "verified_wrong", "set")])
        self.assertIn("the judge says",
                      judged[self.index_of(judged, "q7")])
        self.assertIn("the set declares",
                      declared[self.index_of(declared, "q7")])

    def test_a_clean_run_raises_no_alarms(self):
        self.assertFalse([l for l in self.lines() if l.startswith("!")])

    def test_coverage_says_it_was_not_measured_and_how_to_measure_it(self):
        lines = self.lines()
        block = "\n".join(lines)
        self.assertIn("not measured here", block)
        self.assertIn("check_coverage.py", block)
        self.assertIn("--set evals/e", block)

    def test_the_deep_dive_names_diagnose_before_package(self):
        # The point of the layer: a run directory is JSONL, and the reader
        # needs the served report. The builder refuses an undiagnosed run,
        # so the two commands come in that order, for this run.
        lines = self.lines()
        diag = [l for l in lines if "eval.py diagnose" in l]
        pkg = [l for l in lines if "eval.py package" in l]
        self.assertEqual(len(diag), 1)
        self.assertEqual(len(pkg), 1)
        self.assertIn("--run results/r1", diag[0])
        self.assertIn("--run results/r1", pkg[0])
        self.assertLess(lines.index(diag[0]), lines.index(pkg[0]))

    def test_the_deep_dive_still_names_the_raw_events(self):
        self.assertIn("events.jsonl", "\n".join(self.lines()))

    def test_a_lexical_run_says_so_where_the_number_is(self):
        lines = self.lines(retrieval_mode="lexical",
                           tally={"semantic": 0, "lexical": 5,
                                  "unreported": 0})
        warn = self.index_of(lines, "not a semantic run")
        self.assertLess(self.index_of(lines, "COVERAGE & RETRIEVAL"), warn)
        self.assertLess(warn, self.index_of(lines, "DEEP DIVE"))

    def test_no_retrieval_scores_omits_the_recall_line(self):
        lines = self.lines(rs={"retrieval_scored": 0, "mean_recall": None,
                               "complete_retrievals": 0,
                               "failures_by_where_to_fix": {}})
        self.assertFalse([l for l in lines if "entity recall" in l])


class QuestionSha(unittest.TestCase):
    def test_the_case_text_is_hashed_when_nothing_stamped_one(self):
        # It read `questionSha` alone, which no case writes, so the field was
        # null on every attempt and two runs could not be compared at all.
        got = rb.question_sha({"question": "How many orders shipped late?"})
        self.assertEqual(got, rb.sha256(b"How many orders shipped late?"))

    def test_an_authored_hash_wins_over_the_case_text(self):
        # The point of `questionSha` is that it comes from the authored file,
        # so a question edited in cases.jsonl must NOT re-hash to a match.
        got = rb.question_sha({"question": "edited", "questionSha": "abc123"})
        self.assertEqual(got, "abc123")

    def test_two_spellings_of_one_question_do_not_collide(self):
        a = rb.question_sha({"question": "the frequency distribution"})
        b = rb.question_sha({"question": "the reach frequency distribution"})
        self.assertNotEqual(a, b)



class RunLabels(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_a_fresh_parent_starts_at_01(self):
        self.assertEqual(rb.next_run_label(self.tmp / "x", "ecom", "baseline"),
                         "ecom-baseline-01")

    def test_hand_named_siblings_count_through_their_run_json_label(self):
        # Every documented example hand-names --out, so directory names never
        # matched the stem and four runs in one afternoon all got -01.
        (self.tmp / "arm1").mkdir()
        (self.tmp / "arm1" / "run.json").write_text(
            json.dumps({"label": "ecom-baseline-01"}))
        (self.tmp / "ecom-baseline-02").mkdir()
        self.assertEqual(rb.next_run_label(self.tmp / "arm3", "ecom", "baseline"),
                         "ecom-baseline-03")

    def test_another_phase_or_set_does_not_consume_a_number(self):
        (self.tmp / "a").mkdir()
        (self.tmp / "a" / "run.json").write_text(
            json.dumps({"label": "ecom-acceptance-01"}))
        self.assertEqual(rb.next_run_label(self.tmp / "b", "ecom", "baseline"),
                         "ecom-baseline-01")


class ExistingRunRefusal(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_an_absent_or_empty_directory_is_fine(self):
        self.assertIsNone(rb.existing_run_refusal(self.tmp / "new"))
        (self.tmp / "empty").mkdir()
        self.assertIsNone(rb.existing_run_refusal(self.tmp / "empty"))

    def test_a_directory_holding_a_ledger_is_refused(self):
        (self.tmp / "events.jsonl").write_text("{}\n")
        why = rb.existing_run_refusal(self.tmp)
        self.assertIn("events.jsonl", why)
        self.assertIn("--from", why)

    def test_transcripts_alone_are_refused_too(self):
        # Exactly the state a lost ledger leaves behind; a new arm on top of it
        # would bury the evidence that a record was ever there.
        (self.tmp / "artifacts" / "q1").mkdir(parents=True)
        self.assertIn("1 artifact dir", rb.existing_run_refusal(self.tmp))


class RebuildCaseList(unittest.TestCase):
    def test_only_cases_with_a_transcript_are_rebuilt(self):
        tmp = pathlib.Path(tempfile.mkdtemp())
        try:
            for q, files in (("a", ["answerer.jsonl"]), ("b", ["answer.md"]),
                             ("c", ["answerer.jsonl", "answer.md"])):
                (tmp / q).mkdir()
                for f in files:
                    (tmp / q / f).write_text("")
            self.assertEqual(rb.transcript_qids(tmp), {"a", "c"})
            self.assertEqual(rb.transcript_qids(tmp / "nope"), set())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class ContaminatedAttemptsLeaveTheAggregates(unittest.TestCase):
    """A flagged attempt must not reach the printed score.

    The ledger has nulled a contaminated verdict since 2026-09-01, but the
    nulling landed on the copy bound for events.jsonl while the summary read
    the judge's original. A 33-case run in which EVERY attempt was flagged
    printed `12 of 21 decided (57%)` over a ledger whose every score event said
    `verdict: null`. That is the contamination check working and the line a
    human reads disagreeing with it.
    """

    def test_a_flagged_attempt_is_not_counted_as_a_pass(self):
        verdicts = {"q1": {"verdict": "match"}, "q2": {"verdict": "match"}}
        attempts = {"q1": {"breaches": ["host tool available: TaskCreate"]},
                    "q2": {"breaches": []}}
        for qid, v in verdicts.items():
            if attempts[qid].get("breaches"):
                v["verdict"] = None
        decided = [v for v in verdicts.values()
                   if v.get("verdict") in ("match", "no_match")]
        self.assertEqual(len(decided), 1, "the flagged attempt still counted")
        self.assertIsNone(verdicts["q1"]["verdict"])
        self.assertEqual(verdicts["q2"]["verdict"], "match")

    def test_a_fully_contaminated_run_decides_nothing(self):
        verdicts = {f"q{i}": {"verdict": "match"} for i in range(21)}
        attempts = {q: {"breaches": ["host tool available: TaskCreate"]}
                    for q in verdicts}
        for qid, v in verdicts.items():
            if attempts[qid].get("breaches"):
                v["verdict"] = None
        decided = [v for v in verdicts.values()
                   if v.get("verdict") in ("match", "no_match")]
        self.assertEqual(len(decided), 0,
                         "a run with no clean attempt reported a score")

class GitSha(unittest.TestCase):
    """The pin has to mark a dirty model repo, and it did not.

    The path is used BOTH as git's working directory (`-C`) and as its
    pathspec. A relative one means different things in those two positions:
    git runs IN the directory and then resolves the pathspec against it, so
    `--model-repo sub` looks for `sub/sub`, matches nothing, and every tree
    reads clean. The sibling in `ledger.skills_git_sha` was fixed for exactly
    this; `git_sha` was not, and had no test at all.
    """

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.repo = pathlib.Path(self.tmp) / "repo"
        (self.repo / "sub").mkdir(parents=True)
        (self.repo / "sub" / "model.malloy").write_text("source: a is x\n")
        run = lambda *a: subprocess.run(a, cwd=self.repo, capture_output=True)
        run("git", "init", "-q")
        run("git", "config", "user.email", "t@t")
        run("git", "config", "user.name", "t")
        run("git", "add", "-A")
        run("git", "commit", "-qm", "init")
        self.cwd = os.getcwd()
        os.chdir(self.repo)

    def tearDown(self):
        os.chdir(self.cwd)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def dirty(self):
        (self.repo / "sub" / "model.malloy").write_text("source: a is CHANGED\n")

    def test_a_clean_tree_has_no_marker(self):
        self.assertFalse(
            rb.git_sha(pathlib.Path("sub"), scope=pathlib.Path("sub"))
            .endswith("-dirty"))

    def test_dirt_outside_the_scope_is_not_the_models(self):
        # A scratch file at the repo root: the tree is dirty, the model is not.
        # Scoped to the package directory the marker says so; unscoped it
        # stamps a clean model -dirty, which is what every run pin used to read.
        (self.repo / "scratch.txt").write_text("notes\n")
        self.assertFalse(
            rb.git_sha(pathlib.Path("."), scope=pathlib.Path("sub"))
            .endswith("-dirty"))
        self.assertTrue(rb.git_sha(pathlib.Path(".")).endswith("-dirty"))

    def test_a_scope_outside_the_repo_pins_nothing_rather_than_clean(self):
        # git exits 128 with empty stdout for a pathspec outside the repo; that
        # used to read as "clean" on a dirty model. No pin is the honest answer.
        self.dirty()
        outside = pathlib.Path(self.tmp) / "elsewhere"
        outside.mkdir()
        self.assertIsNone(rb.git_sha(pathlib.Path("."), scope=outside))

    def test_a_scope_that_does_not_exist_pins_nothing(self):
        # A typo (`pgk`) or a doubled path (`--model-repo repo/pkg --model-dir
        # pkg`): git status on a missing pathspec exits 0 with empty output and
        # used to read as clean on a dirty model.
        self.dirty()
        self.assertIsNone(rb.git_sha(pathlib.Path("."), scope=pathlib.Path("pgk")))
        self.assertIsNone(rb.git_sha(pathlib.Path("."), scope=pathlib.Path("sub/sub")))

    def test_a_relative_model_dir_resolves_against_the_repo(self):
        repo = pathlib.Path("/r")
        self.assertEqual(rb.model_scope(repo, pathlib.Path("packages/x")), repo / "packages/x")
        self.assertEqual(rb.model_scope(repo, pathlib.Path("/abs/x")), pathlib.Path("/abs/x"))
        self.assertEqual(rb.model_scope(repo, None), repo)
        self.assertIsNone(rb.model_scope(None, pathlib.Path("packages/x")))

    def test_a_relative_path_still_marks_dirt(self):
        self.dirty()
        self.assertTrue(
            rb.git_sha(pathlib.Path("sub"), scope=pathlib.Path("sub"))
            .endswith("-dirty"),
            "a relative --model-repo silently reported a dirty model as clean")

    def test_an_absolute_path_agrees_with_the_relative_one(self):
        self.dirty()
        rel = rb.git_sha(pathlib.Path("sub"), scope=pathlib.Path("sub"))
        abs_ = rb.git_sha(self.repo / "sub", scope=self.repo / "sub")
        self.assertEqual(rel, abs_, "the pin depends on how it was spelled")

    def test_the_scope_still_narrows(self):
        # Dirt OUTSIDE the scope is not the model's, which is the whole reason
        # the scope exists. This must not regress into "any dirt anywhere".
        (self.repo / "scratch.txt").write_text("unrelated")
        self.assertFalse(
            rb.git_sha(pathlib.Path("sub"), scope=pathlib.Path("sub"))
            .endswith("-dirty"))

    def test_not_a_repo_is_none(self):
        self.assertIsNone(rb.git_sha(pathlib.Path(self.tmp)))


class GoldenCheckScope(unittest.TestCase):
    """The pre-arm audit covers the cases the arm RUNS, not the whole file.

    A set is built incrementally, so one un-derivable golden elsewhere in
    cases.jsonl blocked an arm over a subset that did not include it. The only
    way past was --skip-golden-check, which switches the audit off for the
    cases that would have passed and stamps "skipped" into run.json.
    """

    SRC = (pathlib.Path(__file__).resolve().parent / "run_baseline.py").read_text()

    def test_the_call_passes_the_selected_qids(self):
        # A source pin, like test_kinds_by_target_matches_the_server: the call
        # sits inside main() between a server probe and an arm, so the cheap
        # way to stop it silently losing the argument again is to read it.
        call = self.SRC.split("verify_goldens.verify(")[1][:400]
        self.assertIn("qids=checked_qids", call,
                      "the golden check audits the whole set again")

    def test_the_qids_come_from_the_narrowed_case_list(self):
        self.assertIn('checked_qids = {c["qid"] for c in cases}', self.SRC)

    def test_verify_actually_filters_on_qids(self):
        # The other half: the argument has to mean something.
        import inspect
        import sys as _sys
        _sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                                / "eval-answer" / "scripts"))
        import verify_goldens
        src = inspect.getsource(verify_goldens.verify)
        self.assertIn("qids", src)
        self.assertIn('c["qid"] in qids', src)

class CoverageByDefault(unittest.TestCase):
    """Coverage is measured unless asked not to.

    It answers the first of the four questions a run reports -- can the model
    express an answer at all -- and it is the one that says whether a failure
    was ever winnable. Left to a follow-up command it went unrun, and the
    covered? rung came back blank on every real run.
    """

    def ns(self, **kw):
        a = argparse.Namespace(
            coverage=None, no_coverage=False, rebuild=False,
            out=pathlib.Path("/tmp/does-not-matter"),
            set_dir=pathlib.Path("evals/e"), publisher="http://p",
            environment="env", package="pkg", timeout=60,
            parallel=4, only=None, rejudge=False)
        for k, v in kw.items():
            setattr(a, k, v)
        return a

    def test_it_runs_when_no_report_was_given(self):
        a = self.ns()
        with mock.patch.object(rb, "subprocess") as sp, \
             mock.patch.object(pathlib.Path, "exists", return_value=True):
            sp.run.return_value = argparse.Namespace(returncode=0)
            out = rb.measure_coverage(a)
        self.assertIsNotNone(out)
        cmd = sp.run.call_args[0][0]
        self.assertIn("--publisher", cmd)
        self.assertIn("http://p", cmd)
        # Through REST, so it needs no local checkout and stays valid for every
        # arm against this model version.
        self.assertNotIn("--model", cmd)
        self.assertIn("--parallel", cmd)

    def test_only_narrows_coverage_as_it_narrows_the_arm(self):
        """A one-case re-run paid a claude -p call for every case in the set."""
        a = self.ns(only="q1,q2")
        with mock.patch.object(rb, "subprocess") as sp, \
             mock.patch.object(pathlib.Path, "exists", return_value=True):
            sp.run.return_value = argparse.Namespace(returncode=0)
            rb.measure_coverage(a)
        cmd = sp.run.call_args[0][0]
        self.assertIn("--only", cmd)
        self.assertIn("q1,q2", cmd)

    def test_a_failure_does_not_kill_the_arm(self):
        """Losing one rung must not cost the answerers."""
        a = self.ns()
        with mock.patch.object(rb, "subprocess") as sp:
            sp.run.return_value = argparse.Namespace(returncode=1)
            self.assertIsNone(rb.measure_coverage(a))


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


class NarrowedRebuildKeepsTheLedger(unittest.TestCase):
    """`--rebuild --only <qid>` re-derives one case. It used to write the whole
    ledger from that one case, and a 29-case arm read as a 1-case arm."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.path = self.tmp / "events.jsonl"
        self.old = [{"kind": "attempt", "qid": "a", "sample": 1},
                    {"kind": "score", "qid": "a", "verdict": "match"},
                    {"kind": "attempt", "qid": "b", "sample": 1},
                    {"kind": "score", "qid": "b", "verdict": "no_match"},
                    {"kind": "candidate", "qid": "b", "id": "i1"}]
        self.path.write_text("".join(json.dumps(e) + "\n" for e in self.old))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_only_the_named_cases_lines_are_replaced(self):
        new = [{"kind": "attempt", "qid": "b", "sample": 1},
               {"kind": "score", "qid": "b", "verdict": "match"}]
        rb.store_events(self.path, new, replaced_qids={"b"})
        got = [json.loads(l) for l in self.path.read_text().splitlines()]
        self.assertEqual(got, self.old[:2] + [self.old[4]] + new)

    def test_a_full_write_keeps_another_stages_events(self):
        # eval-diagnose's `issue` events survive a full rebuild.
        new = [{"kind": "attempt", "qid": "a", "sample": 1}, {"kind": "attempt", "qid": "b", "sample": 1}]
        rb.store_events(self.path, new, {"a", "b"})
        got = [json.loads(l) for l in self.path.read_text().splitlines()]
        self.assertEqual(got, [self.old[4]] + new)
        self.assertEqual(sorted(p.name for p in self.tmp.iterdir()), ["events.jsonl"])  # no temp file left


CLOSED = "http://127.0.0.1:9"  # the discard port: nothing answers a unit test


class NarrowedRebuildRecordsTheWholeRun(unittest.TestCase):
    """A narrowed rebuild in place rewrote run.json from the named cases: a run
    with one truncated case of three read as a complete one-case run, at the
    one case's cost, and `--limit` cut events.jsonl to that case. Driven through
    main() over a hand-written run, so no model is called."""

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"question {q}?", "split": "dev",
             "golden": {"kind": "rubric", "rubric": "anything", "status": "verified"}}) + "\n"
            for q in "abc"))
        self.out = self.root / "run"
        for q, cost, cut in (("a", 0.1, False), ("b", 0.2, False), ("c", 0.4, True)):
            d = self.out / "artifacts" / q
            d.mkdir(parents=True)
            result = {"type": "result", "subtype": "error_max_turns" if cut else "success",
                      "result": "x", "num_turns": 3, "total_cost_usd": cost}
            if cut:
                result["is_error"] = True
            (d / "answerer.jsonl").write_text(json.dumps(
                {"type": "system", "subtype": "init", "tools": [], "mcp_servers": []}) + "\n"
                + json.dumps({"type": "assistant", "message": {
                    "content": [{"type": "text", "text": "It is 5."}]}}) + "\n"
                + json.dumps(result) + "\n")
            (d / "answer.md").write_text("x")
            (d / "judge.md").write_text('{"verdict": "match", "reason": "ok", "confidence": 9}')
        self.main("--rebuild")
        # What later stages add: a judge cost per score, and an improve candidate.
        ev = [json.loads(l) for l in (self.out / "events.jsonl").read_text().splitlines()]
        for e in ev:
            if e["kind"] == "score":
                e["judge_cost_usd"] = {"a": 0.01, "b": 0.02, "c": 0.04}[e["qid"]]
        ev.append({"kind": "candidate", "qid": "b", "id": "i1"})
        (self.out / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))

    def main(self, *flags):
        # A port nothing listens on: a rebuild asks the server what it serves, and
        # the set's default port (config.py, 4811) may be a person's own server.
        with contextlib.redirect_stdout(io.StringIO()):
            return rb.main(["--set", str(self.set), "--out", str(self.out), "--no-coverage",
                            "--environment", "e", "--package", "p", "--publisher", CLOSED,
                            "--mcp-url", f"{CLOSED}/mcp", *flags])

    def state(self):
        ev = [json.loads(l) for l in (self.out / "events.jsonl").read_text().splitlines()]
        r = json.loads((self.out / "run.json").read_text())
        return (sorted({(e["kind"], e.get("qid")) for e in ev}),
                {k: r.get(k) for k in ("status", "truncated", "answererCostUsd")})

    WHOLE = ([("attempt", "a"), ("attempt", "b"), ("attempt", "c"), ("candidate", "b"),
              ("score", "a"), ("score", "b"), ("score", "c")],
             {"status": "incomplete", "truncated": ["c"], "answererCostUsd": 0.7})

    def test_only_a_limit_and_a_full_rebuild_each_keep_the_whole_run(self):
        for flags in (("--only", "a"), ("--limit", "1"), ()):
            self.main("--rebuild", *flags)
            self.assertEqual(self.state(), self.WHOLE, flags)

    def test_a_narrowed_rejudge_judges_only_the_named_case(self):
        real = sa.run_judge
        judged = []

        def judge(case, att, a, *rest):
            if a.rejudge:
                judged.append(case["qid"])
                return {"verdict": "no_match", "reason": "new", "confidence": 9,
                        "judge_cost_usd": 0.05}
            return real(case, att, a, *rest)
        with mock.patch.object(sa, "run_judge", side_effect=judge):
            self.main("--rejudge", "--only", "a")
        self.assertEqual(judged, ["a"])
        self.assertEqual(self.state(), self.WHOLE)
        scores = {e["qid"]: e for e in map(json.loads, (self.out / "events.jsonl").read_text().splitlines())
                  if e["kind"] == "score"}
        self.assertEqual((scores["a"]["verdict"], scores["b"]["verdict"]), ("no_match", "match"))
        # The verdicts standing now cost 0.05 (a, judged again) + 0.02 + 0.04.
        self.assertEqual(json.loads((self.out / "run.json").read_text())["judgeCostUsd"], 0.11)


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


class EveryAnswerFailed(unittest.TestCase):
    """Three answers, each failed on the environment (the CLI errored). A
    failed answer is void like a truncated one (measure_rules.void_kind), so
    the run is incomplete and names them; it used to read `complete` with a
    rate of 0 of 0. Driven through main() over a hand-written run."""

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"question {q}?", "split": "dev",
             "golden": {"kind": "rubric", "rubric": "anything", "status": "verified"}}) + "\n"
            for q in "abc"))
        self.out = self.root / "run"
        for q in "abc":
            d = self.out / "artifacts" / q
            d.mkdir(parents=True)
            (d / "answerer.jsonl").write_text(json.dumps(
                {"type": "system", "subtype": "init", "tools": [], "mcp_servers": []}) + "\n"
                + json.dumps({"type": "result", "subtype": "error_during_execution", "is_error": True,
                              "result": "", "num_turns": 1, "total_cost_usd": 0.01}) + "\n")

    def test_the_run_is_incomplete_and_names_the_failed_answers(self):
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            rb.main(["--set", str(self.set), "--out", str(self.out), "--no-coverage", "--rebuild",
                     "--environment", "e", "--package", "p", "--publisher", CLOSED,
                     "--mcp-url", f"{CLOSED}/mcp"])
        run = json.loads((self.out / "run.json").read_text())
        self.assertEqual((run["status"], run.get("failed")), ("incomplete", ["a", "b", "c"]))
        self.assertIn("INCOMPLETE: 3 failed; no pass rate until re-run", printed.getvalue())
        scores = [json.loads(l) for l in (self.out / "events.jsonl").read_text().splitlines()]
        self.assertEqual({e["contaminated"] for e in scores if e["kind"] == "score"}, {False})


class AttemptEventCarriesGivens(unittest.TestCase):
    """`final_givens` was computed per attempt and never written, so a replay
    of `final_query` from the ledger ran unscoped."""

    def test_the_final_givens_reach_events_jsonl(self):
        tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        att = {"submitted": True, "final_query": "run: s -> { aggregate: n }",
               "final_givens": {"region": "West"}, "n_get_context": 1,
               "n_execute": 1, "n_execute_errors": 0, "host_tool_uses": 0,
               "answer_text": "12", "transcriptPath": "t/q1.jsonl"}
        e = rb.attempt_event({"qid": "q1", "question": "how many?"}, att,
                             "baseline", {})
        rb.store_events(tmp / "events.jsonl", [e], None)
        got = [json.loads(l) for l in
               (tmp / "events.jsonl").read_text().splitlines()]
        self.assertEqual(got[0]["final_givens"], {"region": "West"})
        self.assertEqual(got[0]["final_query"], "run: s -> { aggregate: n }")


class JudgeSeesEachQuerysGivens(unittest.TestCase):
    """The judge saw each query's text without its givens, beside rows the
    givens had filtered, and could fail a correct answer for it."""

    def test_a_query_is_shown_with_its_givens(self):
        att = {"queries": ["run: s -> { aggregate: n }", "run: s -> { x }"],
               "query_givens": [{"region": "West"}, None]}
        self.assertEqual(
            sa.queries_for_judge(att),
            '[1] run: s -> { aggregate: n }\n    givens: {"region": "West"}'
            "\n\n[2] run: s -> { x }")

    def test_one_text_under_two_givens_shows_each_its_own(self):
        q = "run: s -> { aggregate: n }"
        att = {"queries": [q, q],
               "query_givens": [{"region": "West"}, {"region": "East"}],
               "calls": [{"tool": "execute_query", "query": q,
                          "givens": {"region": "West"}},
                         {"tool": "execute_query", "query": q,
                          "givens": {"region": "East"}}]}
        self.assertEqual(
            sa.queries_for_judge(att),
            f'[1] {q}\n    givens: {{"region": "West"}}'
            f'\n\n[2] {q}\n    givens: {{"region": "East"}}')

    def test_without_per_query_givens_the_final_query_shows_final_givens(self):
        # A judge fixture carries the final query's givens and nothing else.
        att = {"queries": ["run: s -> { x }", "run: s -> { aggregate: n }"],
               "final_query": "run: s -> { aggregate: n }",
               "final_givens": {"region": "West"}}
        self.assertEqual(
            sa.queries_for_judge(att),
            "[1] run: s -> { x }\n\n[2] run: s -> { aggregate: n }"
            '\n    givens: {"region": "West"}')

    def test_no_queries_reads_none(self):
        self.assertEqual(sa.queries_for_judge({}), "(none)")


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


class RejudgeImpliesRebuild(unittest.TestCase):
    """`--rejudge` alone answered every case again and, with `--only`, wrote
    the ledger from the one case. It is rebuild's answer half plus a fresh
    judge, and every gate reads `a.rebuild`."""

    def test_rejudge_sets_rebuild(self):
        a = rb.imply_flags(argparse.Namespace(rejudge=True, rebuild=False))
        self.assertTrue(a.rebuild)

    def test_rebuild_alone_is_unchanged(self):
        a = rb.imply_flags(argparse.Namespace(rejudge=False, rebuild=True))
        self.assertTrue(a.rebuild)
        self.assertFalse(a.rejudge)

    def test_neither_flag_stays_a_fresh_run(self):
        a = rb.imply_flags(argparse.Namespace(rejudge=False, rebuild=False))
        self.assertFalse(a.rebuild)

    def test_a_narrowed_rejudge_splices_the_ledger(self):
        # The splice decision reads (rebuild and only); with rebuild implied,
        # a `--rejudge --only <qid>` keeps the other cases' lines.
        a = rb.imply_flags(argparse.Namespace(rejudge=True, rebuild=False, only="q2"))
        self.assertTrue(a.rebuild and a.only)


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

    def rebuild(self, blocks):
        d = self.tmp / "art" / "q1"
        d.mkdir(parents=True)
        events = [{"type": kind, "message": {"content": content}}
                  for kind, content in blocks]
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

    def test_the_targets_are_recorded_as_sent(self):
        # score_targets.py pairs these one by one with a golden's
        # `searchTargets`; `targets` alone drops the bare target and the type
        # of each one becomes part of a string.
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


class NothingIsDefinedBelowTheMainGuard(unittest.TestCase):
    """CI runs this file as a script, `python3 <file>`, and `unittest.main()`
    runs what is defined so far and exits. A test class written below the
    guard is collected by `-m unittest` and never by CI: four classes sat
    there after one PR, and one review earlier had moved two more up for the
    same reason. Reading the file is the check that does not depend on how the
    tests were invoked."""

    def test_the_guard_is_the_last_statement(self):
        src = pathlib.Path(__file__).read_text().splitlines()
        guard = [i for i, l in enumerate(src) if l.startswith('if __name__ == "__main__":')]
        self.assertEqual(len(guard), 1)
        below = [l for l in src[guard[0]:] if l.startswith(("class ", "def "))]
        self.assertEqual(below, [], f"defined below the main guard: {below}")



class ExpectedEntityLint(unittest.TestCase):
    """The lint reads the compiled model, not the model text.

    On the storefront tour the text search reported `retail_price`,
    `signup_date` and `customers.customer_id` as a stale set: two columns the
    sources expose without declaring, and a joined field named by its path.
    All three exist, and the message told the reader to edit the set.
    """

    CASES = [{"qid": "q1", "expectedEntities": {"required": [
        "dimension:order_items:customers.customer_id",
        "dimension:customers:signup_date",
        "measure:order_items:total_sales"]}}]
    # A joined field is recorded under its path, as compiled_entities does.
    DECLARED = {"order_items": {"source:order_items", "join:customers",
                                "dimension:customers.customer_id",
                                "measure:total_sales"},
                "customers": {"source:customers", "dimension:customer_id",
                              "dimension:signup_date"}}

    def test_implicit_columns_and_join_paths_are_not_stale(self):
        stale, lines = rb.expected_entity_lint(self.CASES, self.DECLARED, "")
        self.assertEqual((stale, lines), ([], []))

    def test_an_id_the_model_lacks_is_named_with_why(self):
        cases = [{"qid": "q2", "expectedEntities": {"required": [
            "dimension:customers:shipped_at"]}}]
        stale, lines = rb.expected_entity_lint(cases, self.DECLARED, "")
        self.assertEqual(stale, ["dimension:customers:shipped_at"])
        self.assertIn("1 expected entity the served model does not declare",
                      lines[0])
        self.assertIn("declares no field 'shipped_at'", lines[1])

    def test_without_the_compiled_model_the_text_search_says_it_may_be_wrong(self):
        stale, lines = rb.expected_entity_lint(
            self.CASES, None, "source: order_items is x extend { measure: total_sales is 1 }")
        self.assertEqual(stale, ["customers.customer_id", "signup_date"])
        self.assertIn("The compiled model could not be read", lines[0])

    def test_nothing_to_lint_against_is_none_not_empty(self):
        self.assertEqual(rb.expected_entity_lint(self.CASES, None, ""), (None, []))


class FinalQueryGivens(unittest.TestCase):
    """The answerer scopes a query with Publisher `givens`, passed beside the
    query text. Re-running the text alone returns unfiltered rows, so the judge
    compares the wrong rows with the golden."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set_dir = self.tmp / "set"
        self.set_dir.mkdir()
        self.a = argparse.Namespace(
            publisher="http://localhost:1", environment="e", package="p",
            model_path="model.malloy", rebuild=True, target="local",
            set_dir=self.set_dir)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def attempt(self, calls, final_text):
        d = self.tmp / "art" / "q1"
        d.mkdir(parents=True)
        blocks = []
        for i, inp in enumerate(calls):
            blocks.append(("assistant", [{
                "type": "tool_use", "id": f"t{i}",
                "name": "mcp__publisher__execute_query", "input": inp}]))
            blocks.append(("user", [{
                "type": "tool_result", "tool_use_id": f"t{i}",
                "content": json.dumps({"rows": []}), "is_error": False}]))
        blocks.append(("assistant", [{"type": "text", "text": final_text}]))
        events = [{"type": k, "message": {"content": c}} for k, c in blocks]
        events.append({"type": "result", "subtype": "success",
                       "is_error": False, "usage": {}, "num_turns": 1})
        (d / "answerer.jsonl").write_text(
            "\n".join(json.dumps(e) for e in events) + "\n")
        return ma.run_answerer({"qid": "q1", "question": "how many?"},
                               self.a, self.tmp / "art")

    GIVENS = {"region": "West", "period": "2026-07-01 to 2026-10-01"}

    def test_the_final_calls_givens_are_recorded(self):
        got = self.attempt(
            [{"query": "run: sales -> { aggregate: n }",
              "modelPath": "sales.malloy", "givens": self.GIVENS}],
            "Total is 5.\n\n```malloy\nrun: sales -> { aggregate: n }\n```")
        self.assertEqual(got["final_givens"], self.GIVENS)
        self.assertEqual(got["final_model_path"], "sales.malloy")

    def test_givens_follow_the_chosen_call_not_the_last_probe(self):
        got = self.attempt(
            [{"query": "run: sales -> { aggregate: n }",
              "modelPath": "sales.malloy", "givens": self.GIVENS},
             {"query": "run: sales -> { aggregate: m }",
              "modelPath": "sales.malloy", "givens": {"region": "East"}}],
            "```malloy\nrun: sales -> { aggregate: n }\n```")
        self.assertEqual(got["final_givens"], self.GIVENS)

    def test_each_query_keeps_the_givens_it_was_sent_with(self):
        q = "run: sales -> { aggregate: n }"
        got = self.attempt(
            [{"query": q, "modelPath": "sales.malloy",
              "givens": {"region": "West"}},
             {"query": q, "modelPath": "sales.malloy",
              "givens": {"region": "East"}}],
            "West is 5.")
        self.assertEqual(got["queries"], [q, q])
        self.assertEqual(got["query_givens"],
                         [{"region": "West"}, {"region": "East"}])
        self.assertEqual(
            sa.queries_for_judge(got),
            f'[1] {q}\n    givens: {{"region": "West"}}'
            f'\n\n[2] {q}\n    givens: {{"region": "East"}}')

    def test_a_call_with_no_givens_records_none(self):
        got = self.attempt([{"query": "run: sales -> { aggregate: n }"}],
                           "no fence")
        self.assertIsNone(got["final_givens"])

    def test_every_call_the_harness_captures_passes_the_ledger(self):
        """The class of bug: a field the harness puts on a call that the
        ledger's field list does not know. `run_baseline` writes each captured
        call with `ledger.event("tool_call", ...)`, which rejects any field not
        in the schema, so a run whose answerer passed `givens` died at write
        time. This pushes the real captured calls through the real writer."""
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                               / "eval-answer" / "scripts"))
        import ledger
        got = self.attempt(
            [{"query": "run: sales -> { aggregate: n }",
              "modelPath": "sales.malloy", "givens": self.GIVENS}],
            "```malloy\nrun: sales -> { aggregate: n }\n```")
        base = {"qid": "q1", "sample": None, "phase": "baseline"}
        events = [ledger.event("tool_call", **base, **call, traceId=None)
                  for call in got["calls"]]
        self.assertEqual(events[0]["givens"], self.GIVENS)

    def test_the_rerun_sends_the_givens(self):
        with mock.patch.object(sa, "try_query_cut",
                               return_value=([{"n": 5}], None, None)) as tq:
            sa.prediction_for(
                {"qid": "q"},
                {"final_query": "run: s -> { aggregate: n }",
                 "final_model_path": "sales.malloy",
                 "final_givens": self.GIVENS},
                self.a, self.tmp, True)
        self.assertEqual(tq.call_args.kwargs.get("givens"), self.GIVENS)

    def test_an_old_record_without_givens_reruns_as_before(self):
        with mock.patch.object(sa, "try_query_cut",
                               return_value=([{"n": 5}], None, None)) as tq:
            sa.prediction_for(
                {"qid": "q"}, {"final_query": "run: s -> { aggregate: n }"},
                self.a, self.tmp, True)
        self.assertIsNone(tq.call_args.kwargs.get("givens"))

    def test_a_cached_unscoped_run_is_not_reused_once_givens_exist(self):
        d = self.tmp / "q"
        d.mkdir()
        (d / "prediction.json").write_text(json.dumps(
            {"query": "run: s -> { aggregate: n }", "rendered": "| unfiltered |"}))
        with mock.patch.object(sa, "try_query_cut",
                               return_value=([{"n": 5}], None, None)):
            got = sa.prediction_for(
                {"qid": "q"},
                {"final_query": "run: s -> { aggregate: n }",
                 "final_givens": self.GIVENS},
                self.a, self.tmp, True)
        self.assertNotIn("unfiltered", got)

    def test_the_cache_records_the_givens_it_ran_with(self):
        with mock.patch.object(sa, "try_query_cut",
                               return_value=([{"n": 5}], None, None)):
            sa.prediction_for(
                {"qid": "q"},
                {"final_query": "run: s -> { aggregate: n }",
                 "final_givens": self.GIVENS},
                self.a, self.tmp, True)
        c = json.loads((self.tmp / "q" / "prediction.json").read_text())
        self.assertEqual(c["givens"], self.GIVENS)


class CutReExecution(unittest.TestCase):
    """A re-executed answer the server's default row limit cut off still ran.
    The judge reads its first rows and is told they are cut; it is not a
    failed re-execution, and the code scorer gets no rows from it."""

    def test_the_judge_reads_the_first_rows_and_is_told_they_were_cut(self):
        import publisher_rest
        tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        a = argparse.Namespace(publisher="http://x", environment="e", package="p",
                               model_path="model.malloy")
        body = {"result": json.dumps([{"n": i} for i in range(3)]), "queryRowLimit": 3,
                "queryRowLimitSource": "server_default"}

        class Resp:
            def read(self_): return json.dumps(body).encode()
            def __enter__(self_): return self_
            def __exit__(self_, *a): return False
        with mock.patch.object(publisher_rest.urllib.request, "urlopen",
                               lambda req, timeout=None: Resp()):
            got = sa.prediction_for({"qid": "q"}, {"final_query": "run: s -> { select: n }"},
                                    a, tmp, True)
        self.assertNotIn("re-execution failed", got)
        self.assertTrue(got.startswith("(first 3 rows; the result was cut by the server's default limit"))
        self.assertIn("n\n-\n0\n1\n2", got)
        self.assertIsNone(ma.predicted_rows({"qid": "q"}, {"final_query": "run: s -> { select: n }"}, tmp))


class McpCallToolErrors(unittest.TestCase):
    """A tool error arrives as a normal reply with `isError: true` and the
    message as plain text. Parsing that text as JSON reported a decode error
    that read like an empty body, and the real message was lost."""

    def reply(self, result, sse=True):
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "result": result})
        raw = f"event: message\ndata: {body}\n\n" if sse else body

        class Resp:
            def read(self_): return raw.encode()
            def __enter__(self_): return self_
            def __exit__(self_, *a): return False

        return mock.patch.object(rb.urllib.request, "urlopen",
                                 lambda req, timeout=None: Resp())

    def call(self, result, **kw):
        with self.reply(result, **kw):
            return rb.mcp_call("http://x/mcp", "get_context", {})

    def test_a_tool_error_raises_with_the_tools_own_text(self):
        msg = ("MCP error -32602: Input validation error: Invalid enum value. "
               "Expected 'source' | 'measure', received 'any'")
        with self.assertRaises(ValueError) as cm:
            self.call({"content": [{"type": "text", "text": msg}],
                       "isError": True})
        self.assertIn("received 'any'", str(cm.exception))
        self.assertNotIn("Expecting value", str(cm.exception))

    def test_a_tool_error_is_raised_from_a_plain_json_reply_too(self):
        with self.assertRaises(ValueError) as cm:
            self.call({"content": [{"type": "text", "text": "no such package"}],
                       "isError": True}, sse=False)
        self.assertIn("no such package", str(cm.exception))

    def test_a_long_error_is_trimmed(self):
        with self.assertRaises(ValueError) as cm:
            self.call({"content": [{"type": "text", "text": "x" * 5000}],
                       "isError": True})
        self.assertLess(len(str(cm.exception)), 1000)

    def test_an_error_with_no_text_still_raises(self):
        with self.assertRaises(ValueError) as cm:
            self.call({"content": [], "isError": True})
        self.assertIn("isError", str(cm.exception))

    def test_an_ordinary_reply_still_parses(self):
        got = self.call({"content": [{"type": "text",
                                      "text": json.dumps({"sources": []})}],
                         "isError": False})
        self.assertEqual(got, {"sources": []})

    def test_a_retrieval_error_reply_stops_the_wait_after_one_probe(self):
        # The shape `jsonToolError` builds for get_context's retrieval
        # failure: the JSON payload as an embedded resource, then the prose.
        payload = {"error": "Semantic search is unavailable: 401",
                   "suggestions": ["check the golden"], "sources": [],
                   "retrieval": "error", "retrieval_reason": "provider-error"}
        result = {"isError": True, "content": [
            {"type": "resource",
             "resource": {"uri": "malloy://x", "mimeType": "application/json",
                          "text": json.dumps(payload)}},
            {"type": "text", "text": "Semantic search is unavailable: 401"}]}
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        calls = []
        real = rb.mcp_call

        def counted(*args, **kw):
            calls.append(1)
            return real(*args, **kw)

        with self.reply(result), \
                mock.patch.object(rb, "mcp_call", counted), \
                mock.patch.object(time, "sleep", lambda s: None):
            ready, said, _ = pin_rules.ready(lambda: rb.retrieval_probe(a))
        self.assertFalse(ready)
        self.assertEqual(len(calls), 1)
        self.assertEqual(said, rb.retrieval_error_message("provider-error"))

    def test_a_server_with_no_embedding_provider_is_ready(self):
        # It answers `retrieval: "lexical"` with no reason. The gate used to
        # call that an unrecognised value and refuse the run and the replay.
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        for payload in ({"sources": [], "retrieval": "lexical",
                         "judge_model": "off"},
                        {"sources": []}):
            result = {"isError": False, "content": [
                {"type": "text", "text": json.dumps(payload)}]}
            with self.reply(result), \
                    mock.patch.object(time, "sleep", lambda s: None):
                ready, said, _ = pin_rules.ready(lambda: rb.retrieval_probe(a))
            self.assertTrue(ready, payload)
            self.assertEqual(said, "no embedding provider configured, so "
                                   "every call is lexical; the run is "
                                   "consistent")

    def test_a_bare_lexical_from_a_server_that_names_no_models_is_refused(self):
        # An old server could answer so while a configured provider warmed.
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        result = {"isError": False, "content": [
            {"type": "text",
             "text": json.dumps({"sources": [], "retrieval": "lexical"})}]}
        with self.reply(result), \
                mock.patch.object(time, "sleep", lambda s: None):
            ready, said, _ = pin_rules.ready(lambda: rb.retrieval_probe(a))
        self.assertFalse(ready)
        self.assertIn("unrecognised retrieval value 'lexical'", said)

    def test_a_lexical_answer_with_a_reason_is_still_refused(self):
        # A withheld key is not "no provider": waiting does not supply one.
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        payload = {"sources": [], "retrieval": "lexical",
                   "retrieval_reason": "credential-withheld"}
        result = {"isError": False, "content": [
            {"type": "text", "text": json.dumps(payload)}]}
        with self.reply(result), \
                mock.patch.object(time, "sleep", lambda s: None):
            ready, said, _ = pin_rules.ready(lambda: rb.retrieval_probe(a))
        self.assertFalse(ready)
        self.assertEqual(said, rb.withheld_key_message("credential-withheld"))

    def test_an_error_reply_without_a_retrieval_error_still_raises(self):
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        result = {"isError": True, "content": [
            {"type": "resource",
             "resource": {"uri": "malloy://x", "mimeType": "application/json",
                          "text": json.dumps({"error": "no such package",
                                              "suggestions": [],
                                              "sources": []})}},
            {"type": "text", "text": "no such package"}]}
        with self.reply(result), self.assertRaises(rb.McpToolError) as cm:
            rb.retrieval_probe(a)
        self.assertIn("no such package", str(cm.exception))


class RowsGoldenInAFile(unittest.TestCase):
    """A `rows` golden may keep its rows in a CSV named by `golden.path`. Read
    from `value` only, it fell through to "(unanswerable ...)" and the judge
    marked a correct answer as one that should have declined."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        (self.tmp / "gold").mkdir()
        (self.tmp / "gold" / "q1.csv").write_text("region,total\nWest,12\nEast,7\n")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    G = {"kind": "rows", "path": "gold/q1.csv"}

    def test_the_rows_in_the_file_reach_the_judge(self):
        line = sa.golden_for_judge(self.G, self.tmp, "q1")
        self.assertNotIn("unanswerable", line)
        self.assertEqual(json.loads(line),
                         [{"region": "West", "total": 12},
                          {"region": "East", "total": 7}])

    def test_value_wins_over_the_file(self):
        g = {**self.G, "value": [{"region": "North", "total": 1}]}
        self.assertEqual(json.loads(sa.golden_for_judge(g, self.tmp, "q1")),
                         [{"region": "North", "total": 1}])

    def test_a_long_file_is_cut_and_the_cut_is_stated(self):
        rows = "".join(f"r{i},{i}\n" for i in range(600))
        (self.tmp / "gold" / "big.csv").write_text("region,total\n" + rows)
        line = sa.golden_for_judge({"kind": "rows", "path": "gold/big.csv"},
                                   self.tmp, "big")
        self.assertIn("first 500 of 600 rows", line)

    def test_a_missing_file_is_an_error_naming_case_and_path(self):
        with self.assertRaises(ValueError) as cm:
            sa.golden_for_judge({"kind": "rows", "path": "gold/gone.csv"},
                                self.tmp, "q9")
        self.assertIn("q9", str(cm.exception))
        self.assertIn("gold/gone.csv", str(cm.exception))

    def test_a_path_outside_the_set_is_refused(self):
        with self.assertRaises(ValueError):
            sa.golden_for_judge({"kind": "rows", "path": "../x.csv"},
                                self.tmp, "q1")

    def test_a_rows_golden_with_neither_still_says_unanswerable(self):
        self.assertIn("unanswerable",
                      sa.golden_for_judge({"kind": "rows"}, self.tmp, "q1"))

    def test_the_preflight_names_every_unreadable_file_before_any_spend(self):
        cases = [{"qid": "q1", "golden": self.G},
                 {"qid": "q2", "golden": {"kind": "rows", "status": "verified", "path": "gold/no.csv"}}]
        problems = rb.rows_golden_problems(cases, self.tmp)
        self.assertEqual(len(problems), 1)
        self.assertIn("q2", problems[0])

    def test_a_golden_withheld_from_the_judge_does_not_stop_the_run(self):
        # golden_refusal() keeps these from the judge, so their file is never
        # read for this run.
        cases = [{"qid": f"q{i}", "golden": {"kind": "rows", "status": st,
                                             "path": "gold/no.csv"}}
                 for i, st in enumerate(("provisional", "invalid",
                                         "ambiguous", "verified_wrong"))]
        self.assertEqual(rb.rows_golden_problems(cases, self.tmp), [])

    def test_only_a_run_that_judges_now_reads_golden_files(self):
        ns = lambda **kw: argparse.Namespace(
            **{"no_judge": False, "rebuild": False, "rejudge": False, **kw})
        self.assertTrue(rb.renders_goldens(ns()))
        self.assertFalse(rb.renders_goldens(ns(no_judge=True)))
        self.assertFalse(rb.renders_goldens(ns(rebuild=True)))
        self.assertTrue(rb.renders_goldens(ns(rebuild=True, rejudge=True)))



class VersionPin(unittest.TestCase):
    """Which package version answered, and the refusals that keep that true."""

    def ns(self, **kw):
        base = dict(target="publisher", target_version=None, publisher="http://x",
                    environment="e", package="p")
        base.update(kw)
        return argparse.Namespace(**base)

    def pin(self, pv, base=None, **kw):
        tmp = pathlib.Path(tempfile.mkdtemp())
        if base:
            (tmp / "publisher.json").write_text(json.dumps({"version": base}))
        with mock.patch.object(rb, "package_version", return_value=pv), \
                mock.patch.object(rb, "served_package_dir", return_value=tmp):
            return rb.version_pin(self.ns(**kw))

    def test_a_working_copy_records_no_id_and_its_base_version(self):
        self.assertEqual(self.pin({"id": None}, base="1.4.0"),
                         {"id": None, "contentHash": None, "latest": None,
                          "served": "publisher", "baseVersion": "1.4.0"})

    def test_a_published_latest_is_recorded_with_its_hash(self):
        got = self.pin({"id": "1.4.0", "latest": True, "contentHash": "abc"},
                       target_version="1.4.0")
        self.assertEqual((got["id"], got["contentHash"], got["latest"]), ("1.4.0", "abc", True))

    def test_a_version_that_is_not_latest_is_refused_with_the_fix(self):
        with self.assertRaises(SystemExit) as e:
            self.pin({"id": "1.4.0", "latest": True}, target_version="1.3.0")
        msg = str(e.exception)
        self.assertIn("got 1.3.0 while latest is 1.4.0", msg)
        self.assertIn('packages/p/latest {"version": "1.3.0"}', msg)

    def test_a_version_on_an_unversioned_package_is_refused(self):
        with self.assertRaises(SystemExit) as e:
            self.pin({"id": None}, target_version="1.0.0")
        self.assertIn("PUBLISHER_PACKAGE_VERSIONING=on", str(e.exception))

    def test_an_unreadable_server_records_nothing_unless_a_version_was_asked_for(self):
        self.assertIsNone(self.pin({}))
        with self.assertRaises(SystemExit):
            self.pin({}, target_version="1.0.0")

    def test_a_platform_run_records_its_target_version(self):
        self.assertEqual(rb.version_pin(self.ns(target="platform", target_version="0.0.58")),
                         {"id": "0.0.58", "served": "platform"})

    def test_latest_moving_mid_run_is_named(self):
        a = self.ns()
        with mock.patch.object(rb, "package_version", return_value={"id": "1.5.0"}):
            self.assertEqual(rb.version_moved(a, {"id": "1.4.0"}), "1.5.0")
        with mock.patch.object(rb, "package_version", return_value={"id": "1.4.0"}):
            self.assertIsNone(rb.version_moved(a, {"id": "1.4.0"}))
        # A working copy has no published version to move away from.
        self.assertIsNone(rb.version_moved(a, {"id": None}))


class Recovery(unittest.TestCase):
    """`--recover`: a voided case is answered once more, and what that makes the run."""

    def setUp(self):
        self.out = pathlib.Path(tempfile.mkdtemp())
        self.art = self.out / "artifacts"
        self.a = argparse.Namespace(out=self.out, max_turns=30, parallel=2,
                                    rebuild=True, rejudge=False)
        self.cases = [{"qid": q} for q in ("ok", "cut", "dirty", "ok2")]
        self.attempts = {
            "ok": {"qid": "ok", "cost_usd": 0.1},
            "ok2": {"qid": "ok2", "cost_usd": 0.1},
            "cut": {"qid": "cut", "error": "error_max_turns", "cost_usd": 0.5, "num_turns": 31},
            "dirty": {"qid": "dirty", "breaches": ["host tool available to the answerer: Bash"]}}
        for q in self.attempts:
            (self.art / q).mkdir(parents=True)
            (self.art / q / "answerer.jsonl").write_text("first\n")

    def tearDown(self):
        shutil.rmtree(self.out, ignore_errors=True)

    def recover(self, result=None, dead=False):
        seen = {}

        def answer(case, a, art):
            seen[case["qid"]] = (a.max_turns, a.rebuild)
            (art / case["qid"]).mkdir(parents=True, exist_ok=True)
            if not dead:
                (art / case["qid"] / "answerer.jsonl").write_text("second\n")
            return dict((result or {}).get(case["qid"], {"qid": case["qid"], "cost_usd": 0.2}))
        with mock.patch.object(ma, "run_answerer", side_effect=answer), \
                contextlib.redirect_stdout(io.StringIO()):
            done = ma.recover_voided(self.cases, self.attempts, self.a, self.art)
        return done, seen

    def test_why_an_attempt_is_voided(self):
        self.assertEqual([ma.voided_reason(self.attempts[q]) for q in ("ok", "cut", "dirty")],
                         [None, "truncated", "contaminated"])

    def test_a_dead_server_is_failed_never_contaminated(self):
        # The server died before the answer: an error and a breach that says
        # so. The error is read first, so it is the environment's.
        dead = {"qid": "d", "error": ma.SERVER_DEAD,
                "breaches": ["server unreachable before the attempt"]}
        self.assertEqual(ma.voided_reason(dead), "failed")
        # No error, and the only breach is the MCP server not connecting.
        self.assertEqual(ma.voided_reason({"qid": "m", "breaches": ["mcp server 'publisher' failed"]}),
                         "failed")
        # With a breach that is a way to the golden as well, it is contaminated.
        self.assertEqual(ma.voided_reason({"qid": "x", "breaches": [
            "mcp server 'publisher' failed", "Read touched /set/cases.jsonl"]}), "contaminated")
        v = {"verdict": None, "reason": "environment_failure: server_dead"}
        sa.settle_verdict(v, {"qid": "d", "golden": {}}, dead)
        self.assertEqual(v["reason"], "environment_failure: server_dead")

    def test_a_failed_run_is_voided_and_answered_again_at_the_same_cap(self):
        # The answerer errored (the CLI exited with an error, or the server
        # was dead): run_judge gives it no verdict, so it is answered again.
        # A finished attempt, judged wrong, is never voided.
        self.attempts["ok2"] = {"qid": "ok2", "error": "error_during_execution", "cost_usd": 0.1}
        self.assertEqual(ma.voided_reason(self.attempts["ok2"]), "failed")
        self.assertIsNone(ma.voided_reason({"qid": "x", "submitted": True, "verdict": "no_match"}))
        for q in ("ok3", "ok4"):  # three voided of six: at most half
            self.cases.append({"qid": q})
            self.attempts[q] = {"qid": q}
            (self.art / q).mkdir(parents=True)
        done, seen = self.recover()
        self.assertEqual(done, ["cut", "dirty", "ok2"])
        self.assertEqual(seen["ok2"], (30, False))
        self.assertEqual(ma.recovery_marker(self.out, "ok2")["reason"], "failed")

    def test_only_voided_cases_are_answered_again_fresh_and_a_truncated_one_at_double_the_cap(self):
        done, seen = self.recover()
        self.assertEqual(done, ["cut", "dirty"])
        # rebuild is off for the second attempt: on, it would re-read the
        # cut-off transcript and answer nothing.
        self.assertEqual(seen, {"cut": (60, False), "dirty": (30, False)})

    def test_the_first_attempt_is_kept_outside_artifacts_with_why_and_its_cost(self):
        self.recover()
        self.assertEqual((self.out / "voided" / "cut" / "answerer.jsonl").read_text(), "first\n")
        marker = ma.recovery_marker(self.out, "cut")
        self.assertEqual((marker["reason"], marker["cost_usd"], marker["max_turns"]),
                         ("truncated", 0.5, 60))
        self.assertEqual(self.attempts["cut"]["recovered_from"], marker)
        self.assertNotIn("voided", [d.name for d in self.art.iterdir()])

    def test_a_case_is_answered_twice_at_most(self):
        again = {"cut": {"qid": "cut", "error": "error_max_turns"}}
        self.recover(again)
        done, seen = self.recover(again)
        self.assertEqual((done, seen), ([], {}))

    def test_an_attempt_no_answerer_started_for_is_not_a_second_attempt(self):
        # The server was down. The first attempt goes back where it was, so a
        # rebuild still finds the case and it can be recovered once it is up.
        done, _ = self.recover(dead=True)
        self.assertEqual(done, [])
        self.assertEqual((self.art / "cut" / "answerer.jsonl").read_text(), "first\n")
        self.assertFalse((self.out / "voided").exists())
        self.assertNotIn("recovered_from", self.attempts["cut"])
        done, _ = self.recover()
        self.assertEqual(done, ["cut", "dirty"])

    def test_more_than_half_voided_is_the_harness_and_nothing_is_answered_again(self):
        self.attempts["ok"]["breaches"] = ["PublishPlugin"]
        done, seen = self.recover()
        self.assertEqual((done, seen), ([], {}))
        self.assertFalse((self.out / "voided").exists())

    def test_the_attempt_event_says_it_was_recovered(self):
        att = {"submitted": True, "final_query": None, "n_get_context": 0, "n_execute": 0,
               "n_execute_errors": 0, "host_tool_uses": 0, "transcriptPath": None,
               "answer_text": "x", "recovered_from": {"reason": "truncated"}}
        e = rb.attempt_event({"qid": "cut", "question": "q"}, att, "baseline", {})
        self.assertEqual(e["recovered_from"], {"reason": "truncated"})
        del att["recovered_from"]
        self.assertNotIn("recovered_from",
                         rb.attempt_event({"qid": "cut", "question": "q"}, att, "baseline", {}))

    def test_the_cost_cap_stops_a_run_only_while_cases_remain(self):
        f = ma.over_cost_cap
        self.assertFalse(f(100.0, None, 1, 10))     # no cap
        self.assertFalse(f(4.99, 5.0, 1, 10))
        self.assertTrue(f(5.0, 5.0, 1, 10))
        self.assertFalse(f(9.0, 5.0, 10, 10))       # the last case is in: nothing to stop

    def test_answerers_still_running_when_the_cap_trips_are_kept_and_counted(self):
        # Two workers. "fast" trips the cap while "slow" runs. The answerers
        # still running are held until the abort has cancelled the queue, so
        # none of them can start another case after it. Whether "fast"'s
        # freed worker took "mid" before the abort is a race between threads
        # (50 of 50 tries: 3.12 never took it, 3.14 always did); both are right,
        # and a started "mid" is kept and paid for like "slow".
        import threading
        cancelled = threading.Event()

        class Pool(rb.futures.ThreadPoolExecutor):
            def shutdown(self, *args, **kw):
                if kw.get("cancel_futures"):
                    super().shutdown(wait=False, cancel_futures=True)
                    cancelled.set()
                return super().shutdown(*args, **kw)

        def answer(case, a, art):
            if case["qid"] in ("slow", "mid"):
                cancelled.wait(5)
                return {"qid": case["qid"], "submitted": True, "cost_usd": 0.25}
            return {"qid": case["qid"], "submitted": True, "cost_usd": 1.0}
        a = argparse.Namespace(parallel=2, max_cost_usd=0.5)
        cases = [{"qid": q} for q in ("slow", "fast", "mid", "never")]
        with mock.patch.object(ma, "run_answerer", side_effect=answer), \
                mock.patch.object(rb.futures, "ThreadPoolExecutor", Pool), \
                contextlib.redirect_stdout(io.StringIO()):
            attempts, aborted, why = ma.answer_all(cases, a, pathlib.Path("x"))
        self.assertTrue(cancelled.is_set())
        self.assertEqual((aborted, why), (True, "max_cost"))
        self.assertIn(sorted(attempts), (["fast", "slow"], ["fast", "mid", "slow"]))
        self.assertEqual(sum(t["cost_usd"] for t in attempts.values()),
                         1.0 + 0.25 * (len(attempts) - 1))

    def test_what_may_be_left_out(self):
        f = rb.may_leave_out
        self.assertTrue(f(["a"], ["a", "b"], 4))
        self.assertFalse(f(["a"], [], 4))                     # no second attempt yet
        self.assertFalse(f(["a", "b"], ["a"], 4))             # one of them has had none
        self.assertFalse(f(["a", "b", "c"], ["a", "b", "c"], 4))   # more than half
        self.assertTrue(f(["a", "b"], ["a", "b"], 4))         # exactly half
        self.assertFalse(f([], [], 4))

    def test_the_status_a_run_records(self):
        f = rb.run_status
        self.assertEqual(f(False, None, [], False), "complete")
        self.assertEqual(f(False, None, ["a"], False), "incomplete")
        self.assertEqual(f(False, None, ["a"], True), "complete")
        self.assertEqual(f(False, "1.0.1", ["a"], True), "incomplete")   # latest moved
        self.assertEqual(f(True, None, ["a"], True), "aborted")
        # Judge errors count with the voided cases.
        self.assertEqual(f(False, None, [], False, ["a", "b"], 2), "incomplete")
        self.assertEqual(f(False, None, [], False, ["a"], 2), "complete")     # exactly half
        self.assertEqual(f(False, None, ["c"], True, ["a", "b"], 4), "incomplete")


class FollowUps(unittest.TestCase):
    def test_the_judge_reads_earlier_messages_and_the_next_one_and_says_which_matter(self):
        case = {"question": "all summers, year over year",
                "context": {"earlierMessages": [{"question": "north wind summer sales",
                                                 "answer": "North-Wind sold $7,402 in summer 2025."}],
                            "nextMessage": "that's not right"}}
        text = sa.conversation_for_judge(case)
        self.assertIn("1. north wind summer sales", text)
        self.assertIn("answer excerpt: North-Wind sold $7,402", text)
        self.assertIn("WHAT THE PERSON SAID NEXT", text)
        self.assertEqual(sa.conversation_for_judge({"question": "x"}), "")
        v = sa.parse_verdict('{"why": "ok", "verdict": "match", "confidence": 9, '
                             '"column_pairing": null, "judge_doubt": "verified", '
                             '"judge_doubt_note": null, "depends_on": [1, 1, 0, "x"]}')
        self.assertEqual(v["depends_on"], [1])
        self.assertNotIn("depends_on", sa.parse_verdict(
            '{"why": "ok", "verdict": "match", "confidence": 9, "depends_on": []}'))

    def test_earlier_questions_are_answered_first_in_one_session_and_kept_apart(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        calls = []

        def fake(prompt, work, model, **kw):
            calls.append((prompt, kw.get("resume")))
            return [{"type": "result", "session_id": "S1", "total_cost_usd": 0.1}]

        a = argparse.Namespace(model="m", max_turns=30, effort=None, timeout=60,
                               answerer_skills=None, target="local", package_skills_dir=None)
        case = {"question": "all summers?", "context": {"priorQuestions": ["q1", "q2", "q3", "q4"]}}
        with mock.patch.object(agent_harness, "claude", fake), \
                mock.patch.object(ma, "answer_tools", lambda a: ()), \
                mock.patch.object(ma, "answer_denied", lambda a: ()):
            session, prompt = ma.replay_prior(case, a, "/w", "/w/mcp.json", d,
                                              "Question: all summers?\nUse get_context")
        # At most three, the first with the full prompt, the rest resumed.
        self.assertEqual(calls, [("Question: q2\nUse get_context", None), ("q3", "S1"), ("q4", "S1")])
        self.assertEqual((session, prompt), ("S1", "all summers?"))
        kept = [json.loads(l) for l in (d / "prior.jsonl").read_text().splitlines()]
        self.assertEqual([e["question"] for e in kept if e["type"] == "prior_question"], ["q2", "q3", "q4"])
        self.assertEqual(ma.replay_prior({"question": "x"}, a, "/w", "", d, "P"), (None, "P"))


class CodeScorer(unittest.TestCase):
    """`code_score` says `match` only when a script can be sure, and otherwise
    hands the answer to the judge (None). It never says `no_match`."""

    def case(self, value, rubric=None, scorer=None, kind="scalar"):
        g = {"status": "verified", "kind": kind, "value": value}
        if rubric:
            g["rubric"] = rubric
        if scorer:
            g["scorer"] = scorer
        return {"qid": "q", "question": "?", "golden": g}

    def test_every_value_in_rows_and_prose_is_a_match(self):
        v = sa.code_score(self.case({"revenue": 1830000.5, "orders": 4512}),
                          {"answer_text": "Revenue was 1,830,000.50 from 4,512 orders."},
                          [{"revenue": 1830000.5, "orders": 4512}], None)
        self.assertEqual(v["verdict"], "match")
        self.assertEqual(v["scorer"], "code")
        # The reason carries none of the golden.
        self.assertNotIn("4512", v["reason"])
        self.assertNotIn("4,512", v["reason"])

    def test_a_value_the_prose_does_not_state_goes_to_the_judge(self):
        self.assertIsNone(sa.code_score(
            self.case({"revenue": 1830000.5, "orders": 4512}),
            {"answer_text": "Revenue was 1,830,000.50."},
            [{"revenue": 1830000.5, "orders": 4512}], None))

    def test_a_value_the_rows_do_not_hold_goes_to_the_judge(self):
        self.assertIsNone(sa.code_score(
            self.case({"orders": 4512}), {"answer_text": "4,512 orders"},
            [{"orders": 4511}], None))

    def test_a_small_number_is_not_specific_enough(self):
        # 41 turns up in any table; finding it proves nothing.
        self.assertIsNone(sa.code_score(
            self.case({"sessions": 41}), {"answer_text": "41 sessions"},
            [{"sessions": 41}], None))

    def test_a_rubric_is_the_judge_s_unless_the_golden_opts_in(self):
        att = {"answer_text": "4,512 orders"}
        rows = [{"orders": 4512}]
        self.assertIsNone(sa.code_score(
            self.case({"orders": 4512}, rubric="must say it excludes test orders"), att, rows, None))
        self.assertEqual(sa.code_score(
            self.case({"orders": 4512}, rubric="the count", scorer="code"), att, rows, None)["verdict"],
            "match")

    def test_criteria_and_no_rows_go_to_the_judge(self):
        att = {"answer_text": "4,512 orders"}
        self.assertIsNone(sa.code_score(self.case({"orders": 4512}, kind="criteria"), att,
                                        [{"orders": 4512}], None))
        self.assertIsNone(sa.code_score(self.case({"orders": 4512}), att, None, None))


class JudgeVotes(unittest.TestCase):
    """One vote unless the judge is unsure or the verdict changed since the
    previous run; then three, and the majority's verdict."""

    def vote(self, verdict, conf=9, contradicted=False):
        return {"verdict": verdict, "raw_verdict": verdict, "confidence": conf,
                "contradicted": contradicted, "reason": f"r-{verdict}"}

    def test_majority_wins_and_the_split_is_recorded(self):
        v = sa.tally_votes([self.vote("no_match", 6), self.vote("match"), self.vote("match")])
        self.assertEqual(v["verdict"], "match")
        self.assertEqual(v["judge_votes"], "no_match,match,match")
        self.assertFalse(v["judge_agree"])

    def test_no_majority_is_needs_human(self):
        v = sa.tally_votes([self.vote("match"), self.vote("no_match"), self.vote("near_match")])
        self.assertEqual(v["verdict"], "needs_human")
        self.assertIn("judge split", v["reason"])

    def test_a_majority_of_low_confidence_votes_stays_needs_human(self):
        v = sa.tally_votes([self.vote("match", 4), self.vote("match", 5), self.vote("no_match", 9)])
        self.assertEqual(v["verdict"], "needs_human")

    def test_a_contradicted_vote_counts_as_needs_human(self):
        v = sa.tally_votes([self.vote("no_match", 9, True), self.vote("match"), self.vote("match")])
        self.assertEqual(v["judge_votes"], "needs_human,match,match")
        self.assertEqual(v["verdict"], "match")

    def test_when_to_ask_again(self):
        self.assertEqual(sa.wants_rejudge(self.vote("match", 7), None), "low_confidence")
        self.assertEqual(sa.wants_rejudge(self.vote("match", 9), "fail"), "verdict_changed")
        self.assertEqual(sa.wants_rejudge(self.vote("near_match", 9), "pass"), "verdict_changed")
        self.assertIsNone(sa.wants_rejudge(self.vote("match", 9), "pass"))
        self.assertIsNone(sa.wants_rejudge(self.vote("match", 9), None))
        self.assertIsNone(sa.wants_rejudge({"raw_verdict": None, "confidence": None}, None))


class RunJudgeVoting(unittest.TestCase):
    """run_judge with the judge replaced: how many times it is called, and
    what it writes."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        (self.tmp / "q").mkdir()
        self.replies: list[str] = []
        self.calls = 0
        self._claude = agent_harness.claude

        def fake(*_a, **_k):
            text = self.replies[self.calls]
            self.calls += 1
            return [{"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}},
                    {"type": "result", "total_cost_usd": 0.01}]
        agent_harness.claude = fake

    def tearDown(self):
        agent_harness.claude = self._claude
        shutil.rmtree(self.tmp, ignore_errors=True)

    def judge(self, previous=None, **kw):
        a = argparse.Namespace(**{"rebuild": False, "rejudge": False, "judge_skills": None,
                                  "judge_model": "m", "set_dir": None, "no_code_scorer": False,
                                  "judge_once": False, "previous_outcomes": previous or {}, **kw})
        case = {"qid": "q", "question": "?",
                "golden": {"status": "verified", "kind": "scalar", "value": {"n": 4512}}}
        return sa.run_judge(case, {"answer_text": "4,512", "submitted": True,
                                   "final_query": None}, a, self.tmp, "", "", False)

    @staticmethod
    def reply(verdict, conf):
        return json.dumps({"why": "w", "verdict": verdict, "confidence": conf})

    def test_a_sure_verdict_that_did_not_change_is_judged_once(self):
        self.replies = [self.reply("match", 9)]
        v = self.judge({"q": "pass"})
        self.assertEqual(self.calls, 1)
        self.assertEqual((v["verdict"], v["scorer"], v["judge_votes"]), ("match", "llm", "match"))
        self.assertIsNone(v["judge_agree"])

    def test_an_unsure_verdict_is_judged_three_times(self):
        self.replies = [self.reply("no_match", 6), self.reply("match", 9), self.reply("match", 8)]
        v = self.judge()
        self.assertEqual(self.calls, 3)
        self.assertEqual(v["verdict"], "match")
        self.assertEqual(v["rejudge_reason"], "low_confidence")
        self.assertTrue((self.tmp / "q" / "judge-3.md").exists())
        # A rebuild reads the three votes back and reaches the same verdict.
        a = argparse.Namespace(rebuild=True, rejudge=False, set_dir=None)
        again = sa.run_judge({"qid": "q", "question": "?",
                              "golden": {"status": "verified", "value": 1}},
                             {"answer_text": "x", "submitted": True}, a, self.tmp, "", "", False)
        self.assertEqual((again["verdict"], again["judge_votes"]), ("match", "no_match,match,match"))

    def test_a_changed_verdict_is_judged_again(self):
        self.replies = [self.reply("no_match", 9), self.reply("match", 9), self.reply("no_match", 9)]
        v = self.judge({"q": "pass"})
        self.assertEqual(self.calls, 3)
        self.assertEqual((v["verdict"], v["rejudge_reason"]), ("no_match", "verdict_changed"))

    def test_judge_once_never_asks_again(self):
        self.replies = [self.reply("no_match", 6)]
        self.judge(judge_once=True)
        self.assertEqual(self.calls, 1)

    def test_vote_only_fields_never_reach_the_ledger(self):
        self.replies = [self.reply("match", 9)]
        v = self.judge()
        import ledger
        sc = {k: x for k, x in v.items() if k not in sa.VOTE_ONLY_KEYS}
        ledger.event("score", qid="q", sample=None, phase="baseline", **sc)


class VetoBeforeTheJudge(unittest.TestCase):
    """A `mustNotUse` hit decides the answer before any judge is asked."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_a_hit_is_no_match_with_no_judge_and_no_saved_vote_read(self):
        (self.tmp / "q").mkdir()
        # A saved judge vote that says match: a rebuild must not reuse it.
        (self.tmp / "q" / "judge.md").write_text('{"why": "ok", "verdict": "match", "confidence": 9}')
        a = argparse.Namespace(rebuild=True, rejudge=False)
        v = sa.run_judge({"qid": "q", "question": "?",
                          "golden": {"status": "verified", "value": 1, "mustNotUse": ["gross_sales"]}},
                         {"answer_text": "1", "submitted": True,
                          "final_query": "run: orders -> { aggregate: gross_sales }"},
                         a, self.tmp, "", "", False)
        self.assertEqual(v["verdict"], "no_match")
        self.assertEqual(v["scorer"], "veto")
        self.assertIsNone(v["judge_verdict"])
        self.assertTrue(v["reason"].startswith("[must not use: gross_sales]"))

    def test_settle_reports_the_hits_and_the_key_status(self):
        v = {"verdict": "no_match"}
        hits = sa.settle_verdict(v, {"golden": {"status": "verified", "mustNotUse": ["gross_sales"]}},
                                 {"final_query": "run: orders -> { aggregate: gross_sales }"})
        self.assertEqual(hits, ["gross_sales"])
        # The golden's status in its own field; the judge's field untouched.
        self.assertEqual(v["golden_status"], "verified")
        self.assertNotIn("judge_doubt", v)

    def test_a_gold_status_outside_the_four_is_kept_apart_not_dropped(self):
        v = sa.parse_verdict('{"why": "x", "verdict": "match", "confidence": 9, "judge_doubt": "dubious"}')
        self.assertIsNone(v["judge_doubt"])
        self.assertEqual(v["judge_doubt_unknown"], "dubious")

class PreviousOutcomes(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_with(self, name, started, scores):
        d = self.tmp / name
        d.mkdir()
        (d / "run.json").write_text(json.dumps({"started": started}))
        (d / "events.jsonl").write_text("".join(
            json.dumps({"kind": "score", "qid": q, "verdict": v, "golden_revision": r}) + "\n"
            for q, v, r in scores))
        return d

    def test_the_latest_other_run_and_only_the_same_key(self):
        self.run_with("old", "2026-12-01", [("a", "no_match", 1)])
        self.run_with("new", "2026-12-02", [("a", "match", 1), ("b", "no_match", 1),
                                            ("c", "needs_human", 1)])
        me = self.tmp / "me"
        me.mkdir()
        (me / "run.json").write_text(json.dumps({"started": "2026-12-03"}))
        a = argparse.Namespace(out=me, previous_run=None)
        got = rb.previous_outcomes(a, [{"qid": "a", "goldenRevision": 1},
                                       {"qid": "b", "goldenRevision": 2},
                                       {"qid": "c", "goldenRevision": 1}])
        # b's key moved. c's verdict was neither, which is an outcome too: a
        # first vote that passes or fails it is a changed verdict.
        self.assertEqual(got, {"a": "pass", "c": "neither"})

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
