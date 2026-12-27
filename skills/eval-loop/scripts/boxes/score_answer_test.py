"""Score, answer instrument: the judge's gates, prompt, votes and veto, and how
a verdict is settled, with no model call."""
import argparse
import json
import pathlib
import shutil
import tempfile
import unittest
from unittest import mock

import boxes  # noqa: F401
from boxes import measure_answer as ma
from boxes import score_answer as sa

import agent_harness  # noqa: E402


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


class ModelForJudge(unittest.TestCase):
    FILES = {"index.malloy": 'import "orders.malloy"\nexport { orders }',
             "orders.malloy": 'import "base.malloy"\nsource: orders is base',
             "base.malloy": "source: base is t", "other.malloy": "source: other is u"}

    def test_the_whole_package_when_it_fits(self):
        text = sa.model_for_judge(self.FILES, "index.malloy", "", whole=1000)
        self.assertTrue(all(t in text for t in self.FILES.values()))
        self.assertNotIn("Not the whole model", text)
        self.assertIn("one file unread", sa.model_for_judge(self.FILES, "index.malloy", "", "one file unread"))

    def test_a_large_package_keeps_what_the_question_reads_and_names_the_rest(self):
        text = sa.model_for_judge(self.FILES, "index.malloy", "run: orders -> { aggregate: n }", whole=10)
        self.assertIn("source: base is t", text)
        self.assertNotIn("source: other", text)
        self.assertIn("1 source(s) this question does not name were left out: other.", text)
        self.assertIn("never call it missing", text)

    def test_two_sources_of_one_file_are_not_both_paid_for(self):
        files = {"shop.malloy": "source: orders is t\nsource: returns is u\n"}
        text = sa.model_for_judge(files, "shop.malloy", "run: returns -> { aggregate: n }", whole=10)
        self.assertNotIn("orders is t", text)
        # Nothing named: the case's own file is shown whole.
        self.assertIn("orders is t", sa.model_for_judge(files, "shop.malloy", "how many?", whole=10))

    def test_two_sources_of_one_name_are_both_shown_or_the_one_left_out_is_named_with_its_file(self):
        files = {"new.malloy": "source: orders is t.table('new')", "old.malloy": "source: orders is t.table('old')"}
        text = sa.model_for_judge(files, "new.malloy", "run: orders -> { aggregate: n }", whole=10)
        self.assertIn("-- new.malloy\nsource: orders is t.table('new')", text)
        self.assertIn("-- old.malloy\nsource: orders is t.table('old')", text)
        self.assertNotIn("Not the whole model", text)
        text = sa.model_for_judge(files, "new.malloy", "run: orders -> { aggregate: n }", whole=10, cap=10)
        self.assertIn("left out: orders (old.malloy).", text)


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

    def test_every_field_a_vote_can_carry_is_one_the_score_event_takes(self):
        # A real run crashed after every answer was paid for: the judge's reply carried `policy`, the vote
        # kept it, and the score event's schema refused it. A reply with every field the parser keeps must
        # be storable.
        reply = {"why": "another count of customers", "verdict": "no_match", "confidence": 8,
                 "wrong_tag": next(iter(sa.score_rules.WRONG_TAGS)), "policy": sa.score_rules.POLICY_REPLIES[0],
                 "column_pairing": "by name", "judge_doubt": sa.score_rules.JUDGE_DOUBTS[0],
                 "judge_doubt_note": "n", "depends_on": [1], "model_gap": ["summer"]}
        for doubt in (reply["judge_doubt"], "a word of its own"):
            v = sa.parse_verdict(json.dumps({**reply, "judge_doubt": doubt}))
            self.assertEqual((v["wrong_tag"], v["policy"]), (reply["wrong_tag"], reply["policy"]))
            stored = {k: x for k, x in v.items() if k not in sa.VOTE_ONLY_KEYS}
            event = sa.ledger.event("score", qid="q", sample=0, phase="baseline", **stored)
            self.assertEqual(event["policy"], reply["policy"])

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

    SKILL = (pathlib.Path(sa.__file__).resolve().parents[3] / "eval-judge" / "SKILL.md")

    def test_the_prompt_states_no_rule_and_points_at_the_skill(self):
        # The judge's rules live in eval-judge SKILL.md, once. The prompt is
        # the case, the reply shape and the pointer.
        p = sa.JUDGE_PROMPT
        self.assertIn("Follow skill:eval-judge. It holds every rule for this verdict", p)
        self.assertIn("fields in exactly this order", p)
        self.assertNotIn("goldens in exactly this order", p)
        for rule in ("ROWS are the prediction", "stale prose", "rather than failing",
                     "number of queries", "the case rubric's call", "Measured:"):
            self.assertNotIn(rule, p)

    def test_a_rubric_the_model_contradicts_is_one_rule_in_the_skill(self):
        # Before: the prompt said to fail no answer that matches the model,
        # and the skill said to score against the golden as written.
        text = " ".join(self.SKILL.read_text().split())
        self.assertIn("Score against the golden as written even where a rubric clause "
                      "asserts a definition the model contradicts", text)
        self.assertIn("set `judge_doubt` to `suspect` and quote the model line in "
                      "`judge_doubt_note`", text)
        for rule in ("the rows are the prediction", "do not count the queries",
                     "is the case rubric's call", "A figure in the case rubric that the "
                     "golden contradicts is stale"):
            self.assertEqual(text.count(rule), 1, rule)

    def test_the_reply_shape_is_unchanged(self):
        for f in ('"why"', '"verdict"', '"confidence"', '"column_pairing"', '"judge_doubt"',
                  '"judge_doubt_note"', '"depends_on"', '"model_gap"'):
            self.assertIn(f, sa.JUDGE_PROMPT)


class TheRowsTheJudgeIsShown(unittest.TestCase):
    """Paid run 8: an answer that led with the right figure got no verdict, because the judges were
    handed its variant's rows as "the answerer's final query" result."""
    ATT = {"answer_text": "**Summer 2025 sales were $267,422.53.** Realised revenue is $243,317.77.",
           "queries": ["run: a -> broken", "run: a -> realised", "run: a -> model"],
           "final_query": "run: a -> realised",
           "lead_queries": [{"query": "run: a -> model", "rows": [{"total_sales": 267422.5299999996, "order_count": 1392}]}]}
    RERUN = [{"total_sales": 243317.7699999998, "order_count": 1260}]

    def test_the_usual_case_reads_as_before(self):
        rows = [{"total_sales": 267422.53}]
        said = sa.evidence_for_judge({**self.ATT, "final_query": "run: a -> model", "lead_queries": []},
                                     sa.format_rows(rows), rows)
        self.assertEqual(said, "RE-EXECUTED RESULT of the answerer's final query, run against the same model it\n"
                               "queried:\n" + sa.format_rows(rows))

    def test_rows_of_another_query_are_said_to_be_and_both_results_are_shown(self):
        said = sa.evidence_for_judge(self.ATT, sa.format_rows(self.RERUN), self.RERUN)
        self.assertTrue(said.startswith("TWO RESULTS. The answer leads with 267422.53. The query run again for you "
                                        "(query [2]) did not return that figure, and query [3], which the answerer "
                                        "also ran, did."), said)
        self.assertIn("not the result the answer's leading figure came from", said)
        self.assertNotIn("of the answerer's final query", said)
        # Both results, each under a line that says whose it is.
        self.assertIn("RESULT OF QUERY [3], as the answerer's own transcript recorded it (not run again)", said)
        self.assertIn("267422.5299999996 | 1392", said)
        self.assertTrue(said.endswith("RE-EXECUTED RESULT of query [2], run against the same model it queried:\n"
                                      + sa.format_rows(self.RERUN)), said)

    def test_nothing_run_again_says_nothing_of_another_query(self):
        # No rows (the server was not serving this model, the re-run failed, or its result was cut).
        said = sa.evidence_for_judge(self.ATT, "(re-execution failed: boom)", None)
        self.assertTrue(said.startswith("RE-EXECUTED RESULT of the answerer's final query"), said)

    def test_the_prompt_carries_the_evidence_and_the_skill_the_rule(self):
        self.assertIn("{evidence}", sa.JUDGE_PROMPT)
        self.assertNotIn("{prediction}", sa.JUDGE_PROMPT)
        skill = " ".join((pathlib.Path(sa.__file__).resolve().parents[3] / "eval-judge" / "SKILL.md").read_text().split())
        self.assertIn("When the prompt says TWO RESULTS, the query run again is not the one the answer's leading "
                      "figure came from.", skill)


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

    EAST_WEST = [{"region": "East", "revenue": 4512}, {"region": "West", "revenue": 7834}]

    def test_the_reviewers_east_and_west_swapped_is_no_code_match(self):
        # The outside review of 2026-12-14: East 4,512 and West 7,834 answered as East 7,834 and West 4,512
        # was a code match, because every golden number appeared somewhere. A golden with more than one row
        # pairs each figure with its row's label: the judge decides this one.
        att = {"answer_text": "East 7,834 and West 4,512."}
        swapped = [{"region": "East", "revenue": 7834}, {"region": "West", "revenue": 4512}]
        self.assertIsNone(sa.code_score(self.case(self.EAST_WEST, kind="rows"), att, swapped, None))

    def test_each_figure_in_a_row_with_its_label_is_a_match(self):
        att = {"answer_text": "East 4,512 and West 7,834."}
        # The answer may name its columns its own way and order its rows its own way.
        rows = [{"sales_region": "West", "total": 7834, "orders": 12}, {"sales_region": "East", "total": 4512, "orders": 9}]
        self.assertEqual(sa.code_score(self.case(self.EAST_WEST, kind="rows"), att, rows, None)["verdict"], "match")

    def test_a_label_the_rows_do_not_hold_goes_to_the_judge(self):
        # Not smarter than that: "Eastern" may be East, and the judge says.
        att = {"answer_text": "East 4,512 and West 7,834."}
        rows = [{"region": "Eastern", "revenue": 4512}, {"region": "West", "revenue": 7834}]
        self.assertIsNone(sa.code_score(self.case(self.EAST_WEST, kind="rows"), att, rows, None))

    def test_prose_that_gives_the_figures_to_the_wrong_labels_is_no_code_match(self):
        # The rows pair correctly and the prose swaps them: what the person reads is wrong. The judge decides.
        rows = self.EAST_WEST
        for said in ("East 7,834 and West 4,512.", "- East: 7,834\n- West: 4,512",
                     "| region | revenue |\n| East | 7,834 |\n| West | 4,512 |"):
            self.assertIsNone(sa.code_score(self.case(rows, kind="rows"), {"answer_text": said}, rows, None), said)
        for said in ("East 4,512 and West 7,834.", "- East: 4,512\n- West: 7,834",
                     "| region | revenue |\n| East | 4,512 |\n| West | 7,834 |",
                     "Revenue was highest in the West (7,834).\nThe East had 4,512."):
            self.assertEqual(sa.code_score(self.case(rows, kind="rows"), {"answer_text": said}, rows, None)["verdict"],
                             "match", said)

    def test_prose_a_script_cannot_pair_goes_to_the_judge(self):
        rows = self.EAST_WEST
        # A label the prose never names, a figure on a line with no label, and a figure as near one label
        # as the other: none is a sure pairing.
        for said in ("The two regions had 4,512 and 7,834.", "East and West:\n4,512\n7,834", "East 4,512 West, then 7,834 West"):
            self.assertIsNone(sa.code_score(self.case(rows, kind="rows"), {"answer_text": said}, rows, None), said)
        # A label two golden rows share tells neither apart.
        shared = [{"region": "East", "kind": "new", "revenue": 4512}, {"region": "East", "kind": "old", "revenue": 7834}]
        said = "East new 4,512\nEast old 7,834"
        self.assertIsNone(sa.code_score(self.case(shared, kind="rows"), {"answer_text": said}, shared, None))

    def test_a_golden_row_s_figures_must_share_one_row(self):
        # Two figures of one golden row found in two different rows are not that row.
        key = [{"region": "East", "revenue": 4512, "cost": 3120}, {"region": "West", "revenue": 7834, "cost": 5610}]
        att = {"answer_text": "East: 4,512 and 3,120\nWest: 7,834 and 5,610"}
        mixed = [{"region": "East", "revenue": 4512, "cost": 5610}, {"region": "West", "revenue": 7834, "cost": 3120}]
        self.assertIsNone(sa.code_score(self.case(key, kind="rows"), att, mixed, None))
        self.assertEqual(sa.code_score(self.case(key, kind="rows"), att, key, None)["verdict"], "match")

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
        self.assertEqual(sa.wants_rejudge({**self.vote("no_match", 9), "contradicted": True}, "fail"),
                         "contradicted")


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

    def test_a_third_judge_is_not_paid_for_when_two_already_agree(self):
        # A third vote cannot change the verdict, so the miss is judged twice, not three times.
        self.replies = [self.reply("no_match", 9), self.reply("no_match", 8)]
        v = self.judge({"q": "pass"})
        self.assertEqual((self.calls, v["verdict"], v["judge_votes"]), (2, "no_match", "no_match,no_match"))
        self.assertFalse((self.tmp / "q" / "judge-3.md").exists())

    def test_two_votes_that_agree_but_are_both_unsure_get_the_third(self):
        self.replies = [self.reply("no_match", 4), self.reply("no_match", 5), self.reply("no_match", 9)]
        self.assertEqual((self.judge()["verdict"], self.calls), ("no_match", 3))

    def test_an_unfinished_answer_counts_as_not_right_under_its_own_tag_and_no_judge_reads_it(self):
        case = {"qid": "q", "question": "?", "golden": {"status": "verified", "kind": "scalar", "value": {"n": 1}}}
        att = {"answer_text": "I'll write the answer now.", "submitted": True, "unfinished": True}
        a = argparse.Namespace(rebuild=False, rejudge=False, set_dir=None)
        v = sa.run_judge(case, att, a, self.tmp, "", "", False)
        self.assertEqual((v["verdict"], v["wrong_tag"], self.calls), ("no_match", "unfinished", 0))
        self.assertEqual(sa.score_rules.try_outcome(v["verdict"], tag=v["wrong_tag"]), ("wrong", "unfinished"))
        self.assertEqual(sa.score_rules.tally([v])["failed"], 1)
        # The tag is a script's: a judge that writes it is not believed.
        self.assertNotIn("wrong_tag", sa.parse_verdict(json.dumps(
            {"verdict": "no_match", "wrong_tag": "unfinished", "why": "w", "confidence": 9})))

    def test_a_script_verdict_replaces_the_replies_of_an_earlier_judging(self):
        self.replies = [self.reply("no_match", 9)]
        self.judge(no_code_scorer=True)
        with mock.patch.object(sa, "prediction_for"), \
                mock.patch.object(sa, "predicted_rows", return_value=[{"n": 4512}]):
            self.assertEqual(self.judge()["scorer"], "code")
            again = self.judge(rebuild=True)
        self.assertEqual((again["verdict"], again["scorer"]), ("match", "code"))

    def test_a_changed_verdict_is_judged_again(self):
        self.replies = [self.reply("no_match", 9), self.reply("match", 9), self.reply("no_match", 9)]
        v = self.judge({"q": "pass"})
        self.assertEqual(self.calls, 3)
        self.assertEqual((v["verdict"], v["rejudge_reason"]), ("no_match", "verdict_changed"))

    # The reply that motivated reading `why` at all: a no_match at confidence 9
    # whose own reasoning says the answer matches.
    CONTRADICTED = json.dumps({
        "why": ("the answer's final query does apply where: status = 'Complete' and reports "
                "11865343.56, matching the golden exactly with the correct filter and value"),
        "verdict": "no_match", "confidence": 9})

    def test_a_verdict_its_reasoning_contradicts_is_put_to_two_more_judges(self):
        # Before: six fixed phrases turned this no_match into "judges not
        # sure" by themselves. Now they ask for more votes, and the majority
        # decides; the contradicted vote counts as unsure.
        self.replies = [self.CONTRADICTED, self.reply("match", 9), self.reply("match", 8)]
        v = self.judge({"q": "fail"})
        self.assertEqual(self.calls, 3)
        self.assertEqual((v["verdict"], v["rejudge_reason"], v["judge_votes"]),
                         ("match", "contradicted", "needs_human,match,match"))

    def test_two_judges_who_agree_with_the_contradicted_one_make_it_a_fail(self):
        self.replies = [self.CONTRADICTED, self.reply("no_match", 9), self.reply("no_match", 8)]
        v = self.judge()
        self.assertEqual((v["verdict"], v["rejudge_reason"]), ("no_match", "contradicted"))

    def test_a_contradicted_vote_alone_stays_unsure(self):
        # With no second vote to ask (--judge-once, or a rebuild of a run
        # that saved one vote), it reads as before.
        self.replies = [self.CONTRADICTED]
        v = self.judge(judge_once=True)
        self.assertEqual((self.calls, v["verdict"]), (1, "needs_human"))
        self.assertTrue(v["reason"].startswith("[verdict contradicted its own reasoning]"))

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


class RouteAndSearch(unittest.TestCase):
    """An answer's search is the one measure (score_rules, "the search outcome"), read off its own calls
    and the question's routes. It does not depend on whether the answer was right."""
    ROUTES = {"qid": "q", "missing": [], "routes": [{"source": "order_items", "fields": ["customers.customer_id"],
                                                     "needs": ["dimension:order_items:customers.customer_id",
                                                               "dimension:order_items:status"],
                                                     "state": "reproduces"}]}
    COUNT = "measure:order_items:delivered_customer_count"

    def att(self, *ids):
        """An answer whose one search returned `ids`."""
        return {"calls": [{"tool": "get_context", "retrieval_mode": "lexical",
                           "search_targets": [{"target_type": "measure", "search_text": "customers"}],
                           "rankedSummary": {"entityIds": list(ids)}}]}

    def test_a_right_answer_by_another_route_counts_once_its_source_and_fields_are_a_route(self):
        # Paid run 6, item 4: orders per customer was right by another route, and its own fields had come
        # back. Its source and fields are a route of the question once a script found the golden's value in
        # its query's rows (golden_routes.add_answer_routes). Until then search is read off the routes there
        # are, and the stored route is not stale either way.
        from boxes import score_answer as sa
        got, rows = sa.retrieval({"qid": "q"}, self.att(self.COUNT), self.ROUTES)
        self.assertEqual((got["search_outcome"], got["retrieval"], got["stale_routes"], got["stale_why"]),
                         ("never", "short", False, ""))
        answered = {**self.ROUTES, "routes": [*self.ROUTES["routes"], {
            "source": "order_items", "fields": ["delivered_customer_count"], "needs": [self.COUNT],
            "state": "reproduces", "origin": "answer", "from": "run-a"}]}
        got, rows = sa.retrieval({"qid": "q"}, self.att(self.COUNT), answered)
        self.assertEqual((got["search_outcome"], got["route"], got["source"], got["rank"], got["retrieval"], got["ranked_by"]),
                         ("first_search", 1, "order_items", 1, "complete", "lexical"))
        self.assertEqual([(r["need"], r["found"], r["delivery"]) for r in rows], [(self.COUNT, True, "first_search")])
        self.assertEqual((got["retrieval_needed"], got["retrieval_found"]), (1, 1))

    def test_a_try_the_judges_called_right_is_also_read_by_the_fields_its_own_final_query_read(self):
        """The owner's complaint: every answer right, and search "never got it". A try the judges called
        right read, by definition, enough to answer. So that try is read against its own final query's
        source and fields as well as the stored routes, and the better search outcome stands. It reads "never" only
        when its own final query read a field no call returned."""
        from boxes import score_answer as sa
        final = {"source": "order_items", "fields": ["delivered_customer_count"], "final": True}
        att = self.att(self.COUNT)
        # Wrong, or not judged: the stored routes alone, as before.
        for out in ("wrong", None):
            self.assertEqual(sa.retrieval({"qid": "q"}, att, self.ROUTES, final, out)[0]["search_outcome"], "never")
        got, rows = sa.retrieval({"qid": "q"}, att, self.ROUTES, final, "right_other_route")
        self.assertEqual((got["search_outcome"], got["source"], got["rank"], got["retrieval"]),
                         ("first_search", "order_items", 1, "complete"))
        self.assertEqual(got["note"], sa.OWN_ROUTE_NOTE)
        self.assertEqual([(r["need"], r["delivery"]) for r in rows],
                         [("field:order_items:delivered_customer_count", "first_search")])
        # Its own final query read a field no call returned: it truly never got it, and says which.
        blind = {"source": "order_items", "fields": ["delivered_customer_count", "region"], "final": True}
        got, _ = sa.retrieval({"qid": "q"}, att, self.ROUTES, blind, "right")
        self.assertEqual((got["search_outcome"], got["missing"]), ("never", ["field:order_items:region"]))
        # The name came from a guide the answerer fetched (the package's own skill): said beside the miss.
        self.assertEqual(got["named"], [])
        guided = {**att, "guide_tokens": ["region"]}
        got, _ = sa.retrieval({"qid": "q"}, guided, self.ROUTES, blind, "right")
        self.assertEqual((got["search_outcome"], got["named"]), ("never", ["field:order_items:region"]))
        # A question the model lacks a definition for, answered right: it has a search outcome for this try.
        gap = {**self.ROUTES, "routes": [], "missing": [{"term": "customer", "why": "x"}]}
        self.assertEqual(sa.retrieval({"qid": "q"}, att, gap, final, "right")[0]["search_outcome"], "first_search")
        self.assertEqual(sa.retrieval({"qid": "q"}, att, gap, final, "wrong")[0]["search_outcome"], "no_route")
        # No routes for this model version at all: the right try is still read by its own fields.
        self.assertEqual(sa.retrieval({"qid": "q"}, att, None, final, "right")[0]["search_outcome"], "first_search")
        # The data has no such thing: no field answers it, whatever the answer read.
        none = {**self.ROUTES, "missing": [{"term": "bird family", "why": "x", "lacks": "data"}]}
        self.assertEqual(sa.retrieval({"qid": "q"}, att, none, final, "right")[0]["search_outcome"], "no_route")
        # A stored route the first search completed stands: the own fields never make a reading worse.
        both = self.att("dimension:order_items:customers.customer_id", "dimension:order_items:status")
        got, _ = sa.retrieval({"qid": "q"}, both, self.ROUTES, blind, "right")
        self.assertEqual((got["search_outcome"], got["route"], got["note"]), ("first_search", 0, ""))

    def test_the_first_call_of_an_answer(self):
        from boxes import score_answer as sa
        [search] = self.att("dimension:order_items:customers.customer_id", "dimension:order_items:status")["calls"]
        whole = {"host_log": True, "error": None, "finished": True}
        read = lambda att, case=None: sa.retrieval({"qid": "q", **(case or {})}, att, self.ROUTES)[0]  # noqa: E731
        got = read({**whole, "calls": [search]})
        self.assertEqual(got["first_call_complete"], "passed")
        self.assertEqual(sa.verdict_columns({"search": got})["first_call_complete"], "passed")
        # A first call that errored was still the first call, and says nothing of what search holds.
        got = read({**whole, "calls": [{**search, "error": "timed out", "rankedSummary": None}, search]})
        self.assertEqual((got["search_outcome"], got["first_call_complete"]), ("first_search", "unknown"))
        # No call: a miss only when the transcript is known to hold every call the answerer made.
        none = {**whole, "calls": [], "n_get_context": 0}
        self.assertEqual(read(none)["first_call_complete"], "failed")
        for att, case in (({**none, "error": "turn cap"}, None), ({**none, "host_log": False}, None),
                          ({**none, "finished": False}, None),
                          ({**none, "n_get_context": 1}, None), (none, {"context": {"priorQuestions": ["x"]}})):
            self.assertEqual(read(att, case)["first_call_complete"], "unknown", (att, case))

    def test_an_answer_s_own_listing_is_a_listing(self):
        from boxes import score_answer as sa
        att = self.att("dimension:order_items:status")
        att["calls"].append({"tool": "get_context", "search_targets": [], "scopes": [{"source": "order_items"}],
                             "rankedSummary": {"entityIds": ["dimension:order_items:customers.customer_id"]}})
        att["calls"].append({"tool": "execute_query", "query": "run: order_items -> { }"})
        got, rows = sa.retrieval({"qid": "q"}, att, self.ROUTES)
        self.assertEqual((got["search_outcome"], got["by_listing"], got["searches"], got["listings"], got["retrieval"]),
                         ("listing", ["dimension:order_items:customers.customer_id"], 1, 1, "complete"))
        self.assertEqual(got["fell_short"]["searched"], "measure: customers")
        # Each field of the final query, with the call that delivered it: the call's place among the tool calls.
        final = {"source": "order_items", "fields": ["status", "customers.customer_id", "total"]}
        self.assertEqual([(f["field"], f["delivery"], f["call_seq"]) for f in sa.field_rows("q", att, final)],
                         [("status", "first_search", 1), ("customers.customer_id", "listing", 2),
                          ("total", "no_call", None)])

    def test_a_stored_route_that_no_longer_gives_the_value_or_no_longer_runs_is_stale(self):
        from boxes import score_answer as sa
        from boxes import score_rules as sr
        route = self.ROUTES["routes"][0]
        moved = {**self.ROUTES, "routes": [{**route, "query": "run: a", "state": "differs", "note": "n differ"}]}
        gone = {**self.ROUTES, "routes": [route, {**route, "query": "run: b", "state": "fails",
                                                  "note": "'status' is not defined"}]}
        self.assertEqual(sr.stale_routes(self.ROUTES), [])
        self.assertEqual(sr.stale_routes(None), [])
        self.assertEqual(sr.stale_routes(moved), ["route 1 (run: a) no longer gives the golden's value (n differ)"])
        self.assertEqual(sr.stale_routes(gone), ["route 2 (run: b) no longer runs: it names a field the model "
                                                 "no longer has ('status' is not defined)"])
        # It is a fact about the question's routes on this model version, whatever the answer did.
        got, _ = sa.retrieval({"qid": "q"}, self.att(), moved)
        self.assertEqual((got["stale_routes"], got["search_outcome"], got["retrieval"]), (True, "undecided", "not_checkable"))
        self.assertIn("no longer gives the golden's value", got["stale_why"])
        # One route still gives the value, so search is still read off it; the other is stale all the same.
        got, _ = sa.retrieval({"qid": "q"}, self.att("dimension:order_items:customers.customer_id",
                                                      "dimension:order_items:status"), gone, None, "right")
        self.assertEqual((got["retrieval"], got["stale_routes"]), ("complete", True))

    def test_no_routes_is_not_checkable_and_a_missing_definition_has_nothing_to_find(self):
        from boxes import score_answer as sa
        got, rows = sa.retrieval({"qid": "q"}, self.att(), None)
        self.assertEqual((got["retrieval"], got["search_outcome"], rows), ("not_checkable", "undecided", []))
        # A missing definition: no route, so no need of any route is counted, whatever else the line holds
        # and whatever the answer read (paid run 7's base lines held a hand-built route beside `missing`).
        gap = {**self.ROUTES, "missing": [{"term": "customer", "why": "x"}]}
        got, rows = sa.retrieval({"qid": "q"}, self.att("dimension:order_items:status"), gap)
        self.assertEqual((got["retrieval"], got["search_outcome"], got["lacks"], got["retrieval_needed"],
                          got["entities_required"], rows), ("nothing_to_find", "no_route", "definition", None, None, []))
        # And one the data does not hold is told apart.
        none = {**self.ROUTES, "missing": [{"term": "bird family", "why": "x", "lacks": "data"}]}
        self.assertEqual(sa.retrieval({"qid": "q"}, self.att(), none)[0]["lacks"], "data")

    def test_a_stale_route_is_a_finding_in_the_stale_golden_group_never_a_miss(self):
        from boxes import diagnose_answer, fixtures
        sc = fixtures.scorecard([("q", "pass", 1.0), ("r", "pass", 1.0)], instrument="answer")
        import dataclasses
        why = "route 1 (run: a) no longer gives the golden's value (n differ)"
        sc = dataclasses.replace(sc, items=[{**sc.items[0], "try_outcome": "wrong",
                                              "search": {"stale_routes": True, "stale_why": why,
                                                         "retrieval": "not_checkable"}},
                                             {**sc.items[1], "search": {"stale_routes": False}}])
        m = type("M", (), {"id": "ms-1"})()
        (f,) = diagnose_answer.diagnose(sc, m)
        self.assertEqual((f.code, f.owner, f.failure_group, [i["qid"] for i in f.items]),
                         ("STALE-ROUTES", "dataset", "X13", ["q"]))
        said = diagnose_answer.lines(f)
        self.assertIn("stale routes (1 question(s); STALE-ROUTES, owner dataset, X13)", said[0])
        self.assertIn(f"  q: {why}; fix: have the golden agent write the routes again", said[1])

    def test_the_policy_line_the_judge_reads(self):
        from boxes import score_answer as sa
        self.assertFalse(sa.policy_for_judge({"authority": "data"}, None)[0])
        applies, said = sa.policy_for_judge({"authority": "nobody"}, None)
        self.assertTrue(applies)
        self.assertIn("Answer, and state the assumption", said)
        self.assertTrue(sa.policy_for_judge({"authority": "business_definition", "unclearPolicy": "ask"}, None)[0])
        self.assertFalse(sa.policy_for_judge({"authority": "business_definition"}, None)[0])

    def test_the_judge_reply_carries_a_tag_and_a_policy_and_no_near_match(self):
        from boxes import score_answer as sa
        v = sa.parse_verdict('{"why": "x", "verdict": "no_match", "wrong_tag": "outside_tolerance", '
                             '"policy": null, "confidence": 9}')
        self.assertEqual((v["verdict"], v["wrong_tag"], v.get("policy")), ("no_match", "outside_tolerance", None))
        self.assertEqual(sa.parse_verdict('{"why": "x", "verdict": "near_match", "confidence": 9}')["reason"],
                         "judge_unparseable")
        self.assertIn('"wrong_tag"', sa.JUDGE_PROMPT)


if __name__ == "__main__":
    unittest.main()
