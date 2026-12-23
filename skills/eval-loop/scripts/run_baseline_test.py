#!/usr/bin/env python3
"""Tests for run_baseline.py, the command over the answer run's Measure and
Score: what a run pins and records, its golden and retrieval checks, its
summary, recovery and rebuilds. The answerer's and the judge's own tests are
beside them, in boxes/measure_answer_test.py and boxes/score_answer_test.py."""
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

    def test_every_pin_the_runner_writes_is_a_field_run_json_knows(self):
        # run_baseline builds run.json through pin_rules.write_pins, and
        # ledger.run_config refuses a field it does not know. A pin added to the
        # runner and not to the ledger stops every run, so the two lists are
        # compared here: the keyword names, and the keys of any dict spread
        # into the call.
        import ast
        import ledger
        tree = ast.parse(pathlib.Path(rb.__file__).read_text())
        written = set()
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "write_pins" and len(node.args) == 2
                    and isinstance(node.args[1], ast.Call)):
                for kw in node.args[1].keywords:
                    if kw.arg:
                        written.add(kw.arg)
                    else:
                        written |= {k.value for d in ast.walk(kw.value) if isinstance(d, ast.Dict)
                                    for k in d.keys if isinstance(k, ast.Constant) and isinstance(k.value, str)}
        self.assertIn("runId", written)
        self.assertIn("searchIndex", written)
        self.assertEqual(sorted(written - ledger.RUN_REQUIRED - ledger.RUN_OPTIONAL), [])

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


class AnotherServer(unittest.TestCase):
    """A second server on the run's port stops the run; the check is the one every attempt already makes."""

    def serve(self, boots):
        import http.server
        import threading
        asked = []

        class H(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                asked.append(self.path)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"bootId": boots[min(len(asked), len(boots)) - 1]}).encode())

            def log_message(self, *a):
                pass
        s = http.server.HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=s.serve_forever, daemon=True).start()
        self.addCleanup(s.server_close)
        self.addCleanup(s.shutdown)
        return f"http://127.0.0.1:{s.server_port}", asked

    def test_the_run_stops_before_the_next_question_and_names_both(self):
        url, asked = self.serve(["one", "one", "two"])
        a = argparse.Namespace(target="local", publisher=url, environment="e", package="p", rebuild=False,
                               rejudge=False, no_retrieval_gate=True)
        with contextlib.redirect_stdout(io.StringIO()):
            rb.run_retrieval_gate(a)
        self.assertEqual(a.boot_id, "one")
        self.assertTrue(ma.server_alive(a))
        with self.assertRaises(SystemExit) as e:
            ma.server_alive(a)
        self.assertIn("another server answered", str(e.exception))
        self.assertIn("bootId one and now says two", str(e.exception))
        self.assertEqual(len(asked), 3)  # one request a check, as before

    def test_a_server_that_names_no_boot_id_is_not_compared(self):
        url, _ = self.serve([None])
        self.assertTrue(ma.server_alive(argparse.Namespace(target="local", publisher=url, boot_id="one")))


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
                    events_n=0, attempted=10, decided=8, passed=4,
                    human=0, doubted=[], vetoed=[], alt_path=0, unscorable=0,
                    retrieval_mode="semantic",
                    tally={"semantic": 1, "lexical": 0, "unreported": 0},
                    rs={}, answerer_cost=0.0, judge_cost=0.0)
        return "\n".join(rb.summary_lines(**{**base, **kw}))

    def test_the_summary_names_the_cases_it_could_not_read(self):
        body = self.summary(unparseable=["cq-07", "cq-02"])
        self.assertIn("unreadable    2", body)
        self.assertIn("cq-02, cq-07", body)   # sorted, so a diff is stable

    def test_the_score_says_what_its_goldens_rest_on(self):
        by = rb.golden_rules.VERIFIED_BY_CONFIRMED
        goldens = [{"status": "verified", "verifiedBy": by[side]} for side in ["model"] * 9 + ["both"] * 6]
        lines = self.summary(rests_on=rb.golden_rules.rests_on_counts(goldens)).splitlines()
        at = next(i for i, x in enumerate(lines) if x.startswith("  score "))
        self.assertIn("9 of 15 goldens rest on the model's definition. For these the score shows the agent uses the "
                      "model, not that the model is right.", lines[at + 1])
        self.assertNotIn("  goldens  ", self.summary())

    def test_a_clean_run_still_says_zero(self):
        # Printed even at zero, for the reason `unscorable` is: a reader must
        # not have to know the line exists to notice it is missing.
        body = self.summary()
        self.assertIn("unreadable    0", body)

    def test_an_unfinished_answer_is_named_apart_from_the_models_failures(self):
        body = self.summary(unfinished=["cq-03"])
        self.assertIn("unfinished    1 ended the turn on a promise to answer", body)
        self.assertIn("not failures of the model: cq-03", body)

    def test_the_score_line_says_what_the_app_says(self):
        # Live storefront run: R printed "passed 8 of 10 decided (80%)" and the
        # app "Answers right: 8 of 12"; both now print one line.
        body = self.summary(attempted=12, decided=10, passed=8, human=2)
        self.assertIn("  score         8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2 unsure\n",
                      body + "\n")
        self.assertIn("  score         4 of 10 right; the rate is 4 of 8 (no rate); left out of the rate: "
                      "0 unsure  -- INCOMPLETE: the arm ABORTED; no pass rate until re-run",
                      self.summary(aborted=True))

    def test_the_score_line_names_the_questions_it_does_not_score(self):
        body = self.summary(attempted=19, decided=19, passed=18, not_scored={"q7": "provisional"})
        self.assertIn("  score         18 of 19 right; the rate is 18 of 19 (95%); left out of the rate: 0 unsure; "
                      "1 of 20 not scored: its golden is not verified (q7)\n", body)
        self.assertIn("18 of 19 pass, so this set is too easy", body)
        # A held-out question is counted, never named; one answered anyway is not counted twice.
        body = self.summary(attempted=10, unscorable=2, not_scored={"h1": "invalid", "q2": "missing"}, held=["h1"])
        self.assertIn("2 of 10 not scored: it has no golden (q2); a person found the golden or the question wrong "
                      "(1 held out)\n", body)
        self.assertNotIn("h1", body)
        self.assertNotIn("too easy", body)

    def test_a_question_marked_wrong_is_named_before_the_run_and_not_to_be_reworded(self):
        g = rb.golden_rules
        cases = [{"qid": "q1", "golden": {"status": "verified", "value": 1}}, {"qid": "q2"},
                 {"qid": "q3", "golden": {"status": "invalid"}}, {"qid": "h4", "golden": {"status": "ambiguous"}}]
        said = g.question_at_fault_words(cases, ["h4"])
        self.assertIn("2 questions already marked in the set as wrong or unclear, so not scored: a person found the "
                      "golden or the question wrong (q3); it reads two ways and nobody has settled which "
                      "(1 held out). Do not reword them", said)
        self.assertEqual(g.question_at_fault_words(cases[:2]), "")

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
        # `--refresh` rewrites a drifted VALUE and verifies nothing, so
        # naming it here was an instruction that could not work.
        msg = self.refuse({"status": "provisional", "value": 1})
        self.assertIn("does not verify a golden", msg)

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

    def test_the_count_without_routes_reaches_the_claim(self):
        self.assertIn(
            "2 question(s) with no route on this model version",
            rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)", ["q1", "q2"]))

    def test_a_clean_lint_says_zero_rather_than_nothing(self):
        # Silence would read the same as the bug: the point is that the field
        # now says which check produced the zero.
        self.assertIn(
            "0 question(s) with no route on this model version",
            rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)", []))

    def test_the_rubric_audit_is_named_as_not_run(self):
        # Nothing in-arm stands in for the rubric-claim audit. A zero must not stand for it.
        got = rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)", [])
        self.assertIn("rubric-claim audit not run", got)

    def test_an_unknown_model_version_says_the_routes_were_not_checked(self):
        got = rb.golden_check_note("49 ok, 0 drifted, 0 other finding(s)", None)
        self.assertIn("routes not checked", got)
        self.assertNotIn("with no route on this model version", got)

    def test_a_check_that_already_says_it_did_not_run_is_left_alone(self):
        for gc in ("skipped", "skipped by --skip-golden-check",
                   "not run (rebuild)"):
            with self.subTest(gc):
                self.assertEqual(rb.golden_check_note(gc, ["x"]), gc)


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
            events_n=10, attempted=69, decided=49, passed=36, human=3,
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

    def test_a_held_out_question_is_counted_in_the_report_and_never_named(self):
        both = ["q-dev", "q-held"]
        said = "\n".join(self.lines(
            unparseable=both, unjudged=both, truncated=both, contaminated=both, failed=both, recovered=both,
            doubted=[(q, "suspect", "judge") for q in both], vetoed=[(q, ["x"]) for q in both], held={"q-held"}))
        self.assertNotIn("q-held", said)
        self.assertEqual(said.count("q-dev, 1 held out"), 6)
        self.assertEqual(said.count("    1 held out"), 2)

    def test_by_tag_counts_decided_verdicts_under_every_tag(self):
        cases = [{"qid": "a", "tags": ["join"]}, {"qid": "b", "tags": ["join", "rank"]},
                 {"qid": "c", "tags": ["rank"]}, {"qid": "d", "tags": ["join"]}]
        scored = {"a": {"verdict": "match"}, "b": {"verdict": "no_match"},
                  "c": {"verdict": "match"}, "d": {"verdict": "needs_human"}}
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

    def test_failed_coverage_calls_are_said_apart_from_gaps(self):
        text = "\n".join(self.lines(coverage_report={
            "path": "cov.json", "agentModel": "m", "decided": 3, "cases": 4, "errors": 1,
            "firstError": "unknown option --restricted"}))
        self.assertIn("1 of the coverage calls failed", text)
        self.assertIn("unknown option --restricted", text)
        text = "\n".join(self.lines(coverage_failed="check_coverage.py exited 1; its first error: rate limit"))
        self.assertIn("coverage      FAILED", text)
        self.assertIn("rate limit", text)
        self.assertNotIn("not measured here", text)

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
        # No coverage report: the 6 are the author's label, and the line says so.
        self.assertIn("covered?      41 yes, 6 no (the set's own `coverage` label says a gap; not measured), "
                      "2 unmeasured", text)
        report = {"path": "c.json", "agentModel": "m", "decided": 49, "cases": 49}
        self.assertIn("6 no (model gap)", "\n".join(self.lines(coverage_report=report, cascade=self.rows(
            [("absent", None, True, 6)]))))
        # 43 rows carried a recall (49 less the 6 coverage gaps), 5 fell short.
        # The step counts what recall MEASURED, not what the funnel let through.
        self.assertIn("retrieved?    38 yes, 5 no (the entity exists and did "
                      "not come back", text)
        self.assertNotIn("(documentation", text)
        self.assertIn("correct?      30 yes, 6 no (delivered, wrong", text)
        self.assertIn("diagnose decides", text)
        self.assertLess(self.index_of(lines, "cascade"),
                        self.index_of(lines, "  retrieval "))


    def test_unmeasured_coverage_does_not_zero_the_retrieval_step(self):
        """check_coverage is a separate spend, so most runs have none.

        `cascade()` is an elif chain: a row whose coverage was never measured
        stops at the first step and never reaches the recall check, so
        `not retrieved` is structurally 0. A display that subtracted it from a
        denominator therefore reported EVERY retrieval as a success -- 12
        cases, three at recall 0.5, printing "retrieved? 12 yes, 0 no". The
        step reads a tally kept outside the chain.
        """
        text = "\n".join(self.lines(cascade=self.rows([
            ("unknown", 1.0, False, 10),
            ("unknown", 0.5, False, 1),
            ("unknown", None, False, 1),
        ])))
        self.assertIn("covered?      0 yes, 0 no (the set's own `coverage` label says a gap; not measured), 12 unmeasured", text)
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

    def test_a_run_r_conducts_ends_without_the_commands_its_conductor_does_not_run(self):
        """Paid run 8, items 11 and 15. Each R measure ended with the diagnose and package commands and the
        run folder's path, which the workflow tells the conductor not to run or open. A rerun inside R
        decide said "Route via the golden side door" of a golden R decide then counted by its results."""
        doubted = [("q7", "suspect", "judge")]
        alone = "\n".join(self.lines(doubted=doubted))
        self.assertIn("DEEP DIVE", alone)
        self.assertIn("Route via the golden side door", alone)
        text = "\n".join(self.lines(doubted=doubted, conducted=True))
        for gone in ("DEEP DIVE", "eval.py diagnose", "eval.py package", "events.jsonl", "golden side door"):
            self.assertNotIn(gone, text)
        self.assertIn("! 1 golden(s) not believed", text)
        self.assertIn("do nothing about these from this line", text)
        self.assertIn("R check and R decide say", text)
        # The score and the cost are still there.
        self.assertIn("RESULTS", text)
        self.assertIn("cost ", text)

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

class JudgeModelFiles(unittest.TestCase):
    def test_the_judge_reads_every_file_and_a_re_judge_reads_the_same_ones(self):
        files = {"index.malloy": 'import "orders.malloy"', "orders.malloy": "source: orders is t"}
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d)
            a = argparse.Namespace(publisher="http://x", environment="e", package="p", model_path="index.malloy")
            with mock.patch("publisher_rest.served_model_files", return_value=(files, None)):
                got = rb.judge_model_files(a, files["index.malloy"], True, out)
            self.assertIn("source: orders", rb.case_model_src(a, {"qid": "q"}, {}, *got))
            with mock.patch("publisher_rest.served_model_files", side_effect=AssertionError("asked again")):
                self.assertEqual(rb.judge_model_files(a, "x", False, out), (files, None))
                # A server on another model, and no kept copy: the pinned file, and the judge is told.
                self.assertEqual(rb.judge_model_files(a, "x", False, None),
                                 ({"index.malloy": "x"}, "only index.malloy was read"))


class ModelsReported(unittest.TestCase):
    def test_the_transcripts_say_what_answered(self):
        with tempfile.TemporaryDirectory() as d:
            art = pathlib.Path(d)
            for q, m in (("a", "claude-opus-5-6"), ("b", "claude-opus-5-6"), ("c", None)):
                (art / q).mkdir()
                (art / q / "answerer.jsonl").write_text(json.dumps(
                    {"type": "system", "subtype": "init", **({"model": m} if m else {})}) + "\n")
            self.assertEqual(rb.models_reported(art, ["a", "b", "c", "gone"]), ["claude-opus-5-6"])


class CoverageByDefault(unittest.TestCase):
    """Coverage is measured unless asked not to.

    It answers the first of the four questions a run reports -- can the model
    express an answer at all -- and it is the one that says whether a failure
    was ever winnable. Left to a follow-up command it went unrun, and the
    covered? step came back blank on every real run.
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
        """Losing one step must not cost the answerers."""
        a = self.ns()
        with mock.patch.object(rb, "subprocess") as sp:
            sp.run.return_value = argparse.Namespace(returncode=1)
            self.assertIsNone(rb.measure_coverage(a))

    def test_a_failure_keeps_the_first_error(self):
        with tempfile.TemporaryDirectory() as d:
            a = self.ns(out=pathlib.Path(d))
            (a.out / "coverage.json").write_text(json.dumps({"firstError": "rate limit"}))
            with mock.patch.object(rb.subprocess, "run", return_value=argparse.Namespace(returncode=1)):
                self.assertIsNone(rb.measure_coverage(a))
        self.assertEqual(a.coverage_failed, "check_coverage.py exited 1; its first error: rate limit")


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

    def main(self, *flags, said=None):
        # A port nothing listens on: a rebuild asks the server what it serves, and
        # the set's default port (config.py, 4811) may be a person's own server.
        with contextlib.redirect_stdout(said or io.StringIO()):
            return rb.main(["--set", str(self.set), "--out", str(self.out), "--no-coverage",
                            "--environment", "e", "--package", "p", "--publisher", CLOSED,
                            "--mcp-url", f"{CLOSED}/mcp", *flags])

    def test_a_run_names_no_held_out_question_in_what_it_prints(self):
        cs = [json.loads(l) for l in (self.set / "cases.jsonl").read_text().splitlines()]
        for c in cs:
            c.update(split="dev" if c["qid"] == "a" else "holdout")
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cs))
        out = io.StringIO()
        with contextlib.redirect_stderr(out):
            self.main("--rebuild", said=out)
        self.assertRegex(out.getvalue(), r"\] a match")
        self.assertIn("1 held out", out.getvalue())   # c, cut off
        self.assertNotRegex(out.getvalue(), r"(?m)(^|\s)[bc]\b(?!:|/)")

    def state(self):
        ev = [json.loads(l) for l in (self.out / "events.jsonl").read_text().splitlines()]
        r = json.loads((self.out / "run.json").read_text())
        return (sorted({(e["kind"], e.get("qid")) for e in ev}),
                {k: r.get(k) for k in ("status", "truncated", "answererCostUsd")})

    WHOLE = ([("attempt", "a"), ("attempt", "b"), ("attempt", "c"), ("candidate", "b"),
              ("score", "a"), ("score", "b"), ("score", "c")],
             {"status": "incomplete", "truncated": ["c"], "answererCostUsd": 0.7})

    def test_a_rebuild_still_names_the_question_the_run_left_out(self):
        with (self.set / "cases.jsonl").open("a") as f:
            f.write(json.dumps({"qid": "d", "question": "d?", "split": "dev",
                                "golden": {"kind": "scalar", "value": {"n": 1}, "status": "provisional"}}) + "\n")
        run = json.loads((self.out / "run.json").read_text())
        (self.out / "run.json").write_text(json.dumps({**run, "skippedUnscorable": {"d": "golden_provisional"}}))
        said = io.StringIO()
        with contextlib.redirect_stdout(said):
            rb.main(["--set", str(self.set), "--out", str(self.out), "--no-coverage", "--environment", "e",
                     "--package", "p", "--publisher", CLOSED, "--mcp-url", f"{CLOSED}/mcp", "--rebuild"])
        self.assertIn("1 of 4 not scored: its golden is not verified (d)", said.getvalue())
        self.assertEqual(json.loads((self.out / "run.json").read_text())["skippedUnscorable"],
                         {"d": "golden_provisional"})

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


class ARebuildAfterACrashKeepsTheJudgesCost(unittest.TestCase):
    """Paid run 6, item 1: a run crashed after every answer and verdict was paid for, before it wrote its
    ledger. The rebuild from the saved transcripts and replies recorded `judgeCostUsd: 0`. What judging
    each answer cost is now kept beside the judge's saved replies as each vote is paid for, and a rebuild
    reads it from there. Driven through main() over a hand-written run, so no model is called."""

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"question {q}?", "split": "dev",
             "golden": {"kind": "rubric", "rubric": "anything", "status": "verified"}}) + "\n" for q in "ab"))
        self.out = self.root / "run"
        for q, cost in (("a", 0.1), ("b", 0.2)):
            d = self.out / "artifacts" / q
            d.mkdir(parents=True)
            (d / "answerer.jsonl").write_text(
                json.dumps({"type": "system", "subtype": "init", "tools": [], "mcp_servers": []}) + "\n"
                + json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "5."}]}})
                + "\n" + json.dumps({"type": "result", "subtype": "success", "result": "x", "num_turns": 3,
                                      "total_cost_usd": cost}) + "\n")
            (d / "answer.md").write_text("x")
            (d / "judge.md").write_text('{"verdict": "match", "reason": "ok", "confidence": 9}')

    def test_each_vote_keeps_what_it_cost_beside_its_reply(self):
        d = self.out / "artifacts" / "a"
        sa.keep_judge_cost(d, 0.04)
        sa.keep_judge_cost(d, 0.05)  # a second vote
        sa.keep_judge_cost(d, None)
        self.assertEqual(sa.saved_judge_cost(d), 0.09)
        self.assertIsNone(sa.saved_judge_cost(self.out / "artifacts" / "b"))

    def test_the_rebuilt_run_records_the_cost_the_judging_was_paid(self):
        # The crashed run left the replies and what each cost, and no events.jsonl.
        sa.keep_judge_cost(self.out / "artifacts" / "a", 0.04)
        sa.keep_judge_cost(self.out / "artifacts" / "b", 0.07)
        with contextlib.redirect_stdout(io.StringIO()):
            rb.main(["--set", str(self.set), "--out", str(self.out), "--no-coverage", "--environment", "e",
                     "--package", "p", "--publisher", CLOSED, "--mcp-url", f"{CLOSED}/mcp", "--rebuild"])
        run = json.loads((self.out / "run.json").read_text())
        self.assertEqual((run["status"], run["judgeCostUsd"]), ("complete", 0.11))
        scores = {e["qid"]: e.get("judge_cost_usd")
                  for e in map(json.loads, (self.out / "events.jsonl").read_text().splitlines())
                  if e["kind"] == "score"}
        self.assertEqual(scores, {"a": 0.04, "b": 0.07})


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


class ATaggedVerdictIsWritten(unittest.TestCase):
    """The judge says how a wrong answer was wrong (`wrong_tag`) and whether an
    unclear question was handled as the set asks (`policy`). Both ride on the
    score event the run writes; the ledger refused them as unknown fields, so
    a run with one tagged answer raised after every answer and verdict was
    paid for."""

    def event(self, reply: str) -> dict:
        v = sa.tally_votes([sa.parse_verdict(reply)])
        sc = {k: x for k, x in v.items() if k not in sa.VOTE_ONLY_KEYS}
        return rb.ledger.event("score", qid="q", sample=None, phase="baseline", **sc)

    def test_a_wrong_answers_tag_reaches_the_score_event(self):
        e = self.event('{"why": "x", "verdict": "no_match", "wrong_tag": "another_population", '
                       '"policy": null, "confidence": 9}')
        self.assertEqual((e["verdict"], e["wrong_tag"]), ("no_match", "another_population"))

    def test_a_policy_reply_reaches_the_score_event(self):
        e = self.event('{"why": "x", "verdict": "match", "wrong_tag": null, "policy": "followed", '
                       '"confidence": 9}')
        self.assertEqual(e["policy"], "followed")


class RoutesLint(unittest.TestCase):
    """Before a dollar is spent, the run says which questions have no route on
    the served model version. What an answer needs is its routes for that
    version (golden_routes.py), so a question without one has its route left
    unchecked and its search not scored; a list of ids written once on the
    case (`expectedEntities`) is no longer read."""

    MODEL = "a" * 64
    CASES = [{"qid": "q1", "golden": {"value": 1}, "expectedEntities": {"required": ["measure:x:gone"]}},
             {"qid": "q2", "golden": {"value": 2}}, {"qid": "q3", "golden": {"value": 3}},
             {"qid": "q4"}]

    def lint(self, lines, sha=MODEL):
        with tempfile.TemporaryDirectory() as d:
            (pathlib.Path(d) / "routes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
            return rb.routes_lint(self.CASES, pathlib.Path(d), sha)

    def route(self, qid, state="reproduces", missing=(), model=MODEL):
        return {"qid": qid, "model": model, "missing": list(missing),
                "routes": [] if missing else [{"needs": ["measure:order_items:total_sales"], "state": state}]}

    def test_a_route_that_reproduces_and_a_missing_definition_are_both_fine(self):
        without, lines = self.lint([self.route("q1"), self.route("q2"),
                                    self.route("q3", missing=[{"term": "summer", "why": "no field"}])])
        self.assertEqual((without, lines), ([], []))

    def test_a_question_with_no_route_on_this_version_is_named_with_the_fix(self):
        # q2's only route is for another model version; q3's no longer gives the value.
        without, lines = self.lint([self.route("q1"), self.route("q2", model="b" * 64),
                                    self.route("q3", state="differs")])
        self.assertEqual(without, ["q2", "q3"])
        self.assertIn("2 of 3 question(s) have no route that reproduces their golden", lines[0])
        self.assertIn("q2, q3", lines[0])
        self.assertIn(rb.score_rules.NO_ROUTES, lines[1])

    def test_a_question_with_no_golden_is_not_counted(self):
        without, _ = self.lint([])
        self.assertEqual(without, ["q1", "q2", "q3"])

    def test_an_unknown_model_version_is_none_not_empty(self):
        self.assertEqual(self.lint([self.route("q1")], sha=None), (None, []))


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


class TheIndexARunAnswersOn(unittest.TestCase):
    """A run keeps the state of the search index it answered on, and answers nothing on one that is not whole
    (paid run 10: runs met an index with most questions missing, or with no vectors)."""

    def setUp(self):
        from boxes import pin_rules, pin_rules_test
        self.rules, self.built = pin_rules, pin_rules_test.built
        self.where = ("http://p", "e", "pkg")

    def read(self, index, **more):
        a = argparse.Namespace(target="local", search_index_file=None, **more)
        with mock.patch.object(self.rules, "index_state", return_value=index):
            return rb.index_for_run(a, "http://p", self.where)

    def test_a_run_started_alone_reads_the_index_and_keeps_it(self):
        raw = self.built()
        self.assertEqual(self.read(raw), self.rules.index_record(raw))
        self.assertIsNone(self.read(None))
        # A hosted target has no such route to read.
        a = argparse.Namespace(target="platform", search_index_file=None)
        self.assertIsNone(rb.index_for_run(a, "http://p", self.where))

    def test_an_index_that_is_not_whole_answers_nothing(self):
        with self.assertRaises(SystemExit) as e:
            self.read(self.built(questions={"written": 9, "reused": 0, "missing": 59}))
        self.assertIn("pkg's search index is not whole: 59 of its 68 fields have no question written. Nothing was "
                      "answered.", str(e.exception))

    def test_the_caller_s_reading_is_kept_as_given(self):
        # R read and judged the index before it started the run: the run keeps that state and reads nothing.
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        kept = {**self.rules.index_record(self.built()), "as_is": "questions are off"}
        (d / "search_index.json").write_text(json.dumps(kept))
        a = argparse.Namespace(target="local", search_index_file=d / "search_index.json")
        with mock.patch.object(self.rules, "index_state", side_effect=AssertionError("not read again")):
            self.assertEqual(rb.index_for_run(a, "http://p", self.where), kept)


    def test_a_named_file_that_cannot_be_read_stops_the_run(self):
        """A caller that names the file means the run to keep that reading. A path that holds no such file
        read as "no index" before: the run then answered with no index kept and none checked."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        (d / "not_json.json").write_text("the search index is ready")
        (d / "a_list.json").write_text("[1]")
        for name, said in (("serach_index.json", "No such file"), ("not_json.json", "Expecting value"),
                           ("a_list.json", "not a JSON object")):
            a = argparse.Namespace(target="local", search_index_file=d / name)
            with mock.patch.object(self.rules, "index_state", side_effect=AssertionError("not read in its place")), \
                    self.assertRaises(SystemExit) as e:
                rb.index_for_run(a, "http://p", self.where)
            self.assertIn(f"Invalid --search-index-file {d / name}: expected the search index's state as R "
                          f"wrote it (search_index.json), got ", str(e.exception))
            self.assertIn(said, str(e.exception))
            self.assertIn("Fix: name the file R wrote, or drop the flag and the run reads the index itself.",
                          str(e.exception))

    def test_a_re_score_keeps_the_index_its_answers_ran_on(self):
        """`--rebuild`, `--rejudge` and `--from` answer nothing, so the gate that reads the index does not run,
        and run.json is written again whole. The index pin was dropped from it. It is the answers' pin, as the
        package version is: carried from the run the answers came from, never read from today's server."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        then, today = self.rules.index_record(self.built()), self.rules.index_record(self.built(ms=99))
        for name, pins in (("ran", {"searchIndex": then}), ("older", {})):
            (d / name).mkdir()
            (d / name / "run.json").write_text(json.dumps(pins))
        ns = argparse.Namespace
        self.assertEqual(rb.index_pin(ns(out=d / "ran", from_run=None, search_index=None), True), then)
        self.assertEqual(rb.index_pin(ns(out=d / "new", from_run=d / "ran", search_index=None), True), then)
        # A run from before the pin has none, and today's index is not put in its place.
        self.assertIsNone(rb.index_pin(ns(out=d / "older", from_run=None, search_index=today), True))
        # A run that answers keeps the index it read at its gate.
        self.assertEqual(rb.index_pin(ns(out=d / "ran", from_run=None, search_index=today), False), today)
        self.assertIsNone(rb.index_pin(ns(out=d / "new", from_run=None), False))
        # The one writer of run.json takes the pin from there.
        src = pathlib.Path(rb.__file__).read_text()
        self.assertIn('{"searchIndex": index_pin(a, answers_exist)}', src)


class TheRunSaysWhyItStopped(unittest.TestCase):
    """Paid run 10: the CLI refused every answer (the account's spend limit) and the run's log said only "4
    answers in a row failed". The line that stops the run says what the failed answers themselves said."""

    def test_four_failures_in_a_row_say_what_the_answers_said(self):
        said = "Claude usage limit reached. Your limit will reset at 9pm."

        def answer(case, a, art):
            return {"qid": case["qid"], "submitted": False, "final_query": None, "answer_text": said, "calls": [],
                    "error": "error_during_execution", "cost_usd": 0.0}
        a = argparse.Namespace(parallel=1, max_cost_usd=None)
        out = io.StringIO()
        with mock.patch.object(ma, "run_answerer", side_effect=answer), contextlib.redirect_stdout(out):
            attempts, aborted, why = ma.answer_all([{"qid": f"q{i}"} for i in range(6)], a, pathlib.Path("."))
        self.assertEqual((aborted, why), (True, "four_strikes"))
        self.assertIn("4 answers in a row failed", out.getvalue())
        self.assertIn(f"What they said: error_during_execution: {said}", out.getvalue())
        # An answer with no text of its own says its error alone, once.
        self.assertEqual(ma.failures_said([{"error": "error_max_turns"}, {"error": "error_max_turns", "answer_text": ""}]),
                         "error_max_turns")


class TheServedModelMoves(unittest.TestCase):
    """A run whose model changes under it has no one model to report. It answered and judged every question
    all the same, and was refused at its end with all of it paid for."""

    def args(self, **kw):
        return argparse.Namespace(**{"parallel": 1, "max_cost_usd": None, "rebuild": False, "target": "local",
                                     "publisher": "http://p", "environment": "e", "package": "p", "conducted": True,
                                     "served_at_start": {"sourceContentSha": "c1", "servedRevision": "r1"}, **kw})

    def served(self, *loads):
        loads = [dict(zip(("sourceContentSha", "servedRevision"), x)) if x else {} for x in loads]
        return mock.patch.object(ma, "package_identity",
                                 side_effect=lambda *a: loads.pop(0) if len(loads) > 1 else loads[0])

    def test_no_answer_starts_after_it_and_the_ones_paid_for_are_kept(self):
        spawned, out = [], io.StringIO()
        art = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, art, True)

        def capture(case, a, d):
            spawned.append(case["qid"])
            return [], 1.0
        with self.served(("c1", "r1"), ("c1", "r1"), ("c2", "r2")), mock.patch.object(ma, "capture_answerer", capture), \
                mock.patch.object(ma, "derive_attempt", lambda e, c, *a: {"qid": c["qid"], "submitted": True, "cost_usd": 0.2}), \
                contextlib.redirect_stdout(out):
            attempts, aborted, why = ma.answer_all([{"qid": f"q{i}"} for i in range(5)], self.args(), art)
        self.assertEqual((spawned, sorted(attempts)), (["q0", "q1"], ["q0", "q1"]))
        self.assertEqual((aborted, why), (True, "model_moved"))
        self.assertIn("the server loaded p again", out.getvalue())
        self.assertEqual(sorted(d.name for d in art.iterdir()), ["q0", "q1"], "no folder for one never started")

    def test_no_verdict_is_asked_for_after_it(self):
        asked, out = [], io.StringIO()

        def judge(c):
            asked.append(c["qid"])
            return {"verdict": "match"}
        cases = [{"qid": f"q{i}", "split": "dev"} for i in range(4)]
        with self.served(("c1", "r1"), ("c1", "r2")), contextlib.redirect_stdout(out):
            verdicts, moved = rb.judge_all(cases, judge, self.args())
        self.assertEqual((asked, sorted(verdicts)), (["q0"], ["q0"]))
        self.assertIn("the server loaded p again", moved)
        with self.served(("c2", "r2")), contextlib.redirect_stdout(out):
            verdicts, moved = rb.judge_all(cases, judge, self.args(rebuild=True))
        self.assertEqual((len(verdicts), moved), (4, None), "a rebuild reads saved verdicts")

    def test_what_counts_as_moved(self):
        for now, kw, moved in ((("c1", "r1"), {}, False), (("c1", "r2"), {}, True),
                               (("c1", "r2"), {"conducted": False}, False), (("c2", "r2"), {"conducted": False}, True),
                               (None, {}, False), (("c2", "r2"), {"target": "platform"}, False),
                               (("c2", "r2"), {"served_at_start": {}}, False)):
            with self.subTest(now=now, **kw), self.served(now):
                self.assertEqual(bool(ma.served_moved(self.args(**kw))), moved)


class Recovery(unittest.TestCase):
    """`--recover`: a voided case is answered once more, and what that makes the run."""

    def setUp(self):
        self.out = pathlib.Path(tempfile.mkdtemp())
        self.art = self.out / "artifacts"
        self.a = argparse.Namespace(out=self.out, max_turns=30, parallel=2,
                                    rebuild=True, rejudge=False, recover=True)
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

    def test_an_answer_whose_search_was_served_unpicked_is_answered_once_more_and_is_not_void(self):
        # The paid proof run: 3 of 88 answers of a run had their fields served unpicked, and nothing answered
        # them again. The pass that answers a void answer once more takes them too: one answer each, in the
        # run, before anything is compared. They are not void: an answer served unpicked a second time is
        # judged, marked by Score, and its question is set aside by Compare.
        call = lambda picked: {"tool": "get_context", "picked": picked}  # noqa: E731
        self.attempts["dirty"] = {"qid": "dirty", "cost_usd": 0.1}  # two of four to answer again, not most of them
        self.attempts["ok2"] = {"qid": "ok2", "cost_usd": 0.1, "calls": [call("model"), call("degraded")]}
        self.assertEqual((ma.voided_reason(self.attempts["ok2"]), ma.recovery_reason(self.attempts["ok2"])),
                         (None, "unpicked"))
        self.assertEqual(ma.recovery_reason(self.attempts["cut"]), "truncated")
        self.assertIsNone(ma.recovery_reason(self.attempts["ok"]))
        done, seen = self.recover(result={"ok2": {"qid": "ok2", "cost_usd": 0.2, "calls": [call("model")]}})
        self.assertIn("ok2", done)
        self.assertEqual(seen["ok2"], (30, False))  # the same settings: only the truncated one gets more turns
        self.assertEqual(json.loads((self.out / "voided" / "ok2" / "recovered.json").read_text())["reason"], "unpicked")
        self.assertEqual(self.attempts["ok2"]["recovered_from"]["reason"], "unpicked")
        # Once per question, ever: unpicked again, it stays as it is, judged.
        self.attempts["ok2"]["calls"] = [call("degraded")]
        again, _ = self.recover()
        self.assertNotIn("ok2", again)

    def test_an_unfinished_answer_is_answered_once_more_even_without_recover(self):
        # The trial: an agent said it would write the answer now and stopped. Both tries are kept.
        self.a.recover = False
        self.attempts["ok2"]["unfinished"] = True
        done, seen = self.recover(result={"ok2": {"qid": "ok2", "cost_usd": 0.2, "unfinished": True}})
        self.assertEqual((done, sorted(seen)), (["ok2"], ["ok2"]))      # the voided ones wait for --recover
        self.assertEqual(ma.recovery_marker(self.out, "ok2")["reason"], "unfinished")
        self.assertTrue((self.out / "voided" / "ok2" / "answerer.jsonl").exists())
        self.assertIsNone(ma.voided_reason(self.attempts["ok2"]))       # never void: it stays in the score
        self.assertEqual(self.recover()[0], [])                         # once, ever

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


if __name__ == "__main__":
    unittest.main()
