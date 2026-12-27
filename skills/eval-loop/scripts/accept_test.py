#!/usr/bin/env python3
"""Tests for accept.py: each rule it checks, failing for the reason it names."""
import argparse
import contextlib
import io
import json
import pathlib
import re
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import accept  # noqa: E402
import config  # noqa: E402
from boxes import compare_rules  # noqa: E402
from boxes import answer_fixtures as F  # noqa: E402

DOUBT = "suspect"  # a judge_doubt that doubts the golden (score_answer.DOUBTED)


def case(c: dict) -> dict:
    """A case as a set holds it: a question and a verified golden, so the
    judge's saved reply decides its verdict."""
    return {"question": f"question {c['qid']}?",
            "golden": {"kind": "rubric", "rubric": "anything", "status": "verified"}, **c}


def run(d: pathlib.Path, verdicts: dict, shas: dict | None = None, **pins) -> pathlib.Path:
    """A finished run as run_baseline.py leaves it: run.json, the events, and
    per case the answerer's transcript and the judge's saved reply, which
    Score reads. `None` is an answer the judge left no verdict on. A
    `doubtedGoldens` pin is the judge doubting those goldens in its reply."""
    d.mkdir(parents=True)
    (d / "run.json").write_text(json.dumps({"status": "complete", "judgeModel": "sonnet",
                                            "modelGitSha": d.name, "modelSha": "m", **pins}))
    doubted = {x.get("qid") for x in pins.get("doubtedGoldens") or []}
    ev = []
    for q, v in verdicts.items():
        ev += [{"kind": "attempt", "qid": q, "question_sha": (shas or {}).get(q, "s")},
               {"kind": "score", "qid": q, "verdict": v}]
        a = d / "artifacts" / q
        a.mkdir(parents=True)
        (a / "answerer.jsonl").write_text(F.transcript(f"It is 5 for {q}."))
        if v is not None:
            (a / "judge.md").write_text(F.reply(v, DOUBT if q in doubted else None))
    (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
    return d


class Rules(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev"}, {"qid": "keep", "split": "dev"},
            {"qid": "held", "split": "holdout"})))
        (self.set / "eval.toml").write_text(f'[paths]\nworkdir = "{self.root / "w"}"\n')
        self.cfg = config.load(self.set)
        self.runs = self.root / "w" / "runs"
        self.base = run(self.runs / "base", {"fix": "no_match", "keep": "match", "held": "match"})

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def check(self, *cands, **kw):
        return accept.check(self.cfg, kw.get("bases") or self.base, list(cands), kw.get("targets"), None,
                            final=kw.get("final", False))

    def more_bases(self, n=2, **verdicts):
        """`n` more runs of the baseline model, `fix` failing in each."""
        v = {"fix": "no_match", "keep": "match", "held": "match", **verdicts}
        return [self.base] + [d if d.exists() else run(d, v)
                              for d in (self.runs / f"base{i}" for i in range(2, n + 2))]

    GOOD = {"fix": "match", "keep": "match", "held": "match"}

    def cands(self, n=3, **verdicts):
        return [run(self.runs / f"c{i}", {**self.GOOD, **verdicts}) for i in range(1, n + 1)]

    def test_a_fix_with_enough_evidence_is_kept(self):
        # A single target needs 5 tries a side: 0 of 5 passed before, 5 of 5 with it.
        r = self.check(*self.cands(5), bases=self.more_bases(4))
        self.assertEqual(r["result"], "kept", r["rules"])
        self.assertEqual((r["result"], r["targets"], r["targetsFixed"]), ("kept", ["fix"], ["fix"]))
        self.assertEqual(r["evidence"], {"baselineFailures": 5, "baselineAttempts": 5, "candidateFailures": 0,
                                         "candidateAttempts": 5, "rise": 1.0})

    def test_too_few_tries_asks_for_more_runs_on_the_side_short_of_them(self):
        # 1 base try and 2 candidate tries of the only target: 5 a side are needed.
        r = self.check(*self.cands(2))
        self.assertIsNone(r["rules"]["targets tried"]["ok"])
        self.assertEqual((r["reason"], r["rerun"]), ("more_runs", {"baseline": ["fix"], "candidate": ["fix"]}))
        self.assertIn("needs 5 tries on each side", r["rules"]["targets tried"]["detail"])
        # Two targets need 3 a side.
        cs = [run(self.runs / f"k{i}", self.GOOD) for i in range(3)]
        r = self.check(*cs, bases=self.more_bases(2), targets=["fix", "keep"])
        self.assertEqual(r["rerun"], {"baseline": [], "candidate": []})

    def test_after_the_last_rerun_too_few_tries_is_inconclusive(self):
        r = self.check(*self.cands(2), final=True)
        self.assertEqual((r["result"], r["rerun"]["baseline"]), ("undecided", []))
        self.assertNotIn("accepted", r)

    def test_a_target_voided_on_every_candidate_try_stops_asking_for_runs(self):
        # The owner's ruling Q4: an aimed-at question with no verdict on any of
        # its tries with the edit (out of turns every time) leaves the edit
        # undecided, and the loop stops asking for runs: more of the same
        # measures nothing. Two void tries are still too few to say so.
        bases = self.more_bases(4)
        r = self.check(*[run(self.runs / f"v{i}", {**self.GOOD, "fix": None}) for i in range(2)],
                       bases=bases, targets=["fix"])
        self.assertEqual((r["reason"], r["rerun"]["candidate"]), ("more_runs", ["fix"]))
        cs = [run(self.runs / f"w{i}", {**self.GOOD, "fix": None}) for i in range(5)]
        for final in (False, True):
            r = self.check(*cs, bases=bases, targets=["fix"], final=final)
            self.assertEqual((r["result"], r["reason"], r["rerun"]), (
                "undecided", "aimed_unmeasured", {"baseline": [], "candidate": []}))
            self.assertIn("an aimed-at question could not be measured: fix (no verdict on any of its 5 tries "
                          "with the edit)", r["rules"]["targets tried"]["detail"])

    def test_a_target_that_passes_some_tries_is_kept_but_still_open(self):
        cs = self.cands(4) + [run(self.runs / "c5", {**self.GOOD, "fix": "no_match"})]
        r = self.check(*cs, bases=self.more_bases(4))
        self.assertEqual((r["result"], r["targetsFixed"], r["openTargets"]), ("kept", [], ["fix"]))
        self.assertIn("still open (kept, not solved): fix (4 of 5)", r["rules"]["targets tried"]["detail"])

    def test_a_pass_rate_that_does_not_rise_is_rejected(self):
        bases = self.more_bases(4)
        for d in bases[:2]:
            run(d.with_name(d.name + "p"), {**self.GOOD})
        bases = bases[2:] + [d.with_name(d.name + "p") for d in bases[:2]]   # 2 of 5 passed before
        cs = self.cands(2) + [run(self.runs / f"x{i}", {**self.GOOD, "fix": "no_match"}) for i in range(3)]
        r = self.check(*cs, bases=bases)
        # The score is the decision: `fix` passed 2 of 5 tries on each side.
        self.assertEqual(r["result"], "dropped")
        self.assertFalse(r["rules"]["score rises"]["ok"])
        self.assertIn("targets passed 2 of 5 before and 2 of 5 with it", r["rules"]["targets tried"]["detail"])

    def test_an_unsure_target_is_not_a_pass(self):
        r = self.check(*self.cands(4), run(self.runs / "c5", {**self.GOOD, "fix": "needs_human"}),
                       bases=self.more_bases(4))
        self.assertEqual((r["targetsFixed"], r["openTargets"]), ([], ["fix"]))

    def test_one_run_is_not_twice(self):
        r = self.check(run(self.runs / "a", {"fix": "match", "keep": "match", "held": "match"}))
        self.assertFalse(r["rules"]["twice"]["ok"])

    def test_the_result_names_each_question_with_its_role_and_tallies(self):
        r = self.check(*self.cands(2, keep="no_match"), bases=self.more_bases())
        qs = {q["qid"]: q for q in r["questions"]}
        self.assertEqual(qs["fix"], {"qid": "fix", "split": "dev", "role": "target", "moved": "gained", "baseFailures": 3,
                                     "baseAttempts": 3, "candidateFailures": 0, "candidateAttempts": 2,
                                     "baseFails": 3, "candidateFails": 0})
        self.assertEqual((qs["keep"]["role"], qs["keep"]["candidateFailures"]), ("regression", 2))
        self.assertEqual(qs["held"]["role"], "other")

    def test_a_regression_needs_two_failures(self):
        bad = {"fix": "match", "keep": "no_match", "held": "match"}
        cands = [run(self.runs / "a", bad), run(self.runs / "b", bad)]
        # Two candidate failures against one base try: keep is lost only if
        # the base passes it every try, so the base is rerun first. If the
        # base fails it, it was unstable before the edit and is set aside, so
        # the edit has not already lost.
        r = self.check(*cands)
        self.assertIn("keep", r["rerun"]["baseline"])
        self.assertEqual((r["result"], r["reason"]), ("undecided", "more_runs"))
        r = self.check(*cands, bases=self.more_bases(2))
        self.assertIn("keep (2 of 2 candidate attempts failed)", r["rules"]["regressions"]["detail"])
        # A regression no longer rejects by itself: it is a loss on an easy
        # question, which asks the conductor for an explanation.
        self.assertTrue(r["rules"]["regressions"]["ok"])
        self.assertEqual(r["explain"]["easy_lost"], ["keep"])

    def test_one_failure_is_rerun_on_the_candidate_not_a_regression(self):
        # `keep` passed 3 of 3 before and 2 of 3 with it: rerun it on the candidate.
        cs = [run(self.runs / "c1", {**self.GOOD, "keep": "no_match"})] + \
            [run(self.runs / f"c{i}", self.GOOD) for i in (2, 3)]
        r = self.check(*cs, bases=self.more_bases())
        self.assertIsNone(r["rules"]["regressions"]["ok"])
        # One fail is not yet a loss (the owner's ruling Q2: lost only on 2 or
        # more candidate fails), so it asks for those reruns.
        self.assertEqual(r["rerun"], {"baseline": ["fix"], "candidate": ["fix", "keep"]})
        self.assertEqual((r["result"], r["reason"]), ("undecided", "more_runs"))
        # With its reruns done (6 attempts, 1 failure) it is noise, and not lost.
        cs += [run(self.runs / f"r{i}", self.GOOD) for i in (1, 2, 3)]
        r = self.check(*cs, bases=self.more_bases(4))
        self.assertTrue(r["rules"]["regressions"]["ok"])
        self.assertEqual((r["regressions"], r["noise"]), ([], ["keep (1 of 6)"]))
        self.assertEqual((r["score"]["gained"], r["score"]["lost"], r["result"]), (["fix"], [], "kept"))
        # A second failure in the reruns makes it a regression.
        cs[-1] = run(self.runs / "r4", {**self.GOOD, "keep": "no_match"})
        r = self.check(*cs, bases=self.more_bases(4))
        self.assertIn("keep (2 of 6", r["rules"]["regressions"]["detail"])
        self.assertEqual(r["explain"]["easy_lost"], ["keep"])

    def test_an_unsure_answer_on_a_stable_pass_is_neither_and_asks_for_a_reason(self):
        # `keep` passed 5 of 5 before and drew needs_human on every candidate
        # try. An unsure answer is neither a pass nor a fail: no regression and
        # no loss, but a sure answer went unsure, which asks for a reason.
        r = self.check(*self.cands(5, keep="needs_human"), bases=self.more_bases(4))
        self.assertEqual((r["result"], r["regressions"], r["score"]["lost"]), ("kept", [], []))
        self.assertEqual(r["explain"], {"easy_neither": ["keep"]})
        # keep has no pass or fail with it, so it is in no rate.
        self.assertEqual(r["rules"]["score rises"]["detail"],
                         "dev questions passed 0 of 5 tries before and 5 of 5 with it; gained 1, lost 0, net +1; "
                         "neither on every try with it: keep (5 of 5)")

    def test_a_question_neither_on_every_try_before_and_right_after_is_named_as_solved(self):
        # Paid run 4: best-customers was neither on every base try and right on every try with the edit.
        # The keep rule counts it as neither gained nor lost ("net +2" while three targets were solved), so the
        # line names where it went.
        bases = [run(self.runs / f"nb{i}", {"fix": "no_match", "keep": "needs_human", "held": "match"})
                 for i in range(5)]
        r = self.check(*self.cands(5), bases=bases, targets=["fix", "keep"], final=True)
        self.assertEqual(r["score"]["gained"], ["fix"])
        self.assertIn("; was neither on every try, now right on every try: keep (5 of 5 before, 5 of 5 with it)",
                      r["rules"]["score rises"]["detail"])
        self.assertNotIn("neither on every try before:", r["rules"]["score rises"]["detail"])

    def test_a_stable_pass_voided_on_every_candidate_try_is_not_a_pass(self):
        # No verdict on any candidate try (out of turns): rerun it, and with
        # --final the check cannot say, so it is inconclusive, never kept.
        r = self.check(*self.cands(5, keep=None), bases=self.more_bases(4))
        self.assertEqual((r["reason"], r["rerun"]["candidate"]), ("more_runs", ["keep"]))
        r = self.check(*[run(self.runs / f"f{i}", {**self.GOOD, "keep": None}) for i in range(5)],
                       bases=self.more_bases(4), final=True)
        self.assertEqual(r["result"], "undecided")
        self.assertIn("voided", r["rules"]["regressions"]["detail"])

    def test_a_question_that_fails_on_both_models_is_not_a_regression(self):
        cs = [run(self.runs / f"c{i}", {**self.GOOD, "keep": "no_match" if i < 3 else "match"}) for i in (1, 2, 3)]
        bases = self.more_bases(1) + [run(self.runs / "base9", {"fix": "no_match", "keep": "no_match", "held": "match"})]
        r = self.check(*cs, bases=bases, targets=["fix"])
        self.assertTrue(r["rules"]["regressions"]["ok"], r["rules"])
        self.assertEqual(r["unstableOnBoth"], ["keep (passed 2 of 3 before, 1 of 3 with it)"])

    def test_a_held_out_loss_is_reported_once_by_its_own_rule(self):
        # The owner's ruling Q3: one rule, "no held-out question broke", reports
        # it; the regressions rule does not. What it says is printed to the agent conducting the run, so it
        # counts the question; the result's list keeps the id, for the record.
        r = self.check(*self.cands(2, held="no_match"), bases=self.more_bases())
        self.assertEqual(r["rules"]["no held-out question broke"],
                         {"ok": False, "detail": "a held-out question broke: 1 held out"})
        self.assertEqual(r["heldOutBroke"], ["held"])
        self.assertNotIn("held", r["rules"]["regressions"]["detail"])
        self.assertEqual((r["result"], r["reason"]), ("dropped", "no_held_out_question_broke"))

    def test_a_holdout_target_is_not_counted(self):
        r = self.check(*self.cands(5), bases=self.more_bases(4), targets=["fix", "held"])
        self.assertEqual((r["targets"], r["notDevTargets"], r["result"]), (["fix"], ["held"], "kept"))

    def test_no_holdout_case_answered_fails_both_splits(self):
        dev = {"fix": "match", "keep": "match"}
        r = self.check(run(self.runs / "a", dev), run(self.runs / "b", dev))
        self.assertFalse(r["rules"]["both splits"]["ok"])

    def test_a_one_group_set_skips_the_holdout_checks_and_says_so(self):
        (self.set / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev"}, {"qid": "keep", "split": "dev"}, {"qid": "held", "split": "dev"})))
        r = self.check(*self.cands(5), bases=self.more_bases(4))
        # The owner's ruling Q6: a normal case. Both holdout checks are not
        # applicable, and a note says nothing checked for overfitting. It
        # does not block.
        na = "not applicable: this set has no holdout"
        self.assertEqual(r["rules"]["no held-out question broke"], {"ok": True, "detail": na})
        self.assertEqual(r["rules"]["both splits"], {"ok": True, "detail": na})
        self.assertEqual(r["result"], "kept")
        self.assertEqual(r["notes"], ["nothing checked for overfitting: this set has no holdout"])
        # The note travels with the keep rule's reading, for whoever reports the decision.
        self.assertEqual(r["notes"], ["nothing checked for overfitting: this set has no holdout"])

    def test_a_dev_case_with_no_split_field_counts_as_dev(self):
        (self.set / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix"}, {"qid": "keep"}, {"qid": "held", "split": "holdout"})))
        r = self.check(*self.cands(5), bases=self.more_bases(4))
        self.assertEqual(r["rules"]["both splits"], {"ok": True, "detail": "answered dev, holdout"})

    def test_runs_with_one_directory_name_in_different_places_are_not_one_run(self):
        # Five candidates each called `tip`, in five directories: five runs.
        cs = [run(self.root / f"x{i}" / "tip", self.GOOD) for i in range(5)]
        r = self.check(*cs, bases=self.more_bases(4))
        self.assertEqual((r["result"], r["evidence"]["candidateAttempts"]), ("kept", 5))

    def test_the_rerun_message_names_how_many_more_tries_each_case_needs(self):
        # One target needs 5 tries a side: the base has 1, the candidate 2.
        r = self.check(*self.cands(2))
        self.assertEqual(r["rerunTries"], {"baseline": {"fix": 4}, "candidate": {"fix": 3}})

    def test_rows_held_needs_a_query_compared(self):
        def replay(name, text, **pins):
            d = self.root / "replays" / name
            d.mkdir(parents=True, exist_ok=True)
            (d / "run.json").write_text(json.dumps({"phase": "query-replay", "status": "complete", "package": "p",
                                                    "publisher": "http://localhost:1", "environment": "e", **pins}))
            (d / "results.jsonl").write_text("".join(json.dumps(
                {"qid": f"w{i}", "query": text, "givens": None, "median_ms": 100.0, "rows_sha": f"r{i}",
                 "error": None, "source": "s", "served_from": ["none"]}) + "\n" for i in range(3)))
            return d
        replay("base", "run: s -> v")
        bases, cands = self.more_bases(4), self.cands(5)
        # Every query changed its text, so none was compared; then the same queries, the same rows.
        for text, ok, detail in (("run: s -> other", False, "0 changed, 0 broke, 0 missing, over 0"),
                                 ("run: s -> v", True, "0 changed, 0 broke, 0 missing, over 3")):
            r = accept.check(self.cfg, bases, cands, None, replay("edit", text, baselineRun="base"))
            self.assertEqual((r["rules"]["rows held"]["ok"], r["rules"]["rows held"]["detail"]), (ok, detail))
        r = accept.check(self.cfg, bases, cands, None, replay("alone", "run: s -> v"))
        self.assertEqual(r["rules"]["rows held"], {"ok": False, "detail": "no comparison in that replay: run it "
                                                                          "with --baseline"})

    def test_a_moved_judge_is_not_one_change(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        r = self.check(run(self.runs / "a", good, judgeModel="opus"),
                       run(self.runs / "b", good, judgeModel="opus"))
        self.assertIn("judgeModel", r["rules"]["one change"]["detail"])
        self.assertNotEqual(r["result"], "kept")

    def test_a_set_edit_alone_does_not_fail_one_change(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        r = self.check(run(self.runs / "a", good, datasetSha="new"),
                       run(self.runs / "b", good, datasetSha="new"))
        self.assertTrue(r["rules"]["one change"]["ok"])

    def test_a_target_whose_question_changed_is_set_aside_not_fixed(self):
        # The baseline failed `fix`; the candidates pass it under a new
        # question. That is not the edit fixing it, so it is no target.
        good = {"fix": "match", "keep": "match", "held": "match"}
        r = self.check(run(self.runs / "a", good, shas={"fix": "s2"}),
                       run(self.runs / "b", good, shas={"fix": "s2"}))
        self.assertEqual((r["targets"], r["targetsFixed"], r["setAsideTargets"], r["setAside"]),
                         ([], [], ["fix"], ["fix"]))
        # The owner's ruling Q5: Compare is right to set it aside, and an empty
        # check does not pass. Nothing it aimed at could be compared and
        # nothing else was lost: undecided.
        self.assertIsNone(r["rules"]["targets tried"]["ok"])
        self.assertIn("nothing it aimed at could be compared: fix is set aside",
                      r["rules"]["targets tried"]["detail"])
        self.assertIsNone(r["rules"]["score rises"]["ok"])
        self.assertEqual((r["result"], r["reason"]), ("undecided", "aimed_not_compared"))
        # A question it lost besides still drops it: that loss needs no comparison of its aim.
        lost = {**good, "keep": "no_match"}
        r = self.check(run(self.runs / "c", lost, shas={"fix": "s2"}), run(self.runs / "d", lost, shas={"fix": "s2"}),
                       bases=self.more_bases(2))
        self.assertEqual((r["result"], r["reason"]), ("dropped", "score_rises"))

    def test_a_doubt_no_candidate_run_matched_halts_it_when_the_holdout_hinges_on_it(self):
        # The holdout question `held` passed every base try and missed its
        # only candidate try, where the judge doubted its golden. Counted as the
        # worst case it is a holdout loss, the only one, so the decision
        # hinges on the doubt and the check halts. The baseline matched
        # `held`, which does not clear the doubt: an edit can change what a
        # key means.
        hedged = {**self.GOOD, "held": "no_match"}
        rest = {"fix": "match", "keep": "match"}
        r = self.check(run(self.runs / "a", hedged, doubtedGoldens=[{"qid": "held"}]),
                       *[run(self.runs / n, rest) for n in "bcde"], bases=self.more_bases(4), final=True)
        self.assertEqual([k for k, x in r["rules"].items() if not x["ok"]], ["no held-out question broke"])
        self.assertIsNone(r["rules"]["no held-out question broke"]["ok"])
        self.assertEqual((r["doubtedGoldens"], r["doubtedButMatched"], r["heldForRepair"]), (["held"], {}, []))
        self.assertEqual(r["haltWhy"], "the holdout drops only on the doubted question(s)")
        # Undecided, not dropped: a person repairs the golden first.
        self.assertEqual(r["result"], "undecided")

    def test_two_failed_rules_record_the_first_in_the_rules_order(self):
        # The owner's ruling U1: a held-out question broke and the score fell.
        # The reason is the first failed rule in the table's order, with every
        # failed rule listed beside it.
        from boxes import decide, keep_answer, values
        r = self.check(*self.cands(5, fix="no_match", keep="no_match", held="no_match"),
                       bases=self.more_bases(4), final=True)
        self.assertEqual((r["result"], r["reason"]), ("dropped", "score_rises"))
        d = decide.decide(values.Comparison(**r["comparison"]), decide.answer_rule(final=True), [], "cd-1", keep=r)
        self.assertEqual((d.result, decide.reason_code(d), keep_answer.failed_codes(d.conditions)),
                         ("dropped", "score_rises", ["score_rises", "no_held_out_question_broke"]))

    def test_a_rule_that_fails_without_the_doubted_golden_drops_it(self):
        # The owner's ruling U2: the holdout drops only on a doubted golden,
        # and the score falls on its own. Dropped: no repair needed first.
        doubted = {**self.GOOD, "fix": "no_match", "keep": "no_match", "held": "no_match"}
        r = self.check(*[run(self.runs / n, doubted, doubtedGoldens=[{"qid": "held"}]) for n in "ab"],
                       *[run(self.runs / n, {**self.GOOD, "fix": "no_match", "keep": "no_match", "held": None})
                         for n in "cde"],
                       bases=self.more_bases(4), final=True)
        self.assertIsNone(r["rules"]["no held-out question broke"]["ok"])
        self.assertEqual((r["result"], r["reason"]), ("dropped", "score_rises"))

    def test_an_aimed_question_never_judged_before_the_edit_asks_for_base_runs(self):
        # The owner's ruling U3: tries with the edit, none judged before it. A
        # question never measured before cannot be called fixed.
        bases = [run(self.runs / f"nb{i}", {"fix": None, "keep": "match", "held": "match"}) for i in range(5)]
        cs = self.cands(5)
        r = self.check(*cs, bases=bases, targets=["fix"])
        self.assertEqual((r["result"], r["reason"], r["rerun"]["baseline"]), ("undecided", "more_runs", ["fix"]))
        r = self.check(*cs, bases=bases, targets=["fix"], final=True)
        self.assertEqual((r["result"], r["reason"]), ("undecided", "targets_tried"))

    def test_net_zero_with_unsure_answers_moving_is_dropped_and_shows_them(self):
        # The owner's ruling U4: no question gained or lost and the pass rate
        # the same, but unsure answers moved. The score did not rise, so it is
        # dropped, and the score's words count the unsure answers.
        r = self.check(*self.cands(5, fix="needs_human"), bases=self.more_bases(4), final=True)
        self.assertEqual((r["result"], r["reason"], r["score"]["net"]), ("dropped", "score_rises", 0))
        self.assertIn("neither on every try with it: fix (5 of 5)", r["rules"]["score rises"]["detail"])

    def with_fix2(self):
        """The set with a second dev question the edit can fix."""
        (self.set / "cases.jsonl").write_text("".join(json.dumps(case(c)) + "\n" for c in (
            {"qid": "fix", "split": "dev"}, {"qid": "fix2", "split": "dev"}, {"qid": "keep", "split": "dev"},
            {"qid": "held", "split": "holdout"})))
        return self.more_bases(4, fix2="no_match")

    def test_an_edit_that_wins_without_a_doubted_lost_question_is_kept_and_holds_it(self):
        # `keep` passed every base try and fails every candidate try, where
        # the judge doubted its golden. Counted as a loss, the edit still nets
        # +1 (gained fix and fix2), so it is kept and `keep` is held for repair.
        bases = self.with_fix2()
        cand = {**self.GOOD, "fix2": "match", "keep": "no_match"}
        r = self.check(*[run(self.runs / n, cand, doubtedGoldens=[{"qid": "keep"}]) for n in "abcde"],
                       bases=bases, targets=["fix", "fix2"], final=True)
        self.assertEqual(r["result"], "kept", r["rules"])
        self.assertEqual((r["score"]["gained"], r["score"]["lost"], r["score"]["net"]), (["fix", "fix2"], ["keep"], 1))
        self.assertEqual((r["doubtedGoldens"], r["doubtedWithEdit"], r["heldForRepair"]), ([], ["keep"], ["keep"]))
        self.assertEqual(r["heldWhy"], {"keep": "doubted only with the edit"})
        self.assertEqual(r["rerun"], {"baseline": [], "candidate": []})

    def test_an_edit_whose_net_hinges_on_a_doubted_question_halts(self):
        # The same loss with only one question gained: net 0 counted as a
        # loss, +1 without it. The doubt decides, so the check halts.
        bases = self.with_fix2()
        cand = {**self.GOOD, "fix2": "no_match", "keep": "no_match"}
        r = self.check(*[run(self.runs / n, cand, doubtedGoldens=[{"qid": "keep"}]) for n in "abcde"],
                       bases=bases, targets=["fix"], final=True)
        self.assertEqual((r["result"], r["score"]["net"]), ("undecided", 0))
        self.assertIsNone(r["rules"]["score rises"]["ok"])
        self.assertEqual((r["doubtedGoldens"], r["doubtedWithEdit"], r["heldForRepair"]), (["keep"], [], []))
        self.assertIn("net would be above 0 without the doubted question", r["haltWhy"])

    def test_a_doubt_matched_in_another_candidate_run_does_not_halt(self):
        # Run a missed `held` and doubted its golden; runs b and c matched it
        # exactly, so the golden is reachable and the miss counts as a miss.
        r = self.check(run(self.runs / "a", {**self.GOOD, "held": "no_match"},
                           doubtedGoldens=[{"qid": "held"}]),
                       *[run(self.runs / n, self.GOOD) for n in "bcde"], bases=self.more_bases(4), final=True)
        self.assertEqual((r["doubtedGoldens"], r["doubtedButMatched"]), ([], {"held": ["4 of 5 candidate tries"]}))
        self.assertEqual(r["result"], "kept", r["rules"])

    def test_a_doubt_matched_elsewhere_is_told_one_thing_no_repair(self):
        """Paid run 8, item 11: the rerun's own report said to route the doubted golden to the repair agent,
        the workflow said to start it, and this line said the case counts by its results. This line is the
        one to follow, and it says so."""
        run(self.runs / "a", {**self.GOOD, "held": "no_match"}, doubtedGoldens=[{"qid": "held"}])
        for n in "bcde":
            run(self.runs / n, self.GOOD)
        self.more_bases(4)
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            accept.main(["--set", str(self.set), *(w for n in ("base", "base2", "base3", "base4", "base5")
                                                   for w in ("--baseline", n)),
                         *(w for n in "abcde" for w in ("--run", n)), "--aa", "none", "--no-record", "--final"])
        said = out.getvalue()
        self.assertIn("1 held out: doubted, but matched in 4 of 5 candidate tries. Not undecided: the golden was reachable, so "
                      "the case counts by its results. No repair is started for it", said)
        self.assertIn("If its tries disagree, R show lists it as unstable", said)
        self.assertNotIn("held for repair", said)

    def test_no_held_out_question_is_named_in_what_is_printed_or_in_the_attempts_the_next_edit_reads(self):
        """The agent conducting a run reads both: it was told by name which held-out question broke, which was
        short of tries and which to rerun. It now runs those by naming this check's result."""
        import run_baseline
        attempts_file = self.set / "attempts.jsonl"

        def main(*runs, bases=("base",), final=False):
            attempts_file.unlink(missing_ok=True)
            out, res = io.StringIO(), self.root / "res.json"
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
                accept.main(["--set", str(self.set), *(w for n in bases for w in ("--baseline", n)), "--targets",
                             "fix,held", *(w for n in runs for w in ("--run", n)), "--aa", "none", "--result", str(res),
                             "--what", "w", *(["--final"] if final else [])])
            said = out.getvalue() + (attempts_file.read_text() if attempts_file.is_file() else "")
            self.assertNotRegex(re.sub(r"held[- ](out|for|the)|\(held\)", "", said), r"\bheld\b")
            return said, json.loads(res.read_text())
        for n in "ab":
            run(self.runs / n, {**self.GOOD, "held": "no_match"})
        # Not known to be a stable pass yet: reruns of it on the baseline.
        said, r = main("a", "b")
        self.assertEqual(r["rerunTries"]["baseline"], {"fix": 4, "held": 2})
        self.assertIn("rerun fix 4 more times and 1 held out 2 more times on the baseline model", said)
        m = re.search(r"4 times, each under its own label: eval.py run --rerun (\S+) --rerun-side baseline", said)
        ap = argparse.ArgumentParser()
        a = argparse.Namespace(rerun=pathlib.Path(m[1]), rerun_side="baseline", only=None, slice=None, tag=None)
        self.assertEqual(run_baseline.rerun_qids(ap, a), "fix,held")
        with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
            run_baseline.rerun_qids(ap, argparse.Namespace(**{**vars(a), "rerun": self.set / "set.json"}))
        self.assertIn("is not an acceptance check's result", err.getvalue())
        # Short of tries at the end, then broken, then doubted.
        self.assertIn("they failed with it: 1 held out", main("a", "b", final=True)[0])
        self.more_bases(4)
        bases = ("base", "base2", "base3", "base4", "base5")
        self.assertIn("a held-out question broke: 1 held out", main("a", "b", bases=bases)[0])
        for n in "cdefg":
            run(self.runs / n, {**self.GOOD, "held": "no_match"}, doubtedGoldens=[{"qid": "held"}])
        self.assertIn("the judge doubts the golden on 1 held out", main(*"cdefg", bases=bases)[0])

    def test_a_doubt_the_baseline_also_raised_holds_only_that_question(self):
        # The judge doubted `held`'s key on a base run too, so no edit caused
        # it. `held` fails on every candidate run and is left out of every
        # rule; `fix` decides the candidate.
        bases = [run(self.runs / "base1", {**self.GOOD, "fix": "no_match", "held": "no_match"},
                     doubtedGoldens=[{"qid": "held"}])] + self.more_bases(4)[1:]
        miss = {**self.GOOD, "held": "no_match"}
        r = self.check(run(self.runs / "a", miss, doubtedGoldens=[{"qid": "held"}]),
                       run(self.runs / "b", miss, doubtedGoldens=[{"qid": "held"}]),
                       *[run(self.runs / n, miss) for n in "cde"], bases=bases, final=True)
        self.assertEqual((r["doubtedGoldens"], r["heldForRepair"]), ([], ["held"]))
        self.assertEqual(r["result"], "kept", r["rules"])

    def test_a_held_target_does_not_count_as_fixed(self):
        bases = [run(self.runs / "base1", {**self.GOOD, "fix": "no_match"},
                     doubtedGoldens=[{"qid": "fix"}])] + self.more_bases()[1:]
        # No candidate run matched `fix`: a match would clear the doubt.
        miss = {**self.GOOD, "fix": "no_match"}
        r = self.check(run(self.runs / "a", miss, doubtedGoldens=[{"qid": "fix"}]),
                       run(self.runs / "b", miss, doubtedGoldens=[{"qid": "fix"}]),
                       bases=bases, final=True)
        self.assertEqual((r["targets"], r["heldTargets"], r["heldForRepair"]), ([], ["fix"], ["fix"]))
        self.assertIn("held for repair", r["rules"]["targets tried"]["detail"])
        # Its only target waits for a repaired golden and nothing else was lost:
        # undecided until then (the owner's ruling Q5), no longer dropped.
        self.assertEqual((r["result"], r["reason"]), ("undecided", "aimed_not_compared"))


class OneRunIsNotTwo(unittest.TestCase):
    """The refusals `main` makes before any rule is checked, and their exit code."""

    def setUp(self):
        Rules.setUp(self)

    def tearDown(self):
        Rules.tearDown(self)

    def main(self, *argv):
        return accept.main(["--set", str(self.set), "--baseline", "base", *argv])

    def test_the_same_run_named_twice_cannot_be_checked(self):
        run(self.runs / "a", {"fix": "match", "keep": "match", "held": "match"})
        self.assertEqual(self.main("--run", "a", "--run", "a"), 3)

    def test_the_baseline_is_not_a_candidate(self):
        run(self.runs / "a", {"fix": "match", "keep": "match", "held": "match"})
        self.assertEqual(self.main("--run", "a", "--run", "base"), 3)

    def test_a_missing_run_exits_3_not_1(self):
        self.assertEqual(self.main("--run", "nope", "--run", "nope2"), 3)

    def test_two_runs_of_different_edits_cannot_be_checked(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        run(self.runs / "a", good, modelSha="edit-A"), run(self.runs / "b", good, modelSha="edit-B")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(self.main("--run", "a", "--run", "b", "--no-record"), 3)
        self.assertIn("modelSha is edit-A in a, edit-B in b", err.getvalue())

    def test_candidates_with_no_content_pin_cannot_be_checked(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        run(self.runs / "a", good, modelSha=None), run(self.runs / "b", good, modelSha=None)
        self.assertEqual(self.main("--run", "a", "--run", "b", "--no-record"), 3)

    def test_a_run_that_did_not_finish_cannot_be_checked(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        run(self.runs / "a", good), run(self.runs / "b", good, status="incomplete")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(self.main("--run", "a", "--run", "b", "--no-record"), 3)
        self.assertIn("b is 'incomplete', not complete", err.getvalue())
        # a named baseline is held to the same rule
        run(self.runs / "c", good)
        shutil.rmtree(self.base)
        run(self.base, {"fix": "no_match", "keep": "match", "held": "match"}, status="incomplete")
        self.assertEqual(self.main("--run", "a", "--run", "c", "--no-record"), 3)

    def test_exit_codes_say_the_decision(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        run(self.runs / "a", good), run(self.runs / "b", good), run(self.runs / "c", good)
        out = self.root / "r.json"
        self.assertEqual(self.main("--run", "a", "--run", "b", "--aa", "none", "--no-record",
                                   "--result", str(out)), 4)
        self.assertEqual(json.loads(out.read_text())["rerun"], {"baseline": ["fix"], "candidate": ["fix"]})
        self.assertEqual(self.main("--run", "a", "--run", "b", "--aa", "none", "--no-record", "--final"), 5)
        bad = {"fix": "no_match", "keep": "match", "held": "match"}
        for n in ("b2", "b3", "b4", "b5", "d", "e"):
            run(self.runs / n, bad if n.startswith("b") else good)
        self.assertEqual(self.main(*[w for n in ("b2", "b3", "b4", "b5") for w in ("--baseline", n)],
                                   *[w for n in "abcde" for w in ("--run", n)], "--no-record"), 0)

    def test_a_pooled_baseline_must_be_one_model(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        run(self.runs / "a", good), run(self.runs / "b", good)
        run(self.runs / "b2", {"fix": "no_match"}, modelSha="other")
        self.assertEqual(self.main("--baseline", "b2", "--run", "a", "--run", "b", "--no-record"), 3)


class RunSettings(unittest.TestCase):
    def setUp(self):
        Rules.setUp(self)
        shutil.rmtree(self.base)
        self.good = {"fix": "match", "keep": "match", "held": "match"}
        self.base = run(self.runs / "base", {"fix": "no_match", "keep": "match", "held": "match"},
                        maxTurns=30, judgePromptSha="p1")

    def tearDown(self):
        Rules.tearDown(self)

    def other(self, **pins):
        r = accept.check(self.cfg, self.base, [run(self.runs / "a", self.good, **pins),
                                               run(self.runs / "b", self.good, **pins)], None, None)
        return r["rules"]["one change"]

    def test_a_different_turn_cap_is_a_second_change(self):
        rule = self.other(maxTurns=40, judgePromptSha="p1")
        self.assertFalse(rule["ok"])
        self.assertIn("maxTurns", rule["detail"])

    def test_a_different_judge_prompt_is_a_second_change(self):
        self.assertIn("judgePromptSha", self.other(maxTurns=30, judgePromptSha="p2")["detail"])

    def test_a_setting_one_side_never_recorded_is_not_counted(self):
        self.assertTrue(self.other(judgePromptSha="p1")["ok"])

    def test_a_pooled_baseline_judged_by_another_model_is_a_second_change(self):
        b2 = run(self.runs / "base2", {"fix": "no_match", "keep": "match", "held": "match"},
                 maxTurns=30, judgePromptSha="p1", judgeModel="haiku")
        cands = [run(self.runs / n, self.good, maxTurns=30, judgePromptSha="p1") for n in "ab"]
        rule = accept.check(self.cfg, [self.base, b2], cands, None, None)["rules"]["one change"]
        self.assertFalse(rule["ok"])
        self.assertIn("judgeModel", rule["detail"])

    def test_a_package_skill_edit_is_the_model_not_a_second_change(self):
        self.assertTrue(self.other(maxTurns=30, judgePromptSha="p1", packageSkillsSha="new")["ok"])


class Noise(unittest.TestCase):
    """A second run of the baseline says which cases flip with nothing changed."""

    def setUp(self):
        Rules.setUp(self)
        shutil.rmtree(self.base)
        pins = dict(maxTurns=30, started="2026-11-01")
        # `flaky` fails here and passes in the second run; `wobble` the reverse.
        self.base = run(self.runs / "base", {"fix": "no_match", "keep": "match", "held": "match",
                                             "flaky": "no_match", "wobble": "match"},
                        modelGitSha="m0", **pins)
        self.aa = run(self.runs / "base2", {"fix": "no_match", "keep": "match", "held": "match",
                                            "flaky": "match", "wobble": "no_match"},
                      modelGitSha="m0", **{**pins, "started": "2026-11-02"})
        with (self.set / "cases.jsonl").open("a") as f:
            f.write("".join(json.dumps(case({"qid": q, "split": "dev"})) + "\n" for q in ("flaky", "wobble")))

    def tearDown(self):
        Rules.tearDown(self)

    def cand(self, name, **verdicts):
        v = {"fix": "match", "keep": "match", "held": "match", "flaky": "match",
             "wobble": "match", **verdicts}
        return run(self.runs / name, v, maxTurns=30)

    def check(self, *cands, aa="yes", targets=None):
        return accept.check(self.cfg, self.base, list(cands), targets, None,
                            self.aa if aa == "yes" else None)

    def test_the_cases_the_two_runs_disagree_on_are_unstable(self):
        r = self.check(self.cand("a"), self.cand("b"))
        self.assertEqual(r["unstable"], ["flaky", "wobble"])

    def test_an_unstable_target_counts_in_the_pooled_rate(self):
        # `fix` failed both baseline runs; `flaky` and `wobble` passed one of
        # two. Three targets need 3 tries a side: rerun on the baseline.
        r = self.check(*[self.cand(n) for n in "abc"])
        self.assertEqual(r["targets"], ["fix", "flaky", "wobble"])
        self.assertEqual(r["rerun"], {"baseline": ["fix", "flaky", "wobble"], "candidate": []})
        self.aa2 = run(self.runs / "base3", {"fix": "no_match", "keep": "match", "held": "match",
                                             "flaky": "match", "wobble": "match"}, modelGitSha="m0",
                       maxTurns=30, started="2026-11-03")
        r = accept.check(self.cfg, [self.base, self.aa, self.aa2], [self.cand(n) for n in "def"], None, None)
        self.assertEqual((r["result"], r["targetsFixed"]), ("kept", ["fix", "flaky", "wobble"]))
        self.assertEqual(r["evidence"]["baselineFailures"], 5)

    def test_a_failure_on_a_case_the_baseline_did_not_always_pass_is_no_regression(self):
        r = self.check(self.cand("a", wobble="no_match"), self.cand("b", wobble="no_match"), targets=["fix"])
        self.assertTrue(r["rules"]["regressions"]["ok"])

    def test_a_failure_on_a_case_the_baseline_passed_twice_reruns_the_base_first(self):
        # `keep` passed both base tries and fails both with the edit. Two base
        # tries are too few to call it a stable pass, so the base is rerun
        # before it can count as lost. (assertFalse here once passed on None.)
        r = self.check(self.cand("a", keep="no_match"), self.cand("b", keep="no_match"))
        self.assertIsNone(r["rules"]["regressions"]["ok"])
        self.assertIn("keep", r["rerun"]["baseline"])

    def test_with_no_second_run_targets_come_from_the_one(self):
        r = self.check(self.cand("a"), self.cand("b"), aa=None)
        self.assertEqual((r["aa"], r["targets"]), (None, ["fix", "flaky"]))

    def test_the_second_run_is_found_by_its_pins_and_an_edited_model_is_not_one(self):
        self.assertEqual(accept.find_aa(self.cfg, self.base).name, "base2")
        self.cand("a")                                  # another model: modelGitSha "a"
        self.assertEqual(accept.find_aa(self.cfg, self.base).name, "base2")
        shutil.rmtree(self.aa)
        self.assertIsNone(accept.find_aa(self.cfg, self.base))

    def test_a_copy_of_a_candidate_run_is_never_the_baseline_s_second_run(self):
        """A candidate run copied to another folder is still that candidate:
        what a run is (its run id and start), not where it sits, keeps it out
        of the baseline. Found 2026-12-12: a copy of the candidate in a shared
        workdir was pooled into the baseline."""
        pins = dict(modelGitSha="m0", maxTurns=30)
        v = {"fix": "match", "keep": "match", "held": "match", "flaky": "match", "wobble": "match"}
        run(self.runs / "a", v, runId="q-a", started="2026-11-05", **pins)
        run(self.runs / "b", v, runId="q-b", started="2026-11-04", **pins)
        shutil.copytree(self.runs / "a", self.runs / "zcopy")
        out = self.root / "result.json"
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            accept.main(["--set", str(self.set), "--baseline", "base", "--run", "a", "--run", "b",
                         "--no-record", "--result", str(out)])
        self.assertEqual(pathlib.Path(json.loads(out.read_text())["aa"]).name, "base2")

    def test_the_same_served_content_at_another_commit_is_still_a_second_run(self):
        pv = {"id": "1.0.0", "contentHash": "h1"}
        a = {"modelGitSha": "c1", "packageVersion": pv, "maxTurns": 30}
        self.assertTrue(accept.same_measurement(a, {**a, "modelGitSha": "c2"}))
        self.assertFalse(accept.same_measurement(
            a, {**a, "modelGitSha": "c2", "packageVersion": {"id": "1.0.0", "contentHash": "h2"}}))
        # with no content hash the commit is all there is to go on
        bare = {"modelGitSha": "c1", "maxTurns": 30}
        self.assertFalse(accept.same_measurement(bare, {**bare, "modelGitSha": "c2"}))
        self.assertFalse(accept.same_measurement(a, {**a, "maxTurns": 40}))

    def test_a_run_with_other_pins_named_as_the_second_run_cannot_be_checked(self):
        self.cand("a"), self.cand("b")
        code = accept.main(["--set", str(self.set), "--baseline", "base", "--run", "a",
                            "--run", "b", "--aa", "a", "--no-record"])
        self.assertEqual(code, 3)


class TestSplitAndRecord(unittest.TestCase):
    def setUp(self):
        Rules.setUp(self)

    def tearDown(self):
        Rules.tearDown(self)

    def test_a_test_case_decides_nothing(self):
        with (self.set / "cases.jsonl").open("a") as f:
            f.write(json.dumps(case({"qid": "final", "split": "test"})) + "\n")
        shutil.rmtree(self.base)
        self.base = run(self.runs / "base", {"fix": "no_match", "keep": "match", "held": "match",
                                             "final": "match"})
        # `final` regresses in both candidates, and it must not block: a rule
        # that read it would be tuning the edit against the reported number.
        bad = {"fix": "match", "keep": "match", "held": "match", "final": "no_match"}
        r = accept.check(self.cfg, self.base, [run(self.runs / "a", bad),
                                               run(self.runs / "b", bad)], None, None)
        self.assertTrue(r["rules"]["regressions"]["ok"], r["rules"])
        self.assertEqual(r["targets"], ["fix"])
        self.assertEqual(r["testCasesLeftOut"], 1)

    def go(self, verdicts, *extra):
        for name in "abcde":
            run(self.runs / name, verdicts)
        for name in ("base2", "base3", "base4", "base5"):
            run(self.runs / name, {"fix": "no_match", "keep": "match", "held": "match"})
        code = accept.main(["--set", str(self.set), "--baseline", "base",
                            *[w for n in ("base2", "base3", "base4", "base5") for w in ("--baseline", n)],
                            *[w for n in "abcde" for w in ("--run", n)], "--what", "doc net_sales", *extra])
        rows = [json.loads(x) for x in (self.set / "attempts.jsonl").read_text().splitlines()] \
            if (self.set / "attempts.jsonl").exists() else []
        return code, rows

    def test_an_accepted_edit_is_recorded_with_its_patch_and_lesson(self):
        patch = self.root / "e.patch"
        patch.write_text("--- a/m.malloy\n+++ b/m.malloy\n@@ -1 +1 @@\n-  x\n+  #(doc) net\n")
        code, rows = self.go({"fix": "match", "keep": "match", "held": "match"},
                             "--patch", str(patch), "--issue", "r:c1", "--lesson", "net excludes returns")
        self.assertEqual(code, 0)
        r = rows[0]
        self.assertEqual((r["outcome"], r["what"], r["targets"], r["issueIds"], r["lesson"]),
                         ("kept", "doc net_sales", ["fix"], ["r:c1"], "net excludes returns"))
        self.assertEqual(r["effect"]["targetsFixed"], 1)
        self.assertTrue(r["patchSha"] and "+  #(doc) net" in r["patch"])

    def test_its_closing_line_is_true_for_the_case_it_prints_in(self):
        good = {"fix": "match", "keep": "match", "held": "match"}
        for name in "abcde":
            run(self.runs / name, good)
        for name in ("base2", "base3", "base4", "base5"):
            run(self.runs / name, {"fix": "no_match", "keep": "match", "held": "match"})
        argv = ["--set", str(self.set), "--baseline", "base",
                *[w for n in ("base2", "base3", "base4", "base5") for w in ("--baseline", n)],
                *[w for n in "abcde" for w in ("--run", n)], "--no-record"]
        for extra, said, unsaid in (
                ([], "commit the edit with a message that says what it does", "<the edit>"),
                # R decide decides itself, so accept prints the rules and no advice of its own.
                (["--rules-only"], "acceptance:", "every rule holds")):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                accept.main([*argv, *extra])
            self.assertIn(said, out.getvalue())
            self.assertNotIn(unsaid, out.getvalue())

    def test_a_rejected_edit_is_recorded_with_the_rule_it_failed(self):
        code, rows = self.go({"fix": "match", "keep": "no_match", "held": "match"})
        self.assertEqual((code, rows[0]["outcome"]), (1, "dropped"))
        self.assertIn("score rises", rows[0]["failedRules"])
        self.assertEqual(rows[0]["effect"]["regressions"], ["keep (5 of 5 candidate attempts failed)"])

    def test_more_runs_needed_records_nothing_and_inconclusive_is_recorded(self):
        run(self.runs / "a", {"fix": "match", "keep": "match", "held": "match"})
        run(self.runs / "b", {"fix": "match", "keep": "match", "held": "match"})
        argv = ["--set", str(self.set), "--baseline", "base", "--run", "a", "--run", "b", "--aa", "none"]
        self.assertEqual(accept.main(argv), 4)
        self.assertFalse((self.set / "attempts.jsonl").exists())
        self.assertEqual(accept.main([*argv, "--final"]), 5)
        (row,) = [json.loads(x) for x in (self.set / "attempts.jsonl").read_text().splitlines()]
        self.assertEqual(row["outcome"], "undecided")

    def test_no_record_writes_nothing(self):
        _, rows = self.go({"fix": "match", "keep": "match", "held": "match"}, "--no-record")
        self.assertEqual(rows, [])




class Subject(unittest.TestCase):
    def test_a_long_edit_is_cut_at_a_word_and_kept_whole_in_the_body(self):
        what = ("Docs on order_items.created_at (date of record for sales), order_items.shipped_at "
                "(fulfilment timing) and users.created_at (signup date)")
        head = accept.subject(what)
        self.assertLessEqual(len(head), 75)
        self.assertTrue(head.endswith("...") and what.startswith(head[:-3]))
        msg = accept.commit_message({"baseline": "b", "rules": {}, "targets": [], "candidates": ["c"],
                                     "replay": None}, what)
        self.assertEqual(msg.splitlines()[0], f"checkpoint: {head}")
        self.assertIn(what, msg)

    def test_a_short_edit_is_the_subject_alone(self):
        self.assertEqual(accept.subject("Doc on lifetime_orders"), "Doc on lifetime_orders")


class Score(unittest.TestCase):
    """The keep rule decides on gains and losses over every dev question, and
    asks the conductor to explain an edit with a lot of movement, a lost
    stable pass or a lost critical question."""
    TRIES = 5

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "eval.toml").write_text(f'[paths]\nworkdir = "{self.root / "w"}"\n')

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def score(self, gained=0, lost=0, same=50, unstable=0, unstable_fixed=0, holdout_lost=0, critical=(),
              final=True):
        """`gained` questions fail every baseline try and pass every candidate
        try; `lost` ones pass every try before and none with it (a regression);
        `unstable` pass 3 of 5 before and none with it, `unstable_fixed` 3 of 5
        before and every try with it; `same` pass on both; one holdout question
        passes on both, and `holdout_lost` more pass every try before and none
        with it."""
        qs = ([(f"g{i}", "dev", "F", "P") for i in range(gained)] + [(f"l{i}", "dev", "P", "F") for i in range(lost)]
              + [(f"u{i}", "dev", "U", "F") for i in range(unstable)]
              + [(f"f{i}", "dev", "U", "P") for i in range(unstable_fixed)]
              + [(f"k{i}", "dev", "P", "P") for i in range(same)]
              + [("h", "holdout", "P", "P")] + [(f"h{i}", "holdout", "P", "F") for i in range(holdout_lost)])
        (self.set / "cases.jsonl").write_text("".join(json.dumps(case(
            {"qid": q, "split": sp, **({"tags": ["critical"]} if q in critical else {})})) + "\n" for q, sp, _, _ in qs))
        cfg = config.load(self.set)

        def verdict(how, i):
            return "match" if how == "P" or (how == "U" and i < 3) else "no_match"

        def side(name, col):
            return [run(self.root / "w" / "runs" / f"{name}{i}", {q[0]: verdict(q[col], i) for q in qs})
                    for i in range(self.TRIES)]
        bases, cands = side("b", 2), side("c", 3)
        return accept.check(cfg, bases, cands, [q[0] for q in qs if q[0].startswith("g")] or None, None,
                            final=final)

    def test_plus_one_minus_zero_is_kept_with_nothing_to_explain(self):
        r = self.score(gained=1)
        self.assertEqual((r["result"], r["score"]["net"], r["score"]["lost"], r["explain"]), ("kept", 1, [], {}))

    def test_plus_twelve_minus_four_is_kept_and_lists_what_it_lost(self):
        r = self.score(gained=12, lost=4)
        self.assertEqual((r["result"], r["score"]["net"]), ("kept", 8))
        self.assertEqual(r["score"]["lost"], ["l0", "l1", "l2", "l3"])
        # Every loss is of a question that passed every try before: explain the edit.
        self.assertEqual(r["explain"], {"easy_lost": ["l0", "l1", "l2", "l3"]})

    def test_plus_one_hundred_minus_two_is_a_clear_win(self):
        r = self.score(gained=100, lost=2)
        self.assertEqual((r["result"], r["score"]["net"]), ("kept", 98))
        self.assertEqual(r["score"]["lost"], ["l0", "l1"])
        self.assertNotIn("movement", r["explain"])

    def test_plus_two_hundred_minus_one_ninety_nine_is_a_ton_of_movement(self):
        r = self.score(gained=200, lost=199, same=5)
        self.assertEqual((r["result"], r["score"]["net"]), ("kept", 1))
        self.assertEqual(len(r["explain"]["movement"]), 199)

    def test_fifty_of_a_hundred_losing_one_stable_pass_and_gaining_forty_is_kept(self):
        # The owner's example: 50 of 100 passing, one lost and forty gained.
        r = self.score(gained=40, lost=1, same=49)
        self.assertEqual((r["result"], r["score"]["net"]), ("kept", 39))
        self.assertEqual(r["regressions"], ["l0 (5 of 5 candidate attempts failed)"])
        # A lost stable pass is a loss on an easy question: explain the edit.
        self.assertEqual(r["explain"], {"easy_lost": ["l0"]})

    def test_a_lost_critical_question_asks_for_an_explanation(self):
        r = self.score(gained=12, lost=1, critical={"l0"})
        self.assertEqual((r["result"], r["explain"]["critical_lost"]), ("kept", ["l0"]))

    def test_a_question_unstable_before_the_edit_is_set_aside_not_lost(self):
        # The base passed u0 on 3 of 5 tries: it already flipped, so failing it
        # with the edit is no loss, and it leaves the pooled rate. The decision names it.
        r = self.score(gained=1, unstable=1)
        self.assertEqual((r["result"], r["score"]["gained"], r["score"]["lost"], r["score"]["net"]),
                         ("kept", ["g0"], [], 1))
        self.assertEqual(r["unstableAtBase"], ["u0 (passed 3 of 5 before, 0 of 5 with it)"])
        self.assertIn("set aside, unstable before the edit", r["rules"]["score rises"]["detail"])
        self.assertEqual({q["qid"]: (q["role"], q["moved"]) for q in r["questions"]}["u0"], ("unstable", ""))

    def test_a_question_unstable_before_the_edit_is_gained_only_when_it_passes_every_try(self):
        r = self.score(unstable_fixed=1)
        self.assertEqual((r["result"], r["score"]["gained"], r["unstableAtBase"]), ("kept", ["f0"], []))

    def test_a_question_that_passed_every_try_and_fails_once_is_not_lost(self):
        # The owner's ruling Q2: a question is lost only when it fails 2 or more candidate tries.
        self.assertEqual(compare_rules.counted((5, 0, 5), (4, 1, 5)), "same")
        self.assertEqual(compare_rules.counted((5, 0, 5), (3, 2, 5)), "lost")
        self.assertEqual(compare_rules.counted((2, 1, 3), (1, 1, 2)), "unstable")
        self.assertEqual(compare_rules.counted((0, 3, 3), (1, 1, 2)), "gained")

    def test_a_net_drop_is_rejected_whatever_the_targets_did(self):
        r = self.score(gained=2, lost=4)
        self.assertEqual((r["result"], r["score"]["net"]), ("dropped", -2))
        self.assertFalse(r["rules"]["score rises"]["ok"])
        self.assertTrue(r["rules"]["targets tried"]["ok"])

    def test_a_holdout_drop_is_rejected_however_large_the_net(self):
        r = self.score(gained=40, holdout_lost=1)
        self.assertEqual((r["result"], r["rules"]["score rises"]["ok"]), ("dropped", True))
        self.assertFalse(r["rules"]["no held-out question broke"]["ok"])
        self.assertEqual(r["regressions"], ["h0 (5 of 5 candidate attempts failed)"])


class DoubtedOnlyWithTheEdit(unittest.TestCase):
    """A golden the judge doubted only on a candidate run (keep_answer.keep, the
    body of accept.check): the worst case for the edit, never rerun."""

    def keep(self, base, cand, targets, doubted, **kw):
        from boxes import keep_answer
        return keep_answer.keep({q: "dev" for q in base}, base, cand, list(base), targets,
                                candidates=3, doubted=doubted, **kw)

    def test_a_doubted_target_short_of_tries_asks_no_rerun(self):
        r = self.keep({"t": (0, 5, 5), "g": (0, 3, 3)}, {"t": (0, 2, 2), "g": (3, 0, 3)}, ["t", "g"], ["t"])
        self.assertEqual(r["rerun"], {"baseline": [], "candidate": []})
        self.assertIs(r["rules"]["targets tried"]["ok"], True)
        self.assertEqual(r["doubtedWithEdit"], ["t"])

    def test_a_stable_pass_lost_on_a_doubted_golden_asks_for_the_explanation(self):
        base = {"a": (0, 3, 3), "b": (0, 3, 3), "c": (0, 3, 3), "d": (3, 0, 3)}
        cand = {"a": (3, 0, 3), "b": (3, 0, 3), "c": (3, 0, 3), "d": (0, 3, 3)}
        r = self.keep(base, cand, ["a", "b", "c"], ["d"], final=True)
        self.assertEqual(r["explain"], {"easy_lost": ["d"]})
        self.assertEqual(r["score"]["net"], 2)

    def test_a_doubted_stable_pass_with_no_verdict_with_the_edit_is_undecided(self):
        base = {"a": (0, 5, 5), "b": (0, 5, 5), "d": (3, 0, 3)}
        cand = {"a": (5, 0, 5), "b": (5, 0, 5), "d": (0, 0, 0)}
        r = self.keep(base, cand, ["a", "b"], ["d"], final=True, measured={"a": 5, "b": 5, "d": 3})
        self.assertEqual((r["result"], r["reason"], r["doubtedGoldens"]), ("undecided", "doubted_golden", ["d"]))


if __name__ == "__main__":
    unittest.main()
