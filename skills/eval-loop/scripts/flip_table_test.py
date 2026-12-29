#!/usr/bin/env python3
"""Tests for flip_table's gates: the retriever pair and the calibration
block a band has to be quoted against."""
import contextlib
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import flip_table as ft  # noqa: E402


def write_run(root: pathlib.Path, name: str, scores: dict[str, str],
              revisions: dict[str, int] | None = None,
              shas: dict[str, str] | None = None, **cfg) -> pathlib.Path:
    d = root / name
    d.mkdir(parents=True)
    base = {"runId": name, "target": "publisher", "answererModel": "sonnet",
            "phase": "baseline", "started": "2026-09-03T00:00:00Z",
            "datasetVersion": 13, "judgeVersion": 4, "judgeModel": "sonnet",
            "retrievalMode": "semantic", "heldOut": []}
    base.update(cfg)
    (d / "run.json").write_text(json.dumps(base))
    lines = [json.dumps({"kind": "score", "qid": q, "sample": None,
                         "phase": "baseline", "verdict": v, "reason": "",
                         "golden_revision": (revisions or {}).get(q)})
             for q, v in scores.items()]
    lines += [json.dumps({"kind": "attempt", "qid": q, "sample": None,
                          "phase": "baseline", "cost_usd": 0.1,
                          "submitted": True, "final_query": "run: x",
                          "answer_text": "a", "transcriptPath": "t",
                          "question_sha": (shas or {}).get(q)})
              for q in scores]
    (d / "events.jsonl").write_text("\n".join(lines) + "\n")
    return d


class Gate(unittest.TestCase):
    def test_unreported_arms_on_two_targets_are_refused_and_on_one_target_compared_with_a_note(self):
        # Two hosted-style runs: no mode, no models. Across two targets the flips could be the engine's.
        a = {"retrievalMode": "unreported", "target": "platform"}
        b = {"retrievalMode": "unreported", "target": "local"}
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(ft.retrieval_gate(a, b, "a", "b", False), 2)
            self.assertEqual(ft.retrieval_gate(a, b, "a", "b", True), 0)
        self.assertIn("different engines", out.getvalue())
        self.assertIn("a reported no mode, retrievalModel, retrievalJudgeModel", out.getvalue())
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(ft.retrieval_gate(a, {**a}, "a", "b", False), 0)
        self.assertIn("Both ran on one engine", out.getvalue())
        # Every model and mode reported: no note.
        named = {"retrievalMode": "semantic", "retrievalModel": "e@512", "retrievalJudgeModel": "m", "target": "local"}
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(ft.retrieval_gate(named, dict(named), "a", "b", False), 0)
        self.assertNotIn("reported no", out.getvalue())

    def test_matching_semantic_passes(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "semantic"},
                                           {"retrievalMode": "semantic"},
                                           "a", "b", False), 0)

    def test_differing_modes_fail(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "semantic"},
                                           {"retrievalMode": "lexical"},
                                           "a", "b", False), 2)

    def test_mixed_on_one_side_fails_even_when_equal(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "mixed"},
                                           {"retrievalMode": "mixed"},
                                           "a", "b", False), 2)

    def test_two_mixed_arms_are_refused_for_the_right_reason(self):
        # Refusing is right -- a mixed arm is not a measurement whatever the
        # other arm did -- but the message said "retrieval differs: a mixed,
        # b mixed", which reads as a contradiction. The reason is the
        # actionable part.
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = ft.retrieval_gate({"retrievalMode": "mixed"},
                                     {"retrievalMode": "mixed"},
                                     "a", "b", False)
        self.assertEqual(code, 2)
        self.assertIn("both arms changed retriever mid-run", buf.getvalue())
        # The embedding provider is not the fix here: it answered, and
        # changed its mind mid-run.
        self.assertNotIn("Fix the embedding provider", buf.getvalue())
        self.assertNotIn("retrieval differs", buf.getvalue())

    def test_a_genuine_difference_still_says_so(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            ft.retrieval_gate({"retrievalMode": "mixed"},
                              {"retrievalMode": "semantic"}, "a", "b", False)
        self.assertIn("retrieval differs", buf.getvalue())

    def test_override_reports_instead_of_failing(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "semantic"},
                                           {"retrievalMode": "lexical"},
                                           "a", "b", True), 0)

    def test_both_lexical_is_allowed_and_said_so(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "lexical"},
                                           {"retrievalMode": "lexical"},
                                           "a", "b", False), 0)

    def test_unrecorded_mode_is_reported_not_refused(self):
        # Refusing every run written before the harness recorded this would
        # make the gate unusable rather than safe.
        self.assertEqual(ft.retrieval_gate({}, {}, "a", "b", False), 0)

    def test_an_arm_with_unavailable_searches_is_refused(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "semantic"},
                                           {"retrievalMode": "unavailable"},
                                           "a", "b", False), 2)

    def test_two_unavailable_arms_are_refused_not_called_equal(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "unavailable"},
                                           {"retrievalMode": "unavailable"},
                                           "a", "b", False), 2)

    def test_unavailable_can_be_reported_anyway_when_asked(self):
        self.assertEqual(ft.retrieval_gate({"retrievalMode": "unavailable"},
                                           {"retrievalMode": "semantic"},
                                           "a", "b", True), 0)


class RetrievalPinsGate(unittest.TestCase):
    PINS = {"retrievalModel": "e@512", "retrievalJudgeModel": "openai/m",
            "target": "local"}

    def gate(self, a, b, allow=False):
        with contextlib.redirect_stdout(io.StringIO()):
            return ft.retrieval_pins_gate(a, b, "a", "b", allow)

    def test_the_same_retriever_passes(self):
        self.assertEqual(self.gate(self.PINS, dict(self.PINS)), 0)

    def test_a_difference_in_any_pin_is_refused(self):
        for key, other in (("retrievalModel", "e@256"),
                           ("retrievalJudgeModel", "off"),
                           ("target", "platform")):
            with self.subTest(key=key):
                self.assertEqual(
                    self.gate(self.PINS, {**self.PINS, key: other}), 2)

    def test_a_server_that_changed_release_during_a_run_is_refused_even_against_itself(self):
        moved = {**self.PINS, "serverRelease": "0.30.0 then 0.31.0"}
        for other in (moved, {**self.PINS, "serverRelease": "0.30.0"}, self.PINS):
            self.assertEqual(self.gate(moved, dict(other)), 2)
        self.assertEqual(self.gate(moved, dict(moved), True), 0)

    def test_a_run_whose_calls_disagreed_is_refused_even_against_itself(self):
        mixed = {**self.PINS, "retrievalModel": ["e@256", "e@512"]}
        self.assertEqual(self.gate(mixed, dict(mixed)), 2)

    def test_an_unrecorded_pin_is_reported_not_refused(self):
        self.assertEqual(self.gate({}, self.PINS), 0)

    def test_override_reports_instead_of_failing(self):
        self.assertEqual(
            self.gate(self.PINS, {**self.PINS, "target": "platform"}, True), 0)


class Main(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_main(self, *args: str) -> int:
        argv = sys.argv
        sys.argv = ["flip_table.py", *args]
        try:
            return ft.main()
        finally:
            sys.argv = argv

    def test_an_aa_pair_exits_zero(self):
        s = {"q1": "match", "q2": "no_match"}
        a = write_run(self.tmp, "aa-1", s)
        b = write_run(self.tmp, "aa-2", s)
        self.assertEqual(self.run_main("--a", str(a), "--b", str(b)), 0)

    def test_two_query_replays_set_aside_a_query_whose_data_moved_as_the_replay_does(self):
        from query_replay_test import result

        def replay(name, rows, counts, compare=None):
            d = self.tmp / name
            d.mkdir()
            (d / "run.json").write_text(json.dumps({"phase": "query-replay", "latencyBand": 0.2}))
            (d / "results.jsonl").write_text("".join(json.dumps({"served_from": ["none"], **r}) + "\n" for r in rows))
            (d / "summary.json").write_text(json.dumps({"source_rows": counts,
                                                         **({"compare": compare} if compare else {})}))
            return d
        a = replay("p-1", [result("q1", 100, "s1", source="orders"), result("q2", 100, "s1", source="users")],
                   {"orders": 500, "users": 9})
        b = replay("p-2", [result("q1", 100, "s2", source="orders"), result("q2", 100, "s1", source="users")],
                   {"orders": 520, "users": 9})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = self.run_main("--a", str(a), "--b", str(b))
        # orders moved, so q1's other rows are set aside, not a changed answer.
        self.assertEqual(rc, 0, out.getvalue())
        self.assertIn("source's data moved between the two replays", out.getvalue())
        # A replay compared with this one as it ran: its recorded comparison is the one shown.
        c = replay("p-3", [], {}, compare={"baseline": "p-1", "compared": 0, "rows_changed": [], "broke": [],
                                           "unstable": [], "query_changed": [], "faster": [], "slower": [],
                                           "within_band": 0, "band": 0.2, "min_delta_ms": 10.0,
                                           "blocked": True})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = self.run_main("--a", str(a), "--b", str(c))
        self.assertEqual(rc, 1)
        self.assertIn("the comparison recorded when the newer replay ran", out.getvalue())

    def test_a_retrieval_mismatch_exits_two(self):
        s = {"q1": "match"}
        a = write_run(self.tmp, "r-1", s)
        b = write_run(self.tmp, "r-2", s, retrievalMode="lexical")
        self.assertEqual(self.run_main("--a", str(a), "--b", str(b)), 2)

    def test_a_retrieval_model_mismatch_exits_two(self):
        s = {"q1": "match"}
        a = write_run(self.tmp, "m-1", s, retrievalModel="e@512",
                      retrievalJudgeModel="off")
        b = write_run(self.tmp, "m-2", s, retrievalModel="e@256",
                      retrievalJudgeModel="off")
        self.assertEqual(self.run_main("--a", str(a), "--b", str(b)), 2)

    def test_case_set_mismatch_still_exits_one(self):
        a = write_run(self.tmp, "c-1", {"q1": "match"})
        b = write_run(self.tmp, "c-2", {"q2": "match"})
        self.assertEqual(self.run_main("--a", str(a), "--b", str(b)), 1)


class Slice(unittest.TestCase):
    """A targeted run compared against the same cases of a stored full run."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set = self.tmp / "set"
        self.set.mkdir()
        cases = [{"qid": "q1", "tags": ["join"]}, {"qid": "q2", "tags": ["join"]},
                 {"qid": "q3", "tags": ["time"]}]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        (self.set / "slices.json").write_text('{"joins": {"tags": ["join"]}}')
        self.full = write_run(self.tmp, "full", {"q1": "no_match", "q2": "match", "q3": "match"})

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_main(self, *args: str) -> tuple[int, str]:
        argv, out = sys.argv, io.StringIO()
        sys.argv = ["flip_table.py", *args]
        try:
            with contextlib.redirect_stdout(out):
                return ft.main(), out.getvalue()
        finally:
            sys.argv = argv

    def test_without_a_slice_a_subset_run_is_refused(self):
        part = write_run(self.tmp, "part", {"q1": "match", "q2": "match"})
        self.assertEqual(self.run_main("--a", str(self.full), "--b", str(part))[0], 1)

    def test_a_slice_limits_both_runs_to_its_cases(self):
        part = write_run(self.tmp, "part", {"q1": "match", "q2": "match"})
        code, out = self.run_main("--a", str(self.full), "--b", str(part),
                                  "--set", str(self.set), "--slice", "joins")
        self.assertEqual(code, 0)
        self.assertIn("limited to joins: 2 case(s)", out)
        self.assertIn("2 cases, 2 scored in both", out)
        self.assertIn("flipped                  1", out)

    def test_a_held_out_question_is_counted_and_never_named(self):
        """The agent that conducts a run reads this output: it named every held-out question that flipped, with
        both of its queries."""
        base = {"q1": "match", "q2": "no_match", "h1": "match", "h2": "no_match"}
        a = write_run(self.tmp, "a", {**base, "h3": "match"}, revisions={"h3": 1}, heldOut=["h1", "h2", "h3"])
        then = {"q1": "no_match", "q2": "match", "h1": "no_match", "h2": "match", "h3": "match"}
        b = write_run(self.tmp, "b", then, revisions={"h3": 2}, heldOut=["h1", "h2", "h3"])
        b2 = write_run(self.tmp, "b2", then, revisions={"h3": 2}, heldOut=["h1", "h2", "h3"])
        for d in (a, b, b2):  # each question's own query, so a held-out one's would show
            f = d / "events.jsonl"
            f.write_text("".join(json.dumps({**json.loads(x), "final_query": f"run: {json.loads(x)['qid']}_{d.name}"})
                                 + "\n" for x in reversed(f.read_text().splitlines())))
        argv = ["--a", str(a), "--b", str(b), "--b2", str(b2), "--targets", "q2,h2", "--noise-band", "0"]
        out = self.run_main(*argv)[1]
        self.assertNotRegex(out, r"h[123]\b|h[123]_")
        self.assertIn("  1 held out\n", out)
        self.assertIn("run: q1_a", out)
        self.assertRegex(out, r"FIXED +q2")
        self.assertIn("4 cases, 4 scored in both", out)
        # Runs made before they recorded it, and no set: nothing is named. The set says it for them.
        for d in (a, b, b2):
            meta = json.loads((d / "run.json").read_text())
            del meta["heldOut"]
            (d / "run.json").write_text(json.dumps(meta))
        self.assertNotRegex(self.run_main(*argv)[1], r"[qh][123]\b")
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": "holdout" if q[0] == "h" else "dev"})
                                                      + "\n" for q in then))
        self.assertEqual(self.run_main(*argv, "--set", str(self.set))[1], out)

    def test_a_run_missing_part_of_the_slice_is_refused(self):
        part = write_run(self.tmp, "part", {"q1": "match"})
        code, out = self.run_main("--a", str(self.full), "--b", str(part),
                                  "--set", str(self.set), "--tag", "join")
        self.assertEqual(code, 1)
        self.assertIn("part: q2", out)

    def test_a_slice_needs_the_set(self):
        self.assertEqual(self.run_main("--a", str(self.full), "--b", str(self.full),
                                       "--slice", "joins")[0], 2)

    def test_a_case_whose_key_moved_is_set_aside_not_flipped(self):
        a = write_run(self.tmp, "ra", {"q1": "no_match", "q2": "match"},
                      revisions={"q1": 1, "q2": 1}, shas={"q1": "x", "q2": "y"})
        b = write_run(self.tmp, "rb", {"q1": "match", "q2": "match"},
                      revisions={"q1": 2, "q2": 1}, shas={"q1": "x", "q2": "y"})
        code, out = self.run_main("--a", str(a), "--b", str(b))
        self.assertEqual(code, 0)
        self.assertIn("q1: golden revision 1 -> 2", out)
        self.assertIn("1 cases, 1 scored in both", out)
        self.assertIn("flipped                  0", out)

    def test_a_slice_band_says_it_is_only_for_that_slice(self):
        part = write_run(self.tmp, "part", {"q1": "match", "q2": "match"})
        _, out = self.run_main("--a", str(self.full), "--b", str(part), "--set", str(self.set),
                               "--slice", "joins", "--calibration")
        self.assertIn("Slice: `joins`, 2 cases. Quote this band only for runs of this same slice", out)

    def test_an_unrecorded_field_is_not_a_difference(self):
        self.assertEqual(ft.incomparable({"q": {"question_sha": "x", "golden_revision": None}},
                                         {"q": {"question_sha": None, "golden_revision": 3}}), {})
        self.assertEqual(ft.incomparable({"q": {"question_sha": "x"}}, {"q": {"question_sha": "z"}}),
                         {"q": "question x -> z"})


class Calibration(unittest.TestCase):
    def test_block_names_every_pin_and_the_flip_count(self):
        cfg = {"datasetVersion": 13, "judgeVersion": 4, "rubricSha": "abc",
               "answererModel": "sonnet", "judgeModel": "sonnet",
               "answererManifest": "analysis-plugin", "datasetSha": "d1",
               "retrievalMode": "semantic"}
        block = ft.calibration_block(cfg, cfg, "aa-1", "aa-2", 45, 46, 47, 2)
        for pin in ft.COMPARABLE:
            self.assertIn(pin, block)
        self.assertIn("Flips: 2", block)
        self.assertIn("47 cases", block)

    def test_a_differing_pin_shows_both_values(self):
        block = ft.calibration_block({"judgeModel": "sonnet"},
                                     {"judgeModel": "opus"},
                                     "a", "b", 1, 1, 1, 0)
        self.assertIn("sonnet / opus", block)


class CompletenessNote(unittest.TestCase):
    """The asymmetry between two arms' unscored cases, reported not refused.

    This replaced a refusal that was based on a false claim: that a case one
    arm excluded "reads as a flip". It cannot. A flip needs a real pass or fail
    on BOTH sides, so a null verdict on either lands in `unscored` and counts
    toward no flip. Refusing a 99-versus-100 pair discarded 99 good
    comparisons to avoid a distortion that was not there.
    """

    def verdicts(self, **qids):
        return {q: {"verdict": v, "passed": p, "outcome": "x", "reason": "",
                    "confidence": None}
                for q, (v, p) in qids.items()}

    def test_an_excluded_case_cannot_become_a_flip(self):
        # The claim the refusal rested on, tested directly against the pairing
        # rule the report uses.
        A = self.verdicts(q1=("match", True), q2=(None, None))
        B = self.verdicts(q1=("match", True), q2=("no_match", False))
        shared = sorted(A)
        a_only = [q for q in shared if A[q]["passed"] and B[q]["passed"] is False]
        b_only = [q for q in shared if A[q]["passed"] is False and B[q]["passed"]]
        unscored = [q for q in shared
                    if A[q]["passed"] is None or B[q]["passed"] is None]
        self.assertEqual(a_only + b_only, [])
        self.assertEqual(unscored, ["q2"])

    def test_it_never_refuses(self):
        A = self.verdicts(q1=("match", True), q2=(None, None))
        B = self.verdicts(q1=("match", True), q2=("no_match", False))
        self.assertEqual(
            ft.completeness_note({"status": "incomplete", "truncated": ["q2"]},
                                 {"status": "complete"}, "a", "b", A, B), 0)

    def test_two_complete_arms_say_nothing(self):
        A = B = self.verdicts(q1=("match", True))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            ft.completeness_note({}, {}, "a", "b", A, B)
        self.assertEqual(out.getvalue(), "")

    def test_it_names_the_cases_and_why(self):
        A = self.verdicts(q1=("match", True), q2=(None, None))
        B = self.verdicts(q1=("match", True), q2=("no_match", False))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            ft.completeness_note({"truncated": ["q2"]}, {}, "arm-a", "arm-b",
                                 A, B)
        body = out.getvalue()
        self.assertIn("arm-a left 1 case(s) unscored", body)
        self.assertIn("1 truncated", body)
        self.assertIn("q2", body)
        # The caveat that is actually true: the dropped cases are the long ones.
        self.assertIn("BECAUSE it ran long", body)

    def test_a_failed_answer_is_named_as_failed(self):
        # The third void (measure_rules.voided_in_run), not "unscored".
        A = self.verdicts(q1=("match", True), q2=(None, None))
        B = self.verdicts(q1=("match", True), q2=("no_match", False))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            ft.completeness_note({"failed": ["q2"]}, {}, "arm-a", "arm-b", A, B)
        self.assertIn("(1 failed): q2", out.getvalue())

    def test_an_unsure_answer_is_named_and_not_blamed_on_truncation(self):
        A = self.verdicts(q1=("match", True), q2=("needs_human", None))
        B = self.verdicts(q1=("match", True), q2=("match", True))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            ft.completeness_note({}, {}, "arm-a", "arm-b", A, B)
        body = out.getvalue()
        self.assertIn("(1 needs_human): q2", body)
        self.assertNotIn("truncates", body)

    def test_the_answerer_model_is_already_a_pin(self):
        # Not this note's job, and worth pinning so nobody adds a second
        # mechanism: an arm on one model against another is already reported
        # as a differing pin. That was the largest uncontrolled variable in the
        # run this came from.
        self.assertIn("answererModel", ft.COMPARABLE)


class Outcome(unittest.TestCase):
    def test_unsure_is_neither(self):
        self.assertEqual(ft.outcome("needs_human"), "neither")

    def test_an_unknown_verdict_is_never_a_fail(self):
        self.assertEqual(ft.outcome("invented"), "neither")

class CountsTowardScore(unittest.TestCase):
    """One rule, three readers, because two of them had drifted.

    `run_baseline.py` dropped a `verified_wrong` golden before counting and
    `eval_run.malloy` did not, while the package's own doc comment on
    `judge_doubt` said it did. On a real 13-case run with one such golden the
    printed rate read 91.67% and the notebook's `pass_rate` read 92.31%, off
    the same rows, with nothing to say which was right.
    """

    def test_a_verified_wrong_golden_leaves_the_aggregates(self):
        self.assertFalse(ft.counts({"judge_doubt": "verified_wrong"}))

    def test_every_other_status_counts(self):
        for s in ("verified", "verified_benign", "suspect", "provisional",
                  "ambiguous", "invalid"):
            with self.subTest(status=s):
                self.assertTrue(ft.counts({"judge_doubt": s}))

    def test_an_absent_status_counts(self):
        # A run predating judge_doubt must not silently lose every case.
        self.assertTrue(ft.counts({"judge_doubt": None}))

    def test_run_baseline_reads_this_rule_rather_than_restating_it(self):
        src = (pathlib.Path(__file__).resolve().parent
               / "run_baseline.py").read_text()
        # The AGGREGATE site reads the helper. The other `verified_wrong`
        # test in that file is a different question -- whether a case is
        # scorable at all, from the golden's own status, before an attempt --
        # and is correctly separate.
        # Now score_rules.tally, which reads score_rules.counts.
        self.assertIn("score_rules.tally(", src)
        self.assertNotIn('v.get("judge_doubt") == "verified_wrong"', src)

    def test_the_flattener_writes_it_as_a_column(self):
        src = (pathlib.Path(__file__).resolve().parent
               / "build_run_package.py").read_text()
        self.assertIn('"counts": counts(s)', src)
        self.assertIn('"counts", "reason"', src)

    def test_the_malloy_measures_filter_on_that_column(self):
        malloy = (pathlib.Path(__file__).resolve().parent.parent
                  / "templates" / "eval-run-package" / "eval_run.malloy.tmpl").read_text()
        for m in ("confident_count", "passed", "failed", "needs_human"):
            line = next(l for l in malloy.splitlines()
                        if l.strip().startswith(f"{m} is count()"))
            self.assertIn("counts::string = 'true'", line, f"{m} does not exclude it")
        # Written as a string because flatten() serialises a bool that way.
        self.assertIn("public: counts", malloy)

class DisagreementSet(unittest.TestCase):
    """A flip is a matched pair, and the table has to print the pair.

    The count says a case moved; the two queries say what moved it. On a real
    set five flips over 28 cases read as an 18% churn rate and were one
    question asked two ways, the wrong idiom returning 2 rows against 443.
    That took a day of transcript reading because this table printed only the
    verdicts.
    """

    def test_it_prints_both_queries(self):
        out = ft.query_diff({"final_query": "run: a -> { x }"},
                            {"final_query": "run: b -> { y }"}, "arm1", "arm2")
        self.assertIn("run: a -> { x }", out)
        self.assertIn("run: b -> { y }", out)
        self.assertIn("arm1", out)
        self.assertIn("arm2", out)

    def test_an_identical_query_is_called_out_as_a_different_finding(self):
        q = "run: same -> { x }"
        out = ft.query_diff({"final_query": q}, {"final_query": q}, "a", "b")
        self.assertIn("SAME query", out)
        self.assertIn("downstream", out)

    def test_the_same_text_under_other_givens_is_not_the_same_query(self):
        q = "run: same -> { x }"
        out = ft.query_diff({"final_query": q, "final_givens": {"r": "West"}},
                            {"final_query": q, "final_givens": {"r": "East"}},
                            "a", "b")
        self.assertNotIn("SAME query", out)
        self.assertIn('givens: {"r": "West"}', out)
        self.assertIn('givens: {"r": "East"}', out)

    def test_a_missing_query_says_so_rather_than_printing_nothing(self):
        out = ft.query_diff({}, {}, "a", "b")
        self.assertIn("neither arm recorded", out)

    def test_one_side_missing_still_shows_the_other(self):
        out = ft.query_diff({"final_query": "run: a"}, {}, "a", "b")
        self.assertIn("run: a", out)

    def test_verdicts_carries_the_final_query(self):
        run = pathlib.Path(tempfile.mkdtemp()) / "r"
        run.mkdir()
        (run / "events.jsonl").write_text(
            json.dumps({"kind": "attempt", "qid": "q1",
                        "final_query": "run: flights -> { x }",
                        "final_givens": {"r": "West"}}) + "\n" +
            json.dumps({"kind": "score", "qid": "q1", "verdict": "match"}) + "\n")
        v = ft.verdicts(run)
        self.assertEqual(v["q1"]["final_query"], "run: flights -> { x }")
        self.assertEqual(v["q1"]["final_givens"], {"r": "West"})

    def test_a_run_with_no_attempt_event_still_scores(self):
        # Older runs, and a --rebuild that wrote scores only.
        run = pathlib.Path(tempfile.mkdtemp()) / "r"
        run.mkdir()
        (run / "events.jsonl").write_text(
            json.dumps({"kind": "score", "qid": "q1", "verdict": "match"}) + "\n")
        v = ft.verdicts(run)
        self.assertTrue(v["q1"]["passed"])
        self.assertIsNone(v["q1"]["final_query"])

if __name__ == "__main__":
    unittest.main()


class PinReport(unittest.TestCase):
    def test_a_model_edit_with_its_version_bump_is_one_change(self):
        a = {"modelGitSha": "aaa", "packageVersion": {"baseVersion": "1.0.0"}}
        b = {"modelGitSha": "bbb", "packageVersion": {"baseVersion": "1.1.0"}}
        text = "\n".join(ft.pin_report(a, b))
        self.assertIn("Only the model changed", text)
        self.assertNotIn("More than one", text)

    def test_one_other_pin_is_named(self):
        text = "\n".join(ft.pin_report({"judgeModel": "sonnet"}, {"judgeModel": "opus"}))
        self.assertIn("Only judgeModel changed", text)

    def test_the_model_and_another_pin_together_cannot_be_attributed(self):
        text = "\n".join(ft.pin_report({"modelGitSha": "a", "judgeModel": "sonnet"},
                                        {"modelGitSha": "b", "judgeModel": "opus"}))
        self.assertIn("More than one thing changed", text)

    def test_a_set_edit_is_compared_case_by_case_not_a_second_change(self):
        text = "\n".join(ft.pin_report({"modelGitSha": "a", "datasetSha": "s1"},
                                        {"modelGitSha": "b", "datasetSha": "s2"}))
        self.assertIn("Only the model changed", text)
        self.assertIn("set aside", text)
        self.assertNotIn("More than one", text)

    def test_identical_arms_say_nothing(self):
        self.assertEqual(ft.pin_report({"modelGitSha": "a"}, {"modelGitSha": "a"}), [])
