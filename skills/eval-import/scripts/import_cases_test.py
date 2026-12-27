#!/usr/bin/env python3
"""Tests for the import checks: what an imported key may claim, and whether a
question has been edited since it was sealed."""
import json
import re
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import import_cases as ic  # noqa: E402


def case(**over):
    base = {"qid": "q1", "question": "How many orders shipped late?",
            "split": "dev"}
    base.update(over)
    return base


def shaped(c):
    """A case whose golden is in the go-forward shape where the test does not
    say otherwise: an authority, definitions, and a rubric in parts. The
    shape's own findings are tested in TheShape."""
    g = c.get("golden")
    if isinstance(g, dict):
        g = {"authority": "data", "definitions": [], **g}
        if isinstance(g.get("rubric"), str):
            g["rubric"] = {"notes": g["rubric"]}
        c = {**c, "golden": g}
    return c


def findings(c):
    return ic.check_case(shaped(c), "cases.jsonl:1")[0]


def review(c):
    return ic.check_case(shaped(c), "cases.jsonl:1")[1]


class Tags(unittest.TestCase):
    """`patterns` and `family`, which the set audit reads, are checked for shape."""

    def test_good_tags_are_silent(self):
        self.assertEqual(findings(case(patterns=["rank", "season"], family="top-species")), [])

    def test_a_bad_patterns_value(self):
        for bad in ("rank", [], [""], [1]):
            [f] = findings(case(patterns=bad))
            self.assertIn("`patterns` must be a non-empty list", f)

    def test_an_empty_family(self):
        [f] = findings(case(family=" "))
        self.assertIn("`family` must be a name", f)


class TheSeal(unittest.TestCase):
    def test_a_matching_stamp_is_silent(self):
        q = "How many orders shipped late?"
        self.assertEqual(
            findings(case(questionSha=ic.sha256_text(q))), [])

    def test_an_edited_question_is_a_finding(self):
        # The audit this exists for narrowed four questions to match what the
        # answerer kept doing, three of them with the golden untouched.
        stamped = ic.sha256_text("the frequency distribution")
        got = findings(case(question="the reach frequency distribution",
                            questionSha=stamped))
        self.assertEqual(len(got), 1)
        self.assertIn("does not match its `questionSha`", got[0])

    def test_a_truncated_stamp_matches_by_prefix(self):
        # The ecommerce set writes sha256(question)[:16]. Comparing the full 64
        # read all 49 of its cases as edited questions, and check 6 runs before
        # every arm, so that false finding would have blocked every arm.
        q = "How many orders shipped late?"
        self.assertEqual(
            findings(case(questionSha=ic.sha256_text(q)[:16])), [])

    def test_a_truncated_stamp_still_catches_an_edit(self):
        stamped = ic.sha256_text("the frequency distribution")[:16]
        got = findings(case(question="the reach frequency distribution",
                            questionSha=stamped))
        self.assertEqual(len(got), 1)

    def test_a_stamp_that_is_not_a_prefix_at_all_is_a_finding(self):
        self.assertEqual(len(findings(case(questionSha="deadbeefdeadbeef"))), 1)

    def test_no_stamp_is_not_a_finding(self):
        # --stamp writes it. A set mid-import is not a broken set.
        self.assertEqual(findings(case()), [])

    def test_stamping_never_overwrites(self):
        with tempfile.TemporaryDirectory() as d:
            path = pathlib.Path(d) / "cases.jsonl"
            cases = [case(qid="a", questionSha="pinned-by-conversion"),
                     case(qid="b")]
            path.write_text("".join(json.dumps(c) + "\n" for c in cases))
            self.assertEqual(ic.stamp_cases(path, cases), 1)
            self.assertEqual(cases[0]["questionSha"], "pinned-by-conversion")
            self.assertEqual(cases[1]["questionSha"],
                             ic.sha256_text(cases[1]["question"]))


class WhatAnImportedKeyMayClaim(unittest.TestCase):
    def test_a_verified_value_needs_to_say_what_verified_it(self):
        got = findings(case(golden={"status": "verified", "kind": "scalar",
                                    "value": {"answer": 4200000}}))
        self.assertEqual(len(got), 1)
        self.assertIn("Nothing an import can do makes a value verified", got[0])

    def test_a_value_of_zero_is_still_a_value(self):
        # `if golden.get("value")` would have let 0 through as no golden at all.
        got = findings(case(golden={"status": "verified", "kind": "scalar",
                                    "value": {"answer": 0}}))
        self.assertEqual(len(got), 1)

    def test_a_bare_scalar_is_refused_with_the_shape_to_use(self):
        # verify_goldens can only pair a value with a query column by name;
        # a bare number failed there, after both servers were up.
        got = findings(case(golden={"status": "provisional", "kind": "scalar",
                                    "value": 1830000}))
        self.assertEqual(len(got), 1)
        self.assertIn('Fix: `"value": {"<column>": 1830000}`', got[0])

    def test_a_one_row_list_is_refused_with_that_row_as_the_fix(self):
        # The rows a query returns, pasted whole: the fix is the row itself,
        # which already names the column. "answer" there failed the value
        # check, which pairs by the query's own column name.
        got = findings(case(golden={"status": "provisional", "kind": "scalar",
                                    "value": [{"orders": 54571}]}))
        self.assertEqual(len(got), 1)
        self.assertIn('Fix: `"value": {"orders": 54571}`', got[0])

    def test_an_explicit_null_value_is_not_a_value(self):
        # How the ecommerce set's four refusal cases say "no number".
        self.assertFalse(ic.holds_value({"kind": "scalar", "value": None}))
        self.assertTrue(ic.holds_value({"kind": "scalar", "value": 0}))

    def test_criteria_are_verified_on_arrival(self):
        self.assertEqual(findings(case(golden={
            "status": "verified", "kind": "criteria",
            "verifiedBy": "authored_criteria",
            "rubric": "Breaks the total out by region."})), [])

    def test_criteria_holding_a_number_must_be_split(self):
        got = findings(case(golden={
            "status": "verified", "kind": "criteria", "value": {"answer": 4200000},
            "rubric": "Should be about 4.2M, broken out by region."}))
        self.assertTrue(any("split it" in f for f in got))

    def test_criteria_with_no_clauses_has_no_key(self):
        got = findings(case(golden={"status": "verified", "kind": "criteria",
                                    "verifiedBy": "authored_criteria"}))
        self.assertTrue(any("golden.rubric" in f for f in got))

    def test_an_authored_query_claim_needs_the_query(self):
        got = findings(case(golden={"status": "provisional", "kind": "scalar",
                                    "value": {"answer": 12}, "verifiedBy": "authored_query"}))
        self.assertEqual(len(got), 1)
        self.assertIn("canonicalQuery", got[0])

    def test_a_provisional_value_is_the_normal_import(self):
        self.assertEqual(findings(case(golden={
            "status": "provisional", "kind": "scalar", "value": {"answer": 12},
            "canonicalQuery": "run: orders -> late_count",
            "verifiedBy": "authored_query"})), [])

    def test_an_unknown_status_is_a_finding(self):
        got = findings(case(golden={"status": "trusted", "kind": "scalar",
                                    "value": {"answer": 1}}))
        self.assertTrue(any("golden.status" in f for f in got))


class WhatIsReportedNotFailed(unittest.TestCase):
    def test_a_question_with_no_golden_is_a_case(self):
        self.assertEqual(findings(case()), [])
        self.assertTrue(any("no golden. A run does not answer it until it has a verified one" in r
                            for r in review(case())))

    def test_every_key_status_is_known_storage_included(self):
        # needs_review and repaired are what storage writes; a set pulled from
        # it holds them, and `R sample-logs keys` runs this check on that set.
        for st in ("verified", "provisional", "needs_review", "repaired", "invalid", "ambiguous",
                   "verified_wrong"):
            c = case(golden={"status": st, "kind": "criteria", "rubric": "names X"})
            self.assertEqual(findings(c), [], st)
        self.assertEqual(len(findings(case(golden={"status": "made_up", "kind": "criteria", "rubric": "x"}))), 1)

    def test_a_repaired_key_counts_as_scorable(self):
        out = ic.summarize([case(golden={"status": "repaired", "kind": "criteria", "rubric": "x"}),
                                      case(golden={"status": "needs_review", "kind": "criteria", "rubric": "x"})], 2)
        self.assertEqual(out[1], "  1 scorable now")
        self.assertIn("  1 waiting for a person's review (needs_review)", out)

    def test_expected_entities_are_left_alone(self):
        # Whether a required id exists is a question about the model, which
        # this script never reads. Warning anyway fired on 45 of 49 cases of a
        # mature set; verify_goldens.py check 5 takes --model and can answer.
        c = case(golden={"status": "provisional", "kind": "scalar", "value": {"answer": 1}},
                 expectedEntities={"required": ["field:orders:late_count"]})
        self.assertEqual(findings(c), [])
        self.assertEqual(review(c), [])


class SearchTargets(unittest.TestCase):
    """Optional golden search targets: shape only, never existence."""

    def test_a_case_without_them_is_unchanged(self):
        self.assertEqual(findings(case()), [])

    def test_a_well_formed_target_is_silent(self):
        c = case(searchTargets=[
            {"target_type": "measure", "search_text": "revenue",
             "expectedEntities": {
                 "required": ["measure:order_items:total_sales"]}},
            {"target_type": "dimension", "search_text": "category",
             "expectedEntities": {
                 "requiredAnyOf": [["dimension:order_items:category",
                                    "dimension:products:category"]]}},
            {"target_type": "source"}])
        self.assertEqual(findings(c), [])

    def test_a_type_the_server_rejects_is_a_finding(self):
        f = findings(case(searchTargets=[{"target_type": "metric",
                                          "search_text": "revenue"}]))
        self.assertIn("searchTargets[1]: `target_type` is 'metric'", f[0])

    def test_a_group_written_as_a_string_is_a_finding(self):
        f = findings(case(searchTargets=[
            {"target_type": "measure", "search_text": "revenue",
             "expectedEntities": {"requiredAnyOf": ["measure:a:b"]}}]))
        self.assertIn("a `requiredAnyOf` group is str", f[0])

    def test_an_id_that_is_not_kind_source_name_is_a_finding(self):
        f = findings(case(searchTargets=[
            {"target_type": "measure", "search_text": "revenue",
             "expectedEntities": {"required": ["total_sales"]}}]))
        self.assertIn("'total_sales' is not a kind:source:name id", f[0])

    def test_a_key_the_targets_own_type_cannot_return_is_a_finding(self):
        f = findings(case(searchTargets=[
            {"target_type": "dimension", "search_text": "revenue",
             "expectedEntities": {"required": ["measure:order_items:total_sales"]}}]))
        self.assertIn("a `dimension` target can never return "
                      "measure:order_items:total_sales", f[0])

    def test_an_absent_target_names_no_required_id_and_may_name_its_closest(self):
        self.assertEqual(findings(case(searchTargets=[
            {"target_type": "measure", "search_text": "net revenue", "tags": ["not-found"],
             "expectedEntities": {"absent": True, "closest": ["measure:order_items:total_sales"]}}])), [])
        f = findings(case(searchTargets=[
            {"target_type": "measure", "search_text": "net revenue",
             "expectedEntities": {"absent": True, "required": ["measure:order_items:total_sales"]}},
            {"target_type": "measure", "search_text": "revenue", "tags": "not-found",
             "expectedEntities": {"required": ["measure:order_items:total_sales"],
                                  "closest": ["measure:order_items:total_margin"]}}]))
        self.assertIn("`absent` says nothing in the model answers this target", f[0])
        self.assertIn("`tags` must be a list of strings", f[1])
        self.assertIn("`closest` is the near miss an `absent` target may return", f[2])

    def test_a_value_target_may_be_keyed_to_the_dimension_that_holds_the_value(self):
        """Publisher indexes no values, so it returns nothing for one; a host that does returns the dimension."""
        self.assertEqual(findings(case(searchTargets=[
            {"target_type": "dimensional_value", "search_text": "cancelled",
             "expectedEntities": {"required": ["dimension:order_items:status"]}}])), [])

    def test_a_group_with_one_returnable_member_is_fine(self):
        self.assertEqual(findings(case(searchTargets=[
            {"target_type": "measure", "search_text": "margin rate",
             "expectedEntities": {"requiredAnyOf": [[
                 "measure:order_items:margin_rate",
                 "view:order_items:brand_performance"]]}}])), [])


class Givens(unittest.TestCase):
    def test_a_case_names_its_givens_as_an_object(self):
        self.assertEqual(findings(case(givens={"REGION": "West"})), [])
        for wrong in ("REGION=West", ["REGION"], {}):
            self.assertIn("Invalid `givens`", findings(case(givens=wrong))[0])


class AMalformedSealIsItsOwnFinding(unittest.TestCase):
    """Malformed is a finding about the SET, not a harness that could not run.

    A stamp that arrived as a number raised `AttributeError` on `.startswith`,
    and `verify_goldens.py`'s top-level handler turns that into exit 3, "could
    not run" -- so a typo in one field read as the whole audit failing. A stamp
    shorter than the seal is the quieter half: the prefix comparison still
    succeeds, on fewer bits than the seal is worth, and reports clean.
    """

    def test_a_non_string_stamp_is_a_finding_not_a_crash(self):
        got = findings(case(questionSha=12345))
        self.assertTrue(any("questionSha" in f and "expected a hex" in f
                            for f in got), got)

    def test_a_truncated_stamp_is_a_finding(self):
        short = ic.sha256_text(case()["question"])[:4]
        got = findings(case(questionSha=short))
        self.assertTrue(any("at least" in f for f in got), got)

    def test_a_full_length_stamp_that_matches_is_clean(self):
        c = case()
        c["questionSha"] = ic.sha256_text(c["question"])[:16]
        self.assertEqual([f for f in findings(c) if "questionSha" in f], [])

    def test_a_malformed_stamp_does_not_also_report_drift(self):
        # One fact, one finding: the stamp cannot be compared, so saying the
        # question drifted as well would name an edit nobody made.
        got = [f for f in findings(case(questionSha=12345)) if "questionSha" in f]
        self.assertEqual(len(got), 1, got)


class RequiredFields(unittest.TestCase):
    def test_a_missing_split_says_why_it_matters(self):
        got = findings(case(split=None))
        self.assertTrue(any("not a holdout" in f for f in got))

    def test_a_blank_question_is_not_a_case(self):
        got = findings(case(question="   "))
        self.assertTrue(any("no `question`" in f for f in got))


class Counting(unittest.TestCase):
    def test_unparseable_lines_are_counted_not_swallowed(self):
        with tempfile.TemporaryDirectory() as d:
            path = pathlib.Path(d) / "cases.jsonl"
            path.write_text(json.dumps(case()) + "\n{oops\n"
                            + json.dumps(case(qid="q2")) + "\n")
            cases, f = ic.read_cases(path)
            self.assertEqual(len(cases), 2)
            self.assertEqual(len(f), 1)
            self.assertIn("cases.jsonl:2", f[0])

    def test_the_summary_leads_with_the_scorable_count(self):
        cases = [
            case(qid="a", golden={"status": "verified", "kind": "criteria",
                                  "rubric": "x"}),
            case(qid="b", golden={"status": "provisional", "kind": "scalar",
                                  "value": {"answer": 1}, "canonicalQuery": "run: x"}),
            case(qid="c", golden={"status": "provisional", "kind": "scalar",
                                  "value": {"answer": 2}}),
            case(qid="d"),
        ]
        out = ic.summarize(cases, lines=4)
        self.assertEqual(out[0], "4 cases from 4 lines")
        self.assertIn("1 scorable now", out[1])
        self.assertIn("2 provisional (1 with their query, 1 a number alone, "
                      "0 nothing to compare yet)", out[2])
        self.assertIn("1 no golden", out[3])

    def test_criteria_describing_an_underived_key_is_not_a_number(self):
        # A markdown thread arrives with clauses and no figures. Calling those
        # "numbers only" said we had a number we distrusted; we had nothing.
        out = ic.summarize([case(golden={
            "status": "provisional", "kind": "scalar",
            "rubric": "Top five by revenue, named."})], lines=1)
        self.assertIn("0 a number alone, 1 nothing to compare yet", out[2])

    def test_a_dropped_line_shows_in_the_headline(self):
        out = ic.summarize([case()], lines=50)
        self.assertEqual(out[0], "1 cases from 50 lines")


class VerifiedNeedsMoreThanTheirOwnQuery(unittest.TestCase):
    """"No golden holding a VALUE imports as `verified`" -- flatly.

    Gating the finding on a MISSING `verifiedBy` let through the one shape
    step 3 names explicitly: their query, their number, agreeing. Step 3 then
    says to keep that `provisional`, because the query ran against the model
    under test and a model bug would certify its own golden. So the validator
    accepted exactly what this skill forbids -- and that was the only route out
    of the provisional deadlock, which made it look like a feature.
    """

    def check(self, golden):
        f, _ = ic.check_case(
            shaped({"qid": "q", "question": "x", "split": "dev", "golden": golden}),
            "cases.jsonl:1")
        return f

    def test_their_query_agreeing_does_not_make_it_verified(self):
        f = self.check({"status": "verified", "kind": "scalar", "value": {"answer": 42},
                        "verifiedBy": "authored_query",
                        "canonicalQuery": "run: a"})
        self.assertTrue(f)
        self.assertIn("--promote", f[0])

    def test_a_bare_verified_claim_is_still_caught(self):
        self.assertTrue(
            self.check({"status": "verified", "kind": "scalar", "value": {"answer": 42}}))

    def test_a_truth_package_promotion_validates(self):
        # A mature set whose goldens were promoted has to keep validating, or the
        # rule would make the supported path unusable.
        for by in ("verify_goldens.py --promote",
                   "verify_goldens.py --refresh", "replay"):
            with self.subTest(by):
                self.assertFalse(
                    self.check({"status": "verified", "kind": "scalar",
                                "value": {"answer": 42}, "verifiedBy": by}))

    def test_provisional_with_their_query_is_the_right_shape(self):
        self.assertFalse(
            self.check({"status": "provisional", "kind": "scalar", "value": {"answer": 42},
                        "verifiedBy": "authored_query",
                        "canonicalQuery": "run: a"}))

    def test_criteria_verified_on_arrival_still_validates(self):
        self.assertFalse(
            self.check({"status": "verified", "kind": "criteria",
                        "rubric": "breaks the total out by region"}))



class StampingKeepsWhatItCannotRead(unittest.TestCase):
    def test_an_unparseable_line_survives_a_stamp_verbatim(self):
        # Reproduced by review: four lines in, one trailing-comma typo, three
        # lines out, and the finding named a line the author could no longer
        # open. The file is now rewritten from its own lines.
        with tempfile.TemporaryDirectory() as d:
            path = pathlib.Path(d) / "cases.jsonl"
            bad = '{"qid": "q3", "question": "broken",}'
            path.write_text(json.dumps(case(qid="q1")) + "\n"
                            + json.dumps(case(qid="q2")) + "\n"
                            + bad + "\n" + json.dumps(case(qid="q4")) + "\n")
            cases, findings = ic.read_cases(path)
            self.assertEqual(len(findings), 1)
            self.assertEqual(ic.stamp_cases(path, cases), 3)
            lines = path.read_text().splitlines()
            self.assertEqual(len(lines), 4)
            self.assertEqual(lines[2], bad)
            for i in (0, 1, 3):
                self.assertIn("questionSha", lines[i])
            self.assertEqual(json.loads(lines[3])["qid"], "q4")


class AnAmendmentKeepsTheQid(unittest.TestCase):
    """An author's amended question is a revision of the same case."""

    OLD = "How many orders shipped late?"
    NEW = "How many orders shipped late in 2024?"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.set = pathlib.Path(self.tmp.name)
        self.path = self.set / "cases.jsonl"
        sealed = case(question=self.OLD, questionSha=ic.sha256_text(self.OLD),
                      golden={"kind": "scalar", "value": {"n": 3}, "status": "verified",
                              "verifiedBy": "truth_package"})
        other = case(qid="q2", question="Which carrier is slowest?")
        self.path.write_text(json.dumps(sealed) + "\n" + json.dumps(other) + "\n")

    def tearDown(self):
        self.tmp.cleanup()

    def reword(self):
        lines = self.path.read_text().splitlines()
        c = json.loads(lines[0])
        c["question"] = self.NEW
        lines[0] = json.dumps(c)
        self.path.write_text("\n".join(lines) + "\n")

    def received(self, text):
        d = self.set / "as-received"
        d.mkdir(exist_ok=True)
        (d / "amended-2026-12-17.txt").write_text(f"Please change q1 to:\n  {text}\n")

    def test_an_amendment_bumps_the_revision_records_the_old_seal_and_demotes_the_golden(self):
        self.reword()
        self.received(self.NEW)
        said = ic.amend_case(self.set, self.path, "q1")
        self.assertIn("revision 2", said)
        cases, _ = ic.read_cases(self.path)
        c = next(x for x in cases if x["qid"] == "q1")
        self.assertEqual(c["question"], self.NEW)
        self.assertEqual(c["caseRevision"], 2)
        self.assertEqual(c["amendment"], {"fromQuestionSha": ic.sha256_text(self.OLD), "fromRevision": 1,
                                          "source": "as-received/amended-2026-12-17.txt"})
        self.assertTrue(ic.stamp_matches(c["questionSha"], self.NEW))
        self.assertEqual(c["golden"]["status"], "provisional")
        self.assertEqual([f for f in ic.check_case(c, "cases.jsonl:1")[0] if "questionSha" in f], [])
        self.assertEqual(json.loads(self.path.read_text().splitlines()[1])["qid"], "q2")

    def test_wording_nobody_sent_is_refused_and_nothing_is_written(self):
        self.reword()
        self.received("some other text entirely")
        before = self.path.read_text()
        with self.assertRaisesRegex(ValueError, "not a whole line of any file under as-received/"):
            ic.amend_case(self.set, self.path, "q1")
        self.assertEqual(self.path.read_text(), before)

    def test_a_verified_golden_of_any_kind_goes_back_to_provisional(self):
        """A criteria golden's rubric answered the old wording as surely as a value did."""
        lines = self.path.read_text().splitlines()
        c = json.loads(lines[0])
        c["golden"] = {"kind": "criteria", "rubric": "names the late orders", "status": "verified",
                       "verifiedBy": "authored_criteria"}
        lines[0] = json.dumps(c)
        self.path.write_text("\n".join(lines) + "\n")
        self.reword()
        self.received(self.NEW)
        ic.amend_case(self.set, self.path, "q1")
        cases, _ = ic.read_cases(self.path)
        self.assertEqual(next(x for x in cases if x["qid"] == "q1")["golden"]["status"], "provisional")

    def test_only_a_whole_line_of_a_file_other_than_the_original_proves_the_wording(self):
        """A cut-down question is part of a longer line; the original request holds the old wording too."""
        d = self.set / "as-received"
        d.mkdir()
        self.NEW = "How many orders shipped late?"[:-1]   # a cut-down wording: part of the old line
        self.reword()
        (d / "original.csv").write_text(f"qid,question\nq1,{self.OLD}\n")
        with self.assertRaisesRegex(ValueError, "not a whole line"):
            ic.amend_case(self.set, self.path, "q1")
        # On a line of its own, but in the file that also holds the old wording: still not the author's amendment.
        (d / "original.csv").write_text(f"{self.OLD}\n{self.NEW}\n")
        with self.assertRaisesRegex(ValueError, "not a whole line"):
            ic.amend_case(self.set, self.path, "q1")
        (d / "amended.txt").write_text(f"New wording for q1:\n{self.NEW}\n")
        self.assertIn("from as-received/amended.txt", ic.amend_case(self.set, self.path, "q1"))

    def test_another_cases_question_is_never_borrowed_as_an_amendment(self):
        """q2's question, written into q1 and into a file of its own, is q2's: the file holds another case's
        question, and so does any file that is q2's source."""
        self.NEW = "Which carrier is slowest?"   # q2's current question
        self.reword()
        self.received(self.NEW)
        with self.assertRaisesRegex(ValueError, "or another case's source"):
            ic.amend_case(self.set, self.path, "q1")
        # A real amendment in a file that is also another case's source (it holds q2's question) proves nothing.
        self.NEW = "How many orders shipped late in 2024?"
        self.reword()
        (self.set / "as-received" / "amended-2026-12-17.txt").write_text(
            f"{self.NEW}\nAnd q2 stays: Which carrier is slowest?\n")
        with self.assertRaisesRegex(ValueError, "or another case's source"):
            ic.amend_case(self.set, self.path, "q1")

    def test_an_unchanged_question_is_not_an_amendment(self):
        self.received(self.OLD)
        with self.assertRaisesRegex(ValueError, "still matches its seal"):
            ic.amend_case(self.set, self.path, "q1")

    def test_a_plain_restamp_still_leaves_the_old_seal_and_reports_the_edit(self):
        self.reword()
        cases, _ = ic.read_cases(self.path)
        self.assertEqual(ic.stamp_cases(self.path, cases), 1)  # q2 only
        c = next(x for x in cases if x["qid"] == "q1")
        self.assertEqual(c["questionSha"], ic.sha256_text(self.OLD))
        [f] = [f for f in ic.check_case(c, "cases.jsonl:1")[0] if "questionSha" in f]
        self.assertIn("--amend", f)


class TheSummarySums(unittest.TestCase):
    def _case(self, golden):
        return {"qid": "q", "question": "how many", "split": "dev",
                "golden": golden}

    def test_every_status_lands_on_exactly_one_line(self):
        cases = [
            self._case({"status": "verified", "kind": "scalar", "value": {"answer": 1},
                        "verifiedBy": "truth_package"}),
            self._case({"status": "provisional", "kind": "scalar", "value": {"answer": 2}}),
            self._case({"status": "invalid"}),
            self._case({"status": "ambiguous"}),
            self._case({"status": "verified_wrong", "kind": "scalar", "value": {"answer": 3}}),
            self._case({"status": "bogus"}),
            self._case(None),
        ]
        out = ic.summarize(cases, lines=len(cases))
        self.assertTrue(out[0].startswith("7 cases"))
        counted = 0
        for line in out[1:]:
            m = re.match(r"\s*(\d+) ", line)
            if m and "of those hold" not in line:
                counted += int(m.group(1))
        self.assertEqual(counted, 7)
        self.assertTrue(any("settled unscorable" in l for l in out))
        self.assertTrue(any("does not know" in l for l in out))

    def test_verified_wrong_validates_on_an_established_set(self):
        f, _ = ic.check_case(self._case({"status": "verified_wrong",
                                         "kind": "scalar", "value": {"answer": 3}}), "x:1")
        self.assertEqual([x for x in f if "golden.status" in x], [])

class TheShape(unittest.TestCase):
    """The go-forward golden: its authority, its definitions with their
    sources, its rubric in parts, and set.json's conventions linked to it."""

    CONV = [{"id": "summer", "term": "summer", "means": "25 May to 15 September",
             "source": {"document": "as-received/questions.md", "when": "2026-09-21"}, "questions": ["q1"]}]

    def golden(self, **over):
        g = {"status": "verified", "kind": "scalar", "value": {"sales": 1}, "verifiedBy": "verify_goldens.py --promote",
             "authority": "business_definition",
             "definitions": [{"term": "summer", "source": "attested", "convention": "summer"},
                             {"term": "sales", "source": "model", "field": "measure:orders:total_sales"}],
             "rubric": {"readings": [{"reading": "the summer window", "value": {"sales": 1}}],
                        "tolerance": {"relative": 0.001}, "traps": [{"name": "June to August", "why": "not the season"}]}}
        g.update(over)
        return g

    def found(self, **over):
        return ic.check_case(case(golden=self.golden(**over)), "cases.jsonl:1", self.CONV)[0]

    def gaps(self, **over):
        return ic.check_case(case(golden=self.golden(**over)), "cases.jsonl:1", self.CONV)[1]

    def test_a_golden_in_the_new_shape_is_silent(self):
        self.assertEqual(self.found(), [])

    def test_no_authority_is_listed_for_a_person_and_an_unknown_one_is_a_finding(self):
        g = self.golden()
        del g["authority"]
        found, [r] = ic.check_case(case(golden=g), "cases.jsonl:1", self.CONV)
        self.assertEqual(found, [])
        self.assertIn("it states no authority", r)
        [f] = self.found(authority="the boss")
        self.assertIn("is not one of data, model_definition", f)

    def test_a_part_marked_to_supply_is_listed_until_it_is_supplied(self):
        [r] = self.gaps(toSupply=["definitions"])
        self.assertIn("still to supply: the definitions it rests on", r)

    def test_an_attested_definition_must_name_a_convention_of_the_set(self):
        [f] = self.found(definitions=[{"term": "summer", "source": "attested", "convention": "winter"}])
        self.assertIn("names no convention of the set ('winter')", f)

    def test_a_business_definition_names_an_attested_definition(self):
        [f] = self.found(definitions=[{"term": "sales", "source": "model", "field": "measure:orders:total_sales"}])
        self.assertIn("names no attested definition", f)

    def test_a_prose_rubric_and_a_first_reading_that_is_not_the_value(self):
        [f] = self.found(rubric="Correct if it says 1.")
        self.assertIn("its rubric is prose, not parts", f)
        [f] = self.found(rubric={"readings": [{"reading": "x", "value": {"sales": 2}}]})
        self.assertIn("rubric.readings[0] is not the golden's value", f)

    def test_the_conventions_lists_are_written_from_the_goldens_and_checked(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            stale = [dict(self.CONV[0], questions=[])]
            (root / "set.json").write_text(json.dumps({"name": "s", "datasetVersion": 1, "conventions": stale}))
            (root / "cases.jsonl").write_text(json.dumps(case(golden=self.golden())) + "\n")
            argv = sys.argv
            try:
                sys.argv = ["import_cases.py", "--set", d]
                self.assertEqual(ic.main(), 1)       # the list is stale
                sys.argv = ["import_cases.py", "--set", d, "--stamp"]
                self.assertEqual(ic.main(), 0)       # --stamp writes it from the golden
            finally:
                sys.argv = argv
            self.assertEqual(json.loads((root / "set.json").read_text())["conventions"][0]["questions"], ["q1"])

    def test_a_convention_with_no_source_is_a_finding(self):
        got = ic.golden_rules.convention_findings([{"id": "summer", "means": "x"}], [])
        self.assertIn("does not say who or which document attested it", got[0])


if __name__ == "__main__":
    unittest.main()
