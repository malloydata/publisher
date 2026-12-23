"""Diagnose's rules, from their one home (boxes/diagnose_rules.py)."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import pathlib
import re
import unittest

from boxes import diagnose_rules as dr

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent
SKILLS = SCRIPTS.parent.parent


class Codes(unittest.TestCase):
    def test_rule_unwritten_is_stored_as_itself_not_other(self):
        # The hand copy in record.py had no RULE_UNWRITTEN, so it was stored as OTHER.
        import record_schema
        self.assertEqual(dr.CODES["RULE_UNWRITTEN"], "quality")
        self.assertIn("RULE_UNWRITTEN", record_schema.ISSUE_CODES)
        self.assertEqual(dr.stored_code("RULE_UNWRITTEN"), "RULE_UNWRITTEN")
        self.assertEqual(dr.stored_code("PERSIST-NOT-BUILT"), "OTHER")  # no old spellings kept
        self.assertEqual(dr.stored_code("NO-SUCH-CODE"), "OTHER")

    def test_each_code_has_one_kind(self):
        self.assertEqual({c for c, k in dr.CODES.items() if k == "performance"},
                         {"TABLE-REFUSED", "TABLE-NOT-BUILT", "SLOW-QUERY", "LIVE-FALLBACK",
                          "GATE-BLOCKED", "HOT-SOURCE"})
        # model-definition has a code now.
        self.assertEqual(dr.CODES["WRONG-DEFINITION"], "quality")
        self.assertTrue(dr.code_legal("SLOW-QUERY", "performance"))
        self.assertFalse(dr.code_legal("SLOW-QUERY", "quality"))

    def test_a_reply_off_the_lists_is_named(self):
        ok = {"component": "get_context/model", "owner": "model", "sufficiency": "sufficient",
              "primary_code": "MISSING"}
        self.assertEqual(dr.validate(ok), [])
        self.assertEqual(dr.validate({**ok, "primary_code": "SLOW-QUERY"}),
                         ["primary_code='SLOW-QUERY' (a performance code, not a quality one)"])
        self.assertEqual(dr.validate({**ok, "owner": "publisher"}),
                         ["owner='publisher' (a quality case's owner is one of model, package-skill, retrieval, "
                          "agent-skill, dataset)"])
        self.assertEqual(dr.validate({**ok, "owner": "none", "sufficiency": "partial"}),
                         ["owner='none'", "sufficiency='partial'"])

    def test_no_probe_means_unknown_sufficiency(self):
        self.assertEqual(dr.unprobed({"sufficiency": "sufficient", "probes": []})["sufficiency"], "unknown")
        probed = {"sufficiency": "sufficient", "probes": [{"why": "w"}]}
        self.assertIs(dr.unprobed(probed), probed)

    def test_no_second_copy_of_the_codes_or_owners(self):
        record = "".join((SCRIPTS / f).read_text() for f in ("record.py", "record_schema.py"))
        self.assertNotIn('ISSUE_CODES = ("', record)
        self.assertNotIn('FLIP_OWNER = {"', record)
        self.assertNotIn("READING_DIMENSIONS", record)
        diagnose = (SKILLS / "eval-diagnose" / "scripts" / "diagnose.py").read_text()
        self.assertNotIn("CODE_IN_TABLE", diagnose)
        self.assertNotIn('OWNERS = ("', diagnose)
        self.assertNotIn("def validate(", diagnose)
        triage = (SCRIPTS / "flip_triage.py").read_text()
        self.assertNotIn('DIMENSIONS = ("', triage)
        self.assertNotIn("def classify(", triage)

    def test_the_speed_findings_write_only_speed_codes(self):
        text = (SKILLS / "eval-diagnose" / "scripts" / "perf_findings.py").read_text()
        written = set(re.findall(r'(?:code, why = |primary_code=)"([A-Z-]+)"', text))
        self.assertEqual(written, {c for c, k in dr.CODES.items() if k == "performance"})

    def test_the_search_instruments_causes_use_the_lists(self):
        from boxes import diagnose_search
        for cause, (code, owner) in diagnose_search.CAUSES.items():
            self.assertIn(owner, dr.OWNERS_BY_KIND["quality"], cause)
            self.assertTrue(code == "" or dr.code_legal(code, "quality"), cause)
        for owner in dr.NEVER_ASKED_OWNER.values():
            self.assertIn(owner, dr.OWNERS_BY_KIND["quality"])

    def test_the_search_check_s_causes_are_the_one_list(self):
        from boxes import diagnose_search
        self.assertEqual(list(diagnose_search.CAUSES), list(dr.SEARCH_CAUSES))
        self.assertEqual(diagnose_search.HAZARD_CAUSE, dr.SEARCH_HAZARD_CAUSE)

    def test_a_search_edit_acts_on_a_cause_the_model_owns_and_the_search_check_can_see(self):
        self.assertEqual(dr.search_fixable("no_trace"), "")
        self.assertEqual(dr.search_fixable("sibling_won"), "")
        # A field no search asked for: the model's when a served field goes with it, else whoever chose
        # the searches (paid run 4: customer_id, and no answerer sent a dimension search).
        self.assertEqual(dr.search_owner("never_asked", "run", "dimension:s:name"), "model")
        why = dr.search_fixable("never_asked", dr.search_owner("never_asked", "run"))
        self.assertIn("not the model's to fix", why)
        self.assertIn("an answer run tests", why)
        self.assertEqual(dr.search_owner("never_asked", "set"), "dataset")
        # Paid run 7, item 9: the finding named as next is one a description can move. A field served
        # only under another source is not, and the words say what would move it.
        order = sorted(["sibling_won", "no_trace"], key=dr.search_edit_order)
        self.assertEqual(order, ["no_trace", "sibling_won"])
        self.assertIn("a description does not move it", dr.SEARCH_EDIT_JOINED)
        self.assertIn("--edit-kind structure", dr.SEARCH_EDIT_JOINED)

    def test_a_description_can_move_it_is_said_only_of_a_field_that_can_take_one(self):
        """Paid run 8, item 6: `created_at` is a column the model reads and does not declare. R show said
        "a description can move it" and named the finding as next after two kept edits."""
        # A field with its own #(doc), or one whose fields were never stored: the cause's own fix.
        for cause in ("no_trace", "ranked_below_cut", "not_indexed"):
            for described in (True, None):
                self.assertIn(dr.SEARCH_CAUSES[cause]["fix"], dr.search_edit_words(cause, described))
            column = dr.search_edit_words(cause, described=False, declared=False)
            self.assertIn("a description does not move it as the model stands", column)
            self.assertIn("a column the model reads and does not declare", column)
            self.assertIn("a dimension declared for it", column)
            self.assertIn("--edit-kind structure", column)
            self.assertFalse(dr.description_moves(cause, False, False))
            # Declared with no #(doc) yet: it takes one.
            self.assertIn("a description can move it: the model declares it", dr.search_edit_words(
                cause, described=False, declared=True))
            self.assertTrue(dr.description_moves(cause, False, True))
        # The model's files were not read: both cases are said, and nothing is claimed.
        unknown = dr.search_edit_words("no_trace", described=False, declared=None)
        self.assertIn("the record does not say whether the model declares it", unknown)
        self.assertNotIn("a description can move it", unknown)
        self.assertIn("declare a dimension for it", unknown)
        # The same field served on another source keeps its own words, whatever its facts.
        self.assertEqual(dr.search_edit_words("sibling_won", False, False), dr.SEARCH_EDIT_JOINED)
        # Not through a join: nothing to declare, and it says so.
        copy = dr.search_edit_words("sibling_won", True, True, joined=False)
        self.assertIn("one built on this one", copy)
        self.assertNotIn("a dimension declared for it", copy)
        self.assertFalse(dr.description_moves("sibling_won", True, True, False))
        # The next to aim at: one a description can move, then one that may or may not take one, then the rest.
        order = sorted([("no_trace", False, False),
                        ("no_trace", False, None), ("sibling_won", False, None),
                        ("no_trace", True, True)], key=lambda x: dr.search_edit_order(*x))
        self.assertEqual(order, [("no_trace", True, True),
                                 ("no_trace", False, None), ("sibling_won", False, None),
                                 ("no_trace", False, False)])


class Groups(unittest.TestCase):
    D = [{"qid": "a", "owner": "model", "primary_code": "MISSING"},
         {"qid": "b", "owner": "model", "primary_code": "MISSING"},
         {"qid": "c", "owner": "agent-skill", "primary_code": "SYNTAX", "component": "construction"}]

    def test_each_question_in_exactly_one_group_with_an_owner_it_holds(self):
        got, problems = dr.check_groups([
            {"cluster_id": "x", "qids": ["a", "b"], "owner": "retrieval"},
            {"cluster_id": "y", "qids": ["b", "z"], "owner": "model"}], self.D)
        self.assertEqual([(g["cluster_id"], g["qids"], g["owner"]) for g in got],
                         [("x", ["a", "b"], "model"), ("ungrouped-c", ["c"], "agent-skill")])
        self.assertEqual(problems, [
            "x: the grouping said owner 'retrieval', which none of its members holds; it is 'model', the owner "
            "its members hold",
            "y: b is already in an earlier group, so it is left out of this one",
            "y: z was not diagnosed, so it is left out of the group",
            "c was in no group, so it is a group of its own"])

    def test_owner_for_keeps_a_held_owner_and_breaks_ties_by_the_list(self):
        self.assertEqual(dr.owner_for("agent-skill", ["model", "agent-skill"]), "agent-skill")
        self.assertEqual(dr.owner_for("retrieval", ["agent-skill", "model"]), "model")
        self.assertEqual(dr.owner_for("model", []), "unknown")


class Standing(unittest.TestCase):
    def test_each_word_and_the_default(self):
        self.assertEqual([dr.standing({"standing": w}) for w in dr.STANDINGS], list(dr.STANDINGS))
        # A cluster that says nothing, or a word outside the three, was
        # routed to an edit before the field existed, and still is.
        for c in ({}, {"standing": None}, {"standing": "maybe"}):
            self.assertEqual(dr.standing(c), "primary")
        self.assertEqual(dr.NOT_ROOT_CAUSE, ("contributing", "unfalsified"))


class FindingKey(unittest.TestCase):
    def test_two_findings_of_one_code_about_different_fields_get_two_keys(self):
        a = dr.finding_key("t", "MISSING", "get_context/model", "orders:season")
        b = dr.finding_key("t", "MISSING", "get_context/model", "orders:region")
        self.assertNotEqual(a, b)
        self.assertEqual(a, dr.finding_key("t", "MISSING", "get_context/model", " Orders:Season "))

    def test_the_subject_of_an_issue(self):
        self.assertEqual(dr.subject_of({"subject": "summer"}), "summer")
        self.assertEqual(dr.subject_of({"issue_id": "run-1:season-window"}), "")


class Flips(unittest.TestCase):
    def test_every_flip_owner_is_on_the_one_list(self):
        self.assertEqual(set(dr.FLIP_OWNER), set(dr.FLIP_CLASSES))
        for cls, owner in dr.FLIP_OWNER.items():
            self.assertIn(owner, (*dr.OWNERS, ""), cls)
        self.assertEqual(dr.flip_owner("question_or_rubric"), "dataset")
        self.assertEqual(dr.flip_owner("run_failed"), "")

    def test_a_slip_needs_a_quote_and_run_failed_comes_only_from_the_record(self):
        self.assertEqual(dr.flip_class({"class": "answerer_slip", "dimension": "unit"}), ("model_ambiguous", "unit"))
        self.assertEqual(dr.flip_class({"class": "run_failed", "dimension": "x"}), ("", ""))
        self.assertTrue(dr.failed_run({"verdict": None, "judge_reason": "timeout"}))
        self.assertFalse(dr.failed_run({"verdict": None, "judge_reason": "golden_ambiguous"}))


class Unstable(unittest.TestCase):
    """A question right on some tries and not others is a failure with a
    finding: which half is flaky, worked out from the stored answers."""
    ROWS = [{"customer_id": 395, "full_name": "Aria Mensah", "total_sales": 7736.590000000001}]

    def tries(self, *xs):
        return [{"run": f"r{i}", "outcome": o, "rows": rows, "answer_text": text, "final_query": "run: x"}
                for i, (o, rows, text) in enumerate(xs)]

    def test_different_answers_make_the_answer_flaky(self):
        half, why = dr.unstable_half(self.tries(
            ("pass", self.ROWS, "Aria Mensah leads with $7,736.59."),
            ("fail", [{"full_name": "Mila Costa", "total_sales": 16235.55}], "Mila Costa leads with $16,235.55.")))
        self.assertEqual(half, "answer")
        self.assertIn("different", why)
        self.assertEqual((dr.UNSTABLE_CODE[half], dr.UNSTABLE_OWNER[half]), ("UNSTABLE-ANSWER", "model"))

    def test_the_same_answer_with_different_verdicts_makes_the_judge_flaky(self):
        half, why = dr.unstable_half(self.tries(
            ("pass", self.ROWS, "Aria Mensah leads with $7,736.59."),
            ("near", [dict(self.ROWS[0])], "Our best customer is Aria Mensah: $7,736.59.")))
        self.assertEqual(half, "judge")
        self.assertEqual((dr.UNSTABLE_CODE[half], dr.UNSTABLE_OWNER[half]), ("UNSTABLE-JUDGE", "dataset"))

    def test_a_small_whole_number_is_layout_not_a_key_figure(self):
        # The paid run's top region: the same result cells, and one answer also said "4 rows".
        rows = [{"region": "South", "total_sales": 781182.08}]
        half, _ = dr.unstable_half(self.tries(("pass", rows, "It has 4 rows. South: 781,182.08."),
                                              ("near", rows, "South: 781,182.08.")))
        self.assertEqual(half, "judge")
        self.assertEqual(dr.answer_figures("top 10, 4 rows, $7,736.59, 2025, 9.5%"), {"7736.59", "2025.00", "9.50"})

    def test_when_the_script_cannot_tell_it_says_so(self):
        # Half the figures shared: neither the same answer nor plainly another.
        half, why = dr.unstable_half(self.tries(("pass", None, "It is 7."), ("fail", None, "It is 7 or 8.")))
        self.assertEqual(half, "unknown")
        self.assertIn("could not tell", why)
        self.assertEqual(dr.UNSTABLE_CODE[half], "UNSTABLE-UNSORTED")
        # Nothing stored to compare: cannot tell either.
        self.assertEqual(dr.unstable_half(self.tries(("pass", None, ""), ("fail", None, "")))[0], "unknown")

    def test_an_answerer_slip_is_evidence_the_answer_is_flaky(self):
        tries = self.tries(("pass", None, "It is 7."), ("fail", None, "It is 7 or 8."))
        self.assertEqual(dr.unstable_half(tries, ["answerer_slip"])[0], "answer")
        self.assertEqual(dr.unstable_half(tries, ["model_ambiguous"])[0], "answer")
        # The stored answers say the same answer, the classifier says another: it cannot tell.
        same = self.tries(("pass", self.ROWS, "$7,736.59"), ("fail", self.ROWS, "$7,736.59"))
        self.assertEqual(dr.unstable_half(same)[0], "judge")
        self.assertEqual(dr.unstable_half(same, ["answerer_slip"])[0], "unknown")
        # A slip is no longer the agent's skills to ignore: the model's documentation is looked at first.
        self.assertEqual(dr.flip_owner("answerer_slip"), "model")

    # Paid run 8, item 2: the three tries of summer sales, as stored. Each led with the same figure. The
    # third also offered the figure without cancelled and returned lines, ran that as its last query, and
    # the judges were not sure. The finding said UNSTABLE-ANSWER, "different answers".
    SUMMER = [
        ("pass", [{"line_count": 3201, "realised_sales": 243317.77, "total_sales": 267422.53}],
         "Summer 2025 sales were **$267,422.53** (`total_sales`). That covers 3,201 order lines placed between "
         "25 May and 15 September 2025. Excluding cancelled and returned lines, realised revenue is $243,317.77."),
        ("pass", [{"order_count": 1392, "realised_sales": 243317.77, "total_sales": 267422.53}],
         "Run both readings. **Summer 2025 sales were $267,422.53.** That is over 1,392 orders. If you want "
         "realised revenue, summer 2025 was $243,317.77. That is about $24,100 less."),
        ("neither", [{"order_count": 1260, "total_sales": 243317.77}],
         "**Summer 2025 sales were $267,422.53.** That is the model's `total_sales` across 1,392 orders. If you "
         "want realised revenue, the figure is $243,317.77 across 1,260 orders.")]

    # Paid run 9, item 6: two tries led with the same figure. One said its ranking covered only the four
    # seasons the data holds; the other presented it as covering all eight. The judge was right both
    # times, every vote the same, and the finding said "the judge is flaky" and asked for a rubric repair.
    LIMIT = [("pass", None, "Among the seasons the data holds, 2022-23 leads with 18,273 sites. The data has "
                            "no season before 2020-21, so this is not a top three for the whole period."),
             ("fail", None, "The three seasons with the most sites: 2022-23 leads with 18,273 sites. That "
                            "covers 2016-17 through 2023-24.")]

    def voted(self, tries, *votes):
        return [{**t, "judge_votes": v} for t, v in zip(tries, votes)]

    def test_the_same_figure_judged_surely_right_and_wrong_is_not_the_judge_s_half(self):
        tries = self.voted(self.tries(*self.LIMIT), "match", "no_match,no_match,no_match")
        self.assertEqual(dr.same_answer(*tries), "same")   # by the figure alone
        half, why = dr.unstable_half(tries)
        self.assertEqual((half, dr.UNSTABLE_CODE[half]), ("unknown", "UNSTABLE-UNSORTED"))
        self.assertIn("r0 and r1 lead with the same figure (18273.00), and each was judged with no doubt", why)
        self.assertIn("the same figure is not the same answer", why)
        self.assertIn("diagnose both runs", dr.UNSTABLE_FIX[half])
        self.assertIn("No rubric repair until a diagnosis says the judge is", dr.UNSTABLE_FIX[half])

    def test_a_judge_that_was_not_sure_or_the_same_words_is_still_the_judge_s_half(self):
        # Votes that split on one try: the judging is what moved.
        split = self.voted(self.tries(*self.LIMIT), "match", "no_match,match,no_match")
        self.assertEqual(dr.unstable_half(split)[0], "judge")
        # A try left for a person is not a sure verdict.
        left = self.voted(self.tries(self.LIMIT[0], ("neither", None, self.LIMIT[1][2])), "match", "needs_human")
        self.assertEqual(dr.unstable_half(left)[0], "judge")
        # Word for word the same answer, judged surely both ways: only the judge can have moved.
        words = self.voted(self.tries(self.LIMIT[0], ("fail", None, self.LIMIT[0][2])), "match", "no_match")
        self.assertEqual(dr.unstable_half(words)[0], "judge")
        # No votes stored: nothing is known of how sure the judging was, so the reading is as before.
        self.assertEqual(dr.unstable_half(self.tries(*self.LIMIT))[0], "judge")
        self.assertIsNone(dr.judged_without_doubt({"outcome": "pass"}))

    def test_answers_that_lead_with_the_same_figure_are_the_same_answer(self):
        # The same answer, judged on the same evidence: the third try's rows hold the leading figure too.
        same_rows = [*self.SUMMER[:2], ("neither", self.SUMMER[1][1], self.SUMMER[2][2])]
        tries = self.tries(*same_rows)
        self.assertEqual([dr.lead_figure(t["answer_text"]) for t in tries], ["267422.53"] * 3)
        self.assertEqual(dr.same_answer(tries[0], tries[2]), "same")
        half, why = dr.unstable_half(tries)
        self.assertEqual((half, dr.UNSTABLE_CODE[half], dr.UNSTABLE_OWNER[half]), ("judge", "UNSTABLE-JUDGE", "dataset"))
        self.assertEqual(why, "every try leads with the same figure (267422.53), and the judging differs")
        # The fix names the rubric repair and that a person signs it off; it is no model edit.
        self.assertIn("a golden repair whose rubric says what counts", dr.UNSTABLE_FIX[half])
        self.assertIn("a person signs it off", dr.UNSTABLE_FIX[half])
        self.assertIn("No model edit", dr.UNSTABLE_FIX[half])

    def test_judges_shown_rows_that_contradict_the_answer_s_own_figure_is_mismatched_evidence(self):
        # Paid run 8 as stored: the third try's judges were shown 243,317.77 as the result of an answer
        # that leads with 267,422.53. Round F7 called that the judge's half and named a rubric repair.
        tries = self.tries(*self.SUMMER)
        half, why = dr.unstable_half(tries)
        self.assertEqual((half, dr.UNSTABLE_CODE[half], dr.UNSTABLE_OWNER[half]),
                         ("evidence", "UNSTABLE-EVIDENCE", "dataset"))
        self.assertEqual(why, "every try leads with the same figure (267422.53), and the rows the judges of r2 "
                              "were shown do not hold it: they are another query's result")
        self.assertIn("the evidence was mismatched", dr.UNSTABLE_CAUSE[half])
        self.assertTrue(dr.UNSTABLE_FIX[half].startswith("score that try again."), dr.UNSTABLE_FIX[half])
        self.assertIn("eval.py run --from", dr.UNSTABLE_FIX[half])
        self.assertIn("No rubric repair and no model edit", dr.UNSTABLE_FIX[half])
        self.assertNotIn("repair agent", dr.UNSTABLE_FIX[half])
        self.assertEqual(dr.finding_group(dr.UNSTABLE_CODE[half]), dr.NONE_OF_THESE)

    def test_evidence_is_mismatched_only_for_a_try_left_for_a_person_with_rows_stored(self):
        right, (_, rows, text) = self.SUMMER[:2], self.SUMMER[2]
        # A wrong verdict on those rows may be a figure no query of the answer supports: not said here.
        self.assertEqual(dr.unstable_half(self.tries(*right, ("fail", rows, text)))[0], "judge")
        # No rows stored for the try: nothing says what its judges were shown.
        self.assertEqual(dr.unstable_half(self.tries(*right, ("neither", None, text)))[0], "judge")
        # No right try was judged on rows that hold the figure: the figure may be in no result at all.
        self.assertIsNone(dr.mismatched_evidence(self.tries(("pass", None, text)), self.tries(("neither", rows, text))))

    def test_a_year_is_not_the_figure_an_answer_leads_with(self):
        self.assertEqual(dr.lead_figure("Summer 2025 sales were $267,422.53, over 1,392 orders."), "267422.53")
        self.assertEqual(dr.lead_figure("In 2025 there were 2,025 orders."), "2025.00")   # a count, with its comma
        self.assertIsNone(dr.lead_figure("Outerwear is the top category in 2025, of 4."))

    def test_another_leading_figure_is_another_answer_unless_each_quotes_both(self):
        gross = "Sales were $267,422.53."
        net = "Sales were $243,317.77."
        half, why = dr.unstable_half(self.tries(("pass", None, gross), ("fail", None, net)))
        self.assertEqual(half, "answer")
        self.assertIn("they lead with different figures, 267422.53 and 243317.77", why)
        # Both quote both figures and differ in which comes first: the script cannot tell.
        both = self.tries(("pass", None, "Sales were $267,422.53, or $243,317.77 realised."),
                          ("fail", None, "Realised sales were $243,317.77, of $267,422.53 in all."))
        self.assertEqual(dr.same_answer(*both), "")
        self.assertEqual(dr.unstable_half(both)[0], "unknown")

    def test_each_code_is_a_quality_code_of_the_skill(self):
        for half in dr.UNSTABLE_HALVES:
            self.assertEqual(dr.CODES.get(dr.UNSTABLE_CODE[half]), "quality", half)
            self.assertIn(dr.UNSTABLE_OWNER[half], dr.OWNERS_BY_KIND["quality"])
            self.assertIn(dr.UNSTABLE_COMPONENT[half], dr.COMPONENTS)


class TableMiss(unittest.TestCase):
    ROLLUP = {"kind": "rollup", "source": "orders", "grain": ["region"], "measures": ["n"]}
    ROW = {"qid": "q", "shape": {"sourceName": "orders", "groupedBy": ["region"], "measures": ["n"]}}

    def miss(self, table, row, **kw):
        return dr.table_miss(table, row, stored_kinds=("materialized", "extract"), **kw)

    def test_the_source_is_matched_before_anything_about_the_table(self):
        # A rollup on another source never supplies a reason about its contents.
        row = {**self.ROW, "unmergeable": ["avg_x is an average"], "needs_grain": ["user_id"]}
        self.assertEqual(self.miss({**self.ROLLUP, "source": "users"}, row),
                         "OTHER_SOURCE: the table is on users, the query reads orders")
        self.assertEqual(dr.miss_code(self.miss(self.ROLLUP, row)), "NOT_MERGEABLE")

    def test_each_reason_has_its_code_in_the_written_order(self):
        cases = [
            ({**self.ROLLUP, "answers": ["other"]}, self.ROW, {}, "NOT_LISTED"),
            (self.ROLLUP, {"qid": "q"}, {}, "NO_PATH_REPORT"),
            ({**self.ROLLUP, "served_refusals": ["q"]}, self.ROW, {}, "REFUSED"),
            (self.ROLLUP, {**self.ROW, "needs_grain": ["user_id"]}, {}, "DISTINCT_NOT_IN_GRAIN"),
            (self.ROLLUP, {**self.ROW, "shape": {**self.ROW["shape"], "groupedBy": ["city"]}}, {},
             "GRAIN_TOO_COARSE"),
            (self.ROLLUP, {**self.ROW, "shape": {**self.ROW["shape"], "measures": ["n", "m"]}}, {}, "MISSING_FIELD"),
            ({"kind": "materialized", "source": "orders"}, self.ROW, {"unstored_joins": {"users"}},
             "JOIN_NOT_STORED"),
            (self.ROLLUP, {**self.ROW, "compares": ["region"]}, {"probe_gap": "no probe"}, "COLLATION_PROBE"),
            (self.ROLLUP, self.ROW, {"replay_refused": {"run": "r1", "why": "collation"}}, "COLLATION"),
        ]
        for table, row, kw, code in cases:
            self.assertEqual(dr.miss_code(self.miss(table, row, **kw)), code)
            self.assertIn(code, dr.TABLE_MISS_ORDER)
        self.assertIsNone(self.miss(self.ROLLUP, self.ROW))
        self.assertIsNone(self.miss({"kind": "materialized", "source": "orders"}, self.ROW))

    def test_the_simulation_asks_this_rule_and_keeps_no_copy(self):
        simulate = (SCRIPTS / "simulate.py").read_text()
        self.assertIn("diagnose_rules.table_miss(", simulate)
        self.assertNotIn('"GRAIN_TOO_COARSE: ', simulate)
        self.assertNotIn("f\"GRAIN_TOO_COARSE", simulate)


class FailureGroups(unittest.TestCase):
    """The groups X1 to X15 are groups over the cause codes: every code is in one group, or outside them
    with a reason, and no group has a blank."""

    def test_every_code_is_in_one_group_or_outside_with_a_reason(self):
        seen = {}
        for gid, g in dr.FAILURE_GROUPS.items():
            for code in g["codes"]:
                self.assertNotIn(code, seen, f"{code} is in {seen.get(code)} and {gid}")
                seen[code] = gid
        self.assertEqual(set(seen) & set(dr.CODES_OUTSIDE_GROUPS), set())
        self.assertEqual(set(dr.CODES) - set(seen) - set(dr.CODES_OUTSIDE_GROUPS), set(), "a code in no group")
        self.assertEqual((set(seen) | set(dr.CODES_OUTSIDE_GROUPS)) - set(dr.CODES), set(), "a code the skill lacks")
        self.assertTrue(all(r.strip() for r in dr.CODES_OUTSIDE_GROUPS.values()))
        self.assertEqual(dr.group_of("SCOPE"), "X15")
        self.assertIsNone(dr.group_of("SLOW-QUERY"))

    def test_no_group_has_a_blank(self):
        from boxes import propose_rules
        self.assertEqual(sorted(dr.GROUP_ORDER), sorted(dr.FAILURE_GROUPS))
        for gid, g in dr.FAILURE_GROUPS.items():
            for field in ("name", "words", "shows", "owner", "fix", "example"):
                self.assertTrue(str(g[field]).strip(), f"{gid} has no {field}")
            self.assertTrue(g["codes"], f"{gid} has no code")
            self.assertTrue(set(g["evidence"]) <= set(dr.EVIDENCE), gid)
            self.assertTrue(set(g["kinds"]) <= set(propose_rules.KINDS_OF_EDIT), gid)


class ToImprove(unittest.TestCase):
    """Which open issues an improve agent is paid for unasked."""

    def issue(self, iid, code, subject, qids=("q",), **kw):
        return {"kind": "issue", "issue_id": iid, "qids": list(qids), "owner": "model", "primary_code": code,
                "subject": subject, "diagnosis": iid, **kw}

    def taken(self, *issues):
        dr.fold_issues(list(issues))
        return [e["issue_id"] for e in dr.to_improve(list(issues))]

    def test_a_right_answer_with_a_search_miss_is_worked_on(self):
        miss = self.issue("miss", "MISSING", "orders:net_revenue", passing=True)
        self.assertEqual(self.taken(miss), ["miss"])
        # Also when a wider undefined-term issue that is held back covers it.
        term = self.issue("term", "UNDEFINED-TERM", "net revenue, on orders", ("q", "q2"), passing=True)
        self.assertEqual(self.taken(miss, term), ["miss"])

    def test_a_right_answer_with_only_an_undefined_term_is_not(self):
        self.assertEqual(self.taken(self.issue("t", "UNDEFINED-TERM", "summer, on orders", passing=True)), [])
        self.assertEqual(self.taken(self.issue("t", "UNDEFINED-TERM", "summer, on orders")), ["t"])

    def test_two_issues_of_one_question_about_one_field_are_one(self):
        self.assertEqual(self.taken(self.issue("a", "UNDEFINED-TERM", "net revenue, on orders"),
                                    self.issue("b", "AMBIGUOUS", "orders:net_revenue")), ["b"])


if __name__ == "__main__":
    unittest.main()
