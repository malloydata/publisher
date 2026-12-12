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
        import record
        self.assertEqual(dr.CODES["RULE_UNWRITTEN"], "quality")
        self.assertIn("RULE_UNWRITTEN", record.ISSUE_CODES)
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
        record = (SCRIPTS / "record.py").read_text()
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

    def test_search_can_test_a_field_asked_for_and_not_found_well_and_nothing_else(self):
        from boxes import diagnose_search
        self.assertLessEqual(set(dr.SEARCH_TESTABLE_CAUSES), set(diagnose_search.CAUSES))
        self.assertEqual({c for c in diagnose_search.CAUSES if not dr.search_testable(c)},
                         {"never asked", "a not-found target returned something"})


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


if __name__ == "__main__":
    unittest.main()
