"""Propose's rules, from their one home (boxes/propose_rules.py)."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import pathlib
import unittest

from boxes import propose_rules as pr

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent
SKILLS = SCRIPTS.parent.parent


def issue(iid, owner="model", qids=("q1",), component="get_context/model", code="MISSING"):
    return {"kind": "issue", "issue_id": iid, "owner": owner, "qids": list(qids), "component": component,
            "primary_code": code}


class OpenFindings(unittest.TestCase):
    def test_open_means_one_thing_for_every_kind(self):
        found = [issue("a"), issue("b"), issue("c", owner="agent-skill"), issue("d", owner="package-skill"),
                 issue("p", component="performance", code="SLOW-QUERY"),
                 issue("nb", component="performance", code="TABLE-NOT-BUILT"), issue("x")]
        events = found + [{"kind": "issue_status", "issue_id": e["issue_id"], "status": "open"}
                          for e in found if e["issue_id"] != "x"]
        events.append({"kind": "issue_status", "issue_id": "b", "status": "fixed"})
        # The latest status decides; a finding with none is not open.
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events)], ["a", "d", "p"])
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events, kind="quality")], ["a", "d"])
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events, kind="performance")], ["p"])

    def test_a_cluster_that_is_not_the_root_cause_is_not_acted_on(self):
        # Before: diagnose wrote `contributing` or `unfalsified` as the first
        # word of `evidence`, and nothing read it.
        found = [issue("a"), {**issue("c"), "standing": "contributing"},
                 {**issue("u"), "standing": "unfalsified"}, {**issue("p"), "standing": "primary"},
                 {**issue("w"), "standing": "maybe"}]
        events = found + [{"kind": "issue_status", "issue_id": e["issue_id"], "status": "open"} for e in found]
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events)], ["a", "p", "w"])

    def test_no_second_copy_of_which_findings_are_open(self):
        improve_mode = (SCRIPTS / "improve_mode.py").read_text()
        self.assertNotIn('NO_EDIT_CODES = ("', improve_mode)
        self.assertNotIn('status.get(e["issue_id"]', improve_mode)
        improve = (SKILLS / "eval-improve" / "scripts" / "improve.py").read_text()
        self.assertNotIn("def golden_keys(", improve)
        self.assertNotIn("HELD_OUT_LEAK = {", improve)
        self.assertNotIn('status.get(e["issue_id"], "open")', improve)


class CheckCandidate(unittest.TestCase):
    SPLITS = {"q1": "dev", "q2": "dev", "h": "holdout"}

    def check(self, **kw):
        base = {"targets": ["q1"], "splits": self.SPLITS, "findings": [issue("a")], "diff": None}
        return [(r["check"], r["passable"], r["qid"]) for r in pr.check_candidate(**{**base, **kw})]

    def test_a_clean_candidate_passes(self):
        self.assertEqual(self.check(), [])

    def test_a_held_out_target_is_refused_outright(self):
        self.assertEqual(self.check(targets=["h"]), [("not_working", False, "h")])
        self.assertEqual(pr.not_working(["x"], {}), [])  # a set with no cases file

    def test_a_target_another_owner_holds_can_be_kept_only_with_a_reason(self):
        self.assertEqual(self.check(findings=[issue("a", owner="agent-skill")]), [("not_actionable", True, "q1")])
        # Never diagnosed: the owner check cannot run; the caller says so.
        self.assertEqual(self.check(findings=None), [])

    def test_a_question_of_an_open_search_finding_search_can_test_is_a_target(self):
        # In no answer finding, it used to need --target-ok and --why.
        self.assertEqual(self.check(targets=["q2"]), [("not_actionable", True, "q2")])
        self.assertEqual(self.check(targets=["q2"], search_findings=[{"cause": "not returned", "qids": ["q2"]}]), [])
        # A search finding search cannot test does not count.
        self.assertEqual(self.check(targets=["q2"], search_findings=[{"cause": "never asked", "qids": ["q2"]}]),
                         [("not_actionable", True, "q2")])

    def test_a_leak_and_a_repeat_are_read_from_the_diff(self):
        diff = "+++ b/m.malloy\n@@ -1 +1,2 @@\n+// 48213\n"
        working = {"qid": "q1", "kind": "value", "found": "48213", "line": "// 48213"}
        held = {**pr.HELD_OUT_LEAK, "line": "// 48213"}
        got = pr.check_candidate(targets=["q1"], splits=self.SPLITS, findings=[issue("a")], diff=diff,
                                 leaks_of=lambda d: [working, held],
                                 rejected=[{"outcome": "dropped", "patchSha": pr.attempts.patch_sha(diff),
                                            "at": "2026-12-01", "what": "same line"}])
        self.assertEqual([(r["check"], r["passable"]) for r in got],
                         [("leaked_golden", True), ("leaked_golden", False), ("repeated_edit", True)])
        self.assertEqual(got[1]["said"], "an edit states a held-out answer in the line '// 48213': take the "
                                         "figures in that line out.")
        self.assertNotIn("h", got[1]["said"].split())

    def test_a_key_read_voids_it(self):
        got = pr.check_candidate(targets=["q1"], splits=self.SPLITS, findings=[issue("a")], diff=None,
                                 golden_read=lambda: [{"agent": "conductor", "file": "/x/t.jsonl", "line": 9}])
        self.assertEqual([(r["check"], r["passable"]) for r in got], [("golden_read", False)])
        self.assertIn("conductor, t.jsonl line 9", got[0]["said"])

    def test_r_candidate_asks_this_rule(self):
        record = (SCRIPTS / "record.py").read_text()
        self.assertIn("propose_rules.check_candidate(", record)
        self.assertIn("propose_rules.golden_reads(", record)
        self.assertNotIn("golden_audit.audit(", record)


if __name__ == "__main__":
    unittest.main()


class LatencyAims(unittest.TestCase):
    """The owner's ruling L2: a latency candidate names the queries it is meant to make faster."""

    def test_named_queries_must_be_in_the_workload_and_else_the_option_names_them(self):
        aims = pr.latency_aims
        self.assertEqual(aims(["w1", "w0"], ["w2"], {"w0", "w1", "w2"}), (["w0", "w1"], None))
        self.assertEqual(aims([], ["w2", "w0"], {"w0", "w1", "w2"}), (["w0", "w2"], None))
        got, said = aims(["w9"], ["w0"], {"w0"})
        self.assertEqual(got, [])
        self.assertIn("w9 is not a query of the baseline replay", said)
        got, said = aims([], [], {"w0"})
        self.assertEqual(got, [])
        self.assertIn("names no query it is meant to make faster", said)
        # With no workload to read, named queries are taken as named.
        self.assertEqual(aims(["w9"], [], None), (["w9"], None))


class OptionMatch(unittest.TestCase):
    """A latency candidate's edit declares the tables the option it names was
    costed on (simulate.declared_tables before and after the edit)."""

    NONE = {"materialized": {}, "rollups": [], "extracts": [], "results": []}

    def after(self, **kw):
        return {**self.NONE, **kw}

    def test_the_tables_the_option_costed_pass(self):
        opt = {"option": "fastest", "kind": "rollup", "source": "orders", "grain": "month,region"}
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(rollups=[("orders", ("month", "region"))])), [])
        opt = {"option": "o2", "kind": "materialized", "source": "orders", "grain": ""}
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(materialized={"orders": ""})), [])

    def test_another_grain_source_or_kind_is_named(self):
        opt = {"option": "fastest", "kind": "rollup", "source": "orders", "grain": "month,region"}
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(rollups=[("orders", ("month",))])),
                         ["the option fastest costs a rollup of orders at grain month,region, which the edit "
                          "does not declare",
                          "the edit declares a rollup of orders at grain month, which the option fastest did not cost"])
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(materialized={"orders": ""},
                                                                         rollups=[("orders", ("month", "region"))])),
                         ["the edit declares a stored copy of orders, which the option fastest did not cost"])

    def test_a_table_the_model_already_had_is_not_the_edit(self):
        opt = {"option": "fastest", "kind": "rollup", "source": "orders", "grain": "month"}
        before = self.after(rollups=[("items", ("day",))])
        after = self.after(rollups=[("items", ("day",)), ("orders", ("month",))])
        self.assertEqual(pr.option_mismatch(opt, before, after), [])

    def test_a_mixed_option_is_checked_by_what_its_row_can_pair(self):
        opt = {"option": "mix", "kind": "materialized,rollup", "source": "items,orders", "grain": "month"}
        after = self.after(materialized={"items": ""}, rollups=[("orders", ("month",))])
        self.assertEqual(pr.option_mismatch(opt, self.NONE, after), [])
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(materialized={"users": ""},
                                                                         rollups=[("orders", ("month",))])),
                         ["the edit declares a stored copy of users, which the option mix did not cost"])


class KindsOfEdit(unittest.TestCase):
    def test_only_a_define_edit_needs_an_attested_source(self):
        names = [x["name"] for x in pr.KINDS_OF_EDIT.values()]
        self.assertEqual(names, ["describe", "structure", "define", "curate", "index"])
        self.assertEqual(pr.NEEDS_ATTESTED_SOURCE, ("define",))
