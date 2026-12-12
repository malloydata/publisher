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
