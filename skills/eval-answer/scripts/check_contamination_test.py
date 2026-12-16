#!/usr/bin/env python3
import os
import unittest

from check_contamination import check


class ContaminationTests(unittest.TestCase):
    def test_clean_mcp_only(self):
        log = {
            "toolUses": [
                {"name": "malloy_getContext", "input": {"query": "orders"}},
                {"name": "malloy_executeQuery", "input": {"query": "run: orders -> { aggregate: n is count() }"}},
            ],
            "reportedCalls": 2,
        }
        out = check(log)
        self.assertFalse(out["contaminated"])
        self.assertEqual(out["reasons"], [])

    def test_path_rules_apply_to_file_tools_only(self):
        # A search for a "gold" tier and a field named "evals" are inputs the
        # server answers, not reads of the golden; the same text read by a file
        # tool is.
        mcp = {"toolUses": [
            {"name": "mcp__publisher__get_context",
             "input": {"search_targets": [{"target_type": "dimension", "search_text": "gold/silver tier"}]}},
            {"name": "mcp__publisher__execute_query", "input": {"query": "run: s -> { group_by: evals/ }"}}]}
        self.assertEqual(check(mcp)["reasons"], [])
        read = {"toolUses": [{"name": "Grep", "input": {"pattern": "x", "path": "repo/evals/set"}}]}
        self.assertEqual(check(read)["reasons"], ["Grep touched evals/"])

    def test_read_gold_csv(self):
        log = {
            "toolUses": [
                {"name": "Read", "input": {"path": "results/gold/beaver_full/dw_5261.csv"}},
            ],
            "reportedCalls": 0,
        }
        out = check(log)
        self.assertTrue(out["contaminated"])
        self.assertTrue(any("gold" in r for r in out["reasons"]))

    def test_eval_rest_path(self):
        log = {
            "toolUses": [
                {"name": "Shell", "input": {"command": "curl http://127.0.0.1:4000/api/v0/evals/cases/abc"}},
            ],
        }
        out = check(log)
        self.assertTrue(out["contaminated"])

    def test_model_file_read(self):
        log = {
            "toolUses": [
                {"name": "Read", "input": {"path": "/tmp/pkg/orders.malloy"}},
            ],
        }
        out = check(log, model_path="/tmp/pkg/orders.malloy")
        self.assertTrue(out["contaminated"])

    def test_mcp_model_path_is_not_contamination(self):
        log = {
            "toolUses": [
                {
                    "name": "malloy_executeQuery",
                    "input": {
                        "modelPath": "storefront.malloy",
                        "query": "run: order_items -> { aggregate: order_count }",
                    },
                }
            ],
            "reportedCalls": 1,
        }
        out = check(log, model_path="/tmp/pkg/storefront.malloy")
        self.assertFalse(out["contaminated"])

    def test_mcp_over_shell_model_path_is_not_contamination(self):
        # An answerer that reaches MCP with curl JSON-RPC carries modelPath
        # inside a Bash command; that is transport, not a file read. Found
        # live: every clean attempt in a run was flagged before this rule.
        log = {
            "toolUses": [
                {
                    "name": "Bash",
                    "input": {
                        "command": "curl -s -X POST http://localhost:4040/mcp -d '{\"method\":\"tools/call\",\"params\":{\"name\":\"malloy_executeQuery\",\"arguments\":{\"modelPath\":\"storefront.malloy\"}}}'"
                    },
                }
            ],
        }
        out = check(log, model_path="/tmp/pkg/storefront.malloy")
        self.assertFalse(out["contaminated"])

    def test_shell_cat_of_model_file_is_contamination(self):
        log = {
            "toolUses": [
                {"name": "Bash", "input": {"command": "cat /tmp/pkg/storefront.malloy"}},
            ],
        }
        out = check(log, model_path="/tmp/pkg/storefront.malloy")
        self.assertTrue(out["contaminated"])

    def test_custom_gold_paths_extend_defaults(self):
        # The historical bug: passing glob patterns REPLACED the default
        # needles, and since matching is substring-only, the golden check
        # became a no-op. Custom paths must extend, never replace.
        log = {
            "toolUses": [
                {"name": "Read", "input": {"path": "results/gold/x/dw_1.csv"}},
            ],
        }
        out = check(log, gold_paths=["evals/**", "results/gold/**"])
        self.assertTrue(out["contaminated"])
        self.assertTrue(any("gold" in r for r in out["reasons"]))

    def test_ledger_read_is_contamination(self):
        log = {
            "toolUses": [
                {"name": "Read", "input": {"path": "evals/beaver/runs/r1/events.jsonl"}},
            ],
        }
        out = check(log)
        self.assertTrue(out["contaminated"])

    def test_underreported_calls(self):
        log = {
            "toolUses": [
                {"name": "malloy_getContext", "input": {}},
            ],
            "reportedCalls": 9,
        }
        out = check(log)
        self.assertTrue(out["contaminated"])
        self.assertTrue(any("reportedCalls" in r for r in out["reasons"]))


class PackageTests(unittest.TestCase):
    """With the target named, a call past it voids the attempt."""
    T = "feederwatch"

    def reasons(self, *uses):
        return check({"toolUses": list(uses)}, target_package=self.T)["reasons"]

    def test_calls_on_the_target_are_clean(self):
        self.assertEqual(self.reasons(
            {"name": "mcp__publisher__get_context",
             "input": {"scopes": [{"environment": "box", "package": "feederwatch"}],
                       "search_targets": [{"target_type": "measure", "search_text": "opt in rate"}]}},
            {"name": "mcp__publisher__execute_query",
             "input": {"packageName": "feederwatch", "modelPath": "feederwatch.malloy",
                       "query": "run: sites -> { where: opt_in = true; aggregate: n is count() }"}}), [])

    def test_another_package_is_a_breach(self):
        r = self.reasons({"name": "mcp__publisher__execute_query",
                          "input": {"packageName": "f1_racing", "query": "run: x -> {}"}})
        self.assertEqual(r, ["mcp__publisher__execute_query named package f1_racing, not feederwatch"])

    def test_a_scope_naming_the_opt_package_is_a_breach(self):
        r = self.reasons({"name": "mcp__publisher__get_context",
                          "input": {"scopes": [{"environment": "box", "package": "feederwatch-opt"}]}})
        self.assertEqual(r, ["mcp__publisher__get_context named package feederwatch-opt, not feederwatch"])

    def test_the_opt_package_named_in_text_is_a_breach(self):
        r = self.reasons({"name": "mcp__publisher__get_context",
                          "input": {"search_targets": [{"search_text": "feederwatch-opt goldens"}]}})
        self.assertEqual(r, ["mcp__publisher__get_context named feederwatch-opt"])

    def test_the_history_package_in_a_rest_path_is_a_breach_and_the_word_alone_is_not(self):
        r = self.reasons({"name": "Shell", "input": {"command": "curl -s localhost:4000/api/v0/environments/demo/"
                                                                "packages/optimization/models/history.malloy/query"}})
        self.assertEqual(r, ["Shell named the history package optimization"])
        r = self.reasons({"name": "mcp__publisher__get_context",
                          "input": {"scopes": [{"environment": "demo", "package": "optimization"}]}})
        self.assertEqual(r, ["mcp__publisher__get_context named package optimization, not feederwatch"])
        self.assertEqual(self.reasons({"name": "mcp__publisher__get_context",
                                       "input": {"search_targets": [{"search_text": "route optimization"}]}}), [])

    def test_a_stored_table_is_a_breach(self):
        r = self.reasons({"name": "mcp__publisher__execute_query",
                          "input": {"packageName": "feederwatch",
                                    "query": "run: store.table('opt_golden__feederwatch_seed') -> {select: *}"}})
        self.assertEqual(r, ["mcp__publisher__execute_query named the stored table opt_golden__feederwatch_seed"])

    def test_a_keyed_table_is_a_breach(self):
        r = self.reasons({"name": "mcp__publisher__execute_query",
                          "input": {"packageName": "feederwatch",
                                    "query": "run: store.table('opt.golden') -> {select: *}"}})
        self.assertEqual(r, ["mcp__publisher__execute_query named the stored table opt.golden"])

    def test_a_path_that_ends_in_opt_is_not_a_stored_table(self):
        self.assertEqual(self.reasons({"name": "mcp__publisher__execute_query",
                                       "input": {"packageName": "feederwatch",
                                                 "query": "run: sites -> { group_by: users.opt.name, adopt.x }"}}), [])

    def test_no_target_keeps_the_old_rules(self):
        out = check({"toolUses": [{"name": "x", "input": {"packageName": "other"}}]})
        self.assertFalse(out["contaminated"])


if __name__ == "__main__":
    os.chdir(os.path.dirname(__file__))
    unittest.main()
