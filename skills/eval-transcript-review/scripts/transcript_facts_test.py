import json
import pathlib
import tempfile
import unittest

import transcript_facts as tf


def use(cid, name, inp):
    return {"type": "assistant", "message": {"content": [
        {"type": "tool_use", "id": cid, "name": name, "input": inp}]}}


def result(cid, body, is_error=False):
    text = body if isinstance(body, str) else json.dumps(body)
    return {"type": "user", "message": {"content": [
        {"type": "tool_result", "tool_use_id": cid, "is_error": is_error,
         "content": [{"type": "text", "text": text}]}]}}


SCOPE = [{"environment": "e", "package": "shop", "version": "1.0.0"}]
CARD = {"sources": [{"source_info": {"resource_id": {"environment": "e", "package": "shop",
                                                     "model_path": "m.malloy", "source": "orders"}},
                     "entities": [{"name": "total_revenue", "entity_type": "measure"},
                                  {"name": "region", "entity_type": "dimension"}]}]}


# What the served model reports each query read (eval-loop boxes/measure_rules.query_record).
REC = {"source": "orders", "view": None, "fields": ["region", "total_revenue"]}
MARGIN = {"source": "orders", "view": None, "fields": ["gross_margin"]}


def transcript(answer, *extra):
    q = "run: orders -> { group_by: region aggregate: total_revenue, n is count() }"
    return [
        {"type": "system", "subtype": "init"},
        use("a", "mcp__publisher__get_context",
            {"scopes": SCOPE, "search_targets": [{"target_type": "measure", "search_text": "revenue"}]}),
        result("a", CARD),
        use("b", "mcp__publisher__execute_query",
            {"environment": "e", "package": "shop", "model_path": "m.malloy", "query": q}),
        result("b", {"rows": [{"region": "west", "total_revenue": 48213.5, "n": 812}]}),
        *extra,
        {"type": "result", "result": answer},
    ]


class FactsTest(unittest.TestCase):
    def test_clean_transcript_has_no_leads(self):
        f = tf.facts(transcript("West sold $48,213.50 across 812 orders."), records=[REC])
        self.assertEqual([c["tool"] for c in f["calls"]], ["get_context", "execute_query"])
        self.assertEqual([c["status"] for c in f["calls"]], ["ok", "ok"])
        self.assertEqual(f["names_not_returned"], [])
        self.assertEqual(f["unmatched_figures"], [])
        self.assertEqual(f["repeated"], [])
        self.assertEqual(f["listing"], [])
        self.assertEqual(f["scopes"], [{"environment": "e", "package": "shop", "version": "1.0.0"}])

    def test_invented_figure_and_name_are_leads(self):
        bad = "run: orders -> { aggregate: gross_margin }"
        f = tf.facts(transcript(
            "Margin was 31,400 dollars.",
            use("c", "mcp__publisher__execute_query", {"environment": "e", "package": "shop", "query": bad}),
            result("c", {"rows": [{"gross_margin": 12}]})), records=[REC, MARGIN])
        self.assertEqual(f["names_not_returned"], [{"name": "gross_margin", "calls": [3]}])
        # With no record of what the queries read, the name leads are unknown, never a guess.
        self.assertIsNone(tf.facts(transcript("ok"))["names_not_returned"])
        self.assertEqual(f["unmatched_figures"], ["31,400"])

    def test_a_name_seen_only_in_a_file_is_set_apart(self):
        f = tf.facts(transcript(
            "ok",
            use("r", "Read", {"file_path": "m.malloy"}),
            result("r", "measure: gross_margin is sum(margin)"),
            use("c", "mcp__publisher__execute_query", {"query": "run: orders -> { aggregate: gross_margin }"}),
            result("c", {"rows": [{"gross_margin": 1}]})), records=[REC, MARGIN])
        self.assertEqual(f["names_not_returned"], [])
        self.assertEqual(f["names_from_files"], [{"name": "gross_margin", "calls": [4]}])

    def test_incomplete_listing_then_no_search(self):
        # The common failure: a partial list read as the whole, then a query.
        page = {"sources": [{"name": "orders", "entities": []}], "next_offset": 50}
        events = [
            use("a", "mcp__p__get_context", {"scopes": SCOPE, "search_targets": [
                {"target_type": "measure", "search_text": "revenue"}]}),
            result("a", {"sources": []}),
            use("b", "mcp__p__get_context", {"scopes": SCOPE}),
            result("b", page),
            use("c", "mcp__p__execute_query", {"query": "run: orders -> { aggregate: n is count() }"}),
            result("c", {"result": "[{\"n\": 5}]"}),
            {"type": "result", "result": "5 orders."},
        ]
        f = tf.facts(events)
        self.assertEqual(f["listing"], [{"n": 2, "bare_target_types": None, "searched_before": True,
                                         "incomplete": True, "searched_after": False}])

    def test_complete_listing_is_not_incomplete(self):
        self.assertFalse(tf.list_incomplete('{"sources": [], "next_offset": null}'))
        self.assertTrue(tf.list_incomplete('{"sources": [{"name": "a", "next_entity_offset": 20}]}'))

    def test_poor_results_repeats_and_listing(self):
        same = {"query": "run: orders -> { aggregate: nope }"}
        events = [
            use("a", "mcp__p__get_context", {"scopes": SCOPE, "search_targets": [{"target_type": "measure"}]}),
            result("a", CARD),
            use("b", "mcp__p__execute_query", same),
            result("b", {"error": "nope is not defined"}),
            use("c", "mcp__p__execute_query", same),
            result("c", "Error: nope is not defined", is_error=True),
            use("d", "mcp__p__get_context", {"scopes": SCOPE, "search_targets": [
                {"target_type": "measure", "search_text": "zzz"}]}),
            result("d", {"sources": []}),
            {"type": "result", "result": "I could not find it."},
        ]
        f = tf.facts(events)
        self.assertEqual([c["status"] for c in f["calls"]], ["ok", "error", "error", "empty"])
        self.assertEqual([(l["n"], l["bare_target_types"], l["searched_before"]) for l in f["listing"]], [(1, ["measure"], False)])
        self.assertEqual(f["repeated"], [{"calls": [2, 3], "tool": "execute_query"}])
        self.assertEqual([a["next"] for a in f["after_poor"]],
                         ["#3 execute_query (same input)", "#4 get_context", "answered"])

    def test_old_tool_names_and_free_text_search(self):
        events = [
            use("a", "mcp__malloy__malloy_getContext",
                {"environmentName": "local", "packageName": "shop", "query": "revenue by region"}),
            result("a", "orders: total_revenue, region"),
            {"type": "result", "result": "done"},
        ]
        f = tf.facts(events)
        self.assertEqual(f["calls"][0]["tool"], "get_context")
        self.assertEqual(f["listing"], [])
        self.assertEqual(f["scopes"], [{"environment": "local", "package": "shop"}])

    def test_years_dates_percent_and_question_figures_are_not_leads(self):
        f = tf.facts(transcript(
            "In 2026 (since 20260101), West was 812 orders, 48.21% of 1,684 asked about.",
            use("c", "mcp__publisher__execute_query", {"query": "run: orders -> { aggregate: n is count() }"}),
            result("c", {"rows": [{"share": 0.4821}]})), question="Out of 1,684 orders?")
        self.assertEqual(f["unmatched_figures"], [])

    def test_session_file_answer_is_the_last_assistant_text(self):
        events = transcript("ignored")[:-1] + [
            {"type": "assistant", "message": {"content": [{"type": "text", "text": "Total 48,213.5"}]}}]
        self.assertEqual(tf.final_answer(events), "Total 48,213.5")
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / "s.jsonl"
            p.write_text("\n".join(json.dumps(e) for e in events) + "\nnot json\n")
            self.assertTrue(tf.facts_for(p)["has_answer"])

    def test_the_records_beside_a_transcript_are_read(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / "answerer.jsonl"
            p.write_text("\n".join(json.dumps(e) for e in transcript("ok")))
            self.assertIsNone(tf.facts_for(p)["names_not_returned"])
            (pathlib.Path(d) / "queries.json").write_text(json.dumps({"records": [MARGIN]}))
            self.assertEqual(tf.facts_for(p)["names_not_returned"], [{"name": "gross_margin", "calls": [2]}])


if __name__ == "__main__":
    unittest.main()
