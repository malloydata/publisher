#!/usr/bin/env python3
"""python mcp_payload_test.py

The fixtures are trimmed copies of real `get_context` exchanges. The
regression they exist for: an extractor written against the flat `results`
shape returned [] for the nested one, which scored attempts that had received
everything at 0% recall and moved three baseline failures off "query
construction" onto "retrieval ranking" and "model coverage" -- the wrong team,
for a bug in the eval. Those are the labels as they read then; the first two
are now `delivered, wrong` and `not retrieved`.
"""
import unittest

from mcp_payload import doc_tokens, entity_hits, entity_ids, search_targets, search_terms

FLAT = {"results": [
    {"kind": "measure", "name": "total_sales_2022", "source": "order_items",
     "doc": "Total sales in 2022"},
    {"kind": "view", "name": "sales_by_month_2022", "source": "order_items"},
]}

NESTED = {"ranking": "relevance", "total_available": 1, "sources": [
    {"name": "order_items", "modelPath": "ecommerce.malloy",
     "joins": [{"name": "users", "relationship": "one"},
               {"name": "inventory_items", "relationship": "one"}],
     "resource_id": {"environment": "samples", "package": "ecommerce",
                     "source": "order_items"},
     "entities": {
         "dimensions": [
             {"entityId": "dimension:order_items:created_at",
              "kind": "dimension", "name": "created_at",
              "source": "order_items", "rank": 1},
             {"entityId": "dimension:order_items:shipped_at",
              "kind": "dimension", "name": "shipped_at",
              "source": "order_items", "rank": 4}],
         "measures": [
             {"entityId": "measure:order_items:total_sales",
              "kind": "measure", "name": "total_sales",
              "source": "order_items", "rank": 1}]}}]}

PER_TARGET = {"targets": [
    {"target_type": "source", "search_text": "sales revenue by year", "results": [
        {"entityId": "source:order_items:order_items", "kind": "source",
         "name": "order_items", "source": "order_items", "rank": 1}]},
    {"target_type": "measure", "search_text": "revenue", "results": [
        {"entityId": "measure:order_items:total_sales", "kind": "measure",
         "name": "total_sales", "source": "order_items", "rank": 1}]}]}

# Transcribed from a hosted retrieval API's published response schema,
# GetContextResponse. Note what it does NOT carry: no `entityId`, no `kind`.
# The identity has to be assembled from source_info.resource_id.source plus the
# entity's own name and entity_type. NESTED above is a different, id-bearing
# shape and is not this one -- keeping both is the point.
HOSTED = {
    "ranking": "relevance", "total_available": 1, "returned": 1,
    "sources": [{
        "source_info": {
            "resource_id": {"environment": "samples", "package": "ecommerce",
                            "model_path": "ecommerce.malloy",
                            "source": "order_items"},
            "one_line_summary": "Order line items",
            "docs": "One row per line item."},
        "relevance": 0.91,
        "matched_targets": [{"search_text": "revenue", "relevance": 0.91}],
        "entities": [
            {"name": "total_sales", "entity_type": "measure", "relevance": 0.93,
             "description": "Sum of sale price"},
            {"name": "created_at", "entity_type": "dimension", "relevance": 0.55}]}]}

# The same exchange from a local Publisher, after malloydata/publisher#1028
# converged its get_context on the shape above. Same skeleton; it additionally
# states `entity_id` rather than leaving it to be assembled, and it retrieves
# a `join`, which is outside that host's three-value entity_type enum.
PUBLISHER = {
    "ranking": "relevance", "total_available": 1, "returned": 1,
    "retrieval": "semantic", "below_cutoff_count": 4, "total_entities": 31,
    "sources": [{
        "source_info": {
            "resource_id": {"environment": "samples", "package": "ecommerce",
                            "model_path": "ecommerce.malloy",
                            "source": "order_items"},
            "docs": "One row per line item.",
            "joins": [{"name": "users", "relationship": "one"}]},
        "relevance": 0.93,
        "entities": [
            {"name": "total_sales", "entity_type": "measure", "relevance": 0.93,
             "entity_id": "measure:order_items:total_sales",
             "description": "Sum of sale price"},
            {"name": "created_at", "entity_type": "dimension", "relevance": 0.55,
             "entity_id": "dimension:order_items:created_at"},
            {"name": "users", "entity_type": "join", "relevance": 0.51,
             "entity_id": "join:order_items:users", "relationship": "one"}]}]}


class SearchTerms(unittest.TestCase):
    def test_the_simple_query_string_convention(self):
        self.assertEqual(search_terms({"query": "total sales 2022"}),
                         ["total sales 2022"])

    def test_the_structured_convention_keeps_the_target_type(self):
        # The type is half the request: "measure: revenue" and "dimension:
        # revenue" ask different questions and can be answered differently.
        self.assertEqual(
            search_terms({"search_targets": [
                {"target_type": "measure", "search_text": "revenue sales total"},
                {"target_type": "dimension", "search_text": "order date"}]}),
            ["measure: revenue sales total", "dimension: order date"])

    def test_a_request_with_no_terms_yields_none(self):
        self.assertEqual(search_terms({"scopes": [{"package": "ecommerce"}]}), [])
        self.assertEqual(search_terms({"query": "  "}), [])


class SearchTargets(unittest.TestCase):
    def test_every_target_is_kept_as_sent_including_a_bare_one(self):
        # `search_terms` drops the bare target and flattens the rest; this is
        # the request target by target, which score_targets pairs with goldens.
        self.assertEqual(
            search_targets({"search_targets": [
                {"target_type": "dimension", "search_text": " category ",
                 "example_values": ["Outerwear"]},
                {"target_type": "source"}]}),
            [{"target_type": "dimension", "search_text": "category",
              "example_values": ["Outerwear"]},
             {"target_type": "source", "search_text": None}])

    def test_the_query_string_convention_has_no_targets(self):
        self.assertEqual(search_targets({"query": "total sales"}), [])


class EntityIds(unittest.TestCase):
    def test_the_flat_results_shape(self):
        self.assertEqual(entity_ids(FLAT),
                         ["measure:order_items:total_sales_2022",
                          "view:order_items:sales_by_month_2022"])

    def test_entities_nested_under_sources_by_kind(self):
        got = entity_ids(NESTED)
        self.assertIn("dimension:order_items:created_at", got)
        self.assertIn("dimension:order_items:shipped_at", got)
        self.assertIn("measure:order_items:total_sales", got)

    def test_the_containing_source_counts_as_returned(self):
        # The agent was shown the source, so a case requiring it has had it.
        self.assertIn("source:order_items:order_items", entity_ids(NESTED))

    def test_a_named_join_is_not_a_returned_entity(self):
        # joins name neighbouring sources without returning them. Counting them
        # would credit retrieval for entities the agent never saw.
        got = entity_ids(NESTED)
        self.assertNotIn("source:users:users", got)
        self.assertNotIn("source:inventory_items:inventory_items", got)

    def test_the_debug_block_is_not_returned(self):
        # A host's debug block lists the candidates from before reranking. An
        # entity the reranker dropped was never handed to the caller.
        payload = {"sources": [{"source_info": {"resource_id": {"source": "orders"}},
                                "entities": [{"name": "revenue", "entity_type": "measure"}]}],
                   "debug": {"candidates": [{"source_info": {"resource_id": {"source": "orders"},
                                                             "docs": "see dropped_field"},
                                             "entities": [{"name": "dropped", "entity_type": "measure"}]}]}}
        self.assertEqual(entity_ids(payload), ["source:orders:orders", "measure:orders:revenue"])
        self.assertNotIn("dropped_field", doc_tokens(payload))

    def test_per_target_results(self):
        self.assertEqual(entity_ids(PER_TARGET),
                         ["source:order_items:order_items",
                          "measure:order_items:total_sales"])

    def test_hosted_real_shape_yields_publisher_compatible_ids(self):
        # The regression: SourceEntity carries a bare `name` and no `kind`, so
        # the generic sources-block rule read each one as a source and returned
        # source:total_sales:total_sales. Every id was unmatchable, so recall
        # and precision both scored 0 on a call that delivered the answer.
        self.assertEqual(entity_ids(HOSTED),
                         ["source:order_items:order_items",
                          "measure:order_items:total_sales",
                          "dimension:order_items:created_at"])

    def test_the_two_targets_agree_on_an_entitys_id(self):
        # The property that makes a set's expectedEntities portable between a
        # local Publisher and the platform. If this breaks, an A/B across the
        # two targets stops comparing and nothing says so -- the scores just
        # diverge. Publisher states the ids; the host's are assembled; the
        # entities both returned have to come out identical either way.
        shared = {"source:order_items:order_items",
                  "measure:order_items:total_sales",
                  "dimension:order_items:created_at"}
        self.assertEqual(set(entity_ids(HOSTED)), shared)
        self.assertEqual(set(entity_ids(PUBLISHER)) & shared, shared)

    def test_publisher_keeps_the_join_a_hosted_enum_cannot_express(self):
        # entity_type is a superset, not a copy: that host allows
        # view/measure/dimension, and narrowing to that would drop the join --
        # which retrieval returns precisely so an agent stops concluding the
        # model declares none. A set may expect one, so it has to score.
        self.assertIn("join:order_items:users", entity_ids(PUBLISHER))

    def test_publisher_prefers_the_id_the_server_stated(self):
        # Where the two disagree the server wins, so a future change to how
        # Publisher names an entity does not need a matching edit here.
        stated = {"sources": [{
            "source_info": {"resource_id": {"source": "orders"}},
            "entities": [{"name": "hiring_manager.employee_count",
                          "entity_type": "dimension",
                          "entity_id": "dimension:employees:employee_count"}]}]}
        self.assertIn("dimension:employees:employee_count", entity_ids(stated))

    def test_the_same_entity_under_two_targets_is_returned_once(self):
        both = {"targets": PER_TARGET["targets"] + [
            {"target_type": "measure", "search_text": "money", "results": [
                {"entityId": "measure:order_items:total_sales",
                 "kind": "measure", "name": "total_sales",
                 "source": "order_items", "rank": 7}]}]}
        got = entity_ids(both)
        self.assertEqual(got.count("measure:order_items:total_sales"), 1)

    def test_a_rank_one_hit_outranks_a_low_hit_from_another_target(self):
        payload = {"targets": [
            {"search_text": "a", "results": [
                {"entityId": "measure:s:late", "kind": "measure",
                 "name": "late", "source": "s", "rank": 9}]},
            {"search_text": "b", "results": [
                {"entityId": "measure:s:early", "kind": "measure",
                 "name": "early", "source": "s", "rank": 1}]}]}
        self.assertEqual(entity_ids(payload)[0], "measure:s:early")

    def test_an_id_is_assembled_when_the_payload_omits_it(self):
        self.assertEqual(
            entity_ids({"results": [{"kind": "measure", "name": "gmv",
                                     "source": "orders"}]}),
            ["measure:orders:gmv"])

    def test_an_empty_or_error_payload_is_empty_not_an_exception(self):
        for payload in ({}, {"_error": "boom"}, {"results": []}, [], None):
            self.assertEqual(entity_ids(payload), [])

    def test_an_unknown_nesting_is_still_found(self):
        # The reason this walks rather than encodes a shape.
        self.assertEqual(
            entity_ids({"some": {"future": {"wrapper": [
                {"entityId": "measure:s:m", "kind": "measure", "name": "m",
                 "source": "s"}]}}}),
            ["measure:s:m"])


class EntityHits(unittest.TestCase):
    """The provenance `entity_ids` throws away.

    Without it, a required entity that never came back is indistinguishable
    from one the agent never asked for -- a retrieval defect from a phrase
    detection defect -- which is the reason retrieval scoring could not
    attribute a miss.
    """

    PAYLOAD = {"sources": [{
        "source_info": {"resource_id": {"source": "flights"}},
        "entities": [
            {"entity_id": "measure:flights:flight_count", "relevance": 0.81,
             "matched_targets": [{"search_text": "flight count",
                                  "relevance": 0.81}]},
            {"name": "carrier", "entity_type": "dimension", "relevance": 0.44,
             "matched_targets": [{"search_text": "carrier", "relevance": 0.44}]},
        ]}]}

    def test_it_agrees_with_entity_ids_about_identity(self):
        # Two readers of one response that disagree about what an entity is
        # called would make every comparison meaningless.
        self.assertEqual([h["entity_id"] for h in entity_hits(self.PAYLOAD)],
                         entity_ids(self.PAYLOAD))

    def test_it_carries_relevance_and_the_matching_targets(self):
        h = {x["entity_id"]: x for x in entity_hits(self.PAYLOAD)}
        m = h["measure:flights:flight_count"]
        self.assertEqual(m["relevance"], 0.81)
        self.assertEqual(m["matched_targets"],
                         [{"search_text": "flight count", "relevance": 0.81}])

    def test_a_source_hit_has_no_attribution_and_says_null(self):
        # A card with no `matched_targets` (no source target found it, or an
        # older server) has none to report. `null` is that claim; `[]` would
        # claim the server attributed it to no target.
        h = {x["entity_id"]: x for x in entity_hits(self.PAYLOAD)}
        self.assertIsNone(h["source:flights:flights"]["matched_targets"])

    def test_a_source_hit_takes_the_cards_own_source_target_attribution(self):
        # A current server names, on the card, the `source` targets whose
        # search found it.
        found = {"sources": [{
            "source_info": {"resource_id": {"source": "flights"}},
            "matched_targets": [{"search_text": "flight legs"}],
            "entities": []}]}
        h = entity_hits(found)[0]
        self.assertEqual(h["entity_id"], "source:flights:flights")
        self.assertEqual(h["matched_targets"],
                         [{"search_text": "flight legs", "relevance": None}])

    def test_a_lexical_response_reports_no_attribution_not_an_empty_one(self):
        # The lexical path withholds matched_targets by design: a lunr score is
        # relative to its own query. Reading that as "matched no target" would
        # charge the agent for never asking.
        lex = {"sources": [{"source_info": {"resource_id": {"source": "f"}},
                            "entities": [{"entity_id": "measure:f:x"}]}]}
        h = entity_hits(lex)[1]
        self.assertIsNone(h["matched_targets"])
        self.assertIsNone(h["relevance"])

    def test_position_follows_the_response_order(self):
        # A current Publisher sends no score: sources and each card's
        # entities are best first, so this order is the ranking.
        hits = entity_hits(self.PAYLOAD)
        self.assertEqual([h["position"] for h in hits], [1, 2, 3])
        self.assertEqual([h["position_in_source"] for h in hits], [0, 1, 2])

    def test_a_response_with_no_scores_reads_none_not_zero(self):
        ranked = {"sources": [{"source_info": {"resource_id": {"source": "f"}},
                               "entities": [
                                   {"entity_id": "measure:f:x",
                                    "matched_targets": [{"search_text": "x"}]},
                                   {"entity_id": "dimension:f:y"}]}]}
        hits = entity_hits(ranked)
        self.assertEqual([h["relevance"] for h in hits], [None, None, None])
        self.assertEqual(hits[1]["matched_targets"],
                         [{"search_text": "x", "relevance": None}])
        self.assertEqual([h["entity_id"] for h in hits[1:]],
                         ["measure:f:x", "dimension:f:y"])

    def test_a_duplicate_entity_is_taken_once(self):
        dup = {"sources": [
            {"source_info": {"resource_id": {"source": "f"}},
             "entities": [{"entity_id": "measure:f:x", "relevance": 0.9}]},
            {"source_info": {"resource_id": {"source": "g"}},
             "entities": [{"entity_id": "measure:f:x", "relevance": 0.1}]}]}
        ids = [h["entity_id"] for h in entity_hits(dup)]
        self.assertEqual(ids.count("measure:f:x"), 1)

    def test_a_card_that_states_its_own_attribution_carries_it(self):
        """A host that attributes source cards says so on the card; Publisher's card stays unattributed."""
        body = {"sources": [
            {"source_info": {"resource_id": {"source": "orders"}}, "relevance": 0.9,
             "matched_targets": [{"search_text": "order facts", "relevance": 0.9}], "entities": []},
            {"source_info": {"resource_id": {"source": "customers"}}, "entities": []}]}
        h = {x["entity_id"]: x for x in entity_hits(body)}
        self.assertEqual((h["source:orders:orders"]["relevance"], h["source:orders:orders"]["matched_targets"]),
                         (0.9, [{"search_text": "order facts", "relevance": 0.9}]))
        self.assertIsNone(h["source:customers:customers"]["matched_targets"])

    def test_an_empty_payload_is_no_hits(self):
        self.assertEqual(entity_hits({}), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
