#!/usr/bin/env python3
"""Tests for the findability audit. No server: `get_context` is substituted.

The audit exists because `expectedEntities.required` is what "did the agent ask
for it" and "was it retrieved" are both computed against, so an id retrieval
cannot deliver makes both numbers fiction -- and the case then reports a
retrieval miss forever, which reads as the model's fault rather than the golden's.
"""
from __future__ import annotations

import io
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_findable  # noqa: E402

MODEL = {
    ("measure", "flight count"): "measure:flights:flight_count",
    ("measure", "average plane size"): "measure:flights:average_plane_size",
    ("dimension", "state"): "dimension:airports:state",
    ("source", "flights"): "source:flights:flights",
}


GIVENS_SENT: list = []


def fake_get_context(_url, targets, _env, _pkg, timeout=60, givens=None):
    GIVENS_SENT.append(givens)
    """A model that answers only a right-typed search for a name it has."""
    t = targets[0]
    eid = MODEL.get((t["target_type"], t["search_text"]))
    ents = ([{"entity_id": eid, "relevance": 1.0}]
            if eid and not eid.startswith("source:") else [])
    return {"sources": [{"source_info": {"resource_id": {"source": "flights"}},
                         "entities": ents}]}


def case(qid, required=(), any_of=()):
    return {"qid": qid, "expectedEntities": {"required": list(required),
                                             "requiredAnyOf": [list(g) for g in any_of]}}


class Findable(unittest.TestCase):
    def setUp(self):
        self._real = check_findable.get_context
        check_findable.get_context = fake_get_context

    def tearDown(self):
        check_findable.get_context = self._real

    def run_check(self, cases):
        return check_findable.check(cases, "http://x/mcp", "e", "p")

    def test_a_reachable_entity_is_no_finding(self):
        f, rows = self.run_check([case("q", ["measure:flights:flight_count"])])
        self.assertEqual(f, [])
        self.assertTrue(rows[0]["found"])

    def test_an_entity_the_model_does_not_have_is_caught(self):
        f, _ = self.run_check([case("q", ["measure:flights:revenue_per_mile"])])
        self.assertEqual(len(f), 1)
        self.assertIn("retrieval miss forever", f[0])

    def test_a_real_name_under_the_wrong_kind_is_caught(self):
        # The case a text grep cannot catch: `flight_count` IS in the model, so
        # checking the name against the source passes it. Only a search of the
        # declared kind shows that no `dimension` request can return it.
        f, _ = self.run_check([case("q", ["dimension:flights:flight_count"])])
        self.assertEqual(len(f), 1)
        self.assertIn("`dimension` search", f[0])

    def test_a_malformed_id_is_caught_before_any_search(self):
        f, rows = self.run_check([case("q", ["flight_count"])])
        self.assertEqual(len(f), 1)
        self.assertIn("malformed", f[0])
        self.assertEqual(rows, [])

    def test_an_unknown_kind_is_caught(self):
        f, _ = self.run_check([case("q", ["metric:flights:x"])])
        self.assertIn("unknown entity kind", f[0])

    def test_requiredanyof_members_are_checked_too(self):
        # Every member is searched. A dead member of a group another member
        # satisfies is a route not taken, as score_retrieval reads the group:
        # a note on its row, not a finding. A group with every member dead
        # is a case that can never score, and is one.
        f, rows = self.run_check([case("q", any_of=[
            ["measure:flights:flight_count", "measure:flights:gone"]])])
        self.assertEqual(len(rows), 2)
        self.assertEqual(f, [])
        self.assertTrue(next(r for r in rows if r["entity_id"] == "measure:flights:gone")["coveredByGroup"])
        f, _ = self.run_check([case("q", any_of=[["measure:flights:gone", "measure:flights:lost"]])])
        self.assertEqual(len(f), 2)

    def test_a_member_is_a_finding_only_for_the_cases_whose_group_it_leaves_short(self):
        f, _ = self.run_check([
            case("q1", any_of=[["measure:flights:flight_count", "measure:flights:gone"]]),
            case("q2", ["measure:flights:gone"])])
        self.assertEqual(len(f), 1)
        self.assertIn("(required by q2)", f[0])

    def test_the_same_name_on_a_sibling_source_is_not_delivered(self):
        # The FeederWatch shape: checklist_count named on observations, served
        # on checklists. Since SC2 that name on another source is not delivered;
        # the group is still met by the member that came back on its own source.
        f, rows = self.run_check([case("q", any_of=[
            ["measure:observations:flight_count", "measure:flights:flight_count"]])])
        self.assertEqual(f, [])
        self.assertEqual({r["entity_id"]: r["delivery"] for r in rows},
                         {"measure:observations:flight_count": "missing",
                          "measure:flights:flight_count": "exact"})

    def test_one_entity_required_by_six_cases_is_searched_once(self):
        cases = [case(f"q{i}", ["measure:flights:flight_count"]) for i in range(6)]
        _, rows = self.run_check(cases)
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(rows[0]["requiredBy"]), 6)

    def test_findings_never_outnumber_the_required_ids(self):
        # `rows` holds only the ids that reached a search; a malformed id is a
        # finding that never becomes a row. Reporting `len(rows) - len(f)`
        # subtracted findings that were never in the total and printed
        # "-1 of 2 required entities are retrievable".
        cases = [case("q", ["flight_count",                  # malformed
                            "measure:flights:gone",          # genuine miss
                            "measure:flights:also_gone"])]   # genuine miss
        f, rows = self.run_check(cases)
        total = len(check_findable.required_ids(cases))
        self.assertEqual(total, 3)
        self.assertEqual(len(rows), 2)
        self.assertEqual(len(f), 3)
        self.assertGreaterEqual(total - len(f), 0)

    def test_the_finding_names_every_case_that_would_be_affected(self):
        f, _ = self.run_check([case("q1", ["measure:flights:gone"]),
                               case("q2", ["measure:flights:gone"])])
        self.assertIn("q1, q2", f[0])

    def test_a_golden_search_targets_ids_are_checked_too(self):
        # An id under a search target that names nothing scores a miss on that
        # target every run, the same defect as one in the case's own list.
        c = {"qid": "q", "searchTargets": [
            {"target_type": "measure", "search_text": "flight count",
             "expectedEntities": {"required": ["measure:flights:gone"]}}]}
        f, _ = self.run_check([c])
        self.assertEqual(len(f), 1)
        self.assertIn("measure:flights:gone", f[0])


class GoldenTargetsAsWritten(unittest.TestCase):
    """Each golden target is sent with its own type and text."""

    def setUp(self):
        self._real = check_findable.get_context
        check_findable.get_context = fake_get_context

    def tearDown(self):
        check_findable.get_context = self._real

    def targets(self, *ts):
        return check_findable.check_targets(
            [{"qid": "q", "searchTargets": list(ts)}], "http://x/mcp", "e", "p")

    def test_a_target_whose_own_search_finds_its_key_is_silent(self):
        f, rows = self.targets(
            {"target_type": "measure", "search_text": "flight count",
             "expectedEntities": {"required": ["measure:flights:flight_count"]}})
        self.assertEqual(f, [])
        self.assertEqual(rows[0]["missing"], [])

    def test_a_target_worded_unlike_the_model_is_a_finding(self):
        # The entity exists and is findable by its own name; the golden's
        # wording does not reach it, so no agent searching that way can.
        f, _ = self.targets(
            {"target_type": "measure", "search_text": "number of flights",
             "expectedEntities": {"required": ["measure:flights:flight_count"]}})
        self.assertEqual(len(f), 1)
        self.assertIn("'number of flights' does not return "
                      "measure:flights:flight_count", f[0])

    def test_a_target_whose_key_comes_back_only_from_a_sibling_source_is_a_finding(self):
        f, _ = self.targets({"target_type": "measure", "search_text": "flight count",
                             "expectedEntities": {"required": ["measure:observations:flight_count"]}})
        self.assertEqual(len(f), 1)

    def test_a_target_with_no_key_is_not_searched(self):
        _, rows = self.targets({"target_type": "source", "search_text": "x"})
        self.assertEqual(rows, [])


class CaseGivens(unittest.TestCase):
    def test_both_checks_search_with_the_questions_givens(self):
        """A host that hides a gated source from a caller with no givens finds nothing without them."""
        g = {"STORES": ["north"]}
        c = {**case("q", ["measure:flights:flight_count"]), "givens": g, "searchTargets": [
            {"target_type": "measure", "search_text": "flight count",
             "expectedEntities": {"required": ["measure:flights:flight_count"]}}]}
        GIVENS_SENT.clear()
        with unittest.mock.patch.object(check_findable, "get_context", fake_get_context):
            check_findable.check([c], "http://x/mcp", "e", "p")
            check_findable.check_targets([c], "http://x/mcp", "e", "p")
        self.assertEqual(GIVENS_SENT, [g, g])


class ServerCannotSearch(unittest.TestCase):
    """An `indexing` or `error` answer has no entities, and is not a miss."""

    def setUp(self):
        self._real = check_findable.get_context

    def tearDown(self):
        check_findable.get_context = self._real

    def answer(self, payload):
        check_findable.get_context = lambda *_a, **_k: payload

    def test_an_indexing_answer_is_inconclusive_not_a_finding(self):
        self.answer({"retrieval": "indexing", "sources": []})
        with self.assertRaises(check_findable.Inconclusive) as ctx:
            check_findable.check([case("q", ["measure:flights:flight_count"])],
                                 "http://x/mcp", "e", "p")
        self.assertIn("`indexing`", str(ctx.exception))
        self.assertIn("measure:flights:flight_count", str(ctx.exception))

    def test_an_error_answer_is_inconclusive_too(self):
        self.answer({"retrieval": "error", "error": "provider down"})
        with self.assertRaises(check_findable.Inconclusive):
            check_findable.check([case("q", ["dimension:airports:state"])],
                                 "http://x/mcp", "e", "p")

    def test_a_semantic_answer_that_misses_is_still_a_finding(self):
        self.answer({"retrieval": "semantic", "sources": []})
        f, _ = check_findable.check([case("q", ["dimension:airports:state"])],
                                    "http://x/mcp", "e", "p")
        self.assertEqual(len(f), 1)

    def test_the_wait_ending_on_indexing_or_error_blocks_the_check(self):
        self.assertTrue(check_findable.index_cannot_search({"status": "indexing"}))
        self.assertTrue(check_findable.index_cannot_search({"status": "error"}))

    def test_ready_lexical_and_an_unreadable_status_do_not_block_it(self):
        for index in ({"status": "ready"}, {"status": "lexical"}, None):
            self.assertFalse(check_findable.index_cannot_search(index))

    def test_the_exit_code_is_its_own(self):
        self.assertEqual(check_findable.EXIT_INCONCLUSIVE, 4)


class Phrase(unittest.TestCase):
    def test_an_identifier_becomes_the_easiest_possible_query(self):
        self.assertEqual(check_findable.phrase_for("average_plane_size"),
                         "average plane size")

    def test_a_join_path_is_flattened(self):
        self.assertEqual(
            check_findable.phrase_for("aircraft.aircraft_models.seats"),
            "aircraft aircraft models seats")


class KindMap(unittest.TestCase):
    def test_it_inverts_the_forward_map_the_server_pins(self):
        # `score_retrieval.KINDS_BY_TARGET` is pinned against the server's own
        # table. A kind can be returned by more than one target type (a
        # dimension answers `dimension` and `dimensional_value`), so the
        # inverse must name a target type that returns the kind.
        import score_retrieval
        kinds_seen = set()
        for target, kinds in score_retrieval.KINDS_BY_TARGET.items():
            for kind in kinds:
                kinds_seen.add(kind)
                inverse = check_findable.TARGET_FOR_KIND.get(kind)
                self.assertIn(kind, score_retrieval.KINDS_BY_TARGET.get(inverse, set()),
                              f"{kind} is searched as {inverse}, which never returns it")
        self.assertIn("dimension", kinds_seen)


class CompiledModel(unittest.TestCase):
    """The compiled model is the authority on existence AND kind.

    A grep over the `.malloy` text is neither, and is wrong in both directions:
    it passes a real name under the wrong kind, and it fails a column the
    source exposes implicitly.
    """

    DECLARED = {
        "flights": {"source:flights", "measure:flight_count",
                    "dimension:distance"},
        "airports": {"source:airports", "measure:airport_count",
                     "dimension:state", "dimension:own_type"},
    }

    def find(self, *ids):
        cases = [{"qid": "q", "expectedEntities": {"required": list(ids)}}]
        return check_findable.declared_findings(cases, self.DECLARED)

    def test_a_real_name_under_the_wrong_kind_names_the_real_kind(self):
        f = self.find("dimension:flights:flight_count")
        self.assertEqual(len(f), 1)
        self.assertIn("declared measure, not dimension", f[0])
        self.assertIn("hard filter", f[0])

    def test_an_implicit_column_is_NOT_a_finding(self):
        # The grep false positive: `own_type` appears zero times in the
        # .malloy and is exposed by the source. Acting on that finding deletes
        # a good entity from the golden.
        self.assertEqual(self.find("dimension:airports:own_type"), [])

    def test_a_field_that_does_not_exist_is_a_finding(self):
        f = self.find("measure:flights:revenue_per_mile")
        self.assertIn("declares no field", f[0])

    def test_an_unknown_source_is_a_finding(self):
        f = self.find("measure:gone:x")
        self.assertIn("no source", f[0])

    def test_a_correct_id_is_silent(self):
        self.assertEqual(self.find("measure:flights:flight_count",
                                   "dimension:airports:state"), [])

    def test_a_malformed_id_is_reported(self):
        # run_baseline's lint calls only this, so skipping it here dropped the
        # id there. main() dedups on the id, so the CLI still says it once.
        out = self.find("flight_count")
        self.assertEqual(len(out), 1)
        self.assertEqual(check_findable.finding_id(out[0]), "flight_count")

    def test_a_finding_is_identified_by_its_whole_entity_id(self):
        # Splitting on the bare colon returns the KIND, and deduplicating the
        # search findings against the compiled-model ones on that basis
        # silently deleted an unrelated entity's genuine finding -- which can
        # flip the exit code from 1 to 0.
        self.assertEqual(
            check_findable.finding_id(
                "measure:flights:distinct_planes: a `measure` search for "
                "'distinct planes' does not return it (required by q2)"),
            "measure:flights:distinct_planes")

    def test_dedup_keeps_a_finding_that_only_shares_a_kind(self):
        declared = ["measure:orders:total_sales: the compiled model has no "
                    "source 'orders' (required by q1)"]
        found = ["measure:flights:distinct_planes: a `measure` search does "
                 "not return it (required by q2)"]
        already = {check_findable.finding_id(f) for f in declared}
        kept = declared + [f for f in found
                           if check_findable.finding_id(f) not in already]
        self.assertEqual(len(kept), 2)

    def test_an_unreachable_server_is_not_read_as_an_empty_model(self):
        # None means "not checked". Treating it as {} would report every id in
        # the set as missing.
        self.assertIsNone(check_findable.compiled_entities(
            "http://127.0.0.1:9", "e", "p"))


def fake_model_doc(queries=(), fields=(("carrier", "dimension"),)):
    """One model path, one source, with whatever fields and queries are asked
    for. Mirrors the REST shape: `queries` is a SIBLING of `sourceInfos`."""
    return {"sourceInfos": [{"name": "flights",
                             "schema": {"fields": [{"name": n, "kind": k}
                                                   for n, k in fields]}}],
            "queries": [dict(q) for q in queries]}


def read_stubbed(doc, read=None, entities=None):
    """`compiled_entities`' per-doc walk (or `read`'s), with the HTTP calls stubbed. `entities` is what the
    package's entities route answers; with none, that route is not there (404)."""
    import json as _json
    import urllib.request as _u
    real = _u.urlopen

    class Resp:
        def __init__(self, payload): self.payload = payload
        def read(self): return _json.dumps(self.payload).encode()
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def fake(req, timeout=30):
        url = req.full_url if hasattr(req, "full_url") else str(req)
        if url.endswith("/entities"):
            if entities is None:
                import urllib.error as _e
                raise _e.HTTPError(url, 404, "Not Found", None, None)
            return Resp(entities)
        return Resp([{"path": "m.malloy"}] if url.endswith("/models")
                    else doc)

    _u.urlopen = fake
    try:
        return (read or check_findable.compiled_entities)("http://x", "e", "p")
    finally:
        _u.urlopen = real


class CompiledQueries(unittest.TestCase):
    """A model-level named query is not a field and never appears under
    `sourceInfos`; `FieldInfoType` has no `query`. Read from the response's own
    `queries` array or every `query:` id reads as a field that does not exist --
    the exact false positive `compiled_entities` exists to end."""

    def declared_from(self, doc):
        return read_stubbed(doc)

    def test_a_named_query_is_declared(self):
        declared = self.declared_from(fake_model_doc(
            queries=[{"name": "top_carriers", "sourceName": "flights"}]))
        self.assertIn("query:top_carriers", declared["flights"])

    def test_a_named_query_raises_no_finding(self):
        declared = self.declared_from(fake_model_doc(
            queries=[{"name": "top_carriers", "sourceName": "flights"}]))
        cases = [case("q1", required=["query:flights:top_carriers"])]
        self.assertEqual(check_findable.declared_findings(cases, declared), [])

    def test_without_the_queries_array_it_would_have_been_a_false_finding(self):
        # The regression this pins: reading only `sourceInfos` reports a real,
        # retrievable query as a field the source does not declare, and that
        # finding survives main()'s dedup and exits 1.
        declared = self.declared_from(fake_model_doc(queries=[]))
        cases = [case("q1", required=["query:flights:top_carriers"])]
        out = check_findable.declared_findings(cases, declared)
        self.assertEqual(len(out), 1)
        self.assertIn("declares no field", out[0])

    def test_a_query_over_an_inline_source_stays_undeclared(self):
        # It has no source name, and the server excludes it from the index for
        # that reason, so an id naming it is genuinely unreachable.
        declared = self.declared_from(fake_model_doc(
            queries=[{"name": "adhoc"}]))
        self.assertNotIn("query:adhoc", declared["flights"])


class FieldFacts(unittest.TestCase):
    """Each field's own description and value index, read from its annotations."""

    def test_a_field_s_doc_and_index_lines_and_a_joined_field_by_its_path(self):
        doc = {"sourceInfos": [{"name": "orders", "schema": {"fields": [
            {"name": "region", "kind": "dimension",
             "annotations": [{"value": "#(doc) Sales region\n"}, {"value": "#(index)\n"}]},
            {"name": "total", "kind": "measure", "annotations": ["#(index)"]},
            {"name": "status", "kind": "dimension", "annotations": [{"value": "# label=Status\n"}]},
            {"name": "buyer", "kind": "join", "schema": {"fields": [
                {"name": "state", "kind": "dimension", "annotations": [{"value": "#(index)\n"}]}]}}]}}]}
        rows = read_stubbed(doc, read=check_findable.field_facts)
        self.assertEqual([(r["name"], r["kind"], r["described"], r["indexed"]) for r in rows], [
            ("region", "dimension", True, True), ("total", "measure", False, False),
            ("status", "dimension", False, False), ("buyer.state", "dimension", False, True)])
        self.assertEqual({r["model_path"] for r in rows}, {"m.malloy"})

    DOC = {"sourceInfos": [{"name": "orders", "schema": {"fields": [
        {"name": "total", "kind": "measure"},
        {"name": "buyer", "kind": "join", "schema": {"fields": [
            {"name": "state", "kind": "dimension"},
            {"name": "home", "kind": "join", "schema": {"fields": [{"name": "city", "kind": "dimension"}]}}]}},
        {"name": "lines", "kind": "join", "schema": {"fields": [{"name": "sku", "kind": "dimension"}]}}]}}]}
    # The server's entities route: what each join field joins. `buyer` reads the source `customers`, a
    # name no field path holds; `lines` reads a table inside the join, which has no card of its own.
    ENTITIES = [{"modelPath": "m.malloy", "fields": [
        {"name": "total", "source": "orders", "kind": "measure"},
        {"name": "buyer", "source": "orders", "kind": "join",
         "join": {"sourceName": "customers", "sourcePath": "m.malloy", "nested": False, "relationship": "one"}},
        {"name": "lines", "source": "orders", "kind": "join", "join": {"nested": True, "relationship": "many"}}]}]

    def test_a_field_reached_through_a_join_says_which_source_the_join_reads(self):
        """From the server's own word (the entities route), never from the join's name: `buyer` reads
        `customers`. A deeper path names the source its FIRST join reads. A join that reads no named
        source says none."""
        rows = read_stubbed(self.DOC, read=check_findable.field_facts, entities=self.ENTITIES)
        self.assertEqual({r["name"]: r["joined_source"] for r in rows},
                         {"total": "", "buyer.state": "customers", "buyer.home.city": "customers", "lines.sku": ""})
        # Every row says the joins were read, so an empty `joined_source` means "reads no named source".
        self.assertEqual({r["joins_read"] for r in rows}, {True})
        self.assertEqual(read_stubbed(self.DOC, read=check_findable.join_sources, entities=self.ENTITIES),
                         {("m.malloy", "orders", "buyer"): "customers"})

    def test_a_server_without_the_entities_route_says_nothing_of_what_a_join_reads(self):
        """Not read is not "reads nothing": the route's answer is None, and each row says the joins were
        not read. Score then counts no field on a joined source's own card and says the joins were not
        known (score_rules.joins_of), so a later read that succeeds is not a gain an edit made."""
        rows = read_stubbed(self.DOC, read=check_findable.field_facts)
        self.assertEqual({r["name"]: r["joined_source"] for r in rows},
                         {"total": "", "buyer.state": "", "buyer.home.city": "", "lines.sku": ""})
        self.assertEqual({r["joins_read"] for r in rows}, {False})
        self.assertIsNone(read_stubbed(self.DOC, read=check_findable.join_sources))
        # An answer that is no list of models is not read either. A package with no join is: {}.
        self.assertIsNone(read_stubbed(self.DOC, read=check_findable.join_sources, entities={"error": "x"}))
        self.assertEqual(read_stubbed(self.DOC, read=check_findable.join_sources, entities=[]), {})

    def test_a_join_is_read_from_the_model_file_its_field_is_read_from(self):
        """Two model files declare a source `orders` whose join `buyer` reads another source in each. A
        field's row is read from one of them (`model_path` when it declares the source), and its join is
        read from that same file, never from whichever file the entities route lists first."""
        import io
        import json as _json
        entities = [{"modelPath": path, "fields": [
            {"name": "buyer", "source": "orders", "kind": "join", "join": {"sourceName": reads, "nested": False}}]}
            for path, reads in (("a.malloy", "customers"), ("b.malloy", "people"))]

        def fake(req, timeout=30):
            url = req.full_url if hasattr(req, "full_url") else str(req)
            if url.endswith("/entities"):
                return io.BytesIO(_json.dumps(entities).encode())
            if url.endswith("/models"):
                return io.BytesIO(_json.dumps([{"path": "a.malloy"}, {"path": "b.malloy"}]).encode())
            return io.BytesIO(_json.dumps({**self.DOC, "path": url.rsplit("/", 1)[1]}).encode())
        for path, reads in (("a.malloy", "customers"), ("b.malloy", "people")):
            with mock.patch("urllib.request.urlopen", fake):
                rows = check_findable.field_facts("http://x", "e", "p", path)
            self.assertEqual({r["name"]: (r["model_path"], r["joined_source"]) for r in rows
                              if r["name"].startswith("buyer.")},
                             {"buyer.state": (path, reads), "buyer.home.city": (path, reads)}, path)


class Staleness(unittest.TestCase):
    """A stale package answers the models endpoint normally while describing
    the compile BEFORE the last save, so the compiled model is not the
    authority and must not be read as one."""

    def status(self, payload):
        import json as _json
        import urllib.request as _u
        real = _u.urlopen

        class Resp:
            def read(self): return _json.dumps(payload).encode()
        _u.urlopen = lambda req, timeout=30: Resp()
        try:
            return check_findable.stale_packages("http://x")
        finally:
            _u.urlopen = real

    def test_a_stale_package_is_named(self):
        self.assertEqual(
            self.status({"loadErrors": [{"environment": "e", "package": "p",
                                         "stale": True}]}),
            {("e", "p")})

    def test_an_ordinary_load_failure_is_not_staleness(self):
        # No `stale` flag: the package did not load at all, which is a
        # different fact and is visible by the package simply being absent.
        self.assertEqual(
            self.status({"loadErrors": [{"environment": "e", "package": "p",
                                         "message": "boom"}]}),
            set())

    def test_a_healthy_server_omits_the_field(self):
        self.assertEqual(self.status({"operationalState": "serving"}), set())

    def test_an_unreadable_status_is_not_read_as_healthy(self):
        # None means "could not tell", which main() reports rather than
        # silently treating the model as current.
        self.assertIsNone(check_findable.stale_packages("http://127.0.0.1:9"))

    def test_current_entities_refuses_a_stale_package(self):
        # run_baseline read the compiled model with no staleness check, so an
        # entity deleted since the last good compile read as declared.
        with mock.patch.object(check_findable, "stale_packages",
                               return_value={("e", "p")}), \
             mock.patch.object(check_findable, "compiled_entities") as compiled:
            declared, warning = check_findable.current_entities("http://x", "e", "p")
        self.assertIsNone(declared)
        self.assertIn("STALE", warning)
        compiled.assert_not_called()

    def test_current_entities_passes_a_current_package_through(self):
        with mock.patch.object(check_findable, "stale_packages", return_value=set()), \
             mock.patch.object(check_findable, "compiled_entities",
                               return_value={"s": {"source:s"}}):
            self.assertEqual(check_findable.current_entities("http://x", "e", "p"),
                             ({"s": {"source:s"}}, None))


class DottedJoinPaths(unittest.TestCase):
    """A dotted name is a join path, checked hop by hop against the joins the
    source declares.

    Reading only a source's OWN fields made every dotted id a miss: on the
    storefront tour set, five of eight reported misses, each one an id
    get_context returns as its top result. Resolving only the LAST hop, as a
    source name, then passed a bogus first hop and failed an aliased join.
    """

    PRODUCTS = [{"kind": "dimension", "name": "brand"},
                {"kind": "measure", "name": "product_count"}]
    # The shape the server returns: a join field carries the joined schema.
    FIELDS = [{"kind": "measure", "name": "total_sales"},
              {"kind": "join", "name": "products", "relationship": "one",
               "schema": {"fields": PRODUCTS}},
              {"kind": "join", "name": "buyer", "relationship": "one",
               "schema": {"fields": [{"kind": "dimension", "name": "state"}]}}]

    def findings(self, eid):
        declared = {"order_items": {"source:order_items"}}
        check_findable.add_fields(declared["order_items"], self.FIELDS)
        cases = [{"qid": "q1", "expectedEntities": {"required": [eid]}}]
        return check_findable.declared_findings(cases, declared)

    def test_a_reachable_join_path_is_not_a_finding(self):
        self.assertEqual(self.findings("dimension:order_items:products.brand"), [])

    def test_a_join_named_other_than_its_source_is_reachable(self):
        # `join_one: buyer is customers`: no source is called `buyer`.
        self.assertEqual(self.findings("dimension:order_items:buyer.state"), [])

    def test_the_kind_still_has_to_match_on_the_joined_source(self):
        out = self.findings("measure:order_items:products.brand")
        self.assertEqual(len(out), 1)
        self.assertIn("reaches no measure 'brand'", out[0])

    def test_an_unknown_hop_is_named_as_the_hop(self):
        out = self.findings("dimension:order_items:suppliers.name")
        self.assertEqual(len(out), 1)
        self.assertIn("has no join 'suppliers'", out[0])

    def test_a_bogus_first_hop_is_caught_even_when_the_last_hop_exists(self):
        out = self.findings("dimension:order_items:nowhere.products.brand")
        self.assertEqual(len(out), 1)
        self.assertIn("has no join 'nowhere'", out[0])

    def test_a_field_missing_on_the_joined_source_is_a_finding(self):
        out = self.findings("dimension:order_items:products.colour")
        self.assertEqual(len(out), 1)
        self.assertIn("'colour'", out[0])

    def test_a_malformed_id_is_reported_not_dropped(self):
        out = self.findings("dimension:brand")
        self.assertEqual(len(out), 1)
        self.assertIn("not a kind:source:name id", out[0])


class IndexWait(unittest.TestCase):
    """`embeddingIndex.status` is lexical | indexing | ready | error.

    Only `indexing` is worth waiting on; the other three are settled, and each
    says something different about what the misses mean.
    """

    def wait(self, reads, wait=300):
        """Run wait_for_index over scripted reads; returns (index, reads used)."""
        it = iter(reads)
        used = []

        def read(*_a):
            used.append(1)
            return next(it)

        index = check_findable.wait_for_index(
            "http://x", "e", "p", wait, read=read, sleep=lambda _s: None,
            clock=iter(range(0, 10_000)).__next__)
        return index, len(used)

    def test_ready_ends_the_wait_and_says_nothing(self):
        index, n = self.wait([{"status": "ready"}])
        self.assertEqual(n, 1)
        self.assertIsNone(check_findable.index_message(index, 300))

    def test_indexing_is_waited_on_until_it_settles(self):
        index, n = self.wait([{"status": "indexing"}, {"status": "indexing"},
                              {"status": "ready"}])
        self.assertEqual((index["status"], n), ("ready", 3))

    def test_indexing_past_the_deadline_says_so_and_asks_for_a_re_run(self):
        index, n = self.wait([{"status": "indexing"}] * 50, wait=3)
        self.assertEqual(index["status"], "indexing")
        self.assertLess(n, 50)
        msg = check_findable.index_message(index, 3)
        self.assertIn("still indexing after 3s", msg)
        self.assertIn("Re-run", msg)

    def test_lexical_is_terminal_and_says_the_run_measures_the_lexical_matcher(self):
        index, n = self.wait([{"status": "lexical"}])
        self.assertEqual(n, 1)
        msg = check_findable.index_message(index, 300)
        self.assertIn("no embedding provider", msg)
        self.assertIn("measures the lexical matcher", msg)

    def test_lexical_with_a_withheld_key_is_not_called_a_missing_provider(self):
        msg = check_findable.index_message(
            {"status": "lexical", "reason": "credential-withheld"}, 300)
        self.assertNotIn("no embedding provider", msg)
        self.assertIn("holds no key for now", msg)
        self.assertIn("Re-run", msg)

    def test_lexical_after_a_failed_rebuild_says_to_re_run(self):
        msg = check_findable.index_message(
            {"status": "lexical", "reason": "cooldown",
             "lastError": {"message": "429 from provider"}}, 300)
        self.assertNotIn("no embedding provider", msg)
        self.assertIn("429 from provider", msg)
        self.assertIn("Re-run", msg)

    def test_error_is_terminal_not_waited_on(self):
        _index, n = self.wait([{"status": "error", "reason": "cooldown"}])
        self.assertEqual(n, 1)

    def test_cooldown_says_to_re_run(self):
        msg = check_findable.index_message(
            {"status": "error", "reason": "cooldown",
             "lastError": {"message": "429 from provider"}}, 300)
        self.assertIn("cooldown", msg)
        self.assertIn("Re-run", msg)
        self.assertIn("429 from provider", msg)

    def test_too_many_entities_says_to_upgrade(self):
        # Only an older server sends it; the setting it named is removed.
        msg = check_findable.index_message(
            {"status": "error", "reason": "too-many-entities"}, 300)
        self.assertIn("Upgrade Publisher", msg)
        self.assertNotIn("maxEntities", msg)
        self.assertNotIn("Re-run", msg)

    def test_any_other_error_shows_the_reason_and_the_server_message(self):
        msg = check_findable.index_message(
            {"status": "error", "reason": "provider-error",
             "lastError": {"message": "401 bad key"}}, 300)
        self.assertIn("provider-error", msg)
        self.assertIn("401 bad key", msg)

    def test_an_error_with_no_reason_or_message_still_says_something(self):
        msg = check_findable.index_message({"status": "error"}, 300)
        self.assertIn("reason: unknown", msg)
        self.assertIn("no message given", msg)

    def test_a_server_with_no_field_ends_the_wait_and_is_not_read_as_ready(self):
        index, n = self.wait([None])
        self.assertIsNone(index)
        self.assertEqual(n, 1)
        self.assertIn("could not be read",
                      check_findable.index_message(index, 300))


class EmbeddingIndexRead(unittest.TestCase):
    def read(self, payload):
        """Read the index from a server holding `payload` as its package
        resource. A payload carrying `embeddingIndex` is a current server,
        which serves the object from `GET …/embedding-index`; one without it
        is an older server, whose `/embedding-index` 404s."""
        import json as _json

        class Resp:
            def __init__(self, body): self.body = body
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def read(self): return _json.dumps(self.body).encode()

        def urlopen(req, timeout=None):
            url = req.full_url
            if url.endswith("/embedding-index"):
                if "embeddingIndex" in payload:
                    return Resp(payload["embeddingIndex"])
                raise check_findable.urllib.error.HTTPError(
                    url, 404, "Not Found", None, None)
            return Resp(payload)

        with mock.patch.object(check_findable.urllib.request, "urlopen",
                               urlopen):
            return check_findable.embedding_index("http://x", "e", "p")

    def test_an_older_server_is_read_from_the_package_resource(self):
        idx = {"status": "ready"}
        import json as _json
        calls = []

        class Resp:
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def read(self): return _json.dumps({"embeddingIndex": idx}).encode()

        def urlopen(req, timeout=None):
            url = req.full_url
            calls.append(url)
            if url.endswith("/embedding-index"):
                raise check_findable.urllib.error.HTTPError(
                    url, 404, "Not Found", None, None)
            return Resp()

        with mock.patch.object(check_findable.urllib.request, "urlopen",
                               urlopen):
            self.assertEqual(
                check_findable.embedding_index("http://x", "e", "p"), idx)
        self.assertEqual(len(calls), 2)

    def test_the_whole_object_comes_back_so_reason_is_not_lost(self):
        idx = {"status": "error", "reason": "cooldown",
               "lastError": {"message": "m"}}
        self.assertEqual(self.read({"embeddingIndex": idx}), idx)

    def test_an_older_server_with_no_field_reads_as_none(self):
        self.assertIsNone(self.read({"name": "p"}))

    def test_a_field_with_no_status_reads_as_none(self):
        self.assertIsNone(self.read({"embeddingIndex": {}}))


class WhatTheWordListLeavesOutOfTheIndex(unittest.TestCase):
    def test_the_copy_matches_the_server_s_word_list(self):
        # The patterns are a copy of the server's. In this repository the server's file is beside the skills, so
        # a change to its word list fails here until the copy follows. Outside it (an installed skill) there is
        # nothing to compare with.
        import pathlib
        import re
        server = pathlib.Path(__file__).resolve().parents[3] / "packages/server/src/retrieval/index/doc_parts.ts"
        if not server.exists():
            self.skipTest("no server source beside the skills")
        text = server.read_text()
        rule = re.search(r"const RULE =\s*/(.+)/i;", text).group(1)
        example = re.search(r"const EXAMPLE = /(.+)/;", text).group(1)
        self.assertEqual(check_findable.RULE_WORDS.pattern, rule)
        self.assertTrue(check_findable.RULE_WORDS.flags & re.I)
        self.assertEqual(check_findable.EXAMPLE_WORDS.pattern, example)

    """Live, FeederWatch: `checklist_count` is written "Number of distinct checklists, valid rows only. A
    checklist that reported no birds at all has no valid row, so it is not counted." The word "only" files
    the first sentence as a rule, and the server (with no chat model) indexed only the second. A search for
    "number of checklists" ranked the field fifth."""

    def test_a_sentence_with_a_rule_word_is_named_with_the_word(self):
        doc = ("Number of distinct checklists, valid rows only. A checklist that reported no birds at all has "
               "no valid row, so it is not counted.")
        self.assertEqual(check_findable.rule_sentences(doc), [("Number of distinct checklists, valid rows only.", "only")])
        # A doc of one sentence is never split, whatever it says.
        self.assertEqual(check_findable.rule_sentences("Number of distinct sites that submitted counts, valid rows only."), [])
        self.assertEqual(check_findable.rule_sentences("Total sales. A second plain sentence."), [])
        # Every sentence a rule: the first is kept as what the field is.
        self.assertEqual(check_findable.rule_sentences("Never average it. Do not sum it either."),
                         [("Do not sum it either.", "do not")])

    def test_a_field_row_carries_its_doc_and_its_rule_sentences(self):
        f = {"name": "checklist_count", "kind": "measure", "annotations": [
            {"value": "#(doc) Number of distinct checklists, valid rows only. A checklist with no birds is not counted.\n"}]}
        (row,) = check_findable.field_rows("observations", [f], "index.malloy")
        self.assertEqual((row["doc"], row["rule_sentences"], row["rule_words"]),
                         ("Number of distinct checklists, valid rows only. A checklist with no birds is not counted.",
                          "Number of distinct checklists, valid rows only.", "only"))
        (plain,) = check_findable.field_rows("s", [{"name": "x", "kind": "dimension"}], "m.malloy")
        self.assertEqual((plain["doc"], plain["rule_sentences"], plain["rule_words"]), ("", "", ""))



class Hosted(unittest.TestCase):
    """A hosted server: every call carries the token, the catalog comes from
    get_context's own listing when no REST catalog is read, and a miss says
    which step of search lost it, or that the reply carried no trace."""

    SOURCES = {0: {"sources": [{"source_info": {"resource_id": {"source": "flights", "model_path": "f.malloy"}}}],
                   "next_offset": 1},
               1: {"sources": [{"source_info": {"resource_id": {"source": "airports", "model_path": "a.malloy"}}}]}}
    FIELDS = {("flights", 0): {"sources": [{"entities": [{"entity_id": "measure:flights:flight_count"}]}],
                               "next_entity_offset": 1},
              ("flights", 1): {"sources": [{"entities": [{"entity_id": "dimension:flights:carrier.name"}]}]},
              ("airports", 0): {"sources": [{"entities": [{"entity_id": "dimension:airports:state"}]}]}}

    def answer(self, args):
        if args.get("search_targets"):
            return {"sources": []}
        scope = args["scopes"][0]
        if "source" in scope:
            return self.FIELDS[(scope["source"], args.get("entity_offset", 0))]
        return self.SOURCES[args.get("offset", 0)]

    def test_the_listing_is_read_page_by_page_into_the_catalog(self):
        got = check_findable.listing_entities("u", "e", "p", call=self.answer)
        self.assertEqual(got, {"flights": {"source:flights", "measure:flight_count", "dimension:carrier.name"},
                               "airports": {"source:airports", "dimension:state"}})

    def test_every_call_carries_the_header_and_a_missing_id_is_named_from_the_listing(self):
        import json as _json
        import tempfile
        seen = []

        def urlopen(req, timeout=None):
            seen.append(dict(req.header_items()))
            if req.get_header("Authorization") != "Bearer tok":
                raise check_findable.urllib.error.HTTPError(req.full_url, 401, "Unauthorized", None, None)
            args = _json.loads(req.data)["params"]["arguments"]
            text = _json.dumps(self.answer(args))
            body = _json.dumps({"result": {"content": [{"text": text}]}}).encode()
            return mock.Mock(read=lambda: body)

        with tempfile.TemporaryDirectory() as d:
            c = {"qid": "q1", "question": "?", "expectedEntities": {"required": ["measure:flights:gone"]}}
            open(os.path.join(d, "cases.jsonl"), "w").write(_json.dumps(c) + "\n")
            out = io.StringIO()
            with mock.patch.object(check_findable.urllib.request, "urlopen", urlopen), \
                    mock.patch("sys.stdout", out):
                code = check_findable.main(["--set", d, "--mcp-url", "https://host/mcp", "--environment", "e",
                                            "--package", "p", "--mcp-header", "Authorization: Bearer tok"])
        self.assertEqual(code, 1)
        self.assertTrue(seen and all(h.get("Authorization") == "Bearer tok" for h in seen))
        self.assertTrue(all(h.get("X-publisher-retrieval-trace") == "full" for h in seen))
        self.assertIn("served catalog (get_context listing): 5 entities across 2 sources", out.getvalue())
        self.assertIn("measure:flights:gone: get_context lists no field 'gone' on flights; it cannot tell one that "
                      "curation hides from one that is missing", out.getvalue())
        self.assertNotIn("compiled", out.getvalue().split("served catalog")[1])

    def test_a_listing_miss_is_said_as_the_listings_and_never_blames_a_join_it_does_not_list(self):
        declared = check_findable.listing_entities("u", "e", "p", call=self.answer)
        cases = [{"qid": "q1", "expectedEntities": {"required": [
            "dimension:flights:origin.city", "dimension:hangars:x"]}}]
        self.assertEqual(check_findable.declared_findings(cases, declared, listed=True), [
            "dimension:flights:origin.city: get_context lists no field 'origin.city' on flights; it cannot tell one "
            "that curation hides from one that is missing (required by q1)",
            "dimension:hangars:x: get_context lists no source 'hangars'; it cannot tell one that curation hides "
            "from one that is missing (required by q1)"])

    def trace(self, kept):
        return {"sources": [], "retrieval_trace_full": {"fcj": {
            "search": [{"target_index": 0, "candidates": [{"id": "measure:flights:delay", "rank": 3}]}],
            "group": {"kept": [{"source": s, "offers": {"0": [{"id": "measure:flights:delay"}]}} for s in kept]},
            "rerank": {"mode": "judged", "sources": []}}}}

    def test_a_miss_names_the_step_that_lost_it(self):
        self.assertEqual(check_findable.lost_at(self.trace([]), "measure:flights:delay"),
                         "lost after search, at rank 3: " + check_findable.measure_rules.CUT_WORDS["source_not_kept"])
        self.assertEqual(check_findable.lost_at(self.trace(["flights"]), "measure:flights:delay"),
                         "lost after search, at rank 3: " + check_findable.measure_rules.CUT_WORDS["not_picked"])
        self.assertEqual(check_findable.lost_at(self.trace(["flights"]), "measure:flights:other"),
                         "lost at search: not a candidate of the search")

    def test_a_reply_with_no_trace_says_the_stage_is_unknown(self):
        self.assertEqual(check_findable.lost_at({"sources": []}, "measure:flights:delay"),
                         "no trace: stage unknown")


if __name__ == "__main__":
    unittest.main()
