#!/usr/bin/env python3
"""Tests for publisher_rest. Stdlib only: python3 publisher_rest_test.py"""
import json
import os
import unittest
import urllib.error
import unittest.mock

import publisher_rest
from publisher_rest import rows_from_result, uncell


def envelope(fields, records):
    """A query response in the shape Publisher returns."""
    return {"schema": {"fields": [{"name": n} for n in fields]},
            "data": {"array_value": records}}


def record(*cells):
    return {"kind": "record_cell", "record_value": list(cells)}


class PackageVersionTests(unittest.TestCase):
    """Read off GET package (versionId, latestVersion) and GET versions/{id}."""

    def read(self, responses):
        def fake(base, path, timeout=30):
            r = responses.get(path)
            if isinstance(r, Exception):
                raise r
            return r
        with unittest.mock.patch.object(publisher_rest, "get_json", side_effect=fake):
            return publisher_rest.package_version("http://x", "e", "p")

    def test_published_latest_with_its_hash(self):
        got = self.read({
            "api/v0/environments/e/packages/p": {"versionId": "1.2.0", "latestVersion": "1.2.0"},
            "api/v0/environments/e/packages/p/versions/1.2.0":
                {"id": "1.2.0", "latest": True, "contentHash": "h", "archived": False}})
        self.assertEqual(got, {"id": "1.2.0", "latest": True, "contentHash": "h", "archived": False})

    def test_unversioned_package_has_no_id(self):
        self.assertEqual(self.read({"api/v0/environments/e/packages/p": {"name": "p"}}), {"id": None})

    def test_unreachable_server_is_empty(self):
        self.assertEqual(self.read({"api/v0/environments/e/packages/p": OSError("refused")}), {})

    def test_a_failed_version_read_keeps_the_id(self):
        got = self.read({
            "api/v0/environments/e/packages/p": {"versionId": "1.2.0", "latestVersion": "1.3.0"},
            "api/v0/environments/e/packages/p/versions/1.2.0": OSError("404")})
        self.assertEqual(got, {"id": "1.2.0", "latest": False, "contentHash": None, "archived": None})


class Givens(unittest.TestCase):
    """What a gated model needs of a question's givens, read off the model the server serves."""

    DENIED = 'HTTP 403: {"reason": "ACCESS_DENIED", "message": "Access denied for source \\"sales\\"."}'
    MODEL = {"givens": [{"name": "STORES"}],
             "sources": [{"name": "sales", "authorize": ["'north' in $STORES"]}]}

    def ask(self, f, *a):
        with unittest.mock.patch.object(publisher_rest, "model_doc", return_value=self.MODEL):
            return f(*a)

    def test_only_the_givens_the_model_declares_are_sent(self):
        self.assertEqual(self.ask(publisher_rest.givens_taken, "u", "e", "p", "m", {"STORES": ["north"], "X": 1}),
                         {"STORES": ["north"]})
        self.assertIsNone(self.ask(publisher_rest.givens_taken, "u", "e", "p", "m", {"X": 1}))

    def test_a_refusal_names_the_given_the_gate_reads(self):
        why = lambda error, givens: self.ask(publisher_rest.access_refusal, error, givens, "u", "e", "p", "m")  # noqa: E731
        self.assertIn("no value for the given STORES", why(self.DENIED, None))
        self.assertIn("does not let in the value", why(self.DENIED, {"STORES": ["x"]}))
        self.assertIsNone(why("HTTP 400: no such field", None))


class ServedPackageDirTests(unittest.TestCase):
    """A published version lives in <package>/<version>/; latest's is the one served."""

    def setUp(self):
        import tempfile, pathlib
        self.root = pathlib.Path(tempfile.mkdtemp())
        (self.root / "p" / "1.0.1").mkdir(parents=True)
        (self.root / "p" / "1.0.1" / "m.malloy").write_text("source: s is x")

    def resolve(self, version_id, text=None, fails=None, withheld=False):
        def fake(base, path, timeout=30):
            if path == "api/v0/projects":
                return [{"name": "e", "location": str(self.root)}]
            if path == "api/v0/environments/e/packages/p":
                return {"versionId": version_id, "latestVersion": version_id}
            if path == "api/v0/environments/e/packages/p/models/m.malloy" and (text or fails or withheld):
                if fails:
                    raise fails
                return {"sourceText": text} if text else {"type": "source"}
            raise OSError(path)
        with unittest.mock.patch.object(publisher_rest, "get_json", side_effect=fake):
            return (publisher_rest.served_package_dir("http://x", "e", "p"),
                    publisher_rest.served_model_bytes("http://x", "e", "p", "m.malloy"))

    def test_a_published_package_resolves_to_latest_s_directory(self):
        d, m = self.resolve("1.0.1")
        self.assertEqual(d, self.root / "p" / "1.0.1")
        self.assertEqual(m, b"source: s is x")

    def test_a_watched_package_s_model_is_the_server_s_own_text(self):
        # No route names the folder a watched package is mounted from. An older start's copy may be there.
        self.assertEqual(self.resolve(None, "source: s is watched")[1], b"source: s is watched")
        (self.root / "p" / "m.malloy").write_text("source: s is left_over")
        self.assertEqual(self.resolve(None, "source: s is watched")[1], b"source: s is watched")

    def test_a_folder_nothing_ties_to_what_is_served_is_never_read_for_the_model(self):
        # A copy an earlier start left where a watched package's name would be.
        (self.root / "p" / "m.malloy").write_text("source: s is left_over")
        gone = urllib.error.HTTPError("u", 404, "no", {}, None)
        for kw in ({"withheld": True}, {"fails": gone}, {"fails": TimeoutError()}):
            self.assertIsNone(self.resolve(None, **kw)[1], kw)
            self.assertEqual(self.resolve("1.0.1", **kw)[1], b"source: s is x")   # a published version's own folder

    def test_why_the_served_model_is_unknown_tells_the_causes_apart(self):
        for want, reply in (("withholds", {"type": "source"}), ("HTTP 404", urllib.error.HTTPError("u", 404, "no", {}, None)),
                            ("did not answer in time", urllib.error.URLError(TimeoutError("timed out"))),
                            ("could not be reached", ConnectionRefusedError("refused"))):
            def fake(base, path, timeout=30):
                if "/models/" in path and not isinstance(reply, Exception):
                    return reply
                raise reply if isinstance(reply, Exception) else OSError(path)
            with unittest.mock.patch.object(publisher_rest, "get_json", side_effect=fake):
                got, why = publisher_rest.served_model("http://x", "e", "p", "m.malloy")
            self.assertIsNone(got)
            self.assertIn(want, why)

    def test_a_file_an_index_malloy_hides_is_read_when_the_server_shows_it_and_named_when_it_does_not(self):
        """A run whose model path is a file `index.malloy` imports was told the package has no such file, and none
        of its queries was run again."""
        def error(code):
            return urllib.error.HTTPError("u", code, "no", {}, None)
        for shows, listed, got, why in ((True, ["index.malloy"], b"source: s is hidden", ""),
                                        (False, ["index.malloy"], None, "its index.malloy hides it"),
                                        (False, ["other.malloy"], None, "no such model file")):
            def fake(base, path, timeout=30):
                if path.endswith("/models"):
                    return [{"path": x} for x in listed]
                if "/models/m.malloy" in path:
                    if "includeHiddenFilesAndSources=true" not in path:
                        raise error(404)
                    if not shows:
                        raise error(400)
                    return {"sourceText": "source: s is hidden"}
                raise OSError(path)
            with self.subTest(shows=shows, listed=listed), \
                    unittest.mock.patch.object(publisher_rest, "get_json", side_effect=fake):
                text, said = publisher_rest.served_model("http://x", "e", "p", "m.malloy")
                self.assertEqual(text, got)
                self.assertIn(why, said)
                if "hides" in why:
                    self.assertIn('"targetModelPath": "index.malloy"', said)

    def test_build_metadata_maps_to_the_server_s_folder_name(self):
        (self.root / "p" / "1.0.0_b1").mkdir()
        d, _ = self.resolve("1.0.0+b1")
        self.assertEqual(d, self.root / "p" / "1.0.0_b1")

    def test_a_version_whose_folder_is_missing_is_none_not_the_root(self):
        d, m = self.resolve("2.0.0")
        self.assertIsNone(d)
        self.assertIsNone(m)

    def test_an_unversioned_package_is_its_own_directory(self):
        d, m = self.resolve(None)
        self.assertEqual(d, self.root / "p")
        self.assertIsNone(m)


class UncellTests(unittest.TestCase):
    def test_scalars_by_value_key(self):
        self.assertEqual(uncell({"string_value": "Levi's"}), "Levi's")
        self.assertEqual(uncell({"number_value": 27016}), 27016)
        self.assertEqual(uncell({"boolean_value": False}), False)

    def test_null_cell_is_none(self):
        # No `_value` key at all. The shallow parser this replaced got this
        # right by accident (its default was None); assert it on purpose.
        self.assertIsNone(uncell({"kind": "null_cell"}))

    def test_nested_record_is_walked(self):
        # The case the two implementations disagreed on. The shallow parser
        # returned the raw envelope here, and those rows reached the judge.
        cell = record({"number_value": 2022}, {"number_value": 91})
        self.assertEqual(uncell(cell), {"c0": 2022, "c1": 91})

    def test_nested_array_of_records_is_walked(self):
        cell = {"kind": "array_cell", "array_value": [record({"number_value": 1})]}
        out = uncell(cell)
        self.assertEqual(out, [{"c0": 1}])
        self.assertNotIn("record_value", repr(out))

    def test_unknown_cell_shape_passes_through(self):
        # Reporting a shape we do not know beats inventing None for it.
        self.assertEqual(uncell({"mystery": 1}), {"mystery": 1})


class RowsFromResultTests(unittest.TestCase):
    def test_names_come_from_schema_positionally(self):
        body = envelope(["brand", "n"],
                        [record({"string_value": "Levi's"}, {"number_value": 27016})])
        self.assertEqual(rows_from_result(body), [{"brand": "Levi's", "n": 27016}])

    def test_result_may_be_a_json_string(self):
        import json
        body = envelope(["n"], [record({"number_value": 1})])
        self.assertEqual(rows_from_result({"result": json.dumps(body)}),
                         [{"n": 1}])

    def test_result_may_be_a_plain_list(self):
        self.assertEqual(rows_from_result({"result": [{"a": 1}]}), [{"a": 1}])

    def test_no_rows_is_empty_not_an_error(self):
        # An empty result carries evidence (the query ran, nothing matched);
        # it must not be indistinguishable from a transport failure.
        self.assertEqual(rows_from_result(envelope(["n"], [])), [])

    def test_nest_column_is_usable_rows(self):
        body = envelope(["brand", "by_year"], [
            record({"string_value": "Levi's"},
                   {"kind": "array_cell",
                    "array_value": [record({"number_value": 2022})]})])
        self.assertEqual(rows_from_result(body),
                         [{"brand": "Levi's", "by_year": [{"c0": 2022}]}])


class CompactJson(unittest.TestCase):
    """The request asks for compact rows, which is what recovers the names
    inside a nest.

    The typed envelope does not repeat field names below the top level, so a
    nested record came back keyed `c0`, `c1`. A golden written the way its
    author ran the query -- with the real column names -- then read as DRIFT,
    and drift blocks an arm. Publisher has answered this all along; the
    request just never asked.
    """

    def send(self, body):
        """Capture the request `query()` builds, and hand back `body`."""
        seen = {}

        class Resp:
            def read(self_): return json.dumps(body).encode()
            def __enter__(self_): return self_
            def __exit__(self_, *a): return False

        def fake(req, timeout=None):
            seen["payload"] = json.loads(req.data.decode())
            return Resp()

        with unittest.mock.patch.object(publisher_rest.urllib.request,
                                        "urlopen", fake):
            rows = publisher_rest.query("http://x", "e", "p", "m.malloy",
                                        "run: x -> { ... }")
        return seen["payload"], rows

    def test_the_request_asks_for_compact_rows(self):
        payload, _ = self.send({"result": "[]"})
        self.assertIs(payload["compactJson"], True)
        self.assertEqual(payload["query"], "run: x -> { ... }")

    def test_givens_travel_in_the_request_body(self):
        seen = {}

        class Resp:
            def read(self_): return b'{"result": "[]"}'
            def __enter__(self_): return self_
            def __exit__(self_, *a): return False

        def fake(req, timeout=None):
            seen["payload"] = json.loads(req.data.decode())
            return Resp()

        with unittest.mock.patch.object(publisher_rest.urllib.request,
                                        "urlopen", fake):
            publisher_rest.query("http://x", "e", "p", "m.malloy", "run: x",
                                 givens={"region": "West"})
            self.assertEqual(seen["payload"]["givens"], {"region": "West"})
            publisher_rest.query("http://x", "e", "p", "m.malloy", "run: x")
            self.assertNotIn("givens", seen["payload"])

    def test_a_result_the_default_row_limit_cut_off_is_refused(self):
        rows = json.dumps([{"n": i} for i in range(3)])
        with self.assertRaises(publisher_rest.RowCapped) as e:
            self.send({"result": rows, "queryRowLimit": 3, "queryRowLimitSource": "server_default"})
        self.assertIn("--query-default-row-limit", str(e.exception))
        # The query's own limit returning that many rows is complete, and a
        # default limit not reached cut nothing.
        self.assertEqual(len(self.send({"result": rows, "queryRowLimit": 3,
                                        "queryRowLimitSource": "query"})[1]), 3)
        self.assertEqual(len(self.send({"result": rows, "queryRowLimit": 1000,
                                        "queryRowLimitSource": "server_default"})[1]), 3)
        # try_query reports it as an error, so a golden is never checked
        # against a prefix of its rows.
        body = {"result": rows, "queryRowLimit": 3, "queryRowLimitSource": "server_default"}

        class Resp:
            def read(self_): return json.dumps(body).encode()
            def __enter__(self_): return self_
            def __exit__(self_, *a): return False
        with unittest.mock.patch.object(publisher_rest.urllib.request, "urlopen",
                                        lambda req, timeout=None: Resp()):
            got, err = publisher_rest.try_query("http://x", "e", "p", "m.malloy", "run: x")
            timed = publisher_rest.timed_query("http://x", "e", "p", "m.malloy", "run: x")
        self.assertEqual(got, [])
        self.assertIn("default row limit", err)
        self.assertEqual((timed["rowsCapped"], len(timed["rows"]), timed["error"]), (3, 3, None))

    def test_a_nest_keeps_its_field_names(self):
        # What the server returns under compactJson: `result` is a JSON
        # STRING of plain rows, nested names intact.
        body = {"result": json.dumps(
            [{"carrier": "WN", "n": 2,
              "top_dest": [{"destination_code": "PHX", "d": 1}]}])}
        _, rows = self.send(body)
        self.assertEqual(rows[0]["top_dest"], [{"destination_code": "PHX",
                                                "d": 1}])
        self.assertNotIn("c0", rows[0]["top_dest"][0])

    def test_the_envelope_path_still_works(self):
        # Kept as a fallback: a server that ignores the flag still parses.
        body = envelope(["n"], [record({"number_value": 7})])
        _, rows = self.send(body)
        self.assertEqual(rows, [{"n": 7}])



class ExtractBuildTests(unittest.TestCase):
    """An extract's manifest entry and its state, in the shapes a standalone
    Publisher answered with after an auto build (2026-12-08)."""

    ENTRY = {"sourceEntityId": "orders__x8", "sourceName": "orders", "origin": "persist",
             "materializedTableId": "m1:orders__x8__g1", "physicalTableName": "orders__x8__g1",
             "connectionName": "duckdb", "destination": "lake", "rowCount": 2000000,
             "queryCostBytes": None, "buildDurationMs": 9434, "builtAt": "2026-12-08T21:15:01.952Z",
             "dataAsOf": "2026-12-08T21:14:52.748Z",
             "extract": {"target": "lake.orders", "address": "orders__x8", "generation": 1, "snapshot": 3}}

    def test_an_extract_entry_is_an_extract_into_its_destination(self):
        (b,) = publisher_rest.build_costs({"entries": {"orders__x8": self.ENTRY}})
        self.assertEqual((b["origin"], b["storage"], b["generation"], b["target"], b["rows"], b["buildMs"]),
                         ("extract", "lake", 1, "lake.orders", 2000000, 9434))
        self.assertEqual(b["dataAsOf"], "2026-12-08T21:14:52.748Z")

    def state(self, extract_state):
        status = {"environments": [{"name": "e", "packages": [{"name": "p", "extracts": [
            {"target": "lake.orders", "sourceName": "orders", "state": extract_state, "generation": 1}]}]}]}
        responses = {
            "api/v0/environments/e/packages/p/build-plan": {"sources": {"orders@m.malloy": {
                "name": "orders", "extract": {"target": "lake.orders"}}}, "refusedSources": {}},
            # The package's binding fields stay unbound after an extract binds.
            "api/v0/environments/e/packages/p/status": {"manifestBindingStatus": "unbound"},
            "api/v0/environments/e/packages/p/materializations?limit=1": [],
            "api/v0/status": status}

        def get_json(base, path, timeout=30):
            if path in responses:
                return responses[path]
            raise OSError("HTTP Error 404")
        with unittest.mock.patch.object(publisher_rest, "get_json", get_json):
            return publisher_rest.materialization_state("http://x", "e", "p")

    def test_a_build_the_served_plan_no_longer_names_is_not_reported(self):
        # The candidate was built, then the model before it was served again.
        built = {"id": "r1", "manifest": {"entries": {"orders__x8": {**self.ENTRY, "extract": None}}}}
        responses = {
            "api/v0/environments/e/packages/p/build-plan": {"sources": {}, "refusedSources": {}},
            "api/v0/environments/e/packages/p/materializations?limit=1": [built]}

        def get_json(base, path, timeout=30):
            if path in responses:
                return responses[path]
            raise OSError("HTTP Error 404")
        with unittest.mock.patch.object(publisher_rest, "get_json", get_json):
            self.assertNotIn("builds", publisher_rest.materialization_state("http://x", "e", "p"))
            responses["api/v0/environments/e/packages/p/build-plan"] = {
                "sources": {"orders@m.malloy": {"name": "orders"}}, "refusedSources": {}}
            got = publisher_rest.materialization_state("http://x", "e", "p")
        self.assertEqual([b["source"] for b in got["builds"]], ["orders"])

    def test_a_built_table_gets_its_rows_and_bytes_from_the_stats_route(self):
        # The manifest reports no rows on a local build; one stats read of the table fills them in.
        entry = {**self.ENTRY, "extract": None, "rowCount": None, "connectionName": "duckdb"}
        built = {"id": "r1", "manifest": {"entries": {"orders__x8": entry}}}
        stats = "api/v0/environments/e/packages/p/connections/duckdb/schemas/main/tables/orders__x8__g1/stats"
        responses = {
            "api/v0/environments/e/packages/p/build-plan": {"sources": {"orders@m.malloy": {"name": "orders"}},
                                                            "refusedSources": {}},
            "api/v0/environments/e/packages/p/materializations?limit=1": [built],
            stats: {"status": "answered", "resource": "main.orders__x8__g1", "method": "counted",
                    "asOf": "2026-12-09T19:10:00Z", "rowCount": 971180, "bytes": 31457280}}

        def get_json(base, path, timeout=30):
            if path in responses:
                return responses[path]
            raise OSError("HTTP Error 404")
        with unittest.mock.patch.object(publisher_rest, "get_json", get_json):
            (b,) = publisher_rest.materialization_state("http://x", "e", "p")["builds"]
            self.assertEqual((b["rows"], b["storedBytes"]), (971180, 31457280))
            # An estimate is not a row count: the bytes are kept, the rows stay unknown.
            responses[stats] = {**responses[stats], "method": "estimated", "rowCountBand": {"low": 0, "high": 971180}}
            (b,) = publisher_rest.materialization_state("http://x", "e", "p")["builds"]
            self.assertEqual((b["rows"], b["storedBytes"]), (None, 31457280))
            # A table that is gone, or a server without the route: nothing, never zero.
            del responses[stats]
            (b,) = publisher_rest.materialization_state("http://x", "e", "p")["builds"]
            self.assertEqual((b["rows"], b["storedBytes"]), (None, None))

    def test_an_extract_is_bound_by_its_own_state_not_the_package_binding(self):
        got = self.state("bound")
        self.assertEqual((got["extractSources"], got["bound"]), (["orders"], True))
        self.assertEqual(got["extracts"], [{"source": "orders", "state": "bound", "generation": 1}])
        self.assertFalse(self.state("awaiting_build")["bound"])


class PackageIdentityTests(unittest.TestCase):
    """The served identity comes from the package's serving state, and on older
    servers from its `/status` entry or the package resource."""

    def identity(self, responses):
        def get_json(base, path):
            if path in responses:
                return responses[path]
            raise OSError("HTTP Error 404")
        with unittest.mock.patch.object(publisher_rest, "get_json", get_json):
            return publisher_rest.package_identity("http://x", "env", "pkg")

    def test_the_serving_state_answers(self):
        state = {"name": "pkg", "sourceContentSha": "abc", "servedRevision": "r1"}
        self.assertEqual(
            self.identity({"api/v0/environments/env/packages/pkg/status": state}),
            {"sourceContentSha": "abc", "servedRevision": "r1"})

    def test_a_server_without_the_route_answers_from_its_status_entry(self):
        status = {"environments": [{"name": "env", "packages": [
            {"name": "other", "sourceContentSha": "zzz"},
            {"name": "pkg", "sourceContentSha": "abc", "servedRevision": "r1"},
        ]}]}
        self.assertEqual(self.identity({"api/v0/status": status}),
                         {"sourceContentSha": "abc", "servedRevision": "r1"})

    def test_a_versioned_package_answers_from_its_latest_version(self):
        status = {"environments": [{"name": "env", "packages": [
            {"name": "pkg", "versionId": "1.0.0", "latestVersion": "1.1.0",
             "sourceContentSha": "old"},
            {"name": "pkg", "versionId": "1.1.0", "latestVersion": "1.1.0",
             "sourceContentSha": "new"},
        ]}]}
        self.assertEqual(self.identity({"api/v0/status": status}),
                         {"sourceContentSha": "new"})

    def test_an_older_server_answers_from_the_package_resource(self):
        status = {"environments": [{"name": "env", "packages": [{"name": "pkg"}]}]}
        pkg = {"sourceContentSha": "abc", "servedRevision": "r1"}
        self.assertEqual(
            self.identity({"api/v0/status": status,
                           "api/v0/environments/env/packages/pkg": pkg}),
            {"sourceContentSha": "abc", "servedRevision": "r1"})

class BuildCosts(unittest.TestCase):
    def test_one_row_per_built_table_with_what_the_server_reported(self):
        manifest = {"entries": {
            "b@m": {"sourceName": "b", "rowCount": 10, "buildDurationMs": 400,
                    "queryCostBytes": None, "storageDestinationName": "lake"},
            "a@m": {"sourceName": "a", "origin": "preaggregate", "rowCount": 3,
                    "buildDurationMs": None, "queryCostBytes": 2048},
            "bad@m": {"sourceName": "bad", "error": "boom"}}}
        got = publisher_rest.build_costs(manifest)
        self.assertEqual([b["source"] for b in got], ["a", "b", "bad"])  # sorted
        # A failed table is kept with its error: it cost a build and serves nothing.
        self.assertEqual(got[2], {"source": "bad", "origin": "persist", "table": None, "tableId": None,
                                  "error": "boom"})
        self.assertEqual((got[0]["origin"], got[0]["buildMs"], got[0]["scannedBytes"]),
                         ("preaggregate", None, 2048))                  # null stays null
        self.assertEqual((got[1]["origin"], got[1]["rows"], got[1]["storage"]),
                         ("persist", 10, "lake"))

    def test_serve_verdicts_are_one_row_per_table_and_say_which_do_not_serve(self):
        raw = [{"sourceName": "r2", "origin": "rollup", "tier": "database", "verdict": "serves",
                "message": "The rollup of `oi` at (category, region) serves from its table."},
               {"sourceName": "r1", "origin": "materialize", "tier": "database", "verdict": "live",
                "reason": "served_copy", "message": "m", "fixes": ["f"]}, "junk"]
        got = publisher_rest.serve_verdicts(raw)
        self.assertEqual([v["source"] for v in got], ["r1", "r2"])
        self.assertEqual((got[0]["reason"], got[0]["fixes"]), ("served_copy", ["f"]))
        self.assertNotIn("reason", got[1])

    def test_two_tables_of_one_source_are_two_rows_named_by_their_table(self):
        manifest = {"entries": {
            "r1@m": {"sourceName": "orders", "origin": "rollup", "physicalTableName": "s.orders_by_day",
                     "materializedTableId": "t1", "rowCount": 30, "buildDurationMs": 50},
            "r2@m": {"sourceName": "orders", "origin": "rollup", "physicalTableName": "s.orders_by_month",
                     "materializedTableId": "t2", "rowCount": 1, "buildDurationMs": None}}}
        got = publisher_rest.build_costs(manifest)
        self.assertEqual([(b["source"], b["table"], b["tableId"], b["buildMs"]) for b in got],
                         [("orders", "s.orders_by_day", "t1", 50), ("orders", "s.orders_by_month", "t2", None)])

    def test_no_manifest_is_no_builds(self):
        for m in (None, {}, {"entries": None}, "x"):
            self.assertEqual(publisher_rest.build_costs(m), [])


class Auth(unittest.TestCase):
    def test_a_token_is_sent_only_when_one_is_given(self):
        import os
        from unittest import mock
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("EVAL_PUBLISHER_TOKEN", None)
            self.assertEqual(publisher_rest.auth_headers(), {})
        with mock.patch.dict(os.environ, {"EVAL_PUBLISHER_TOKEN": "t0k"}):
            self.assertEqual(publisher_rest.auth_headers(), {"Authorization": "Bearer t0k"})

    def _env(self, **extra):
        import os
        from unittest import mock
        patch = mock.patch.dict(os.environ, {"EVAL_PUBLISHER_TOKEN": "t0k", **extra})
        patch.start()
        self.addCleanup(patch.stop)
        if "EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN" not in extra:
            os.environ.pop("EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN", None)

    def test_a_token_over_plain_http_to_another_host_is_refused_naming_the_host_and_the_override(self):
        self._env()
        for url in ("http://box.example/api", "http://10.0.0.7:4000/x", "http://[2001:db8::1]/x",
                    "http://localhost.example/x", "http://128.0.0.1/x"):
            with self.assertRaises(publisher_rest.InsecureToken) as cm:
                publisher_rest.auth_headers(url)
            msg = str(cm.exception)
            self.assertIn(publisher_rest.urllib.parse.urlsplit(url).hostname, msg)
            self.assertIn("EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN=1", msg)
            self.assertNotIn("t0k", msg)

    def test_a_refused_token_stops_a_query_before_anything_is_sent(self):
        from unittest import mock
        self._env()
        with mock.patch.object(publisher_rest.urllib.request, "urlopen") as opened:
            with self.assertRaises(publisher_rest.InsecureToken):
                publisher_rest.try_query("http://box.example", "e", "p", "m.malloy", "run: x -> y")
        opened.assert_not_called()

    def test_a_token_over_plain_http_to_this_machine_is_sent(self):
        self._env()
        for url in ("http://localhost:4000/x", "http://LOCALHOST/x", "http://127.0.0.1:4000/x",
                    "http://127.5.6.7/x", "http://[::1]:4000/x"):
            self.assertEqual(publisher_rest.auth_headers(url), {"Authorization": "Bearer t0k"}, url)

    def test_a_token_over_https_is_sent_to_any_host(self):
        self._env()
        for url in ("https://box.example/x", "https://10.0.0.7/x"):
            self.assertEqual(publisher_rest.auth_headers(url), {"Authorization": "Bearer t0k"}, url)

    def test_the_override_sends_it_over_plain_http_anyway(self):
        self._env(**{publisher_rest.ALLOW_INSECURE_TOKEN: "1"})
        self.assertEqual(publisher_rest.auth_headers("http://box.example/x"),
                         {"Authorization": "Bearer t0k"})

    def test_only_1_turns_the_override_on(self):
        for value in ("", "0", "true", "yes"):
            self._env(EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN=value)
            with self.assertRaises(publisher_rest.InsecureToken, msg=value):
                publisher_rest.auth_headers("http://box.example/x")

    def test_no_token_is_never_refused(self):
        import os
        from unittest import mock
        with mock.patch.dict(os.environ, {}):
            os.environ.pop("EVAL_PUBLISHER_TOKEN", None)
            self.assertEqual(publisher_rest.auth_headers("http://box.example/x"), {})


class Outcomes(unittest.TestCase):
    """What one answer is (publisher_rest.outcome), over a real HTTP reply: no two of these read the same."""

    def ask(self, status=200, body=None, timeout=5, wait=0.0, how=None):
        import http.server
        import threading
        import time

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                time.sleep(wait)
                try:
                    self.send_response(status)
                    self.end_headers()
                    self.wfile.write(json.dumps(body).encode())
                except OSError:
                    pass     # the caller gave up

            def log_message(self, *a):
                pass
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=srv.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return (how or publisher_rest.timed_query)(f"http://127.0.0.1:{srv.server_port}", "e", "p", "m.malloy",
                                                   "run: x", timeout=timeout)

    def test_each_answer_is_told_apart(self):
        p = publisher_rest
        capped = {"result": '[{"n": 1}]', "queryRowLimit": 1, "queryRowLimitSource": "server_default"}
        for want, status, body in (
                (p.ROWS, 200, {"result": '[{"n": 1}]'}), (p.EMPTY, 200, {"result": "[]"}), (p.CUT, 200, capped),
                (p.DENIED, 403, {"reason": "ACCESS_DENIED"}), (p.DENIED, 401, {}),
                (p.REFUSED, 400, {"message": "'x' is not defined"}), (p.NOT_FOUND, 404, {"message": "no model"}),
                (p.ERROR, 503, {}), (p.ERROR, 502, {}), (p.ERROR, 504, {}), (p.ERROR, 424, {}), (p.ERROR, 429, {}),
                # A 200 with no result in it is not "no rows".
                (p.ERROR, 200, {"message": "signed out"}), (p.ERROR, 200, {"result": None})):
            with self.subTest(status=status, body=body):
                self.assertEqual(p.outcome(self.ask(status, body)), want)

    def test_a_timeout_and_a_server_that_is_down_are_errors(self):
        self.assertEqual(publisher_rest.outcome(self.ask(body={"result": "[]"}, timeout=0.1, wait=0.5)), "error")
        self.assertEqual(publisher_rest.outcome(publisher_rest.timed_query(
            "http://127.0.0.1:1", "e", "p", "m.malloy", "run: x", timeout=2)), "error")

    def test_an_answer_from_another_model_holds_no_rows(self):
        got = {"rows": [{"n": 1}], "error": None, "path": {"query": {}}}
        self.assertIs(publisher_rest.held_to(got, "aaa", "aaa"), got)
        for now in ("bbb", None):
            other = publisher_rest.held_to(got, "aaa", now)
            self.assertEqual((publisher_rest.outcome(other), other["rows"], other["path"]), ("other_server", [], None))
            self.assertTrue(other["error"])

    def test_rows_or_error_never_gives_no_rows_for_an_answer_it_cannot_read(self):
        strict = publisher_rest.rows_or_error
        self.assertEqual(self.ask(body={"result": "[]"}, how=strict), ([], None))
        self.assertEqual(self.ask(body={"result": '[{"n": 1}]'}, how=strict), ([{"n": 1}], None))
        self.assertIn("unreadable", self.ask(body={"message": "signed out"}, how=strict)[1])
        rows, err = self.ask(body={"result": '[{"n": 1}]', "queryRowLimit": 1,
                                   "queryRowLimitSource": "server_default"}, how=strict)
        self.assertEqual((rows, "default row limit" in err), ([], True))
        self.assertTrue(self.ask(503, {}, how=strict)[1].startswith("HTTP 503"))


if __name__ == "__main__":
    os.chdir(os.path.dirname(__file__))
    unittest.main()
