"""The built-in sources (`builtin:<name>`) against a mock of each upstream: the real child, every event validated."""
import base64
import gzip
import io
import itertools
import json
import os
import unittest
from datetime import date, datetime
from urllib.parse import parse_qsl, quote, urlsplit

import dlt_sync
from dlt_child_contract_test import DLT_AT_PINS, ISSUED, TOKEN, UTC, ChildCase, schemas, setUpModule, tearDownModule  # noqa: F401

try:
    import pyarrow.parquet as pq
except ImportError:
    pass  # every test skips


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class SourceContractTests(ChildCase):
    def test_the_url_source_plans_one_replace_range_and_stages_each_format_under_its_declared_types(self):
        for fmt, (body, columns, expected) in self.url_files().items():
            for path in self.out.iterdir():
                path.unlink()
            mock = self.tls_mock(body)
            events, stderr = self.run_to_end(self.url_input(mock, fmt, columns))
            self.assert_clean(events, f"{fmt}: {stderr}")
            (plan,) = [e for e in events if e["type"] == "planned"]
            self.assertEqual((plan["stream"], plan["mode"], plan["cursor"], plan["key"], len(plan["ranges"])), ("file", "replace", None, None, 1), fmt)
            self.assertEqual(self.rows_by_stream(events)["file"], expected, fmt)
            self.assertEqual(mock.hits, ["/data"], fmt)
            self.assertEqual(self.leftovers(), [], f"{fmt}: the download is scratch, removed with it")

    def test_dlt_keeps_no_trace_and_no_file_under_staging_holds_the_address(self):
        # A failed fetch is where it would land: the extract step's trace stays (normalize never runs to replace it) with the
        # resolved config and the transport's error text, which holds the url's path and query.
        for status in (200, 404, 503):
            with self.subTest(status=status):
                self.assert_no_address_or_trace_on_disk(status)

    def test_options_reach_the_url_source_through_run_input_and_a_refused_one_fails_the_run(self):
        mock = self.tls_mock(b"junk\n1;a\n2;b\n")
        columns = [("column_0", "number"), ("column_1", "string")]
        run = self.url_input(mock, "csv", columns)
        run["settings"]["options"] = {"delimiter": ";", "skip": 1, "header": False}
        events, stderr = self.run_to_end(run)
        self.assert_clean(events, stderr)
        self.assertEqual(self.rows_by_stream(events)["file"], [{"column_0": 1.0, "column_1": "a"}, {"column_0": 2.0, "column_1": "b"}])
        for bad in ({"skip": -1}, {"unknown": 1}, {"header": "yes"}, ["header"]):
            run["settings"]["options"] = bad
            events, _ = self.run_to_end(run)
            self.assertEqual([(e["type"], e.get("code")) for e in events], [("started", None), ("finished", "source-error")], bad)
        self.assertEqual(mock.hits, ["/data"], "only the valid run fetched")

    def test_a_download_that_would_pass_staging_max_bytes_fails_staging_full(self):
        mock = self.tls_mock(b"id,pad\n" + b"".join(b"%d,%s\n" % (i, b"x" * 90) for i in range(220_000)))  # about 20 MiB
        run = self.url_input(mock, "csv", [("id", "number"), ("pad", "string")])
        run["staging"]["maxBytes"] = 4 << 20
        events, _ = self.run_to_end(run)
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["stream"], f["code"]) for f in failure], [("file", "staging-full")], events)
        self.assertEqual(self.objects(events), [])

    def test_a_file_that_decodes_to_far_more_than_it_weighs_fails_stream_too_large_inside_the_memory_bound(self):
        import pyarrow as pa

        # What a child holds before it reads, measured by a probe source in a run of its own: the bound is that plus url.MEMORY_BYTES of headroom.
        events, _ = self.run_to_end(self.run_input("vmprobe", streams=[self.column_stream("probe", [("vm", "number")])]))
        entry = int(self.rows_by_stream(events)["probe"][0]["vm"])
        for path in self.out.iterdir():
            path.unlink()
        value = pa.array(["x" * (400 << 20)])
        buffer = io.BytesIO()
        pq.write_table(pa.table({f"c{i}": value for i in range(8)}), buffer, compression="zstd")
        del value
        self.assertLess(len(buffer.getvalue()), 1 << 20)  # eight 400 MiB strings, in well under a megabyte
        mock = self.tls_mock(buffer.getvalue())
        run = self.url_input(mock, "parquet", [(f"c{i}", "string") for i in range(8)])
        child = self.start(run)
        events = self.events(child)
        child.stdin.close()
        _, _, usage = os.wait4(child.pid, 0)
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["stream"], f["code"]) for f in failure], [("file", "stream-too-large")], events)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        # Resident memory is within virtual size, which the bound holds under what the process had plus 3 GiB (Linux reports KiB); unbounded this file takes several times that.
        self.assertLess(usage.ru_maxrss * 1024, entry + (3 << 30) + (256 << 20), "the child's peak resident memory passed what the address-space bound allows")

    def test_the_public_network_refuses_a_url_that_resolves_to_a_private_address_before_any_request(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        events, stderr = self.run_to_end(self.url_input(mock, "csv", columns, network="public"))
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["stream"], f["code"], f["detail"]) for f in failure], [("file", "source-address-refused", f"127.0.0.1:{mock.port}")], events)
        self.assertEqual(mock.hits, [])
        self.assertEqual(stderr.count("network guard: refused"), 1, "the refusal was tried again: " + stderr)

    def test_a_source_that_is_not_a_built_in_fails_the_run_before_any_stream_is_planned(self):
        for source in ("builtin:nope", "builtin:../x", "builtin:../sources/url", "builtin:url.py", "builtin:", "url", "url.py:url"):
            code, stderr = self.refused_run(self.run_input(source="url", streams=[self.stream("file")]) | {"source": source})
            self.assertEqual(code, "source-error", source)
            self.assertIn("built", stderr, source)
            self.assertEqual(list(self.out.iterdir()), [], source)

    def test_dlts_own_plugins_are_not_loaded_by_a_run(self):
        site, marker = self.root / "site", self.root / "plugin-imported"
        info = site / "plug_dlt-1.dist-info"
        info.mkdir(parents=True)
        (info / "METADATA").write_text("Metadata-Version: 2.1\nName: plug_dlt\nVersion: 1\n")
        (info / "entry_points.txt").write_text("[dlt]\nplug = plug_mod:run\n")
        (site / "plug_mod.py").write_text(f"open({str(marker)!r}, 'w').close()\n")
        self.child_env["PYTHONPATH"] = str(site)
        events, stderr = self.run_to_end(self.run_input())
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, stderr)
        self.assertFalse(marker.exists(), "a package's `dlt` entry point ran in the child")

    def test_a_secret_used_as_a_column_name_or_path_of_the_settings_is_not_printed(self):
        mock = self.api(lambda *_: (200, {}, {"items": []}))
        secrets = {"token": "k3y 0123/+&=abc"}
        sent = quote(secrets["token"], safe="")  # a form of it, since the harness keeps the value itself off stdin
        for entry, said in (({sent: "a b"}, "settings.columns.*** is malformed"), ({"id": f"{sent} x"}, "settings.columns.id is malformed")):
            with self.subTest(said):
                events, stderr = self.rest_run(mock, {"columns": entry}, [("id", "number")], credential={"type": "bearer"}, secrets=secrets)
                self.assertIn(said, stderr)
                self.assert_not_said(stderr + json.dumps(events), secrets)

    def test_the_issue_tracker_tag_pages_a_graphql_query_and_keeps_offset_and_millisecond_rows(self):
        query = """query($after: String) {
  issues(after: $after, filter: { updatedAt: { gte: "{incremental.start_value}" } }) {
    nodes { id title updatedAt } pageInfo { endCursor hasNextPage }
  }
}"""
        stamps = [
            "1999-12-31T23:59:59Z",  # before the window, and kept by a first pull
            "2000-02-25T23:00:00-02:00",  # in it, though its text sorts before the bound's
            "2000-02-26T00:00:00.500Z",  # the same, by milliseconds
            "2000-03-01T01:00:00+02:00",  # before asOf, though its text sorts after it
            "2000-03-01T00:00:00Z",  # at asOf
        ]
        nodes = [{"id": str(i), "title": f"t{i}", "updatedAt": at} for i, at in enumerate(stamps)]

        def respond(_query, headers, mock):
            after = json.loads(mock.bodies[-1])["variables"].get("after")
            some = nodes[:2] if after is None else nodes[2:]
            return 200, {}, {"data": {"issues": {"nodes": some, "pageInfo": {"endCursor": "c1" if after is None else "c2", "hasNextPage": after is None}}}}

        mock = self.api(respond)
        settings = {
            "base_url": f"{mock.base}/",
            "path": "graphql",
            "method": "POST",
            "json": {"query": query, "variables": {"first": 100}},
            "data_selector": "data.issues.nodes",
            "columns": {"updated_at": "updatedAt"},
            "primary_key": ["id"],
            "cursor": "updated_at",
            "paginator": {"type": "cursor", "cursor_path": "data.issues.pageInfo.endCursor", "cursor_body_path": "variables.after", "has_more_path": "data.issues.pageInfo.hasNextPage"},
        }
        events, stderr = self.rest_run(mock, settings, self.ISSUE_COLUMNS, credential={"type": "bearer"}, secrets={"token": TOKEN}, boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")
        self.assert_clean(events, stderr)
        (plan,) = [e for e in events if e["type"] == "planned"]
        self.assertEqual((plan["mode"], plan["cursor"], plan["key"], len(plan["ranges"])), ("merge", "updated_at", ["id"], 1))
        rows, _ = self.rows_and_codes(events)
        self.assertEqual([row["id"] for row in rows], ["1", "2", "3"])
        self.assertEqual(rows[1], {"id": "2", "title": "t2", "updated_at": datetime(2000, 2, 26, 0, 0, 0, 500000, tzinfo=UTC)})
        sent = query.replace("{incremental.start_value}", "2000-02-25T23:59:59Z")
        self.assertEqual(mock.lines, ["POST /graphql", "POST /graphql"])
        self.assertEqual([json.loads(body) for body in mock.bodies], [{"query": sent, "variables": {"first": 100}}, {"query": sent, "variables": {"first": 100, "after": "c1"}}])
        del mock.bodies[:]
        events, stderr = self.rest_run(mock, settings, self.ISSUE_COLUMNS, credential={"type": "bearer"}, secrets={"token": TOKEN})
        self.assert_clean(events, stderr)
        self.assertEqual([row["id"] for row in self.rows_and_codes(events)[0]], ["0", "1", "2", "3"], "a first pull is one range with no lower bound")
        self.assertIn("1970-01-01T00:00:00Z", json.loads(mock.bodies[0])["query"])

    def test_a_coarser_cursor_format_widens_the_request_and_the_rows_outside_the_range_are_dropped(self):
        stamps = ["2000-02-25T23:59:59Z", "2000-02-26T00:00:00Z", "2000-03-01T11:00:00Z", "2000-03-01T12:00:00Z"]
        mock = self.api(lambda *_: (200, {}, {"items": [{"id": i, "at": at} for i, at in enumerate(stamps)]}))
        settings = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until", "cursor_format": "date"}
        for path in self.out.iterdir():
            path.unlink()
        events, stderr = self.run_to_end(self.run_input("rest_api", asOf="2000-03-01T12:00:00Z", settings={"base_url": mock.base, "path": "data", "data_selector": "items", "paginator": {"type": "single_page"}, **settings}, streams=[self.column_stream("rows", [("id", "number"), ("at", "timestamptz")], boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")]))
        self.assert_clean(events, stderr)
        self.assertEqual(mock.lines, ["GET /data?since=2000-02-24&until=2000-03-03"])
        self.assertEqual([row["id"] for row in self.rows_and_codes(events)[0]], [1.0, 2.0])

    def test_a_built_in_guesses_no_time_zone_in_any_format(self):
        bare, offset = "2024-01-02T03:04:05", "2024-01-02T03:04:05+02:00"
        passing = [
            ("local", "timestamp", bare, datetime(2024, 1, 2, 3, 4, 5)),
            ("instant", "timestamptz", offset, datetime(2024, 1, 2, 1, 4, 5, tzinfo=UTC)),
            ("day", "date", "2024-01-02T00:00:00", date(2024, 1, 2)),
            ("utc_day", "date", "2024-01-02T00:00:00Z", date(2024, 1, 2)),
        ]
        failing = [[("at", "timestamp", offset, None)], [("at", "timestamptz", bare, None)]]

        def parquet(values):
            import pyarrow as pa

            sink = io.BytesIO()
            pq.write_table(pa.table({name: [datetime.fromisoformat(value)] for name, value in values.items()}), sink)
            return sink.getvalue()

        formats = {
            "json": lambda values: (json.dumps(values) + "\n").encode(),
            "csv": lambda values: f"{','.join(values)}\n{','.join(values.values())}\n".encode(),
            "parquet": parquet,
        }
        for source in (*formats, "rest_api"):
            for cases in (passing, *failing):
                with self.subTest(source=source, column=cases[0][:3]):
                    values = {name: value for name, _, value, _ in cases}
                    columns = [(name, kind) for name, kind, _, _ in cases]
                    for path in self.out.iterdir():
                        path.unlink()
                    if source == "rest_api":
                        mock = self.api(lambda *_: (200, {}, {"items": [values]}))
                        events, stderr = self.rest_run(mock, {}, columns)
                        rows = self.rows_and_codes(events)[0]
                    else:
                        mock = self.tls_mock(formats[source](values))
                        events, stderr = self.run_to_end(self.url_input(mock, source, columns))
                        rows = self.rows_by_stream(events).get("file", [])
                    codes = [e["code"] for e in events if e["type"] == "stream_failed"]
                    if cases is passing:
                        self.assertEqual((rows, codes), ([{name: found for name, _, _, found in cases}], []), stderr)
                    else:
                        self.assertEqual((rows, codes), ([], ["type-mismatch"]), stderr)
                        self.assertIn("declare it `timestamp" + ("`" if cases[0][1] == "timestamptz" else "tz`"), stderr)
        body, columns, _ = self.url_files()["xlsx"]  # a workbook's times hold no offset
        for path in self.out.iterdir():
            path.unlink()
        events, stderr = self.run_to_end(self.url_input(self.tls_mock(body), "xlsx", [(name, "timestamptz" if kind == "timestamp" else kind) for name, kind in columns]))
        self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], ["type-mismatch"], stderr)
        self.assertIn("declare it `timestamp`", stderr)

    def test_a_first_pull_of_a_number_cursor_that_is_milliseconds_fails_whether_or_not_an_end_is_sent(self):
        def respond(query, headers, mock):
            until = query.get("until")
            return 200, {}, {"items": [{"id": 1, "at": 951000000000}] if until is None or 951000000000 < int(until) else []}

        mock = self.api(respond)
        for extra in ({}, {"cursor_end_param": "until"}):
            with self.subTest(extra):
                events, stderr = self.rest_run(mock, {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", **extra}, [("id", "number"), ("at", "number")])
                self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), stderr)
        mock = self.api(lambda *_: (200, {}, {"items": [{"id": 1, "at": 951868801}]}))  # a second past asOf
        events, stderr = self.rest_run(mock, {"cursor": "at", "primary_key": ["id"], "cursor_param": "since"}, [("id", "number"), ("at", "number")])
        self.assert_clean(events, stderr)
        self.assertEqual((self.rows_and_codes(events), len([e for e in events if e["type"] == "range_complete"])), (([], []), 1))

    def test_a_replace_keyed_by_a_primary_key_keeps_every_row(self):
        mock = self.api(lambda *_: (200, {}, {"items": [{"id": 1, "note": "a"}]}))
        events, stderr = self.rest_run(mock, {"primary_key": ["id"]}, [("id", "number"), ("note", "string")])
        self.assert_clean(events, stderr)
        (plan,) = [e for e in events if e["type"] == "planned"]
        self.assertEqual((plan["mode"], plan["cursor"], plan["key"]), ("replace", None, ["id"]))
        self.assertEqual(self.rows_and_codes(events)[0], [{"id": 1.0, "note": "a"}])

    def test_a_rest_api_pull_fails_by_the_code_of_what_went_wrong_and_stages_nothing(self):
        other = self.api(lambda *_: (200, {}, {"items": []}))
        cases = [
            ("unauthorized", (401, {}, {}), {}, "credential-rejected"),
            ("forbidden", (403, {}, {}), {}, "source-inaccessible"),
            ("not found", (404, {}, {}), {}, "source-inaccessible"),
            ("rate limited", (403, {"Retry-After": "1"}, {}), {}, "source-error"),
            ("too many requests", (429, {"Retry-After": "1"}, {}), {}, "source-error"),
            ("only an error", (200, {}, {"error": "no"}), {}, "source-error"),
            ("a null list", (200, {}, {"items": None}), {}, "source-error"),
            ("a 204", (204, {}, b""), {}, "source-error"),
            ("a repeated next link", (200, {}, {"items": [{"id": 1}], "next": "/data"}), {"paginator": {"type": "json_link", "next_url_path": "next"}}, "source-error"),
            ("a next link to another host", (200, {}, {"items": [], "next": f"{other.base}/data"}), {"paginator": {"type": "json_link", "next_url_path": "next"}}, "credential-host-refused"),
            ("two fields for one column", (200, {}, {"items": [{"updated_at": 1, "updatedAt": 2}]}), {}, "type-mismatch"),
        ]
        for label, answer, settings, code in cases:
            with self.subTest(label):
                mock = self.api(lambda *_: answer)
                events, stderr = self.rest_run(mock, settings, [("id", "number"), ("updated_at", "number")])
                self.assertEqual(self.rows_and_codes(events), ([], [code]), stderr)
                self.assertEqual(list(self.out.iterdir()), [])
        self.assertEqual(other.lines, [])
        for answer in ((200, {}, {"total": 0}), (200, {}, {"items": None}), (204, {}, b"")):
            mock = self.api(lambda *_, answer=answer: answer)
            events, stderr = self.rest_run(mock, {"missing_is_empty": True}, [("id", "number")])
            self.assert_clean(events, stderr)
            self.assertEqual(self.rows_and_codes(events), ([], []))

    def test_a_rest_api_pull_the_api_ends_early_fails_and_stages_nothing(self):
        full = {"items": [{"id": 1}, {"id": 2}]}
        for label, answers, paginator, said in (
            ("has_more false below the total", [(200, {**full, "total": 4, "more": False})], {"type": "offset", "limit": 2, "total_path": "total", "has_more_path": "more"}, "total_path says there are more rows (4 in all, after 2 rows)"),
            ("an empty last page", [(200, {**full, "total": 2}), (200, {"error": "no"})], {"type": "page_number", "base_page": 0, "total_path": "total"}, "total_path says there are more pages (2 in all, after 2 rows)"),
            ("a 204 after has_more true", [(200, {**full, "more": True, "next": "b"}), (204, b"")], {"type": "cursor", "cursor_path": "next", "has_more_path": "more"}, "has_more_path says there are more rows (true, after 2 rows)"),
        ):
            with self.subTest(label):
                mock = self.api(lambda _query, _headers, mock, answers=answers: (answers[len(mock.lines) - 1][0], {}, answers[len(mock.lines) - 1][1]))
                events, stderr = self.rest_run(mock, {"paginator": paginator, "missing_is_empty": True}, [("id", "number")])
                self.assertEqual(self.rows_and_codes(events), ([], ["source-error"]), stderr)
                self.assertIn(said, stderr)
                self.assertEqual(list(self.out.iterdir()), [])
                self.assertEqual(len(mock.lines), len(answers))

    def test_the_contracts_name_pattern_is_the_childs(self):
        stream = schemas()["RunInputStream"]["properties"]
        for name in (stream["name"], stream["type"]["items"]["properties"]["name"]):
            self.assertEqual(name["pattern"], dlt_sync.IDENTIFIER.pattern)

    def test_a_pull_with_no_boundary_whose_rows_all_lack_the_cursor_fails_naming_it(self):
        cursor = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until"}
        columns = [("id", "number"), ("at", "timestamptz")]
        for nulls in ([{"id": 1, "stamp": "2000-01-03T00:00:00Z"}], [{"id": 1, "at": None}, {"id": 2}]):
            mock = self.api(lambda *_: (200, {}, {"items": nulls}))
            events, stderr = self.rest_run(mock, cursor, columns)
            self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], ["type-mismatch"], stderr)
            self.assertIn("no row has a value for the cursor at", stderr)
            # With a boundary, rows with no cursor may be all that a quiet hour holds.
            events, stderr = self.rest_run(mock, cursor, columns, boundary="2000-02-29T00:00:00Z", cursorType="timestamptz")
            self.assert_clean(events, stderr)
            self.assertEqual(self.rows_and_codes(events)[0], [{"id": float(row["id"]), "at": None} for row in nulls])
        # One value in one range of eight is enough, and so is no row at all.
        for items in ([{"id": 1, "at": "2000-01-03T00:00:00Z"}, {"id": 2}], []):
            mock = self.api(lambda query, *_: (200, {}, {"items": items if len(mock.lines) == 1 else items[1:]}))
            events, stderr = self.rest_run(mock, cursor, columns)
            self.assert_clean(events, stderr)
            self.assertEqual(len([e for e in events if e["type"] == "range_complete"]), 8)

    def test_a_built_ins_value_that_does_not_fit_is_not_told_of_an_add_map(self):
        for items, columns, fix in (
            ([{"id": "x"}], [("id", "number")], "(fix: declare a type that holds the value (`string` takes any scalar))"),
            ([{"other": 1}], [("id", "number")], "(fix: point data_selector at the rows, or name their fields in columns)"),
            ([1], [("id", "number")], "(fix: point data_selector at the rows)"),
            ([], [(f"c{i}", "number") for i in range(301)], "over the limit of 300"),
        ):
            with self.subTest(fix):
                events, stderr = self.rest_run(self.api(lambda *_: (200, {}, {"items": items})), {}, columns)
                self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), stderr)
                self.assertIn(fix, stderr)
                self.assertNotIn("add_map", stderr)

    def test_a_url_pull_fails_by_the_code_of_what_went_wrong_and_says_why_but_not_the_address(self):
        path = "/data?sig=0123456789abcdef"
        cases = [
            ((401, {}, b""), "csv", "credential-rejected", "the source answered 401"),
            ((404, {}, b""), "csv", "source-inaccessible", "the source answered 404"),
            ((429, {}, b""), "csv", "source-error", "the source answered 429"),
            ((200, {"Content-Encoding": "gzip"}, gzip.compress(b"id\n1\n")[:-1]), "csv", "source-error", "could not be downloaded whole (ChunkedEncodingError) (fix: run again"),
            ((200, {}, b'id\n1\n"2\n'), "csv", "source-error", "the file ends inside a quoted field"),
            ((200, {}, b"id\n1\n2,LEAK\n"), "csv", "source-error", "the file is not the CSV its options describe"),
            ((200, {}, ("id," + ",".join(f"c{i}" for i in range(300))).encode()), "csv", "stream-too-large", "the file has over 300 columns (fix: publish a file with fewer columns)"),
            ((200, {}, b"key\n1\n"), "csv", "type-mismatch", "the file holds none of the declared columns"),
            ((200, {}, b'[{"id": 1}, {"key": 2}]'), "json", "type-mismatch", "a row holds none of the declared columns"),
            ((200, {}, b'[{"id": NaN}]'), "json", "source-error", "NaN is not JSON"),
        ]
        for answer, fmt, code, said in cases:
            with self.subTest(said):
                mock = self.tls_server(lambda *_, answer=answer: answer)
                secrets = {"url": mock.base + path}
                run = self.url_input(mock, fmt, [("id", "number")], credential={"hosts": [f"127.0.0.1:{mock.port}"], "auth": {"type": "url"}}, secrets=secrets)
                del run["settings"]["url"]
                events, stderr = self.run_to_end(run)
                self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], [code], stderr)
                self.assertIn(said, stderr)
                self.assertNotIn("LEAK", stderr)
                self.assert_not_said(stderr + json.dumps(events), secrets)
                self.assertEqual(list(self.out.iterdir()), [])

    def test_each_rest_api_auth_types_secret_fails_in_a_row_and_is_said_nowhere(self):
        """The secret sent is echoed in a row, then in the body of an error, then in a next link, which alone stages."""

        def respond(query, headers, mock):
            if mock.lines[-1].startswith("POST /token"):
                return 200, {}, {"access_token": ISSUED, "expires_in": 3600}
            said = f"{headers.get('Authorization') or headers.get('X-Api-Key') or ''} {mock.lines[-1]}"
            if headers.get("Authorization", "").startswith("Basic "):
                said += " " + base64.b64decode(headers["Authorization"][6:]).decode()
            if mock.mode == "row":
                return 200, {}, {"items": [{"id": 1, "note": said}]}
            if mock.mode == "error":
                return 400, {}, {"error": said}
            return 200, {}, {"items": [{"id": 1, "note": "n"}], "next": None if "page=2" in mock.lines[-1] else f"/data?page=2&echo={quote(said, safe='')}"}

        mock = self.api(respond)
        for auth, secrets in (
            ({"type": "bearer"}, {"token": TOKEN}),
            ({"type": "api_key", "name": "X-Api-Key", "location": "header"}, {"apiKey": TOKEN}),
            ({"type": "api_key", "name": "key", "location": "query"}, {"apiKey": "k3y 0123/+&=abc"}),
            ({"type": "http_basic"}, {"username": "user-0123456789", "password": "pass-0123456789"}),
            ({"type": "oauth2_client_credentials", "accessTokenUrl": f"{mock.base}/token"}, {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"}),
        ):
            for mock.mode in ("row", "error", "next"):
                with self.subTest(auth=auth, mode=mock.mode):
                    events, stderr = self.rest_run(mock, {"paginator": {"type": "json_link", "next_url_path": "next"}}, [("id", "number"), ("note", "string")], credential=auth, secrets=secrets)
                    if mock.mode == "row":
                        self.assert_secret_in_rows(events, stderr, secrets)
                    elif mock.mode == "error":
                        self.assertEqual(self.rows_and_codes(events), ([], ["source-error"]), stderr)
                        self.assert_not_said(stderr, secrets)
                    else:
                        self.assert_clean(events, stderr)
                        self.assertEqual(len(self.rows_and_codes(events)[0]), 2)
                        self.assert_not_said(stderr, secrets)

    def test_a_secret_percent_encoded_in_any_librarys_way_or_twice_fails_in_a_row_and_is_masked_in_a_404s_url(self):
        columns, paginator = [("id", "number"), ("note", "string")], {"paginator": {"type": "json_link", "next_url_path": "next"}}
        for token, form in (
            ("cs-0123456789+/abcdef", "cs-0123456789%2b%2fabcdef"),
            ("cs-0123456789+/abcdef", "cs-0123456789%252B%252Fabcdef"),
            ("cs-0123456789+/abcdef", "cs-0123456789%252b%252fabcdef"),
            ("cs-(0123456789)*/~%abcdef", "cs-(0123456789)*%2F~%25abcdef"),  # JavaScript's encodeURIComponent
            ("cs-(0123456789)*/~%abcdef", "cs-(0123456789)*/~%25abcdef"),  # its encodeURI
            ("cs-(0123456789)*/~%abcdef", "cs-%280123456789%29*%2F%7E%25abcdef"),  # Java's URLEncoder
        ):
            secrets = {"token": token}
            mock = self.api(lambda _query, _headers, mock: (404, {}, {}) if "/gone" in mock.lines[-1] else (200, {}, {"items": [{"id": 1, "note": mock.note}], "next": f"/gone?after={form}"}))
            for mock.note, code in ((f"to {form}.", "secret-in-rows"), ("n", "source-inaccessible")):
                with self.subTest(form, code=code):
                    events, stderr = self.rest_run(mock, paginator if mock.note == "n" else {}, columns, credential={"type": "bearer"}, secrets=secrets)
                    self.assertEqual(self.rows_and_codes(events), ([], [code]), stderr)
                    self.assertNotIn(form, stderr)
                    if mock.note == "n":
                        self.assertIn("/gone?after=***", stderr, "the error did not quote the link, so this proves nothing")

    def test_a_401_on_an_issued_token_taken_earlier_in_the_pull_is_source_error_and_any_other_credential_rejected(self):
        oauth = ("oauth2_client_credentials", {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"})
        bearer = ("bearer", {"token": TOKEN})
        cursor = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until"}
        for label, (kind, secrets), settings, refused, code in (
            ("the first request", oauth, {}, 1, "credential-rejected"),
            ("the next page", oauth, {}, 2, "source-error"),
            ("the next range", oauth, cursor, 2, "source-error"),
            ("a fixed key's next page", bearer, {}, 2, "credential-rejected"),
        ):
            with self.subTest(label):

                def respond(_query, _headers, mock):
                    if mock.lines[-1].startswith("POST /token"):
                        return 200, {}, {"access_token": ISSUED, "expires_in": 3600}
                    if len([line for line in mock.lines if line.startswith("GET")]) >= refused:
                        return 401, {}, {}
                    return 200, {}, {"items": [{"id": 1, "at": "2000-01-03T00:00:00Z"}], "next": None if settings else "/data?page=2"}

                mock = self.api(respond)
                auth = {"type": kind, **({"accessTokenUrl": f"{mock.base}/token"} if kind != "bearer" else {})}
                events, stderr = self.rest_run(mock, {"paginator": {"type": "json_link", "next_url_path": "next"}, **settings}, [("id", "number"), ("at", "timestamptz")], credential=auth, secrets=secrets)
                self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], [code], stderr)
                self.assertEqual("a token it accepted earlier in this pull" in stderr, code == "source-error", stderr)
                self.assertEqual((len(mock.bodies), len(mock.lines) - len(mock.bodies)), (1 if kind != "bearer" else 0, refused), mock.lines)


# A UTC midnight ten days before `asOf`, as unix seconds, which the keyset lists count from.
T0 = 951868800 - 10 * 86400


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class KeysetContractTests(ChildCase):
    """The `keyset` paginator over a list sorted by `at`, `limit` 100 unless a case says so."""

    FULL = "a full page, so rows may be missing"

    def sorted_api(self, seconds, fmt, *, cap=None, shift=0, edit=None, descending=False, exclusive=False, ignored=False, hides=None, weight=None, whole=False, step=None, zone=0):
        """An API whose row `i` is at T0 plus `seconds[i]`: it takes the start as `fmt` writes it, `shift` seconds late, and sends at most `cap` rows, or rows whose `weight(id)` adds up to at most 160.

        It shows a time cut to the second if `whole`, and as its day `zone` hours from UTC if that is set; it cuts a start to a multiple of `step` seconds."""
        rows = [{"id": i, "at": T0 + s} for i, s in enumerate(seconds)]

        def moment(text):
            if fmt in ("unix", "unix_ms"):
                return int(text) / (1000 if fmt == "unix_ms" else 1)
            return datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()

        def respond(query, headers, mock):
            if edit and len(mock.lines) == 2:
                rows[edit]["at"] += 9 * 86400
            body = json.loads(mock.bodies[-1]) if mock.bodies and mock.bodies[-1] else {}
            start = query.get("since") or body.get("since") or headers.get("X-Since")
            low = None if start is None or ignored else moment(start) + shift
            low = low // step * step if low is not None and step else low
            limit = int(query.get("limit") or body["page"]["size"])
            page = sorted((r for r in rows if low is None or (r["at"] > low if exclusive else r["at"] >= low)), key=lambda r: (r["at"], r["id"]), reverse=descending)
            page = [r for r in page[: min(limit, cap or limit)] if not (hides and hides(r["id"]))]
            if weight:
                page = [r for r, total in zip(page, itertools.accumulate(weight(r["id"]) for r in page)) if total <= 160]
            return 200, {}, {"items": [{**r, "at": shown(r["at"])} for r in page]}

        def shown(at):
            if zone:
                return f"{datetime.fromtimestamp(at + zone * 3600, UTC).date()}T00:00:00Z"
            at = int(at) if whole else at
            return at if fmt in ("unix", "unix_ms") else datetime.fromtimestamp(at, UTC).isoformat()

        return self.api(respond)

    @staticmethod
    def weight(row_id):
        return 5 if 80 <= row_id < 200 else 2

    def keyset(self, mock, fmt="unix", *, limit=100, settings=None, columns=None, run=None, **stream):
        """The pull's ids and codes, its error output, and the starts it sent."""
        columns = columns or [("id", "number"), ("at", "number" if fmt.startswith("unix") else "timestamptz")]
        base = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_format": fmt, "paginator": {"type": "keyset", "limit": limit}}
        merged = {name: value for name, value in {**base, **(settings or {})}.items() if value is not None}
        events, stderr = self.rest_run(mock, merged, columns, run=run, **stream)
        rows, codes = self.rows_and_codes(events)
        self.staged = len(rows)
        return sorted({int(row["id"]) for row in rows}), codes, stderr

    def sinces(self, mock):
        return [dict(parse_qsl(urlsplit(line).query)).get("since") for line in mock.lines]

    def test_a_keyset_lands_every_row_of_a_sorted_list(self):
        day, apart = 86400, [*range(250)]
        for label, seconds, api, requests in (
            ("distinct times", apart, {}, 5),
            ("an exact multiple of the limit", apart[:200], {}, 5),
            ("ties across a page edge", [i // 7 for i in apart], {}, 5),
            ("sub-second rows", [i * 0.25 for i in apart], {}, 5),
            ("a row edited after page 1", apart, {"edit": 4}, 5),
            ("a cap under the limit", apart, {"cap": 50}, 8),
            ("no row", [], {}, 1),
            ("one row", [5], {}, 3),
            ("three rows at one instant", [5, 5, 5], {}, 3),
            ("a last page in the range's last second", [0, 10 * day - 1], {}, 2),
            ("every row past the end", [10 * day + i for i in apart], {}, 1),
            ("a short last page", apart[:130], {}, 4),
        ):
            with self.subTest(label):
                mock = self.sorted_api(seconds, "unix", **api)
                ids, codes, stderr = self.keyset(mock)
                self.assertEqual((ids, codes), ([i for i, s in enumerate(seconds) if s < 10 * day], []), stderr)
                self.assertEqual(self.staged, len(ids) + ("edit" in api), "a row on two pages is staged once, and an edited one at each of its times")
                self.assertEqual(len(mock.lines), requests, mock.lines)

    def test_each_keyset_page_starts_at_the_last_row_and_a_stop_is_proved_from_the_next_second(self):
        mock = self.sorted_api([0, 1, 2, 2.5], "unix")
        ids, codes, stderr = self.keyset(mock, limit=3)
        self.assertEqual((ids, codes), ([0, 1, 2, 3], []), stderr)
        self.assertEqual(self.sinces(mock), ["1", str(T0 + 2), str(T0 + 3)])

    def test_a_date_keyset_reads_a_day_as_one_unit(self):
        for label, step, api, limit, said in (
            ("40 rows a day", 2160, {}, 100, None),
            ("40 rows a day, days starting 8 h early", 2160, {"shift": -8 * 3600}, 100, None),
            ("40 rows a day, days starting 8 h late", 2160, {"shift": 8 * 3600}, 100, "holds no row of the page before"),
            ("150 rows a day", 576, {}, 100, f"2000-02-20 holds at least 100 rows, {self.FULL}"),
            ("60 rows a day under a cap of 50", 1440, {"cap": 50}, 100, f"2000-02-20 holds at least 50 rows, {self.FULL}"),
        ):
            with self.subTest(label):
                seconds = [i * step for i in range(250)]
                ids, codes, stderr = self.keyset(self.sorted_api(seconds, "date", **api), "date", limit=limit)
                self.assertEqual((ids, codes), (([], ["source-error"]) if said else ([*range(250)], [])), stderr)
                self.assertIn(said or "", stderr)
                self.assertEqual("use a finer cursor_format" in stderr, self.FULL in stderr, stderr)

    def test_a_keyset_whose_list_may_hide_rows_fails_and_stages_nothing(self):
        apart = [*range(250)]
        late, slow = [60] * 150, [*range(60)]
        for label, seconds, api, limit, said in (
            ("descending", apart, {"descending": True}, 100, "sorted by at, oldest first"),
            ("the start ignored", apart, {"ignored": True}, 100, "ignores the start"),
            ("the start ignored, under a cap", apart, {"ignored": True, "cap": 50}, 100, "ignores the start"),
            ("an exclusive start", apart, {"exclusive": True}, 100, "holds no row of the page before"),
            ("an exclusive start, with ties", [i // 7 for i in apart], {"exclusive": True}, 100, "holds no row of the page before"),
            ("the last row edited between requests", apart, {"edit": 99}, 100, "holds no row of the page before"),
            ("150 rows at one second, mid-list", [*slow, *late, *range(61, 100)], {}, 100, self.FULL),
            ("150 rows at one second, last", [*slow, *late], {}, 100, self.FULL),
            ("80 rows at one second, mid-list, under a cap", [*slow, *[60] * 80, *range(61, 200)], {"cap": 50}, 100, f"{T0 + 60} holds at least 50 rows, {self.FULL}"),
            ("80 rows at the first second and more after, under a cap", [*[0] * 80, *range(1, 201)], {"cap": 50}, 100, f"{T0} holds at least 50 rows, {self.FULL}"),
            ("a cap that is the first second's rows, and more after", [*[0] * 50, *range(1, 201)], {"cap": 50}, 100, f"{T0} holds at least 50 rows, {self.FULL}"),
            ("pages cut by size, and rows after a short one", [*range(80), *[79] * 120, *range(200, 700)], {"weight": self.weight}, 100, f"{T0 + 79} holds at least 32 rows, {self.FULL}"),
            ("a filter after paging", [*slow, *late, *range(61, 251)], {"hides": lambda i: i % 3 == 0}, 100, self.FULL),
        ):
            with self.subTest(label):
                mock = self.sorted_api(seconds, "unix", **api)
                ids, codes, stderr = self.keyset(mock, limit=limit)
                self.assertEqual((ids, codes), ([], ["source-error"]), stderr)
                self.assertIn(said, stderr)
                self.assertEqual(list(self.out.iterdir()), [])

    def test_a_last_page_of_one_unit_under_a_cap_below_the_limit_is_the_keysets_known_loss(self):
        for label, fmt, seconds, api, landed in (
            ("nothing follows that second", "unix", [5] * 80, {"cap": 50}, 50),
            ("nothing follows the second of a later page, cut by size", "unix", [*range(80), *[79] * 120], {"weight": self.weight}, 111),
            ("nothing follows the second an API shows for its milliseconds", "unix_ms", [5.5] * 80, {"cap": 50, "whole": True}, 50),
            ("a day that starts late in UTC holds the only rows that follow", "date", [*[86400 + 60] * 80, *[86400 + 6 * 3600] * 10], {"cap": 50, "zone": -5}, 50),
        ):
            with self.subTest(label):
                ids, codes, stderr = self.keyset(self.sorted_api(seconds, fmt, **api), fmt)
                self.assertEqual((ids, codes), ([*range(landed)], []), stderr)
                self.assertEqual(self.staged, landed)

    def test_a_request_that_brings_back_only_rows_already_read_is_no_proof_that_none_follow(self):
        ignored, day = {"cap": 50, "ignored": True}, 86400
        in_second = [5.5] * 80
        seconds = f"the second from {T0 + 5}000 holds at least 50 rows, {self.FULL}"
        for label, fmt, times, api, limit, boundary, said in (
            ("an API that filters on milliseconds and shows seconds", "unix_ms", [*in_second, 60, 120], {"cap": 50, "whole": True}, 100, None, seconds),
            ("the same, from a boundary", "unix_ms", [*in_second, 60, 120], {"cap": 50, "whole": True}, 100, T0, seconds),
            ("an API that compares whole seconds", "unix_ms", [*[5] * 80, 60, 120], {"cap": 50, "step": 1}, 100, None, seconds),
            ("only the very next second follows", "unix_ms", [*in_second, 6], {"cap": 50, "whole": True}, 100, None, seconds),
            ("a millisecond start is ignored", "unix_ms", [*[5] * 80, *range(6, 100)], ignored, 100, None, "ignores the start"),
            ("a millisecond start is ignored, at a second's last millisecond", "unix_ms", [*[5.999] * 80, 6], ignored, 100, None, "ignores the start"),
            ("a date start is ignored", "date", [*[5] * 80, *range(day, 9 * day, 7200)], ignored, 100, None, "ignores the start"),
            ("a date start is ignored, and only the range's last day follows", "date", [*[8 * day] * 80, 9 * day], ignored, 100, None, "ignores the start"),
            ("days that start late in UTC", "date", [*[day + 60] * 80, 3 * day], {"cap": 50, "zone": -5}, 100, None, f"the day from 2000-02-20 holds at least 50 rows, {self.FULL}"),
        ):
            with self.subTest(label):
                ids, codes, stderr = self.keyset(self.sorted_api(times, fmt, **api), fmt, limit=limit, boundary=boundary, cursorType="number" if fmt == "unix_ms" else "timestamptz")
                self.assertEqual((ids, codes), ([], ["source-error"]), stderr)
                self.assertIn(said, stderr)
                self.assertEqual("a finer cursor_format" in stderr, fmt == "date" and self.FULL in stderr, stderr)
                self.assertEqual("run again if rows arrived" in stderr, self.FULL in stderr, stderr)
                self.assertEqual(list(self.out.iterdir()), [])

    def test_that_proof_is_not_asked_for_past_the_last_second_of_the_range(self):
        mock = self.sorted_api([5, 10 * 86400 - 0.5], "unix_ms", whole=True)
        ids, codes, stderr = self.keyset(mock, "unix_ms")
        self.assertEqual((ids, codes), ([0, 1], []), stderr)
        last = T0 + 10 * 86400 - 1
        self.assertEqual(self.sinces(mock), ["1", f"{last}000", f"{last}001"])

    def test_a_keyset_sends_a_start_first_so_an_api_with_a_default_one_gives_every_row(self):
        items = [{"id": i, "at": T0 + i} for i in range(1000)]
        for fmt, scale in (("unix", 1), ("unix_ms", 1000)):
            for label, none, default in (("the newest rows", (None,), items[-100:]), ("a look back", (None,), items[900:]), ("0 read as no start", (None, "0"), items[-100:])):
                for settings in ({}, {"cursor_param": None, "params": {"since": "{incremental.start_value}"}}):
                    with self.subTest(label, fmt=fmt, settings=settings):
                        mock = self.api(lambda query, *_: (200, {}, {"items": default if query.get("since") in none else [r for r in items if r["at"] * scale >= int(query["since"])][:100]}))
                        ids, codes, stderr = self.keyset(mock, fmt, settings=settings)
                        self.assertEqual((ids, codes), ([*range(1000)], []), stderr)
                        self.assertEqual(self.sinces(mock)[:2], ["1", str((T0 + 99) * scale)])

    def test_a_keyset_leaves_out_the_rows_up_to_1970_or_fails(self):
        for seconds, ignored, landed in (([-T0 - 5, -T0, 5], False, [2]), ([-T0 - 5, -T0, 5], True, None), ([-T0, 5], True, None)):
            with self.subTest(seconds=seconds, ignored=ignored):
                ids, codes, stderr = self.keyset(self.sorted_api(seconds, "unix", ignored=ignored))
                self.assertEqual((ids, codes), (landed or [], [] if landed else ["source-error"]), stderr)
                self.assertEqual("ignores the start" in stderr, not landed, stderr)

    def test_a_row_dated_0_that_answers_a_keysets_first_start_is_within_the_slack_of_unix_ms_only(self):
        """An API that filters by the second sends that row for a start of 1 millisecond; one that filters by the minute gives a later page older rows too."""
        items = [{"id": i, "at": at} for i, at in enumerate([0, 0, *range(T0, T0 + 250 * 60, 60)])]
        for fmt, scale, step, landed, codes in (("unix_ms", 1000, 1, [*range(252)], []), ("unix_ms", 1000, 60, [], ["source-error"]), ("unix", 1, 60, [], ["source-error"])):
            with self.subTest(fmt, step=step):
                mock = self.api(lambda query, *_: (200, {}, {"items": [r for r in items if r["at"] >= int(query["since"]) // scale // step * step][:100]}))
                ids, failed, stderr = self.keyset(mock, fmt)
                self.assertEqual((ids, failed), (landed, codes), stderr)
                self.assertEqual("ignores the start" in stderr, bool(codes), stderr)

    def test_a_date_cursor_has_a_unit_of_a_day_in_any_format(self):
        """An API that compares by day, whatever time the start says."""
        for fmt in ("date", "rfc3339", "unix", "unix_ms"):
            for a_day, said in ((10, None), (30, f"holds at least 25 rows, {self.FULL}")):
                with self.subTest(fmt, a_day=a_day):
                    days = [datetime.fromtimestamp(T0 + 86400 * (i // a_day), UTC).date() for i in range(60)]

                    def respond(query, *_):
                        start = query.get("since") or ("0" if fmt.startswith("unix") else "1970-01-01")
                        low = datetime.fromtimestamp(int(start) / (1000 if fmt == "unix_ms" else 1), UTC).date() if fmt.startswith("unix") else date.fromisoformat(start[:10])
                        return 200, {}, {"items": [{"id": i, "at": day.isoformat()} for i, day in enumerate(days) if day >= low][: int(query["limit"])]}

                    ids, codes, stderr = self.keyset(self.api(respond), fmt, limit=25, columns=[("id", "number"), ("at", "date")])
                    self.assertEqual((ids, codes), (([], ["source-error"]) if said else ([*range(60)], [])), stderr)
                    self.assertIn(said or "", stderr)
                    self.assertNotIn("a finer cursor_format", stderr)

    def test_a_date_keysets_first_start_is_read_as_its_whole_day(self):
        """The start sent is a second before midnight, and an API that compares by day answers it with that whole day."""
        days = [date(2000, 2, 1 + i // 2) for i in range(56)]
        for fmt in ("rfc3339", "unix"):
            with self.subTest(fmt):

                def respond(query, *_):
                    low = datetime.fromtimestamp(int(query["since"]), UTC) if fmt == "unix" else datetime.fromisoformat(query["since"])
                    return 200, {}, {"items": [{"id": i, "at": day.isoformat()} for i, day in enumerate(days) if day >= low.date()][: int(query["limit"])]}

                mock = self.api(respond)
                ids, codes, stderr = self.keyset(mock, fmt, limit=5, columns=[("id", "number"), ("at", "date")], boundary="2000-02-27", cursorType="date")
                self.assertEqual(codes, [], stderr)
                self.assertEqual({days[i].day for i in ids} & {27, 28}, {27, 28})
                self.assertIn(self.sinces(mock)[0], ("2000-02-24T23:59:59Z", "951436799"))

    def zoned_api(self, hours, kind="date"):
        """An API whose row `i` of 210 is `i` hours after T0 and shows its day, or its `timestamp` with no offset, `hours` from UTC; it compares both bounds with the time itself."""

        def moment(text):
            return int(text) if text.isdigit() else datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()

        def respond(query, *_):
            low, high = moment(query.get("since", "1970-01-01")), moment(query.get("until", "9999-01-01"))
            items = [{"id": i, "at": self.shown(i, hours, kind)} for i in range(210) if low <= T0 + 3600 * i < high]
            return 200, {}, {"items": items[100 * (int(query["page"]) - 1) :][:100] if "page" in query else items[: int(query.get("limit", 210))]}

        return self.api(respond)

    @staticmethod
    def shown(row_id, hours, kind):
        local = datetime.fromtimestamp(T0 + 3600 * (row_id + hours), UTC).replace(tzinfo=None)
        return (local.date() if kind == "date" else local).isoformat()

    def test_a_timestamp_cursors_rows_land_once_over_several_ranges_whatever_zone_its_times_are_in(self):
        columns, boundary = [("id", "number"), ("at", "timestamp")], "2000-02-22T05:00:00Z"
        for paginator in ({"type": "page_number", "base_page": 1}, {"type": "single_page"}):
            for hours, fmt, start in itertools.product((9, -8, 0), ("rfc3339", "unix"), (None, boundary)):
                with self.subTest(paginator=paginator["type"], hours=hours, fmt=fmt, boundary=start):
                    mock = self.zoned_api(hours, "timestamp")
                    ids, codes, stderr = self.keyset(mock, fmt, settings={"cursor_end_param": "until", "paginator": paginator}, columns=columns, boundary=start, cursorType="timestamp")
                    expected = [i for i in range(210) if start is None or self.shown(i, hours, "timestamp") >= "2000-02-22T04:00:00"]
                    self.assertEqual((ids, codes, self.staged), (expected, [], len(expected)), stderr)
                    self.assertGreater(len({dict(parse_qsl(urlsplit(line).query)).get("until") for line in mock.lines}), 7, "several ranges")

    def test_a_timestamp_keyset_advances_in_utc_and_fails_an_api_of_another_zones_times(self):
        columns = [("id", "number"), ("at", "timestamp")]
        for hours, fmt, said in ((0, "rfc3339", None), (0, "unix", None), (0, "unix_ms", None), (9, "rfc3339", "holds no row of the page before"), (-8, "unix", "ignores the start")):
            for start in (None, "2000-02-22T05:00:00Z"):
                with self.subTest(hours=hours, fmt=fmt, boundary=start):
                    mock = self.zoned_api(hours, "timestamp") if fmt != "unix_ms" else self.api(lambda query, *_: (200, {}, {"items": [{"id": i, "at": self.shown(i, 0, "timestamp")} for i in range(210) if int(query["since"]) <= (T0 + 3600 * i) * 1000 < int(query.get("until", 10**15))][: int(query["limit"])]}))
                    ids, codes, stderr = self.keyset(mock, fmt, limit=10, settings={"cursor_end_param": "until"}, columns=columns, boundary=start, cursorType="timestamp")
                    expected = [*range(52 if start else 0, 210)]
                    self.assertEqual((ids, codes), (([], ["source-error"]) if said else (expected, [])), stderr)
                    self.assertIn(said or "", stderr)

    def test_a_date_cursors_rows_land_once_over_several_ranges_whatever_zone_its_days_are_in(self):
        keyset, numbered = {"type": "keyset", "limit": 100}, {"type": "page_number", "base_page": 1}
        for hours, fmt, paginator in ((3, "rfc3339", keyset), (-5, "date", keyset), (9, "rfc3339", numbered), (-11, "rfc3339", numbered), (14, "date", numbered)):
            with self.subTest(hours=hours, fmt=fmt, paginator=paginator["type"]):
                mock = self.zoned_api(hours)
                ids, codes, stderr = self.keyset(mock, fmt, settings={"cursor_end_param": "until", "paginator": paginator}, columns=[("id", "number"), ("at", "date")])
                self.assertEqual((ids, codes, self.staged), ([*range(210)], [], 210), stderr)
                self.assertGreater(len({dict(parse_qsl(urlsplit(line).query)).get("until") for line in mock.lines}), 7, "several ranges")

    def test_a_row_of_the_boundary_day_that_comes_late_lands_in_the_next_pull(self):
        """The boundary is the day the API shows for row 180, and the late row is the first of that day."""
        for hours in (-11, 14):
            with self.subTest(hours):
                day = self.shown(180, hours, "date")
                late = min(i for i in range(210) if self.shown(i, hours, "date") == day)
                settings = {"cursor_end_param": "until", "paginator": {"type": "page_number", "base_page": 1}}
                ids, codes, stderr = self.keyset(self.zoned_api(hours), "rfc3339", settings=settings, columns=[("id", "number"), ("at", "date")], boundary=day, cursorType="date")
                self.assertEqual((codes, self.staged), ([], len(ids)), stderr)
                self.assertIn(late, ids)

    def test_a_keyset_page_that_shares_no_row_is_a_full_second_where_it_fills_one(self):
        """An API with no stable order inside one second gives other rows of it to each request."""
        for label, size, seconds, said in (
            ("a full page of the second", 100, 0, f"{T0} holds at least 100 rows, {self.FULL}"),
            ("a full page under a cap", 50, 0, f"{T0} holds at least 50 rows, {self.FULL}"),
            ("a full page past the second", 100, 1, "holds no row of the page before"),
        ):
            with self.subTest(label):
                mock = self.api(lambda _query, _headers, mock: (200, {}, {"items": [{"id": len(mock.lines) * 1000 + i, "at": T0 + (seconds if len(mock.lines) > 1 else 0)} for i in range(size)]}))
                ids, codes, stderr = self.keyset(mock)
                self.assertEqual((ids, codes), ([], ["source-error"]), stderr)
                self.assertIn(said, stderr)
                self.assertEqual(self.FULL in said, self.FULL in stderr, stderr)

    def test_a_keyset_whose_start_in_seconds_is_ignored_fails_on_a_first_page_of_one_second(self):
        for fmt in ("rfc3339", "unix"):
            with self.subTest(fmt):
                ids, codes, stderr = self.keyset(self.sorted_api([*[5] * 80, *range(6, 100)], fmt, cap=50, ignored=True), fmt)
                self.assertEqual((ids, codes), ([], ["source-error"]), stderr)
                self.assertIn("ignores the start", stderr)

    def test_a_keyset_reads_an_api_that_filters_on_milliseconds_and_shows_whole_seconds(self):
        times = [T0 + second for second in (1.2, 2.3, 9.2, 9.4)]
        mock = self.api(lambda query, *_: (200, {}, {"items": [{"id": i, "at": int(at)} for i, at in enumerate(times) if at * 1000 >= int(query.get("since") or 0)]}))
        ids, codes, stderr = self.keyset(mock, "unix_ms")
        self.assertEqual((ids, codes, self.staged), ([0, 1, 2, 3], [], 4), stderr)
        self.assertEqual(self.sinces(mock), ["1", f"{T0 + 9}000", f"{T0 + 9}001", f"{T0 + 10}000"], "the third brings back only rows already read")

    def test_rows_at_or_past_as_of_neither_land_nor_fail_a_keyset(self):
        end = 10 * 86400
        mock = self.sorted_api([5, 5, end, end + 1], "unix")
        ids, codes, stderr = self.keyset(mock, limit=2)
        self.assertEqual((ids, codes), ([], ["source-error"]), "a full page of one second")
        mock = self.sorted_api([5, 5, end, end + 1], "unix", cap=2)
        ids, codes, stderr = self.keyset(mock)
        self.assertEqual((ids, codes), ([0, 1], []), stderr)
        self.assertEqual(self.sinces(mock), ["1", str(T0 + 5), str(T0 + 6)], "a row past asOf answers the last request")

    def test_a_keyset_bounds_each_range_and_ends_inside_the_list(self):
        for fmt, first, extra in (("rfc3339", "2000-02-28T22:59:59Z", {}), ("unix_ms", "951778799999", {}), ("date", "2000-02-26", {}), ("rfc3339", "2000-02-28T22:59:59Z", {"cursor_end_param": "until"})):
            with self.subTest(fmt=fmt, extra=extra):
                seconds = [i * 1800.5 for i in range(600)]
                mock = self.sorted_api(seconds, fmt)
                kind = "number" if fmt == "unix_ms" else "timestamptz"
                boundary = "2000-02-29T00:00:00Z"
                ids, codes, stderr = self.keyset(mock, fmt, limit=200, settings=extra, boundary=boundary, cursorType=kind)
                low = 9 * 86400 - 3600
                self.assertEqual((ids, codes), ([i for i, s in enumerate(seconds) if low <= s < 10 * 86400], []), stderr)
                self.assertEqual(self.sinces(mock)[0], first)
                if extra:
                    self.assertEqual({dict(parse_qsl(urlsplit(line).query))["until"] for line in mock.lines}, {"2000-03-01T00:00:00Z"})

    def test_a_keyset_in_ranges_starts_each_at_its_own_from(self):
        seconds = [i * 7200 for i in range(119)]
        mock = self.sorted_api(seconds, "rfc3339")
        ids, codes, stderr = self.keyset(mock, "rfc3339", settings={"cursor_end_param": "until"})
        self.assertEqual((ids, codes), ([*range(119)], []), stderr)
        starts = [query.get("since") for query in (dict(parse_qsl(urlsplit(line).query)) for line in mock.lines)]
        self.assertEqual((starts.count(None), starts.count("1970-01-01T00:00:00Z")), (0, 1), "only the first range starts at 1970")

    def test_a_date_keyset_whose_first_day_is_capped_below_the_range_fails(self):
        """The first start is two days early, so the page and the request that proves the stop both hold only rows before `from`."""
        mock = self.sorted_api([6 * 86400 + i * 1000 for i in range(300)], "date", cap=50)
        ids, codes, stderr = self.keyset(mock, "date", boundary="2000-02-28T06:00:00Z", cursorType="timestamptz")
        self.assertEqual((ids, codes), ([], ["source-error"]), stderr)
        self.assertIn(f"2000-02-26 holds at least 50 rows, {self.FULL}", stderr)

    def test_a_keyset_start_goes_wherever_the_ranges_start_goes(self):
        start = "{incremental.start_value}"
        for label, settings, sent in (
            ("a body", {"method": "POST", "json": {"since": start, "q": "{a} {{b}}", "page": {}}, "paginator": {"type": "keyset", "limit": 100, "limit_body_path": "page.size"}}, lambda mock: [json.loads(body) for body in mock.bodies]),
            ("a parameter", {"params": {"since": start, "q": "{a} {{b}}"}}, None),
            ("a header", {"headers": {"X-Since": start, "X-Q": "{a} {{b}}"}}, None),
        ):
            with self.subTest(label):
                mock = self.sorted_api([*range(250)], "rfc3339")
                ids, codes, stderr = self.keyset(mock, "rfc3339", settings={"cursor_param": None, **settings})
                self.assertEqual((ids, codes), ([*range(250)], []), stderr)
                starts = ["1970-01-01T00:00:00Z", "2000-02-20T00:01:39Z", "2000-02-20T00:03:18Z", "2000-02-20T00:04:09Z", "2000-02-20T00:04:10Z"]
                if sent:
                    self.assertEqual(sent(mock), [{"since": at, "q": "{a} {{b}}", "page": {"size": 100}} for at in starts])
                else:
                    self.assertEqual(len(mock.lines), 5)
                if label == "a parameter":
                    self.assertEqual(self.sinces(mock), starts)
                    self.assertEqual({dict(parse_qsl(urlsplit(line).query))["q"] for line in mock.lines}, {"{a} {{b}}"})

    def test_a_keyset_cursor_is_read_by_its_columns_path_and_typed_as_declared(self):
        for kind, values, starts in (
            ("timestamptz", ["2000-02-20T02:00:00+02:00", "2000-02-20T00:00:01.250Z", "2000-02-20T00:00:02Z"], ["1970-01-01T00:00:00Z", "2000-02-20T00:00:01Z", "2000-02-20T00:00:02Z", "2000-02-20T00:00:03Z"]),
            ("timestamp", ["2000-02-20T00:00:00", "2000-02-20T00:00:01.250", "2000-02-20T00:00:02"], ["1970-01-01T00:00:00", "2000-02-20T00:00:01", "2000-02-20T00:00:02", "2000-02-20T00:00:03"]),
            ("date", ["2000-02-20", "2000-02-21", "2000-02-22"], ["1970-01-01", "2000-02-21", "2000-02-22", "2000-02-23"]),
        ):
            with self.subTest(kind):
                moments = [datetime.fromisoformat(value).replace(tzinfo=datetime.fromisoformat(value).tzinfo or UTC) for value in values]

                def respond(query, _headers, _mock):
                    low = query.get("since")
                    low = datetime.fromisoformat(low).replace(tzinfo=UTC) if low else moments[0]
                    return 200, {}, {"items": [{"id": i, "meta": {"times": [{"changedAt": value}]}} for i, (value, moment) in enumerate(zip(values, moments)) if moment >= low][:2]}

                mock = self.api(respond)
                settings = {"cursor_format": None, "columns": {"at": "meta.times[0].changedAt"}}
                ids, codes, stderr = self.keyset(mock, limit=2, settings=settings, columns=[("id", "number"), ("at", kind)])
                self.assertEqual((ids, codes), ([0, 1, 2], []), stderr)
                self.assertEqual(self.sinces(mock), starts)

    def test_a_keyset_row_with_no_cursor_or_one_of_another_type_fails(self):
        for value, said in ((None, "no value for the cursor at"), ("soon", "is not a timestamptz")):
            with self.subTest(value):
                mock = self.api(lambda *_: (200, {}, {"items": [{"id": 1, "at": "2000-02-20T00:00:00Z"}, {"id": 2, "at": value}]}))
                ids, codes, stderr = self.keyset(mock, "rfc3339")
                self.assertEqual((ids, codes), ([], ["type-mismatch"]), stderr)
                self.assertIn(said, stderr)


if __name__ == "__main__":
    unittest.main()
