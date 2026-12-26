"""A preview by the real child: the types it gives, what it leaves out, and where it stops."""
import json
import unittest
from datetime import datetime

from dlt_child_contract_test import DLT_AT_PINS, TOKEN, UTC, ChildCase, setUpModule, tearDownModule  # noqa: F401

try:
    import pyarrow.parquet as pq
except ImportError:
    pass  # every test skips


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class PreviewContractTests(ChildCase):
    def test_a_url_column_whose_name_dlt_would_read_as_a_path_lands_under_the_name_a_preview_gives(self):
        import pyarrow as pa

        for fmt, body in self.as_each_format(pa.table({"id": [1, 2], "Amount__c": [5, 6]})).items():
            with self.subTest(fmt):
                _, rows = self.url_preview_then_pull(body, fmt)
                self.assertEqual(rows, [{"id": 1.0, "amount_c": 5.0}, {"id": 2.0, "amount_c": 6.0}])
        # Two names that are one to dlt: a preview shows both, the second by its position, and a type that declares that column is refused.
        for fmt, body in self.as_each_format(pa.table({"id": [1], "a__b": [2], "a_b": [3]})).items():
            mock = self.tls_mock(body)
            for column, preview in (("id", True), ("a_b", True), ("a_b", False)):
                with self.subTest("two of one name", fmt=fmt, column=column, preview=preview):
                    for path in self.out.iterdir():
                        path.unlink()
                    events, stderr = self.run_to_end(self.url_input(mock, fmt, [(column, "number")], **({"preview": True} if preview else {})))
                    if column == "id":
                        self.assertEqual(self.previewed(events, stderr)[1], [{"id": 1.0, "a_b": 2.0, "a_b_2": 3.0}])
                        continue
                    self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], ["type-mismatch"], stderr)
                    self.assertIn("`a__b` and `a_b`", stderr)
                    self.assertEqual(list(self.out.iterdir()), [])

    def test_a_preview_keeps_a_key_first_seen_in_a_later_batch(self):
        pad = "\\u0041" * 3400  # 20 KB of a line that decodes to 3.4 KB, so the second batch is under the preview's byte bound
        late = ', "late": 7'
        lines = [f'{{"id": {i}, "pad": "{pad}"{late if i == 900 else ""}}}' for i in range(1000)]
        mock = self.tls_mock("\n".join(lines).encode())
        types, rows, _ = self.previewed(*self.run_to_end(self.url_input(mock, "json", [("id", "number")], preview=True)))
        self.assertEqual(list(types), ["id", "pad", "late"])
        self.assertEqual((len(rows), rows[900]["late"], rows[0]["late"]), (1000, 7.0, None))

    def test_a_time_finer_than_a_microsecond_is_a_string_a_pull_takes(self):
        import io

        import pyarrow as pa

        ns, hour = 1704164645_123456789, 3600_000000000
        table = pa.table({
            "id": pa.array([1, 2]),
            "at": pa.array([ns, ns - 789], pa.timestamp("ns")),
            "zoned": pa.array([ns, None], pa.timestamp("ns", "UTC")),
            "clock": pa.array([hour + 1, hour], pa.time64("ns")),
        })
        parquet = io.BytesIO()
        pq.write_table(table, parquet)
        types, rows = self.url_preview_then_pull(parquet.getvalue(), "parquet")
        self.assertEqual([types[name] for name in ("at", "zoned", "clock")], ["string"] * 3)
        self.assertEqual(rows, [
            {"id": 1.0, "at": "2024-01-02T03:04:05.123456789", "zoned": "2024-01-02T03:04:05.123456789+00:00", "clock": "01:00:00.000000001"},
            {"id": 2.0, "at": "2024-01-02T03:04:05.123456", "zoned": None, "clock": "01:00:00"},
        ])

    def test_a_url_preview_leaves_out_the_column_that_holds_the_secret(self):
        path = "/data?sig=0123456789abcdef"
        mock = self.tls_mock(f"id,note\n1,GET {path}\n".encode())
        secrets = {"url": mock.base + path}
        run = self.url_input(mock, "csv", [("id", "number")], preview=True, credential={"hosts": [f"127.0.0.1:{mock.port}"], "auth": {"type": "url"}}, secrets=secrets)
        del run["settings"]["url"]  # the secret is the address
        self.assert_left_out(*self.run_to_end(run), secrets, [{"id": 1.0}])

    def test_a_previews_last_scan_refuses_a_secret_that_only_conversion_makes_text(self):
        secrets = {"token": "1234567890123"}  # echoed as an integer column, which the column scan does not read, and declared as text
        events, stderr = self.leaky(self.echo_server(), "bearer", secrets, echo="auth", shape="integer", preview=True)
        self.assert_secret_in_rows(events, stderr, secrets)

    def test_a_secret_in_json_text_inside_a_nested_field_is_left_out_or_fails(self):
        mock = self.echo_server()
        for secret in ('tok"en-0123456789', "tok\\en-0123456789", "tok\u00e9n-0123456789"):
            secrets = {"token": secret}
            with self.subTest(secret=secret, run="pull"):
                events, stderr = self.leaky(mock, "bearer", secrets, echo="auth", shape="wrapped")
                self.assert_secret_in_rows(events, stderr, secrets)
            with self.subTest(secret=secret, run="preview"):
                for path in self.out.iterdir():
                    path.unlink()
                self.assert_left_out(*self.leaky(mock, "bearer", secrets, echo="auth", shape="wrapped", columns=[("id", "number")], preview=True), secrets, [{"id": 1.0}])

    def test_the_types_a_preview_gives_rest_api_rows_are_ones_a_pull_of_them_accepts(self):
        mock = self.items_mock(self.PREVIEWED)
        types, rows = self.preview_then_pull(lambda columns, run: self.rest_run(mock, {}, columns, run=run))
        self.assertEqual(types, {
            "id": "double", "user_id": "double", "price": "double", "big": "string", "flag": "bool", "aware": "timestamp[us, tz=UTC]", "naive": "timestamp[us]",
            "day": "date32[day]", "count": "string", "mixed": "string", "zones": "string", "empty": "string", "meta": "json", "tags": "json",
        })
        self.assertEqual((rows[0]["big"], rows[0]["meta"], rows[1]["aware"]), ("9007199254740993", '{"a":1}', datetime(2024, 1, 3, 1, 4, 5, tzinfo=UTC)))

    def test_the_types_a_preview_gives_a_url_file_are_ones_a_pull_of_it_accepts(self):
        csv = (
            b"id,User ID,price,big,flag,aware,naive,day,mixed,empty\n"
            b"1,7,1.5,9007199254740993,true,2024-01-02T03:04:05Z,2024-01-02 03:04:05,2024-01-02,x,\n"
            b"2,8,2,1,false,2024-01-03T03:04:05+02:00,2024-01-03 04:05:06,2024-01-03,5,\n"
        )
        files = {"csv": csv, "json": b"\n".join(json.dumps(row).encode() for row in self.PREVIEWED), "parquet": self.url_files()["parquet"][0]}
        for fmt, body in files.items():
            with self.subTest(fmt):
                types, rows = self.url_preview_then_pull(body, fmt)
                self.assertEqual(types["id"], "double")
                self.assertEqual(len(rows), 2 if fmt == "csv" else 3)

    def test_a_preview_stops_at_1000_rows_and_asks_for_no_further_page(self):
        def respond(query, headers, mock):
            offset = int(query["offset"])
            return 200, {}, {"items": [{"id": i} for i in range(offset, offset + 400)]}

        mock = self.api(respond)
        paginator = {"type": "offset", "limit": 400, "total_path": None}
        _, rows, _ = self.previewed(*self.rest_run(mock, {"paginator": paginator}, [("id", "number")], run={"preview": True}))
        self.assertEqual([row["id"] for row in rows], list(range(1000)))
        self.assertEqual(len(mock.lines), 3)

    def test_a_preview_slices_the_url_sources_batch_at_1000_rows(self):
        mock = self.tls_mock(b"id\n" + b"".join(b"%d\n" % i for i in range(3000)))
        _, rows, _ = self.previewed(*self.run_to_end(self.url_input(mock, "csv", [("id", "number")], preview=True)))
        self.assertEqual([row["id"] for row in rows], list(range(1000)))
        self.assertEqual(self.leftovers(), [])

    def test_a_previews_range_is_the_last_7_days_and_is_only_asked_for(self):
        items = [{"id": 1, "at": "1999-01-01T00:00:00Z"}, {"id": 2, "at": "2031-01-01T00:00:00Z"}]
        settings = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until"}
        ids, unix = [("id", "number")], 951264000  # 2000-02-23, 7 days before asOf
        filled = {"params": {"q": "{incremental.start_value}..{incremental.end_value}"}}
        cases = {
            "a boundary is ignored": (ids, {}, {"boundary": "1999-01-01T00:00:00Z", "cursorType": "timestamptz"}, "?since=2000-02-22T23%3A59%3A59Z", "2000-02-23T00:00:00Z"),
            "no cursor type": (ids, {}, {}, "?since=2000-02-22T23%3A59%3A59Z", "2000-02-23T00:00:00Z"),
            "the request's cursor type": (ids, {}, {"cursorType": "number"}, f"?since={unix - 1}", unix),
            "the declared cursor": (ids + [("at", "timestamptz")], {"cursor_format": "unix"}, {}, f"?since={unix - 1}", "2000-02-23T00:00:00Z"),
            "no end parameter": (ids, {"cursor_end_param": None}, {}, "?since=2000-02-22T23%3A59%3A59Z", "2000-02-23T00:00:00Z"),
            "a placeholder": (ids, {**filled, "cursor_param": None, "cursor_end_param": None}, {}, "?q=2000-02-22T23%3A59%3A59Z..2000-03-01T00%3A00%3A00Z", "2000-02-23T00:00:00Z"),
        }
        for name, (columns, over, stream, query, low) in cases.items():
            with self.subTest(name):
                mock = self.items_mock(items)
                merged = {key: value for key, value in {**settings, **over}.items() if value is not None}
                events, stderr = self.rest_run(mock, merged, columns, run={"preview": True}, **stream)
                _, rows, _ = self.previewed(events, stderr)
                (planned,) = [e for e in events if e["type"] == "planned"]
                high = 951868800 if isinstance(low, int) else "2000-03-01T00:00:00Z"
                self.assertEqual(planned["ranges"], [{"range": 0, "from": low, "to": high}])
                (complete,) = [e for e in events if e["type"] == "range_complete"]
                self.assertEqual((complete["from"], complete["to"]), (low, high))
                self.assertEqual((planned["cursor"], planned["key"]), ("at", ["id"]))
                self.assertEqual(mock.lines, [f"GET /data{query}"])
                self.assertEqual([row["id"] for row in rows], [1.0, 2.0])

    def test_a_keyset_preview_stops_at_its_rows_and_is_not_proved_past_them(self):
        high = 951868800
        items = [{"id": i, "at": high - 5000 + i // 2} for i in range(1500)]

        def respond(query, *_):
            return 200, {}, {"items": [row for row in items if row["at"] >= int(query["since"])][: int(query["limit"])]}

        settings = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "paginator": {"type": "keyset"}}
        one_second = [{**row, "at": high - 5000} for row in items[:1000]]
        for label, shown, limit, requests in (("pages that overlap", items, 500, 3), ("a full preview in one second", one_second, 2000, 1), ("a small list", items[:3], 500, 3)):
            with self.subTest(label):
                items, settings["paginator"]["limit"] = shown, limit
                mock = self.api(respond)
                _, rows, _ = self.previewed(*self.rest_run(mock, settings, [("id", "number")], run={"preview": True}, cursorType="number"))
                self.assertEqual([row["id"] for row in rows], [*range(min(1000, len(items)))])
                self.assertEqual(len(mock.lines), requests)

    def test_a_preview_of_no_rows_stages_nothing(self):
        events, stderr = self.rest_run(self.items_mock([]), {}, [("id", "number")], run={"preview": True})
        self.assertEqual(self.previewed(events, stderr), ({}, [], []))
        self.assertEqual(list(self.out.iterdir()), [])

    def test_a_preview_shows_columns_that_no_type_may_declare(self):
        wide = {"id": 1, "rowid": 2, "x" * 70: 3, **{f"c{i}": i for i in range(300)}}
        _, rows, _ = self.previewed(*self.rest_run(self.items_mock([wide]), {}, [("id", "number")], run={"preview": True}))
        self.assertEqual((len(rows[0]), rows[0]["rowid"], rows[0]["c299"]), (303, 2.0, 299.0))

    def test_a_previews_failures_keep_a_pulls_codes(self):
        preview = {"preview": True}
        events, _ = self.rest_run(self.items_mock([{"id": "ten"}]), {}, [("id", "number")], run=preview)
        self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]))
        mock = self.tls_mock(b"")
        mock.status = 401
        events, _ = self.run_to_end(self.url_input(mock, "csv", [("id", "number")], preview=True))
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["credential-rejected"])
        stream = self.column_stream("things", [("id", "number")])
        events, _ = self.run_to_end(self.run_input("bulky", staging={"dir": str(self.staging), "maxBytes": 50_000}, streams=[stream], preview=True))
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["staging-full"])
        self.assertEqual(self.leftovers(), [])

    def test_two_fields_of_one_name_are_resolved_through_columns(self):
        mock = self.items_mock([{"userName": "a", "user_name": "b", "tags": ["t1", "t2"]}])
        events, stderr = self.rest_run(mock, {}, [("user_name", "string")], run={"preview": True})
        self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), stderr)
        self.assertIn("columns", stderr)
        settings = {"columns": {"user_name": "userName", "first_tag": "tags[0]"}}
        _, rows, _ = self.previewed(*self.rest_run(mock, settings, [("user_name", "string")], run={"preview": True}))
        self.assertEqual(rows, [{"user_name": "a", "first_tag": "t1", "tags": '["t1","t2"]'}])
        events, _ = self.rest_run(mock, settings, [("user_name", "string")])
        self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), "a pull still refuses an undeclared columns entry")

    def test_a_preview_leaves_out_and_names_each_field_that_holds_a_secret(self):
        mock = self.echo_server()
        one = [("id", "number")]
        for kind, secrets, echo, location in self.echoed_credentials(mock):
            for name, options, rows in (
                ("undeclared", {"columns": one}, [{"id": 1.0}]),
                ("declared", {}, [{"id": 1.0}]),
                ("declared number", {"note": "number"}, [{"id": 1.0}]),
                ("nested", {"columns": one, "shape": "nested"}, [{"id": 1.0}]),
                ("the 900th row", {"columns": one, "shape": "late"}, [{"id": float(i)} for i in range(1000)]),
            ):
                with self.subTest(kind=kind, echo=echo, secrets=sorted(secrets), name=name):
                    for path in self.out.iterdir():
                        path.unlink()
                    events, stderr = self.leaky(mock, kind, secrets, echo=echo, location=location, preview=True, **options)
                    self.assert_left_out(events, stderr, secrets, rows)

    def test_a_preview_with_a_secret_in_a_field_name_or_in_every_field_fails(self):
        mock = self.echo_server()
        for shape in ("field", "arrow_field", "only"):
            with self.subTest(shape=shape):
                events, stderr = self.leaky(mock, "bearer", {"token": TOKEN}, echo="auth", shape=shape, preview=True)
                self.assert_secret_in_rows(events, stderr, {"token": TOKEN})
        with self.subTest("rest_api, whose names are snake_case by the time they are staged"):
            mock = self.api(lambda query, headers, mock: (200, {}, {"items": [{"id": 1, headers["Authorization"].split()[1]: 2}]}))
            events, stderr = self.rest_run(mock, {}, [("id", "number")], credential={"type": "bearer"}, secrets={"token": TOKEN}, run={"preview": True})
            self.assert_secret_in_rows(events, stderr, {"token": TOKEN})


if __name__ == "__main__":
    unittest.main()
