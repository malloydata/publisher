"""Every built-in stream through the child's lossless conversion: `check` plans, stages and type-checks each stream under the types it infers for the data (what an author declares).

The upstreams are hand-written files of every url format, carrying the shapes a real one holds.
"""
from __future__ import annotations

import io
import json
import re
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
from dlt.common.data_types import coerce_value, py_type_to_sc_type

import dlt_sync
from dlt_builtin_testing import SCRIPTS, Support
from dlt_check_test import DIRECT, SERVED_FILE, run_check, scratch_dirs
from source_tests.url_cases import DURATIONS_THAT_ARE_REFUSED, DURATIONS_THAT_CONVERT

MISMATCH = "type-mismatch"
# `check` takes a file's source and `sync` only a built-in, so the built-in's pull is wrapped to have its types inferred.
WRAPPER = f"""import os, sys
sys.path[:0] = [{str(SCRIPTS / "sources")!r}, {str(SCRIPTS)!r}]  # url imports the modules beside the runner
import dlt
import dlt_sync_support
import url

@dlt.source(name="wrapped")
def wrapped():
    @dlt.resource(name="file", write_disposition="replace")
    def file():
        settings = {{"url": "https://example.test/data", "format": os.environ["URL_FORMAT"]}}
        yield from url.pull(dlt_sync_support.PullRequest(settings, {{}}, None))

    return file
"""
class Checked:
    """What `check` printed: its exit code, and each stream's inferred types."""

    def __init__(self, code: int, out: str, err: str) -> None:
        self.code, self.out, self.err = code, out, err

    def types(self, stream: str) -> dict[str, str]:
        (line,) = re.findall(rf"^stream {stream}: types (.*)$", self.out, re.M)
        return {name: kind for name, kind in (pair.rsplit(" ", 1) for pair in line.split(", "))}


class BuiltinConversionTests(Support):
    def check(self, target: str, *flags: str, bootstrap: str = DIRECT, **env: str) -> Checked:
        # The upstreams are mocks on loopback, which only `--network any` reaches.
        return Checked(*run_check(scratch_dirs(self.tmp_path()), (target, "--network", "any", *flags), bootstrap, env))

    def assert_clean(self, checked: Checked) -> None:
        self.assertEqual(checked.code, 0, checked.out + checked.err)
        self.assertNotIn("error:", checked.err)
        self.assertNotIn(MISMATCH, checked.out + checked.err)

    def url_check(self, fmt: str, body: bytes, *flags: str) -> Checked:
        directory = self.tmp_path()
        fixture, source = directory / "fixture", directory / "wrapped_url.py"
        fixture.write_bytes(body)
        source.write_text(WRAPPER)
        return self.check(f"{source}:wrapped", *flags, bootstrap=SERVED_FILE, URL_FIXTURE=str(fixture), URL_FORMAT=fmt)

    def test_a_csv_converts_under_the_types_check_infers_and_an_id_a_double_cannot_hold_is_text(self):
        body = (
            b"id,name,amount,active,joined,seen,seen_zoned,account,zip,blank\n"
            b"1,ann,1.5,true,2024-01-02,2024-01-02 03:04:05,2024-01-02T03:04:05+02:00,9007199254740993,00501,\n"
            b"2,,2,false,2024-01-03,2024-01-03 04:05:06,2024-01-03T04:05:06Z,12,00601,\n"
        )
        checked = self.url_check("csv", body)
        self.assert_clean(checked)
        self.assertEqual(checked.types("file"), {"id": "number", "name": "string", "amount": "number", "active": "boolean", "joined": "date", "seen": "timestamptz", "seen_zoned": "timestamptz", "account": "string", "zip": "string", "blank": "string"})

    def test_a_number_a_double_would_round_is_text_to_check_and_refused_when_declared_a_number(self):
        for fmt, body in (
            ("csv", b"id,amount\n1,1.5\n2,0.1000000000000000055511151231257827\n"),
            ("json", b'{"id": 1, "amount": 1.5}\n{"id": 2, "amount": 0.1000000000000000055511151231257827}\n'),
        ):
            checked = self.url_check(fmt, body)
            self.assert_clean(checked)
            self.assertEqual(checked.types("file"), {"id": "number", "amount": "string"}, fmt)
            refused = self.url_check(fmt, body, "--type", "file.amount=number")
            self.assertEqual(refused.code, 1, fmt)
            self.assertIn(f"stream file: {MISMATCH}", refused.err)
            self.assertIn("a number that a double cannot hold exactly", refused.out + refused.err)

    def test_json_converts_under_the_types_check_infers_as_an_array_and_as_lines(self):
        rows = [
            {"id": 9007199254740993, "n": 1, "x": 1.5, "name": "ann", "active": True, "day": "2024-01-02", "meta": {"k": [1, 2]}, "tags": ["a"], "none": None},
            {"id": 12, "n": 2, "x": 2, "name": None, "active": False, "day": None, "meta": None, "tags": [], "none": None},
        ]
        for label, body in (("array", json.dumps(rows)), ("lines", "\n".join(json.dumps(r) for r in rows))):
            checked = self.url_check("json", body.encode())
            self.assert_clean(checked)
            self.assertEqual(
                checked.types("file"),
                {"id": "string", "n": "number", "x": "number", "name": "string", "active": "boolean", "day": "string", "meta": "string", "tags": "string"},
                label,
            )

    def test_an_xlsx_converts_numbers_booleans_dates_times_and_blank_cells(self):
        book = openpyxl.Workbook()
        book.active.append(["id", "name", "amount", "active", "joined", "seen", "at", "blank"])
        book.active.append([1, "ann", 1.5, True, date(2024, 1, 2), datetime(2024, 1, 2, 3, 4, 5), time(1, 2, 3), None])
        book.active.append([2, None, 2, False, date(2024, 1, 3), datetime(2024, 1, 3, 4, 5, 6, 500000), time(4, 5, 6), None])
        out = io.BytesIO()
        book.save(out)
        checked = self.url_check("xlsx", out.getvalue())
        self.assert_clean(checked)
        self.assertEqual(
            checked.types("file"),
            {"id": "number", "name": "string", "amount": "number", "active": "boolean", "joined": "timestamptz", "seen": "timestamptz", "at": "string"},
        )

    def parquet(self, **columns: pa.Array) -> bytes:
        out = io.BytesIO()
        pq.write_table(pa.table(columns), out)
        return out.getvalue()

    def test_a_parquet_of_every_arrow_type_converts_under_the_types_check_infers(self):
        utc = timezone.utc
        body = self.parquet(
            i8=pa.array([1, None], pa.int8()),
            i64=pa.array([5, 6], pa.int64()),
            f32=pa.array([1.5, 2.25], pa.float32()),
            f64=pa.array([0.1, 2.0], pa.float64()),
            price=pa.array([Decimal("19.99"), Decimal("1.00")], pa.decimal128(12, 2)),
            active=pa.array([True, None]),
            name=pa.array(["a", None]),
            wide=pa.array(["a", "b"], pa.large_string()),
            day32=pa.array([date(2024, 1, 2), None], pa.date32()),
            day64=pa.array([date(2024, 1, 2), date(2024, 1, 3)], pa.date64()),
            ts_s=pa.array([datetime(2024, 1, 2, 3, 4, 5), None], pa.timestamp("s")),
            ts_ns=pa.array([datetime(2024, 1, 2, 3, 4, 5), None], pa.timestamp("ns")),
            ts_utc=pa.array([datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=utc), None], pa.timestamp("us", "UTC")),
            ts_ny=pa.array([datetime(2024, 1, 2, 3, 4, 5, tzinfo=utc), None], pa.timestamp("ns", "America/New_York")),
            at=pa.array([time(1, 2, 3), None], pa.time32("s")),
            raw=pa.array([b"ab", None], pa.binary()),
            tags=pa.array([[1, 2], None], pa.list_(pa.int64())),
            meta=pa.array([{"a": 1}, None], pa.struct([("a", pa.int64())])),
            attrs=pa.array([[("k", 1)], None], pa.map_(pa.string(), pa.int64())),
            kind=pa.array(["x", "y"]).dictionary_encode(),
            never=pa.array([None, None], pa.null()),
        )
        checked = self.url_check("parquet", body)
        self.assert_clean(checked)
        self.assertEqual(
            checked.types("file"),
            {
                "i8": "number", "i64": "number", "f32": "number", "f64": "number", "price": "number", "active": "boolean", "name": "string", "wide": "string",
                "day32": "date", "day64": "date", "ts_s": "timestamptz", "ts_ns": "timestamptz", "ts_utc": "timestamptz", "ts_ny": "timestamptz", "at": "string",
                "raw": "string", "tags": "string", "meta": "string", "attrs": "string", "kind": "string",
            },
        )

    def test_a_duration_column_is_a_number_of_seconds_under_check_for_parquet_in_every_unit_and_for_xlsx(self):
        body = self.parquet(**{f"dur_{unit}": pa.array([1500, None], pa.duration(unit)) for unit in ("s", "ms", "us", "ns")})
        checked = self.url_check("parquet", body)
        self.assert_clean(checked)
        self.assertEqual(checked.types("file"), {f"dur_{unit}": "number" for unit in ("s", "ms", "us", "ns")})
        book = openpyxl.Workbook()
        book.active.append(["id", "took"])
        book.active.append([1, timedelta(hours=1, minutes=2, seconds=3)])
        book.active.append([2, None])
        out = io.BytesIO()
        book.save(out)
        checked = self.url_check("xlsx", out.getvalue())
        self.assert_clean(checked)
        self.assertEqual(checked.types("file"), {"id": "number", "took": "number"})

    def test_a_duration_whose_shortest_decimal_is_the_value_in_the_file_passes_check_and_any_other_is_refused_with_its_fix(self):
        for unit, ticks in DURATIONS_THAT_CONVERT:
            with self.subTest(unit=unit, ticks=ticks):
                checked = self.url_check("parquet", self.parquet(took=pa.array([ticks], pa.duration(unit))))
                self.assert_clean(checked)
                self.assertEqual(checked.types("file"), {"took": "number"})
        book = openpyxl.Workbook()
        book.active.append(["id", "took"])
        book.active.append([1, timedelta(days=3, hours=1, minutes=2, seconds=3, microseconds=5)])
        out = io.BytesIO()
        book.save(out)
        self.assert_clean(self.url_check("xlsx", out.getvalue()))
        for unit, ticks in DURATIONS_THAT_ARE_REFUSED:
            with self.subTest(unit=unit, ticks=ticks):
                refused = self.url_check("parquet", self.parquet(n=pa.array([1], pa.int8()), took=pa.array([ticks], pa.duration(unit))))
                self.assertEqual(refused.code, 1)
                self.assertIn("column 'took' holds a duration", refused.out + refused.err)
                self.assertIn("fix: store the column in the file as text, or as a whole number of seconds, milliseconds or microseconds", refused.err)
                self.assertNotIn("run again", refused.err)

    def test_a_parquet_column_a_double_cannot_hold_is_refused_and_declared_string_it_converts(self):
        body = self.parquet(
            id=pa.array([9007199254740993, 1], pa.int64()),
            wide_id=pa.array([2**63 + 5, 1], pa.uint64()),
            amount=pa.array([Decimal("12345678901234567890.12"), Decimal("1")], pa.decimal128(38, 2)),
        )
        refused = self.url_check("parquet", body)
        self.assertEqual(refused.code, 1)
        self.assertIn(MISMATCH, refused.err)
        declared = self.url_check("parquet", body, "--type", "file.id=string", "--type", "file.wide_id=string", "--type", "file.amount=string")
        self.assert_clean(declared)


# (name, declared type, input, what dlt's own coercion of a dict item makes of it, what the child refuses it as)
COERCIONS = [
    ("an integer is a boolean", "boolean", 5, True, "a int is not a boolean"),
    ("zero is a boolean", "boolean", 0, False, "a int is not a boolean"),
    ("a float is a boolean", "boolean", 1.5, True, "a float is not a boolean"),
    ("text is a boolean", "boolean", "yes", True, "a str is not a boolean"),
    ("a decimal is a boolean", "boolean", Decimal(1), True, "a Decimal is not a boolean"),
    ("an integer past 2**53 is rounded", "number", 2**53 + 1, 9007199254740992.0, "an integer past 2**53 has no exact double"),
    ("a numeric string past 2**53 is rounded", "number", "9007199254740993", 9007199254740992.0, "an integer past 2**53 has no exact double"),
    ("a decimal a double cannot hold is rounded", "number", Decimal("0.1000000000000000055511151231257827"), 0.1, "a number that a double cannot hold exactly"),
    ("a decimal past a double's range is infinity", "number", Decimal("1E+400"), float("inf"), "an integer past 2**53 has no exact double"),
    ("a timestamp with a time of day is a date", "date", datetime(2024, 1, 2, 5), date(2024, 1, 2), "a timestamp with a time of day is not a date"),
    ("an integer is a date", "date", 5, date(1970, 1, 1), "a int is not a date"),
    ("text is a date", "date", "2024-01-02", date(2024, 1, 2), "a str is not a date"),
    ("epoch seconds are a timestamp", "timestamp", 1_700_000_000, datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc), "a int is not a timestamp"),
    ("epoch seconds are a timestamptz", "timestamptz", 1_700_000_000, datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc), "a int is not a timestamptz"),
    ("text is a timestamp", "timestamp", "2024-01-02T05:00:00", datetime(2024, 1, 2, 5), "a str is not a timestamp"),
    ("a date is a timestamp", "timestamp", date(2024, 1, 2), datetime(2024, 1, 2), "a date is not a timestamp"),
]


class CoercionTableTests(Support):
    """The coercions dlt's own path allows that the child refuses: the table in the PR description, one row each."""

    def test_each_coercion_dlt_makes_is_refused_by_the_child_for_dict_items_and_arrow_columns_alike(self):
        for name, kind, value, made, refusal in COERCIONS:
            with self.subTest(name):
                dlt_type = dlt_sync.TYPE_HINTS[kind]["data_type"]
                self.assertEqual(coerce_value(dlt_type, py_type_to_sc_type(type(value)), value), made)
                with self.assertRaises(dlt_sync.Refusal) as refused:
                    dlt_sync.convert_value(value, kind)
                self.assertEqual((refused.exception.code, str(refused.exception)), ("type-mismatch", refusal))
                if value == Decimal("1E+400"):  # no Arrow decimal is that wide
                    continue
                with self.assertRaises(dlt_sync.Refusal) as refused:
                    dlt_sync.convert_column(pa.array([value]), kind, "x")
                self.assertEqual(refused.exception.code, "type-mismatch")

    def test_a_duration_is_neither_coerced_by_dlt_nor_accepted_by_the_child(self):
        value = timedelta(seconds=90)
        with self.assertRaises(TypeError):
            coerce_value("double", py_type_to_sc_type(type(value)), value)
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.convert_value(value, "number")
        self.assertEqual((refused.exception.code, str(refused.exception)), ("type-mismatch", "a timedelta is not a number"))
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.convert_column(pa.array([value]), "number", "x")
        self.assertEqual(refused.exception.code, "type-mismatch")
