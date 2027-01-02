#!/usr/bin/env python3
"""Tests for dlt_sync's rules and Publisher client. Stdlib only, no dlt or pyarrow: python3 dlt_sync_test.py"""
import base64
import contextlib
import errno
import http.server
import importlib.util
import io
import ipaddress
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import types
import unittest
import unittest.mock
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import quote, quote_plus

import dlt_sync
from dlt_sync import (
    Refusal,
    Spec,
    check_columns,
    check_pins,
    cursor_kind,
    explain_failure,
    parse_bound,
    spec_from_hints,
)

UTC = timezone.utc


def snake(name):
    return name.lower().replace(" ", "_")


def table(mode="merge", key=("id",), cursor="updated_at", name="orders", **extra):
    columns = {k: {"name": k, "nullable": False, "primary_key": True} for k in key}
    if cursor:
        columns[cursor] = {"name": cursor, "incremental": True}
    return {"name": name, "write_disposition": mode, "columns": columns, **extra}


class PinTests(unittest.TestCase):
    def test_the_pins_pass_silently(self):
        self.assertEqual(check_pins("1.34.0", "26.0.1"), [])

    def test_another_version_warns_and_names_the_pin(self):
        warnings = check_pins("1.35.0", "26.0.1")
        self.assertEqual(len(warnings), 1)
        self.assertIn("1.34.0", warnings[0])

    def test_a_dlt_that_writes_rows_with_orjson_is_refused(self):
        for version in ("1.33.0", "1.9.0", "1.33.1rc1", "1", "unknown"):
            with self.subTest(version), self.assertRaisesRegex(Refusal, "CVE-2026-120506"):
                check_pins(version, "26.0.1")
        for version in ("1.34.0.dev0", "1.34.1a2", "1.100.0", "2.0.0rc1", "2"):
            with self.subTest(version):
                self.assertEqual(len(check_pins(version, "26.0.1")), 1)

    def test_pyarrow_below_19_is_refused(self):
        with self.assertRaises(Refusal):
            check_pins("1.34.0", "18.1.0")
        self.assertEqual(len(check_pins("1.34.0", "19.0.0")), 1)


class BoundTests(unittest.TestCase):
    def test_digits_are_unix_seconds(self):
        self.assertEqual(parse_bound("1767268800"), datetime(2026, 1, 1, 12, tzinfo=UTC))

    def test_iso_with_an_offset_is_converted_to_utc(self):
        self.assertEqual(parse_bound("2026-01-01T12:00:00+02:00"), datetime(2026, 1, 1, 10, tzinfo=UTC))
        self.assertEqual(parse_bound("2026-01-01T12:00:00Z"), datetime(2026, 1, 1, 12, tzinfo=UTC))

    def test_a_bound_without_an_offset_is_refused(self):
        with self.assertRaises(Refusal):
            parse_bound("2026-01-01T12:00:00")

    def test_garbage_and_overflow_are_refused(self):
        for text in ("yesterday", "", "99999999999999999999"):
            with self.assertRaises(Refusal, msg=text):
                parse_bound(text)


class SpecTests(unittest.TestCase):
    def spec(self, hints, incremental=True):
        return spec_from_hints(hints, snake, incremental)

    def test_a_merge_stream(self):
        self.assertEqual(self.spec(table()), Spec("orders", "merge", ("id",), "updated_at"))

    def test_the_upsert_strategy_is_accepted(self):
        self.assertEqual(self.spec(table(**{"x-merge-strategy": "upsert"})).mode, "merge")

    def test_a_replace_is_keyed_or_keyless_and_takes_no_cursor(self):
        self.assertEqual(self.spec(table("replace", cursor=None), False), Spec("orders", "replace", ("id",), None))
        self.assertEqual(self.spec(table("replace", key=(), cursor=None), False).key, ())
        with self.assertRaises(Refusal):
            self.spec(table("replace"))

    def test_a_merge_needs_a_key_and_a_cursor(self):
        with self.assertRaises(Refusal) as keyless:
            self.spec(table(key=()))
        self.assertEqual(keyless.exception.code, "type-mismatch")
        with self.assertRaises(Refusal) as cursorless:
            self.spec(table(cursor=None), False)
        self.assertEqual(cursorless.exception.code, "source-error")

    def test_other_dispositions_and_strategies_are_refused(self):
        for hints in (table("append", cursor=None), table("skip", cursor=None), table(**{"x-merge-strategy": "scd2"}), table(**{"x-merge-strategy": "insert-only"})):
            with self.assertRaises(Refusal, msg=hints):
                self.spec(hints, False)

    def test_merge_key_is_refused(self):
        hints = table()
        hints["columns"]["id"]["merge_key"] = True
        with self.assertRaises(Refusal):
            self.spec(hints)

    def test_a_key_has_at_most_16_columns(self):
        self.assertEqual(len(self.spec(table(key=tuple(f"k{i}" for i in range(16)))).key), 16)
        with self.assertRaises(Refusal):
            self.spec(table(key=tuple(f"k{i}" for i in range(17))))

    def test_an_incremental_with_no_top_level_cursor_column_is_refused(self):
        with self.assertRaises(Refusal) as refused:
            self.spec(table(cursor=None), True)
        self.assertIn("add_map", refused.exception.fix)

    def test_names_are_normalized_and_checked(self):
        self.assertEqual(self.spec(table(name="Order Items", key=("Order Id",), cursor="Updated At")).stream, "order_items")
        self.assertEqual(self.spec(table(name="Order Items", key=("Order Id",), cursor="Updated At")).key, ("order_id",))
        with self.assertRaises(Refusal):
            self.spec(table(name="1orders"))
        with self.assertRaises(Refusal):
            self.spec(table(name="a" * 64))


class CursorKindTests(unittest.TestCase):
    def test_timestamps_and_ints(self):
        self.assertEqual(cursor_kind("timestamp[us, tz=UTC]"), "timestamp")
        self.assertEqual(cursor_kind("timestamp[us]"), "timestamp")
        for name in ("int64", "int32", "uint16"):
            self.assertEqual(cursor_kind(name), "unix_seconds")

    def test_text_dates_and_floats_are_refused_with_the_add_map_fix(self):
        for name in ("string", "date32[day]", "double", "decimal128(38, 9)", "bool"):
            with self.assertRaises(Refusal, msg=name) as refused:
                cursor_kind(name)
            self.assertIn("add_map", refused.exception.fix)


class ColumnTests(unittest.TestCase):
    spec = Spec("orders", "merge", ("id",), "updated_at")

    def test_clean_columns_pass(self):
        columns = {"id": "int64", "updated_at": "timestamp[us, tz=UTC]", "lines": "json"}
        self.assertIsNone(check_columns(columns, [], self.spec))

    def test_a_variant_column_is_refused(self):
        with self.assertRaises(Refusal):
            check_columns({"id": "int64", "total__v_text": "string", "updated_at": "timestamp[us]"}, [], self.spec)

    def test_identifiers_are_checked(self):
        with self.assertRaises(Refusal):
            check_columns({"id": "int64", "Bad": "string"}, [], self.spec)

    def test_the_names_the_keyed_merge_reserves_are_refused(self):
        self.assertEqual(dlt_sync.RESERVED_COLUMNS, ("file_row_number", "rowid"))
        self.assertEqual(dlt_sync.RESERVED_COLUMN_PREFIX, "__publisher_")
        for name in ("rowid", "file_row_number", "__publisher_pos"):
            with self.assertRaises(Refusal) as refused:
                check_columns({"id": "int64", name: "int64"}, [], self.spec)
            self.assertIn("reserves", str(refused.exception))

    def test_the_cap_counts_the_tables_columns_plus_this_runs_new_ones(self):
        stored = [f"c{i}" for i in range(299)]
        check_columns({"id": "int64", "c1": "string", "c2": "string"}, stored, self.spec)
        with self.assertRaises(Refusal) as refused:
            check_columns({"id": "int64", "c1": "string", "extra": "string"}, stored, self.spec)
        self.assertIn("301", str(refused.exception))
        many = {f"c{i}": "string" for i in range(300)}
        check_columns(many, [], Spec("orders", "replace", (), None))
        with self.assertRaises(Refusal):
            check_columns({**many, "one_more": "string"}, [], Spec("orders", "replace", (), None))

    def test_a_text_cursor_in_the_file_is_refused(self):
        with self.assertRaises(Refusal):
            check_columns({"id": "int64", "updated_at": "string"}, [], self.spec)


class FailureTests(unittest.TestCase):
    def test_a_coercion_failure_names_the_add_map_fix(self):
        chain = [("PipelineStepFailed", "step=extract\nIncrementalCursorInvalidCoercion ..."), ("IncrementalCursorInvalidCoercion", "Could not coerce `end_value` to `2026-01-01T03:00:00Z`")]
        refusal = explain_failure(chain)
        self.assertIn("Could not coerce", str(refusal))
        self.assertIn("add_map", refusal.fix)

    def coercion(self, message):
        return explain_failure([("PipelineStepFailed", "x"), ("IncrementalCursorInvalidCoercion", message), ("TypeError", message)])

    def test_an_int_cursor_against_datetime_bounds_says_it_is_unix_seconds(self):
        refusal = self.coercion("'>' not supported between instances of 'datetime.datetime' and 'int'")
        self.assertIn("unix seconds", refusal.fix)
        self.assertIn("initial_value=0", refusal.fix)
        self.assertIn("`number`", refusal.fix)
        self.assertNotIn("add_map", refusal.fix)

    def test_a_datetime_cursor_against_int_bounds_says_to_declare_a_time_type(self):
        refusal = self.coercion("'>' not supported between instances of 'int' and 'datetime.datetime'")
        self.assertIn("`timestamp`", refusal.fix)
        self.assertNotIn("initial_value=0", refusal.fix)

    def test_a_text_cursor_gets_the_add_map_fix(self):
        refusal = self.coercion("'>' not supported between instances of 'datetime.datetime' and 'str'")
        self.assertIn("add_map", refusal.fix)

    def test_a_contract_failure_says_a_column_changed_type(self):
        chain = [("PipelineStepFailed", "x"), ("NormalizeJobFailed", "failed\nIn Table: `var` Column: `id__v_text`. Contract on `data_type` with mode `freeze` is violated")]
        self.assertIn("changed type within this run", str(explain_failure(chain)))

    def test_a_conversion_rule_raised_while_pulling_is_not_called_a_dlt_failure(self):
        refusal = explain_failure([("PipelineStepFailed", "outer"), ("Refusal", "'ten' is not a number a double holds exactly")])
        self.assertEqual(str(refusal), "'ten' is not a number a double holds exactly")
        self.assertIn("`string` takes any scalar", refusal.fix)

    def test_anything_else_is_named_by_class(self):
        self.assertIn("ValueError: boom", str(explain_failure([("PipelineStepFailed", "outer"), ("ValueError", "boom")])))
        self.assertIn("dlt failed", str(explain_failure([])))

    def test_a_generic_failure_and_a_partial_load_share_one_fix(self):
        self.assertEqual(explain_failure([("OSError", "No space left on device")]).fix, dlt_sync.RERUN_FIX)


class FailedJobReasonTests(unittest.TestCase):
    def info(self, *messages, jobs=True):
        failed = [types.SimpleNamespace(failed_message=m) for m in messages]
        return types.SimpleNamespace(load_packages=[types.SimpleNamespace(jobs={"failed_jobs": failed} if jobs else {})])

    def test_the_stage_wrapper_is_stripped_and_the_cause_kept(self):
        message = "Traceback\ndlt.common.destination.exceptions.DestinationTerminalException: FileNotFoundError: gone.parquet"
        self.assertEqual(dlt_sync.failed_job_reason(self.info(message)), "FileNotFoundError: gone.parquet")

    def test_a_long_cause_is_left_whole_for_its_printer_and_a_package_without_failed_jobs_reads_empty(self):
        self.assertEqual(dlt_sync.failed_job_reason(self.info("x" * 4000)), "x" * 4000)
        self.assertEqual(dlt_sync.failed_job_reason(self.info(jobs=False)), "")


class SettingsTests(unittest.TestCase):
    def test_the_environment_pins_failed_jobs_to_raise(self):
        self.assertEqual(dlt_sync.DLT_ENV["LOAD__RAISE_ON_FAILED_JOBS"], "true")


class SelectStreamsTests(unittest.TestCase):
    @staticmethod
    def source(*names):
        return types.SimpleNamespace(selected_resources={name: types.SimpleNamespace(name=name) for name in names})

    def names(self, source, wanted):
        return [resource.name for resource in dlt_sync.select_streams(source, wanted, snake)]

    def test_every_selected_resource_or_the_named_ones_in_order(self):
        source = self.source("orders", "products")
        self.assertEqual(self.names(source, None), ["orders", "products"])
        self.assertEqual(self.names(source, "products, orders"), ["products", "orders"])

    def test_a_repeated_streams_entry_runs_once(self):
        self.assertEqual(self.names(self.source("orders", "products"), "orders,Orders,orders"), ["orders"])

    def test_resources_that_snake_case_to_one_name_are_both_kept_for_the_stream_check(self):
        self.assertEqual(self.names(self.source("Order Items", "order_items"), "order_items"), ["Order Items", "order_items"])

    def test_a_stream_is_named_by_its_static_table_name(self):
        source = types.SimpleNamespace(selected_resources={"orders": types.SimpleNamespace(name="orders", table_name="order_rows")})
        self.assertEqual(self.names(source, "order_rows"), ["orders"])
        with self.assertRaises(Refusal) as refused:
            self.names(source, "orders")
        self.assertIn("order_rows", refused.exception.fix)

    def test_an_unknown_stream_is_refused_naming_the_ones_the_source_has(self):
        with self.assertRaises(Refusal) as refused:
            self.names(self.source("orders"), "nope")
        self.assertIn("orders", refused.exception.fix)


class MainTests(unittest.TestCase):
    def test_stdout_is_line_buffered_so_errors_do_not_print_before_their_headers(self):
        stdout = io.TextIOWrapper(io.BytesIO())
        with unittest.mock.patch.object(stdout, "reconfigure", wraps=stdout.reconfigure) as reconfigure, unittest.mock.patch.object(sys, "stdout", stdout), contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(dlt_sync.main(["check", "x.py:y", "--start", ""]), 1)
        reconfigure.assert_called_once_with(line_buffering=True)
        self.assertIn("is not a bound", err.getvalue())


class SyncNameTests(unittest.TestCase):
    def test_a_publisher_sync_name_passes(self):
        dlt_sync.check_sync_name("shop_2", "dlt_sync")

    def test_names_publisher_would_refuse(self):
        for name in ("Shop", "2shop", "_shop", "a" * 64, "", "has-dash"):
            with self.assertRaises(Refusal, msg=name):
                dlt_sync.check_sync_name(name, "dlt_sync")

    def test_reserved_names_and_the_catalogs_own_are_refused(self):
        for name in ("main", "memory", "system", "temp", "information_schema", "pg_catalog", "materialized", "staging", "dlt_sync"):
            with self.assertRaises(Refusal, msg=name):
                dlt_sync.check_sync_name(name, "dlt_sync")
        dlt_sync.check_sync_name("dlt_sync", "other")


class FixTests(unittest.TestCase):
    def error(self, reason, detail=None):
        return dlt_sync.ApiError(422, reason, "m", detail)

    def test_a_type_change_names_the_column_and_both_types(self):
        fix = dlt_sync.fix_for(self.error("LOAD_COLUMN_MISMATCH", {"column": "total", "tableType": "DOUBLE", "loadType": "VARCHAR", "violation": "type_change"}))
        self.assertIn("`total` is DOUBLE in the table and VARCHAR", fix)
        self.assertIn("reset", fix)

    def test_every_violation_has_a_fix_and_no_detail_has_a_generic_one(self):
        for violation in ("null_key", "missing_key", "missing_cursor", "cursor_type", "reserved_name", "case_collision", "no_columns", "not_null", "missing_column", "other"):
            self.assertTrue(dlt_sync.fix_for(self.error("LOAD_COLUMN_MISMATCH", {"violation": violation})), violation)
        self.assertTrue(dlt_sync.fix_for(self.error("LOAD_COLUMN_MISMATCH")))

    def test_a_null_in_a_not_null_column_and_a_missing_column_have_their_own_fixes(self):
        fixes = {v: dlt_sync.fix_for(self.error("LOAD_COLUMN_MISMATCH", {"violation": v})) for v in ("not_null", "missing_column")}
        self.assertNotEqual(fixes["not_null"], fixes["missing_column"])
        self.assertIn("every row a value", fixes["not_null"])
        self.assertIn("add it back", fixes["missing_column"])

    def test_a_type_change_against_a_null_table_type_does_not_say_none(self):
        fix = dlt_sync.fix_for(self.error("LOAD_COLUMN_MISMATCH", {"column": "doc", "tableType": None, "loadType": "JSON", "violation": "type_change"}))
        self.assertNotIn("None", fix)
        self.assertIn("make it one type across this run's rows in an add_map", fix)
        self.assertIn("cannot widen it to JSON: `reset` the sync", fix)

    def test_the_lost_files_conflict_destination_and_key_refusals_say_what_to_do(self):
        expected = {
            "LOAD_FILES_LOST": "drop that table (`DELETE /catalogs/<c>/schemas/<s>/tables/<t>` on the admin API) or `reset` the sync",
            "LOAD_CONFLICT": "run again",
            "SCHEMA_IS_DESTINATION": "another sync name",
            "IDEMPOTENCY_KEY_REUSED": "new run gets new keys",
            "LOAD_IN_PROGRESS": "still running on the server: wait for it, then run again",
        }
        for reason, words in expected.items():
            self.assertIn(words, dlt_sync.fix_for(self.error(reason)), reason)

    def test_each_documented_refusal_has_a_fix(self):
        for reason in ("LOAD_DELETE_LIMIT_EXCEEDED", "OBJECT_UNREADABLE", "OBJECT_OUTSIDE_DATA_PATH", "LOAD_TOO_LARGE", "LOAD_BUSY", "CATALOG_DATABASE_NOT_CONFIGURED"):
            self.assertTrue(dlt_sync.fix_for(self.error(reason)), reason)
        self.assertIsNone(dlt_sync.fix_for(self.error("SOMETHING_ELSE")))


class StagingTests(unittest.TestCase):
    def test_staging_is_under_a_directory_no_schema_can_be_named(self):
        self.assertEqual(dlt_sync.staging_dir("/lake", "shop"), Path("/lake/dlt-sync-staging/shop"))
        self.assertEqual(dlt_sync.staging_dir("/lake", "shop", "r1"), Path("/lake/dlt-sync-staging/shop/r1"))
        self.assertIsNone(re.fullmatch(r"[a-z_][a-z0-9_]*", dlt_sync.STAGING_DIR))  # the pattern Publisher's schema names must match


class ReportLoadTests(unittest.TestCase):
    base = {"rowsInserted": 1, "rowsReplaced": 0, "rowsUnchanged": 0, "rowsDeleted": 0, "rowCount": 1}

    def report(self, status, load, said):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            dlt_sync.report_load(status, {**self.base, **load}, said)
        return out.getvalue()

    def test_the_widening_report_unavailable_note_prints_once_per_run(self):
        said = set()
        first = self.report(201, {}, said)
        second = self.report(201, {}, said)
        self.assertEqual(first.count("widening report unavailable"), 1)
        self.assertNotIn("widening report unavailable", second)

    def test_a_widened_column_is_reported_every_time(self):
        said = set()
        for _ in range(2):
            self.assertIn("it widened qty", self.report(201, {"columnsWidened": ["qty"]}, said))
        self.assertNotIn("builder may refuse", self.report(201, {"columnsWidened": []}, said))

    def test_a_replace_prints_no_cursor_max(self):
        self.assertNotIn("cursorMax", self.report(201, {"cursorMax": None, "columnsWidened": []}, set()))
        self.assertIn("cursorMax 2026-01-01", self.report(201, {"cursorMax": "2026-01-01", "columnsWidened": []}, set()))

    def test_a_200_is_no_change(self):
        self.assertIn("no change", self.report(200, {}, set()))


class FakeAdmin:
    """A scripted Publisher admin API: each request takes the next reply, `drop` closes the connection with no reply."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.requests = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def handle_any(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                outer.requests.append((self.command, self.path, self.headers.get("Idempotency-Key"), body))
                reply = outer.replies.pop(0)
                if reply == "drop":
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                status, payload = reply
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = do_PUT = do_DELETE = handle_any

            def log_message(self, *args):
                pass

        self.server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return dlt_sync.Admin(f"http://127.0.0.1:{self.server.server_port}/api/v0")

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()


COMMITTED = {"id": "x", "rowsInserted": 1}


class AdminTests(unittest.TestCase):
    def run_load(self, replies):
        fake = FakeAdmin(replies)
        with fake as admin:
            try:
                return admin.load("/catalogs/c/schemas/s/tables/t/loads", {"mode": "merge"}, "r1:t"), fake.requests
            except (dlt_sync.ApiError, Refusal) as error:
                return error, fake.requests

    def test_a_5xx_is_resent_once_with_the_same_key(self):
        result, requests = self.run_load([(500, {"code": 500, "message": "x"}), (201, COMMITTED)])
        self.assertEqual(result, (201, COMMITTED))
        self.assertEqual([r[2] for r in requests], ["r1:t", "r1:t"])
        self.assertEqual(requests[0][3], requests[1][3])

    def test_a_lost_reply_is_resent_once(self):
        result, requests = self.run_load(["drop", (201, COMMITTED)])
        self.assertEqual(result, (201, COMMITTED))
        self.assertEqual(len(requests), 2)

    def test_it_resends_only_once(self):
        result, requests = self.run_load([(503, {"code": 503, "message": "busy", "reason": "LOAD_BUSY"})] * 2 + [(201, COMMITTED)])
        self.assertIsInstance(result, dlt_sync.ApiError)
        self.assertEqual((result.reason, len(requests)), ("LOAD_BUSY", 2))
        result, requests = self.run_load(["drop", "drop", (201, COMMITTED)])
        self.assertIsInstance(result, Refusal)
        self.assertEqual(len(requests), 2)

    def test_a_refusal_is_not_resent(self):
        result, requests = self.run_load([(422, {"code": 422, "message": "m", "reason": "LOAD_COLUMN_MISMATCH", "detail": {"column": "id"}}), (201, COMMITTED)])
        self.assertEqual((result.status, result.reason, result.detail), (422, "LOAD_COLUMN_MISMATCH", {"column": "id"}))
        self.assertEqual(len(requests), 1)

    def test_a_missing_catalog_database_is_not_resent(self):
        result, requests = self.run_load([(503, {"code": 503, "message": "m", "reason": "CATALOG_DATABASE_NOT_CONFIGURED"}), (201, COMMITTED)])
        self.assertEqual(result.reason, "CATALOG_DATABASE_NOT_CONFIGURED")
        self.assertEqual(len(requests), 1)

    def test_a_refused_connection_says_how_to_start_publisher(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        with self.assertRaises(Refusal) as refused:
            dlt_sync.Admin(f"http://127.0.0.1:{port}/api/v0").get("/catalogs/c")
        self.assertIn("PUBLISHER_ADMIN_PORT", refused.exception.fix)

    def test_the_load_timeout_clears_publishers_own_admin_request_timeout(self):
        self.assertGreater(dlt_sync.LOAD_TIMEOUT, 600)

    def test_a_missing_table_reads_as_none_and_an_existing_one_as_its_columns(self):
        with FakeAdmin([(404, {"code": 404, "message": "m", "reason": "TABLE_NOT_FOUND"})]) as admin:
            self.assertIsNone(dlt_sync.read_table(admin, "c", "s", "t"))
        with FakeAdmin([(200, {"columns": [{"name": "id", "type": "BIGINT"}]})]) as admin:
            self.assertEqual(dlt_sync.read_table(admin, "c", "s", "t"), {"id": "BIGINT"})

    def test_a_missing_catalog_is_created_under_the_home_dir(self):
        with tempfile.TemporaryDirectory() as home, unittest.mock.patch.dict(os.environ, {"HOME": home}):
            expected = os.path.join(home, ".dlt-sync", "c")
            replies = [(404, {"code": 404, "message": "m", "reason": "CATALOG_NOT_FOUND"}), (201, {"dataPath": expected + "/"})]
            fake = FakeAdmin(replies)
            with fake as admin:
                self.assertEqual(dlt_sync.ensure_catalog(admin, "c"), expected)
            self.assertEqual(fake.requests[1][3], {"name": "c", "dataPath": expected})
            self.assertTrue(os.path.isdir(expected))

    def test_an_existing_catalogs_recorded_path_is_used_and_a_remote_one_refused(self):
        with tempfile.TemporaryDirectory() as lake:
            with FakeAdmin([(200, {"dataPath": lake + "/"})]) as admin:
                self.assertEqual(dlt_sync.ensure_catalog(admin, "c"), lake)
        with FakeAdmin([(200, {"dataPath": "s3://bucket/x/"})]) as admin:
            with self.assertRaises(Refusal):
                dlt_sync.ensure_catalog(admin, "c")

    def test_a_recorded_path_that_cannot_be_created_is_refused(self):
        with tempfile.TemporaryDirectory() as lake:
            blocker = os.path.join(lake, "file")
            open(blocker, "w").close()
            with FakeAdmin([(200, {"dataPath": blocker + "/under/"})]) as admin:
                with self.assertRaises(Refusal) as refused:
                    dlt_sync.ensure_catalog(admin, "c")
            self.assertIn("is not writable", str(refused.exception))


class ResetTests(unittest.TestCase):
    def reset(self, replies):
        fake = FakeAdmin(replies)
        out, err = io.StringIO(), io.StringIO()
        with fake as admin, contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = dlt_sync.main(["reset", "shop", "--admin", admin.base])
        return code, out.getvalue(), err.getvalue(), fake.requests

    def test_reset_reads_the_data_path_then_drops_the_sync_and_removes_its_staging_only(self):
        with tempfile.TemporaryDirectory() as lake:
            mine, other = Path(lake, "dlt-sync-staging", "shop", "run1"), Path(lake, "dlt-sync-staging", "keep")
            table_files = [Path(lake, "staging", "shop"), Path(lake, "shop", "orders"), Path(lake, "staging")]
            for directory in (mine, other, *table_files):
                directory.mkdir(parents=True, exist_ok=True)
            Path(mine, "orders.1.parquet").write_text("x")
            code, out, _, requests = self.reset([(200, {"dataPath": lake + "/"}), (200, {})])
            self.assertEqual(code, 0)
            self.assertEqual([r[0] for r in requests], ["GET", "DELETE"])
            self.assertEqual([entry.name for entry in Path(lake, "dlt-sync-staging", "shop").iterdir()], [dlt_sync.RUN_LOCK])  # the run's files go and its lock stays
            self.assertTrue(other.exists())
            self.assertTrue(all(directory.exists() for directory in table_files), "a table named staging.shop keeps its files")
            self.assertEqual(out.strip(), "dropped sync shop: its tables are gone; the next run starts from scratch")

    def test_a_reset_while_a_run_holds_the_lock_is_refused_and_touches_nothing(self):
        with tempfile.TemporaryDirectory() as lake:
            running = Path(lake, "dlt-sync-staging", "shop", "run1", "out")
            running.mkdir(parents=True)
            Path(running, "orders.r0.0.parquet").write_text("x")
            held = dlt_sync.lock_sync(lake, "shop")
            try:
                code, out, err, requests = self.reset([(200, {"dataPath": lake})])
            finally:
                held.close()
            self.assertEqual(code, 1)
            self.assertEqual([r[0] for r in requests], ["GET"])  # the data path is read to find the lock; nothing is dropped
            self.assertIn("another run of sync shop is in progress", err)
            self.assertIn("fix: wait for it to finish, then reset again", err)
            self.assertNotIn("dropped sync", out)
            self.assertTrue(Path(running, "orders.r0.0.parquet").exists())

    def test_the_run_lock_survives_a_reset_and_a_run_after_it_takes_the_same_lock(self):
        with tempfile.TemporaryDirectory() as lake:
            Path(lake, "dlt-sync-staging", "shop", "run1").mkdir(parents=True)
            lock_path = Path(lake, "dlt-sync-staging", "shop", dlt_sync.RUN_LOCK)
            lock_path.write_text("")
            inode = lock_path.stat().st_ino
            code, _, _, _ = self.reset([(200, {"dataPath": lake}), (200, {})])
            self.assertEqual(code, 0)
            self.assertEqual(lock_path.stat().st_ino, inode)
            self.assertFalse(Path(lake, "dlt-sync-staging", "shop", "run1").exists())
            held = dlt_sync.lock_sync(lake, "shop")  # the reset released its own lock
            try:
                self.assertEqual(os.fstat(held.fileno()).st_ino, inode)
                with self.assertRaises(Refusal):
                    dlt_sync.lock_sync(lake, "shop")
            finally:
                held.close()

    def test_a_staging_root_that_is_a_link_is_refused_and_the_target_is_left_alone(self):
        with tempfile.TemporaryDirectory() as lake, tempfile.TemporaryDirectory() as elsewhere:
            Path(elsewhere, "precious.txt").write_text("x")
            Path(elsewhere, "run1").mkdir()
            Path(lake, "dlt-sync-staging").mkdir()
            Path(lake, "dlt-sync-staging", "shop").symlink_to(elsewhere)
            code, out, err, requests = self.reset([(200, {"dataPath": lake})])
            self.assertEqual((code, [r[0] for r in requests]), (1, ["GET"]))
            self.assertIn("is a link", err)
            self.assertNotIn("dropped sync", out)
            self.assertEqual(sorted(entry.name for entry in Path(elsewhere).iterdir()), ["precious.txt", "run1"])

    def test_a_staging_parent_that_is_a_link_is_refused_and_the_target_is_left_alone(self):
        with tempfile.TemporaryDirectory() as lake, tempfile.TemporaryDirectory() as elsewhere:
            Path(elsewhere, "shop", "run1").mkdir(parents=True)
            Path(lake, "dlt-sync-staging").symlink_to(elsewhere)
            code, out, err, requests = self.reset([(200, {"dataPath": lake})])
            self.assertEqual((code, [r[0] for r in requests]), (1, ["GET"]))
            self.assertIn("is a link", err)
            self.assertTrue(Path(elsewhere, "shop", "run1").is_dir())
            self.assertFalse(Path(elsewhere, "shop", dlt_sync.RUN_LOCK).exists())
            with self.assertRaises(Refusal):
                dlt_sync.lock_sync(lake, "shop")  # `run` takes the same lock, so it is refused the same way

    def test_a_refused_drop_removes_nothing(self):
        with tempfile.TemporaryDirectory() as lake:
            mine = Path(lake, "dlt-sync-staging", "shop")
            mine.mkdir(parents=True)
            code, out, err, _ = self.reset([(200, {"dataPath": lake}), (409, {"code": 409, "message": "m", "reason": "LOAD_BUSY"})])
            self.assertEqual(code, 1)
            self.assertTrue(mine.exists())
            self.assertNotIn("dropped sync", out)

    def test_a_sync_with_no_staging_directory_resets_quietly(self):
        with tempfile.TemporaryDirectory() as lake:
            code, out, err, _ = self.reset([(200, {"dataPath": lake}), (200, {})])
            self.assertEqual((code, err), (0, ""))

    def test_a_staging_directory_that_cannot_be_removed_warns_and_the_drop_still_succeeds(self):
        with tempfile.TemporaryDirectory() as lake:
            Path(lake, "dlt-sync-staging", "shop", "run1").mkdir(parents=True)
            with unittest.mock.patch.object(dlt_sync.shutil, "rmtree", side_effect=PermissionError("denied")):
                code, out, err, _ = self.reset([(200, {"dataPath": lake}), (200, {})])
            self.assertEqual(code, 0)
            self.assertIn("dropped sync shop", out)
            self.assertIn(str(Path(lake, "dlt-sync-staging", "shop")), err)
            self.assertIn("denied", err)

    def test_reset_on_a_remote_catalog_just_drops_the_sync(self):
        code, out, _, requests = self.reset([(200, {"dataPath": "s3://b/p"}), (200, {})])
        self.assertEqual((code, [r[0] for r in requests]), (0, ["GET", "DELETE"]))

    def test_reset_refuses_a_name_that_is_not_a_sync_before_any_request(self):
        for name in ("main", "Bad Name"):
            fake = FakeAdmin([])
            with fake as admin, contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(dlt_sync.main(["reset", name, "--admin", admin.base]), 1, name)
            self.assertEqual(fake.requests, [], name)


class DataPathTests(unittest.TestCase):
    def test_a_trailing_slash_is_dropped_and_a_scheme_is_refused(self):
        self.assertEqual(dlt_sync.local_data_path("/home/me/.dlt-sync/dlt_sync/"), "/home/me/.dlt-sync/dlt_sync")
        for recorded in ("s3://bucket/prefix", "gs://b/p", "file:///tmp/x"):
            with self.assertRaises(Refusal, msg=recorded):
                dlt_sync.local_data_path(recorded)


class ImportTests(unittest.TestCase):
    def test_importing_the_module_does_not_load_dlt_or_pyarrow(self):
        code = "import sys, dlt_sync; sys.exit(any(m in sys.modules for m in ('dlt', 'pyarrow')))"
        result = subprocess.run([sys.executable, "-c", code], cwd=os.path.dirname(os.path.abspath(__file__)))
        self.assertEqual(result.returncode, 0)


SCRIPTS = os.path.dirname(os.path.abspath(__file__))
HOUR = timedelta(hours=1)
FLOOR = datetime(2000, 1, 1, tzinfo=UTC)
AS_OF = datetime(2026, 6, 1, 12, tzinfo=UTC)
ISO = "%Y-%m-%dT%H:%M:%SZ"


def plan(boundary=None, interval=None, as_of=AS_OF, cursor_type="timestamp", lag=HOUR, floor=FLOOR):
    return dlt_sync.plan_ranges(boundary, interval, as_of, cursor_type, lag, floor)


def seconds(bound):
    return bound if isinstance(bound, int) else int(datetime.strptime(bound, ISO).replace(tzinfo=UTC).timestamp())


class PlanRangesTests(unittest.TestCase):
    def assert_tiles(self, ranges, start, end):
        edges = [seconds(ranges[0][0]), *[seconds(high) for _, high in ranges]]
        self.assertEqual(edges[0], int(start.timestamp()))
        self.assertEqual(edges[-1], int(end.timestamp()))
        for (_, high), (low, _) in zip(ranges, ranges[1:]):
            self.assertEqual(high, low)

    def test_no_boundary_is_eight_equal_ranges_from_the_floor_to_as_of(self):
        ranges = plan()
        self.assertEqual(len(ranges), 8)
        self.assert_tiles(ranges, FLOOR, AS_OF)
        widths = {seconds(high) - seconds(low) for low, high in ranges}
        self.assertLessEqual(max(widths) - min(widths), 1)

    def test_a_boundary_within_seven_days_is_one_range_from_the_boundary_less_the_lag(self):
        boundary = AS_OF - timedelta(days=2)
        self.assertEqual(plan(boundary.strftime(ISO)), [((boundary - HOUR).strftime(ISO), AS_OF.strftime(ISO))])

    def test_exactly_seven_days_behind_is_one_range_and_a_second_more_is_eight(self):
        self.assertEqual(len(plan((AS_OF - timedelta(days=7)).strftime(ISO))), 1)
        behind = plan((AS_OF - timedelta(days=7, seconds=1)).strftime(ISO))
        self.assertEqual(len(behind), 8)
        self.assert_tiles(behind, AS_OF - timedelta(days=7, seconds=1) - HOUR, AS_OF)

    def test_a_boundary_past_as_of_is_held_at_as_of(self):
        for future in ((AS_OF + timedelta(days=3)).strftime(ISO), int((AS_OF + timedelta(days=3)).timestamp())):
            self.assertEqual(plan(future), [((AS_OF - HOUR).strftime(ISO), AS_OF.strftime(ISO))])

    def test_a_date_boundary_may_be_an_iso_date_and_a_number_boundary_any_integer(self):
        self.assertEqual(plan("2026-05-20", cursor_type="date", lag=timedelta(days=1)), plan("2026-05-20T00:00:00Z", cursor_type="date", lag=timedelta(days=1)))
        self.assertEqual(plan("2026-05-20", cursor_type="date", lag=timedelta(days=1))[0][0], "2026-05-19T00:00:00Z")
        self.assertEqual(plan(-1, cursor_type="number", as_of=AS_OF)[0][0], -1 - 3600)
        for bad, kind in (("2026-05-20", "timestamp"), ("2026-13-45", "date")):
            with self.assertRaises(Refusal, msg=bad):
                plan(bad, cursor_type=kind)  # a timestamp cursor's boundary is an instant

    def test_a_boundary_at_the_floor_is_not_pulled_below_it_by_the_lag_alone(self):
        ranges = plan(FLOOR.strftime(ISO))
        self.assertEqual(ranges[0][0], "1999-12-31T23:00:00Z")  # the lag applies to a boundary; only an absent one starts at the floor

    def test_the_lag_is_the_callers(self):
        self.assertEqual(plan((AS_OF - timedelta(days=1)).strftime(ISO), lag=timedelta(minutes=10))[0][0], (AS_OF - timedelta(days=1, minutes=10)).strftime(ISO))

    def test_a_number_cursor_has_integer_unix_second_bounds(self):
        ranges = plan(cursor_type="number")
        self.assertTrue(all(isinstance(bound, int) and not isinstance(bound, bool) for pair in ranges for bound in pair))
        self.assertEqual((ranges[0][0], ranges[-1][1]), (int(FLOOR.timestamp()), int(AS_OF.timestamp())))
        self.assertEqual(plan(int(AS_OF.timestamp()) - 60, cursor_type="number"), [(int(AS_OF.timestamp()) - 3660, int(AS_OF.timestamp()))])

    def test_date_timestamp_and_timestamptz_cursors_have_rfc3339_utc_bounds(self):
        for cursor_type in ("date", "timestamp", "timestamptz"):
            low, high = plan(cursor_type=cursor_type)[0]
            self.assertRegex(low, r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
            self.assertRegex(high, r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")

    def test_bounds_are_whole_seconds_even_when_the_clock_has_fractions(self):
        ranges = plan(as_of=datetime(2026, 6, 1, 12, 0, 0, 999999, tzinfo=UTC))
        self.assertEqual(ranges[-1][1], "2026-06-01T12:00:00Z")

    def test_an_offset_bearing_boundary_is_read_as_the_instant_it_names(self):
        for text, utc in (
            ("2026-05-31T14:00:00+05:30", datetime(2026, 5, 31, 8, 30, tzinfo=UTC)),
            ("2026-05-31T01:00:00-08:00", datetime(2026, 5, 31, 9, tzinfo=UTC)),
        ):
            self.assertEqual(plan(text)[0][0], (utc - HOUR).strftime(ISO), text)

    def test_a_boundary_across_a_dst_change_is_planned_in_utc_seconds(self):
        # 01:30 EST on the night the clocks spring forward is 06:30Z; the next local hour does not exist but no instant is skipped.
        as_of = datetime(2026, 3, 8, 12, tzinfo=UTC)
        self.assertEqual(plan("2026-03-08T01:30:00-05:00", as_of=as_of), [("2026-03-08T05:30:00Z", "2026-03-08T12:00:00Z")])
        # 01:30 EDT on the night they fall back (the second 01:30) is 05:30Z, an hour after the first.
        fall = datetime(2026, 11, 1, 12, tzinfo=UTC)
        self.assertEqual(plan("2026-11-01T01:30:00-04:00", as_of=fall)[0][0], "2026-11-01T04:30:00Z")
        self.assertEqual(plan("2026-11-01T01:30:00-05:00", as_of=fall)[0][0], "2026-11-01T05:30:00Z")

    def test_a_repair_interval_within_seven_days_is_one_range_exactly_as_given(self):
        interval = {"from": "2026-05-20T00:00:00Z", "to": "2026-05-22T00:00:00Z"}
        self.assertEqual(plan("2026-05-30T00:00:00Z", interval), [("2026-05-20T00:00:00Z", "2026-05-22T00:00:00Z")])

    def test_an_interval_with_only_an_end_starts_where_the_table_is_or_at_the_floor(self):
        end = "2026-05-22T00:00:00Z"
        self.assertEqual(plan("2026-05-20T00:00:00Z", {"from": None, "to": end}), [("2026-05-19T23:00:00Z", end)])
        ranges = plan(None, {"from": None, "to": end})
        self.assertEqual((len(ranges), ranges[0][0], ranges[-1][1]), (8, FLOOR.strftime(ISO), end))
        self.assertEqual(plan("2026-06-30T00:00:00Z", {"from": None, "to": end}), [(end, end)])  # an end behind the table pulls nothing

    def test_a_long_repair_interval_is_cut_in_eight_by_its_own_span(self):
        ranges = plan(None, {"from": "2026-01-01T00:00:00Z", "to": "2026-03-01T00:00:00Z"})
        self.assertEqual(len(ranges), 8)
        self.assert_tiles(ranges, datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 3, 1, tzinfo=UTC))

    def test_a_repair_interval_never_ends_after_as_of(self):
        ranges = plan(None, {"from": "2026-05-31T00:00:00Z", "to": "2026-07-01T00:00:00Z"})
        self.assertEqual(ranges, [("2026-05-31T00:00:00Z", "2026-06-01T12:00:00Z")])

    def test_a_number_interval_is_read_in_unix_seconds(self):
        self.assertEqual(plan(None, {"from": 1000, "to": 2000}, cursor_type="number"), [(1000, 2000)])

    def test_the_plan_is_a_pure_function_of_its_input(self):
        self.assertEqual(plan("2026-05-01T00:00:00Z"), plan("2026-05-01T00:00:00Z"))

    def test_an_unknown_cursor_type_or_a_bad_bound_is_refused(self):
        with self.assertRaises(Refusal):
            plan(cursor_type="string")
        for bad in ("yesterday", True, 1.5, "2026-01-01T00:00:00"):
            with self.assertRaises(Refusal, msg=repr(bad)):
                plan(bad)


class BuiltInRangeTests(unittest.TestCase):
    """`plan_ranges` as `sync` calls it: the first pull has no lower bound, and a source that cannot be asked for an end is one range."""

    OLD = (AS_OF - timedelta(days=30)).strftime(ISO)
    RECENT = (AS_OF - timedelta(days=2)).strftime(ISO)

    def test_the_ranges_of_each_boundary_and_end(self):
        for boundary, ends, count, first in (
            (None, True, 8, None),
            (None, False, 1, None),
            (self.OLD, True, 8, (AS_OF - timedelta(days=30) - HOUR).strftime(ISO)),
            (self.OLD, False, 1, (AS_OF - timedelta(days=30) - HOUR).strftime(ISO)),
            (self.RECENT, True, 1, (AS_OF - timedelta(days=2) - HOUR).strftime(ISO)),
            (self.RECENT, False, 1, (AS_OF - timedelta(days=2) - HOUR).strftime(ISO)),
        ):
            with self.subTest(boundary=boundary, ends=ends):
                ranges = dlt_sync.plan_ranges(boundary, None, AS_OF, "timestamp", HOUR, FLOOR, open_start=True, ends=ends)
                self.assertEqual((len(ranges), ranges[0][0], ranges[-1][1]), (count, first, AS_OF.strftime(ISO)))
                for (_, high), (low, _) in zip(ranges, ranges[1:]):
                    self.assertEqual(high, low)

    def test_the_first_of_an_unbounded_pulls_ranges_ends_where_the_floor_cuts_it(self):
        ranges = dlt_sync.plan_ranges(None, None, AS_OF, "timestamp", HOUR, FLOOR, open_start=True)
        self.assertEqual(ranges[0][1], plan()[0][1])

    def test_a_number_cursors_first_pull_has_no_lower_bound_either(self):
        ranges = dlt_sync.plan_ranges(None, None, AS_OF, "number", HOUR, FLOOR, open_start=True, ends=False)
        self.assertEqual(ranges, [(None, int(AS_OF.timestamp()))])


class CheckWindowTests(unittest.TestCase):
    def test_an_end_before_the_floor_names_the_window_not_an_unset_start(self):
        with self.assertRaises(Refusal) as refused:
            dlt_sync.check_window(None, "1999-01-01T00:00:00Z", AS_OF)
        self.assertIn("the window starts at 2000-01-01T00:00:00", str(refused.exception))
        self.assertNotIn("None", str(refused.exception))


class WindowValueTests(unittest.TestCase):
    def test_a_number_is_seconds_and_a_timestamp_is_an_aware_datetime(self):
        self.assertEqual(dlt_sync.window_value("2026-01-01T00:00:00Z", "number"), 1767225600)
        self.assertEqual(dlt_sync.window_value(1767225600, "timestamptz"), datetime(2026, 1, 1, tzinfo=UTC))

    def test_a_date_bound_rounds_up_so_a_row_dated_d_is_in_exactly_one_range(self):
        value = dlt_sync.window_value
        self.assertEqual(value("2026-01-02T00:00:00Z", "date"), date(2026, 1, 2))
        self.assertEqual(value("2026-01-01T05:00:00Z", "date"), date(2026, 1, 2))

    def test_the_first_lower_bound_of_a_date_cursor_is_floored_to_its_date(self):
        value = dlt_sync.window_value
        self.assertEqual(value("2026-01-01T08:00:00Z", "date", first=True), date(2026, 1, 1))
        self.assertEqual(value("2026-01-01T00:00:00Z", "date", first=True), date(2026, 1, 1))
        self.assertEqual(value("2026-01-01T08:00:00Z", "timestamp", first=True), datetime(2026, 1, 1, 8, tzinfo=UTC))


class PublicAddressTests(unittest.TestCase):
    def test_what_is_public_and_what_is_not(self):
        for text in ("8.8.8.8", "2606:4700:4700::1111", "::ffff:8.8.8.8", "64:ff9b::808:808", "2002:0808:0808::1"):
            self.assertTrue(dlt_sync.is_public(ipaddress.ip_address(text)), text)
        for text in (
            "127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1", "0.0.0.0", "224.0.0.1",
            "::1", "fe80::1", "fc00::1", "ff02::1", "fec0::1", "2001::1",
            "::ffff:10.0.0.1", "::ffff:127.0.0.1", "::ffff:100.64.0.1", "64:ff9b::a00:1", "2002:0a00:0001::1", "::10.0.0.1",
            "2001:4860::5efe:10.0.0.1",
        ):
            self.assertFalse(dlt_sync.is_public(ipaddress.ip_address(text)), text)

    def test_a_mapped_address_is_judged_by_the_ipv4_it_carries_even_where_is_global_says_yes(self):
        # Python's own is_global is true for these on some versions, so only the mapped branch refuses them.
        for text in ("::ffff:100.64.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254"):
            with unittest.mock.patch.object(ipaddress.IPv6Address, "is_global", new_callable=unittest.mock.PropertyMock, return_value=True):
                self.assertFalse(dlt_sync.is_public(ipaddress.ip_address(text)), text)
                self.assertTrue(dlt_sync.is_public(ipaddress.ip_address("::ffff:8.8.8.8")))

    def test_a_literal_is_judged_as_given_and_a_name_is_resolved_once(self):
        self.assertEqual(dlt_sync.public_address(socket.AF_INET, ("8.8.8.8", 443)), ("8.8.8.8", 443))
        with self.assertRaises(PermissionError):
            dlt_sync.public_address(socket.AF_INET, ("10.0.0.1", 443))
        answers = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]
        with unittest.mock.patch.object(socket, "getaddrinfo", return_value=answers) as lookup:
            self.assertEqual(dlt_sync.public_address(socket.AF_INET, ("example.com", 443)), ("93.184.216.34", 443))
        self.assertEqual(lookup.call_count, 1)

    def test_a_name_with_any_non_public_answer_is_refused(self):
        public, private = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443)), (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.1", 443))
        for answers in ([public, private], [private, public]):  # the address connected to is the first, so the rule must look past it
            with unittest.mock.patch.object(socket, "getaddrinfo", return_value=answers):
                with self.assertRaises(dlt_sync.NonPublicAddress) as refused:
                    dlt_sync.public_address(socket.AF_INET, ("rebind.example", 443))
            self.assertFalse(refused.exception.floor)

    def test_a_name_with_any_floor_answer_is_refused_under_any(self):
        answers = [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 443)),
        ]
        with unittest.mock.patch.object(socket, "getaddrinfo", return_value=answers):
            with self.assertRaises(dlt_sync.NonPublicAddress) as refused:
                dlt_sync.public_address(socket.AF_INET, ("rebind.example", 443), "any")
        self.assertTrue(refused.exception.floor)

    def test_other_families_and_odd_hosts_are_refused(self):
        for family, address in ((socket.AF_UNIX, "/run/docker.sock"), (socket.AF_INET, ("", 80)), (socket.AF_INET, (b"8.8.8.8", 80)), (socket.AF_INET, None)):
            with self.assertRaises(PermissionError, msg=repr(address)):
                dlt_sync.public_address(family, address)

    def test_the_guard_refuses_a_loopback_connect_and_passes_a_public_one_to_the_real_connect(self):
        cls = socket.socket
        saved = cls.connect, cls.connect_ex, cls.sendto
        reached = []
        cls.connect = lambda self, address: reached.append(address)
        cls.connect_ex = lambda self, address: reached.append(address) or 0
        cls.sendto = lambda self, data, *rest: reached.append(rest[-1]) or len(data)
        saved_sendmsg = cls.sendmsg
        cls.sendmsg = lambda self, buffers, ancdata=(), flags=0, address=None: reached.append(address) or 1
        try:
            dlt_sync.install_socket_guard()
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                with self.assertRaises(PermissionError):
                    sock.connect(("127.0.0.1", 9))
                self.assertEqual(sock.connect_ex(("10.0.0.1", 9)), errno.EACCES)
                sock.connect(("8.8.8.8", 443))
                self.assertEqual(sock.connect_ex(("8.8.4.4", 443)), 0)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                with self.assertRaises(PermissionError):
                    sock.sendto(b"x", ("192.168.0.1", 53))
                self.assertEqual(sock.sendto(b"x", 0, ("8.8.8.8", 53)), 1)
                with self.assertRaises(PermissionError):
                    sock.sendmsg([b"x"], [], 0, ("10.0.0.1", 53))
                with self.assertRaises(PermissionError):
                    sock.sendmsg([b"x"], address=("127.0.0.1", 53))
                self.assertEqual(sock.sendmsg([b"x"], [], 0, ("1.1.1.1", 53)), 1)
                self.assertEqual(sock.sendmsg([b"x"]), 1)  # no address: a connected socket, which connect already judged
            self.assertEqual(reached, [("8.8.8.8", 443), ("8.8.4.4", 443), ("8.8.8.8", 53), ("1.1.1.1", 53), None])
        finally:
            cls.connect, cls.connect_ex, cls.sendto = saved
            cls.sendmsg = saved_sendmsg

    def test_a_real_http_redirect_to_a_private_address_is_refused_on_its_second_hop(self):
        hits = []

        class Redirect(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                hits.append(self.path)
                self.send_response(302)
                self.send_header("Location", "http://169.254.169.254/latest/meta-data")
                self.end_headers()

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), Redirect)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        # The first hop is a local server standing in for a public host: only it is let through.
        code = (
            "import sys, urllib.request, urllib.error, dlt_sync\n"
            "real = dlt_sync.is_public\n"
            "dlt_sync.is_public = lambda ip: str(ip) == '127.0.0.1' or real(ip)\n"
            "dlt_sync.install_socket_guard()\n"
            "try:\n"
            "    urllib.request.urlopen('http://127.0.0.1:%s/' % sys.argv[1], timeout=5)\n"
            "    print('followed')\n"
            "except urllib.error.URLError as error:\n"
            "    print('refused' if isinstance(error.reason, PermissionError) else repr(error.reason))\n"
        )
        result = subprocess.run([sys.executable, "-c", code, str(server.server_port)], cwd=SCRIPTS, capture_output=True, text=True)
        self.assertEqual(result.stdout.strip(), "refused", result.stderr)
        self.assertEqual(hits, ["/"])  # the first hop was made, the second never was


# The floor's targets: one of each range and host.
FLOOR_TARGETS = (
    "169.254.169.254", "169.254.0.0", "169.254.255.255", "100.100.100.200", "fe80::1", "febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "fd00:ec2::254", "fd00:ec2::23", "fd20:ce::254",
    "::ffff:169.254.169.254", "::ffff:100.100.100.200", "::ffff:0:169.254.169.254", "::169.254.169.254", "64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::1", "2002:6464:64c8::1", "fe80::1%eth0",
    "168.63.129.16", "192.0.0.192", "::ffff:168.63.129.16", "64:ff9b:1::1", "64:ff9b:1:ffff:ffff:ffff:ffff:ffff",
)
NOT_THE_FLOOR = (
    "127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "100.64.0.1", "168.63.129.15", "192.0.0.191", "64:ff9b:2::1", "100.100.100.199", "100.100.100.201", "169.253.255.255", "169.255.0.0", "8.8.8.8",
    "::1", "fc00::1", "fd00::1", "fd00:ec2::253", "fd00:ec2::24", "fe7f:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "fec0::1", "::ffff:10.0.0.1", "::ffff:8.8.8.8", "2002:0808:0808::1", "2002:a9fd:a9fe::1",
)


class MetadataFloorTests(unittest.TestCase):
    def test_an_ipv6_form_that_carries_a_floor_address_is_refused_whichever_way_it_carries_it(self):
        # Every carrier form, 6to4 included, is judged alike by the child and the package fetch.
        for network in ("public", "any"):
            for target in ("2002:a9fe:a9fe::1", "::ffff:0:169.254.169.254", "64:ff9b::a9fe:a9fe"):
                with self.assertRaises(PermissionError, msg=f"{network} {target}") as raised:
                    dlt_sync.public_address(socket.AF_INET6, (target, 80), network)
                self.assertTrue(raised.exception.floor)

    FETCH = Path(__file__).resolve().parents[3] / "packages/server/src/service/package_sources/https_fetch.ts"

    @unittest.skipUnless(FETCH.is_file(), "the server's source is not beside the skill")
    def test_the_floor_covers_every_range_of_the_package_fetchs(self):
        text = self.FETCH.read_text()
        block = text.split("const METADATA_RANGES = [")[1].split("] as const")[0]
        shipped = re.findall(r'"([0-9a-f:.]+/\d+)"', block)
        self.assertGreaterEqual(len(shipped), 9)
        ours = [ipaddress.ip_network(text) for text in dlt_sync.METADATA_RANGES]
        for text in shipped:
            network = ipaddress.ip_network(text)
            self.assertTrue(any(network.version == mine.version and network.subnet_of(mine) for mine in ours), f"{text} is not in the floor")

    def test_port_53_of_a_floor_address_is_open_under_any_and_every_other_port_is_not(self):
        # A resolver at 169.254.169.254, 169.254.20.10 or fd20:ce::254 is how a pure-Python client finds names; the metadata services are HTTP.
        for target in ("169.254.169.254", "169.254.20.10", "fd20:ce::254", "100.100.100.200"):
            family = socket.AF_INET6 if ":" in target else socket.AF_INET
            self.assertEqual(dlt_sync.public_address(family, (target, 53), "any"), (target, 53), target)
            for port in (80, 443, 52, 54):
                with self.assertRaises(PermissionError, msg=f"{target}:{port}"):
                    dlt_sync.public_address(family, (target, port), "any")
        with self.assertRaises(PermissionError):  # `public` refuses a non-public address on every port, 53 included
            dlt_sync.public_address(socket.AF_INET, ("169.254.169.254", 53), "public")

    def test_every_refusal_is_written_to_stderr_when_it_happens_even_if_the_caller_swallows_it(self):
        # google-auth's metadata ping and botocore's IMDS probe catch the refusal and carry on, so the exception is not where it is seen.
        cls = socket.socket
        saved = cls.connect, cls.connect_ex, cls.sendto, cls.sendmsg
        cls.connect = cls.connect_ex = cls.sendto = cls.sendmsg = lambda *args, **kwargs: 0
        err = io.StringIO()
        try:
            dlt_sync.install_socket_guard("any")
            with contextlib.redirect_stderr(err), socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                self.assertEqual(sock.connect_ex(("169.254.169.254", 80)), errno.EACCES)  # swallowed: a return code, no exception
                with contextlib.suppress(PermissionError):
                    sock.connect(("metadata.google.internal", 80))
                sock.connect_ex(("127.0.0.1", 80))  # allowed: no line
            dlt_sync.install_socket_guard("public")
            with contextlib.redirect_stderr(err), socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect_ex(("10.0.0.1", 8080))
            with contextlib.redirect_stderr(err), socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                self.assertEqual(sock.connect_ex("/run/docker.sock"), errno.EACCES)  # not IP: refused under public, and said so
        finally:
            cls.connect, cls.connect_ex, cls.sendto, cls.sendmsg = saved
        self.assertEqual(
            err.getvalue().splitlines(),
            [
                "network guard: refused 169.254.169.254:80 (floor)",
                "network guard: refused metadata.google.internal:80 (floor)",
                "network guard: refused 10.0.0.1:8080 (public)",
                "network guard: refused a socket that is not IP (public)",
            ],
        )

    def test_an_unknown_network_is_as_strict_as_public(self):
        with self.assertRaises(PermissionError):
            dlt_sync.public_address(socket.AF_INET, ("127.0.0.1", 80), "anything")

    def test_the_datagram_and_connect_guards_let_port_53_of_the_floor_through_under_any(self):
        cls = socket.socket
        saved = cls.connect, cls.connect_ex, cls.sendto, cls.sendmsg
        reached = []
        cls.connect = lambda self, address: reached.append(address)
        cls.connect_ex = lambda self, address: reached.append(address) or 0
        cls.sendto = lambda self, data, *rest: reached.append(rest[-1]) or len(data)
        cls.sendmsg = lambda self, buffers, ancdata=(), flags=0, address=None: reached.append(address) or 1
        try:
            dlt_sync.install_socket_guard("any")
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                self.assertEqual(sock.sendto(b"x", 0, ("169.254.169.254", 53)), 1)
                with self.assertRaises(PermissionError):
                    sock.sendto(b"x", 0, ("169.254.169.254", 80))
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect(("169.254.20.10", 53))
            self.assertEqual(reached, [("169.254.169.254", 53), ("169.254.20.10", 53)])
        finally:
            cls.connect, cls.connect_ex, cls.sendto, cls.sendmsg = saved

    def test_any_adds_the_floors_ipv4_ranges_and_names_to_no_proxy_without_replacing_what_is_set(self):
        with unittest.mock.patch.dict(os.environ, {"NO_PROXY": "corp.internal,10.0.0.0/8", "HTTP_PROXY": "http://10.0.0.5:3128"}, clear=False):
            os.environ.pop("no_proxy", None)
            with unittest.mock.patch.object(dlt_sync, "install_socket_guard"):
                dlt_sync.apply_network("any")
            self.assertEqual(os.environ["NO_PROXY"], "corp.internal,10.0.0.0/8,169.254.0.0/16,100.100.100.200,168.63.129.16,192.0.0.192,metadata.google.internal")
            self.assertEqual(os.environ["no_proxy"], os.environ["NO_PROXY"])  # requests reads the lowercase name first, so it must carry the operator list too
            self.assertEqual(os.environ["HTTP_PROXY"], "http://10.0.0.5:3128")  # the proxy stays for everything else

    def test_every_network_refuses_link_local_and_metadata_targets_naming_the_host(self):
        for network in ("public", "any"):
            for target in FLOOR_TARGETS:
                family = socket.AF_INET6 if ":" in target else socket.AF_INET
                with self.assertRaises(PermissionError, msg=f"{network} {target}") as raised:
                    dlt_sync.public_address(family, (target, 80), network)
                self.assertEqual(raised.exception.errno, errno.EACCES)
                self.assertIn(target, raised.exception.strerror)
        with self.assertRaises(PermissionError) as raised:
            dlt_sync.public_address(socket.AF_INET, ("169.254.169.254", 80), "any")
        self.assertEqual(raised.exception.strerror, "169.254.169.254 is a link-local or cloud metadata address, which the child never reaches")

    def test_the_metadata_host_name_is_refused_before_any_lookup_whatever_its_case_or_trailing_dot(self):
        for network in ("public", "any"):
            for name in ("metadata.google.internal", "Metadata.Google.Internal.", b"metadata.google.internal"):
                with unittest.mock.patch.object(socket, "getaddrinfo") as lookup:
                    with self.assertRaises(PermissionError, msg=f"{network} {name!r}"):
                        dlt_sync.public_address(socket.AF_INET, (name, 80), network)
                lookup.assert_not_called()

    def test_a_name_that_resolves_to_the_floor_is_refused_under_any_network(self):
        answers = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 80)), (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 80))]
        for network in ("public", "any"):
            with unittest.mock.patch.object(socket, "getaddrinfo", return_value=answers):
                with self.assertRaises(PermissionError, msg=network):
                    dlt_sync.public_address(socket.AF_INET, ("rebind.example", 80), network)

    def test_any_reaches_what_the_floor_does_not_hold_and_public_still_refuses_the_private_ones(self):
        for target in NOT_THE_FLOOR:
            family = socket.AF_INET6 if ":" in target else socket.AF_INET
            self.assertEqual(dlt_sync.public_address(family, (target, 80), "any"), (target, 80), target)
        for target in ("127.0.0.1", "10.0.0.1", "100.64.0.1", "::1", "fc00::1"):
            with self.assertRaises(PermissionError, msg=target):
                dlt_sync.public_address(socket.AF_INET6 if ":" in target else socket.AF_INET, (target, 80), "public")

    def test_any_leaves_a_local_socket_alone_where_public_refuses_it(self):
        self.assertEqual(dlt_sync.public_address(socket.AF_UNIX, "/run/docker.sock", "any"), "/run/docker.sock")
        with self.assertRaises(PermissionError):
            dlt_sync.public_address(socket.AF_UNIX, "/run/docker.sock", "public")

    def test_a_guard_under_any_refuses_the_connect_and_lets_a_loopback_one_through(self):
        cls = socket.socket
        saved = cls.connect, cls.connect_ex, cls.sendto, cls.sendmsg
        reached, refused = [], []
        cls.connect = lambda self, address: reached.append(address)
        cls.connect_ex = lambda self, address: reached.append(address) or 0
        cls.sendto = lambda self, data, *rest: reached.append(rest[-1]) or len(data)
        cls.sendmsg = lambda self, buffers, ancdata=(), flags=0, address=None: reached.append(address) or 1
        try:
            dlt_sync.install_socket_guard("any", refused.append)
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                with self.assertRaises(PermissionError):
                    sock.connect(("169.254.169.254", 80))
                self.assertEqual(sock.connect_ex(("100.100.100.200", 80)), errno.EACCES)
                sock.connect(("127.0.0.1", 9))
                self.assertEqual(sock.connect_ex(("10.0.0.1", 9)), 0)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                with self.assertRaises(PermissionError):
                    sock.sendto(b"x", ("169.254.169.254", 80))
                with self.assertRaises(PermissionError):
                    sock.sendmsg([b"x"], [], 0, ("169.254.169.254", 80))
                self.assertEqual(sock.sendto(b"x", 0, ("192.168.0.1", 53)), 1)
            with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as sock:
                with self.assertRaises(PermissionError):
                    sock.connect(("fd00:ec2::254", 80, 0, 0))
            self.assertEqual(reached, [("127.0.0.1", 9), ("10.0.0.1", 9), ("192.168.0.1", 53)])
            self.assertEqual([error.host for error in refused], ["169.254.169.254", "100.100.100.200", "169.254.169.254", "169.254.169.254", "fd00:ec2::254"])
        finally:
            cls.connect, cls.connect_ex, cls.sendto, cls.sendmsg = saved

    def test_the_refusal_under_public_says_what_to_run_and_the_floor_refusal_does_not(self):
        with self.assertRaises(PermissionError) as raised:
            dlt_sync.public_address(socket.AF_INET, ("127.0.0.1", 80), "public")
        self.assertEqual(
            raised.exception.strerror,
            "127.0.0.1 is not a public address; under `network: public` (a build runner, `role: build`) the child reaches only public addresses. "
            "A self-hosted Publisher runs the child with `network: any`",
        )
        self.assertFalse(raised.exception.floor)
        with self.assertRaises(PermissionError) as raised:
            dlt_sync.public_address(socket.AF_INET, ("169.254.169.254", 80), "public")
        self.assertTrue(raised.exception.floor)


class NativeSocketTests(unittest.TestCase):
    def test_the_guard_stops_data_steering_a_python_connection_and_not_the_sources_own_code(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        self.addCleanup(listener.close)
        code = (
            "import socket, _socket, sys, dlt_sync\n"
            "dlt_sync.install_socket_guard()\n"
            "address = ('127.0.0.1', int(sys.argv[1]))\n"
            "try:\n"
            "    socket.socket().connect(address)\n"
            "except PermissionError:\n"
            "    print('python socket refused')\n"
            "_socket.socket().connect(address)\n"  # what a native library or raw `_socket` code does: nothing sees it
            "print('raw socket connected')\n"
            "_socket.socket.connect(socket.socket(), address)\n"  # Python code calling the C method on a guarded socket
            "print('guarded socket connected through the C method')\n"
            "try:\n"
            "    _socket.socket.connect = lambda self, address: None\n"
            "except TypeError:\n"
            "    print('immutable type')\n"
            "socket.socket.connect = _socket.socket.connect\n"  # and Python code can take the guard off
            "socket.socket().connect(address)\n"
            "print('guard removed')\n"
        )
        result = subprocess.run([sys.executable, "-c", code, str(listener.getsockname()[1])], cwd=SCRIPTS, capture_output=True, text=True)
        self.assertEqual(
            result.stdout.split("\n")[:5],
            ["python socket refused", "raw socket connected", "guarded socket connected through the C method", "immutable type", "guard removed"],
            result.stderr,
        )


class ChildCodeSourceTests(unittest.TestCase):
    def test_a_memory_error_is_a_source_error_so_host_memory_pressure_never_parks_a_sync(self):
        outer = RuntimeError("dlt wrapped it")
        outer.__cause__ = MemoryError()
        self.assertEqual(dlt_sync.child_code(outer), "source-error")

    def test_an_exception_may_name_its_own_code_but_only_one_the_host_knows(self):
        class Mine(Exception):
            child_code = "stream-too-large"

        class Theirs(Exception):
            child_code = "ingest-sources-too-large"

        self.assertEqual(dlt_sync.child_code(Mine()), "stream-too-large")
        self.assertEqual(dlt_sync.child_code(Theirs()), "source-error")


class PathTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = os.path.realpath(self.tmp.name)
        self.sources = os.path.join(self.root, "sources")
        os.makedirs(self.sources)
        self.outside = os.path.join(self.root, "outside.py")
        open(self.outside, "w").close()
        open(os.path.join(self.sources, "shop.py"), "w").close()

    def test_a_source_resolves_to_its_file_inside_the_directory(self):
        path, attribute = dlt_sync.resolve_source("shop.py:shop", self.sources)
        self.assertEqual((path, attribute), (Path(self.sources) / "shop.py", "shop"))

    def test_a_source_outside_the_directory_is_refused_however_it_gets_out(self):
        os.symlink(self.outside, os.path.join(self.sources, "link.py"))
        os.symlink(self.root, os.path.join(self.sources, "up"))
        for source in ("../outside.py:x", self.outside + ":x", "link.py:x", "up/outside.py:x", "sub/../../outside.py:x"):
            with self.assertRaises(Refusal, msg=source):
                dlt_sync.resolve_source(source, self.sources)

    def test_a_builtin_is_the_skills_own_file(self):
        self.assertEqual(dlt_sync.resolve_builtin("builtin:url"), dlt_sync.BUILTIN_DIR / "url.py")
        self.assertEqual(dlt_sync.builtin_names(), sorted(path.stem for path in dlt_sync.BUILTIN_DIR.glob("*.py")))

    def test_a_builtin_never_looks_in_the_sources_directory(self):
        open(os.path.join(self.sources, "url.py"), "w").close()
        self.assertEqual(dlt_sync.resolve_builtin("builtin:url"), dlt_sync.BUILTIN_DIR / "url.py")

    def test_an_unknown_or_path_like_builtin_is_refused_before_anything_is_opened(self):
        for name in ("nope", "", "../x", "../sources/url", "url.py", "url/", "sub/url", "/etc/passwd", "URL", ".url", "vendor", "stripe_analytics"):
            with self.assertRaises(Refusal, msg=name) as raised:
                dlt_sync.resolve_builtin(f"builtin:{name}")
            self.assertEqual(raised.exception.code, "source-error")

    def test_a_source_without_a_name_is_refused(self):
        for source in ("shop.py", "shop.py:", ":shop"):
            with self.assertRaises(Refusal, msg=source):
                dlt_sync.resolve_source(source, self.sources)

    def test_inside_follows_links_and_is_not_fooled_by_a_shared_prefix(self):
        staging = os.path.join(self.root, "staging")
        sibling = os.path.join(self.root, "staging-other")
        os.makedirs(staging)
        os.makedirs(sibling)
        open(os.path.join(staging, "a.parquet"), "w").close()
        open(os.path.join(sibling, "b.parquet"), "w").close()
        os.symlink(os.path.join(sibling, "b.parquet"), os.path.join(staging, "link.parquet"))
        self.assertTrue(dlt_sync.inside(os.path.join(staging, "a.parquet"), staging))
        self.assertTrue(dlt_sync.inside(staging, staging))
        self.assertFalse(dlt_sync.inside(os.path.join(sibling, "b.parquet"), staging))
        self.assertFalse(dlt_sync.inside(os.path.join(staging, "link.parquet"), staging))
        self.assertFalse(dlt_sync.inside(os.path.join(staging, "..", "outside.py"), staging))


class BudgetTests(unittest.TestCase):
    def sink(self, tmp, limit):
        return dlt_sync.Sink(Path(tmp), "orders", budget=dlt_sync.Budget(limit, size_of=os.path.getsize))

    @staticmethod
    def writer(size):
        def rewrite(path, json_columns, target):
            Path(target).write_bytes(b"x" * size)
            return dlt_sync.Staged(Path(target), 1, {})

        return rewrite

    def test_it_stops_before_the_byte_that_passes_the_limit(self):
        budget = dlt_sync.Budget(100, size_of=os.path.getsize)
        budget.reserve(60)
        with self.assertRaises(dlt_sync.StagingFull) as full:
            budget.reserve(41)
        self.assertEqual(full.exception.code, "staging-full")
        budget.reserve(40)
        self.assertEqual(budget.used, 100)

    def test_a_settled_file_costs_its_real_size_and_a_refused_one_costs_nothing(self):
        budget = dlt_sync.Budget(100, size_of=os.path.getsize)
        budget.reserve(50)
        budget.settle(50, 30)
        self.assertEqual(budget.used, 30)
        budget.reserve(50)
        with self.assertRaises(dlt_sync.StagingFull):
            budget.settle(50, 80)
        self.assertEqual(budget.used, 30)
        budget.release(30)
        self.assertEqual(budget.used, 0)

    def test_a_file_that_would_pass_the_limit_is_not_written_at_all(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp, "in.parquet")
            source.write_bytes(b"y" * 60)
            sink = self.sink(tmp, 100)
            first = dlt_sync.stage_file(sink, str(source), set(), Path(tmp, "a.parquet"), self.writer(60))
            self.assertEqual(first.path.stat().st_size, 60)
            with self.assertRaises(dlt_sync.StagingFull):
                dlt_sync.stage_file(sink, str(source), set(), Path(tmp, "b.parquet"), self.writer(60))
            self.assertFalse(Path(tmp, "b.parquet").exists())
            self.assertEqual(sink.budget.used, 60)

    def test_a_file_that_grows_past_the_limit_when_rewritten_is_refused_and_released(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp, "in.parquet")
            source.write_bytes(b"y" * 10)
            sink = self.sink(tmp, 50)
            with self.assertRaises(dlt_sync.StagingFull):
                dlt_sync.stage_file(sink, str(source), set(), Path(tmp, "a.parquet"), self.writer(80))
            self.assertEqual(sink.budget.used, 0)

    def test_a_failed_rewrite_releases_its_reservation(self):
        def broken(path, json_columns, target):
            raise OSError("disk")

        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp, "in.parquet")
            source.write_bytes(b"y" * 10)
            sink = self.sink(tmp, 50)
            with self.assertRaises(OSError):
                dlt_sync.stage_file(sink, str(source), set(), Path(tmp, "a.parquet"), broken)
            self.assertEqual(sink.budget.used, 0)

    def test_without_a_budget_the_file_is_just_rewritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            staged = dlt_sync.stage_file(dlt_sync.Sink(Path(tmp), "o"), "ignored", set(), Path(tmp, "a.parquet"), self.writer(5))
            self.assertEqual(staged.path.stat().st_size, 5)


class ScratchBudgetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.scratch = Path(self.tmp.name, "dlt")
        (self.scratch / "pipelines" / "deep").mkdir(parents=True)

    def fill(self, name, size):
        path = self.scratch / "pipelines" / "deep" / name
        path.write_bytes(os.urandom(size))  # random: a sparse or compressing filesystem still allocates it
        return path

    def test_what_dlt_keeps_in_scratch_counts_against_the_limit_with_the_staged_files(self):
        budget = dlt_sync.Budget(300_000, scratch=self.scratch)
        budget.check()
        self.fill("batch.jsonl", 400_000)
        with self.assertRaises(dlt_sync.StagingFull):
            budget.check()
        with self.assertRaises(dlt_sync.StagingFull):
            budget.reserve(1)

    def test_staged_bytes_and_scratch_add_up(self):
        self.fill("batch.jsonl", 100_000)
        budget = dlt_sync.Budget(250_000, scratch=self.scratch)
        budget.reserve(50_000)
        budget.check()
        with self.assertRaises(dlt_sync.StagingFull):
            budget.reserve(200_000)

    def test_a_link_in_scratch_is_not_followed_and_a_missing_tree_is_empty(self):
        outside = Path(self.tmp.name, "big")
        outside.write_bytes(os.urandom(500_000))
        (self.scratch / "link").symlink_to(outside)
        (self.scratch / "dirlink").symlink_to(self.tmp.name)
        self.assertLess(dlt_sync.tree_on_disk(self.scratch), 10_000)
        self.assertEqual(dlt_sync.tree_on_disk(Path(self.tmp.name, "absent")), 0)

    def test_the_size_is_bytes_on_disk_in_blocks_of_512(self):
        path = self.fill("a", 1000)
        self.assertEqual(dlt_sync.on_disk(path), os.lstat(path).st_blocks * 512)
        self.assertEqual(dlt_sync.tree_on_disk(self.scratch), dlt_sync.on_disk(path))


class MakePullTests(unittest.TestCase):
    def test_a_ranges_pipeline_directory_is_gone_once_its_pull_returns_or_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp, "dlt")
            scratch.mkdir()
            run = dlt_sync.parse_run_input(run_input(tmp), SECRET_ENV)
            found = dlt_sync.Pullable(None, Spec("orders", "replace", ("id",), None), dlt_sync.Facts({}, None, None))
            pull = dlt_sync.make_pull(run, scratch, dlt_sync.Budget(10**9))
            for outcome in ("returns", "fails"):
                def extract(resource, stream, out_dir, workdir, budget, prefix, declared, partial, hold, secrets, builtin):
                    (workdir / "pipelines").mkdir(parents=True)
                    (workdir / "pipelines" / "load.jsonl").write_bytes(b"rows")
                    if outcome == "fails":
                        raise RuntimeError("boom")
                    return [], set()

                with unittest.mock.patch.object(dlt_sync, "extract_stream", extract):
                    if outcome == "fails":
                        with self.assertRaises(RuntimeError):
                            pull(found, None, "orders.r0")
                    else:
                        pull(found, None, "orders.r0")
                self.assertEqual(os.listdir(scratch), [], outcome)


class ConvertValueTests(unittest.TestCase):
    convert = staticmethod(dlt_sync.convert_value)

    def refused(self, value, kind):
        with self.assertRaises(Refusal, msg=f"{value!r} as {kind}") as raised:
            self.convert(value, kind)
        self.assertEqual(raised.exception.code, "type-mismatch")

    @unittest.skipUnless(importlib.util.find_spec("pandas"), "needs pandas")
    def test_a_nat_is_a_type_mismatch_whatever_time_type_it_is_declared(self):
        import pandas

        for kind in ("date", "timestamp", "timestamptz"):
            self.refused(pandas.NaT, kind)

    def test_a_null_is_a_null_whatever_the_type(self):
        for kind in ("number", "string", "boolean", "date", "timestamp", "timestamptz"):
            self.assertIsNone(self.convert(None, kind))

    def test_number_takes_exact_integers_floats_decimals_and_numeric_strings(self):
        for value, expected in ((5, 5.0), (-2**53, -2.0**53), (1.5, 1.5), (Decimal("1.50"), 1.5), ("12", 12.0), (" 12 ", 12.0), ("1e3", 1000.0), ("0x10", 16.0)):
            result = self.convert(value, "number")
            self.assertEqual((result, type(result)), (expected, float), value)

    def test_number_refuses_what_a_double_cannot_hold_exactly_or_is_not_a_number(self):
        for value in (2**53 + 1, True, "ten", "", Decimal("NaN"), datetime(2000, 1, 1), date(2000, 1, 1), {"a": 1}, [1], b"1"):
            self.refused(value, "number")

    def test_number_refuses_text_and_decimals_that_a_double_would_round_or_overflow(self):
        # An id sent as a string must not be rounded into its neighbour: two keys would collide in the merge.
        for value in (
            "9007199254740993", " 0x20000000000001 ", "-9007199254740993", Decimal("9007199254740993"), Decimal("1E+400"), Decimal("1E+16"),
            "1e400", "nan", "inf", "-inf", Decimal("NaN"), Decimal("Infinity"), "0.1000000000000000055511151231257827", "9007199254740993.0",
        ):
            self.refused(value, "number")

    def test_number_refuses_text_that_only_python_reads_as_a_number(self):
        # `0x` takes hex digits and nothing else, and decimal text is ASCII digits: not a sign after the prefix, an underscore, or another script's digits.
        for value in ("0x-1f", "0x+10", "0x1_0", "0x 10", "0x", "0X10", "1_000", "1_0.5", "١٢", "１２.5", "0b11", "0o17", "1,5", ".", "e5"):
            self.refused(value, "number")

    def test_number_still_takes_exact_text_and_decimals(self):
        for value, expected in (
            ("12", 12.0), ("-12", -12.0), (" 12 ", 12.0), ("0.1", 0.1), ("1e3", 1000.0), ("9007199254740992", 9007199254740992.0),
            (" 0x10 ", 16.0), ("12.50", 12.5), (Decimal("0.1"), 0.1), (Decimal("1E+2"), 100.0), (Decimal("9007199254740992"), 9007199254740992.0),
        ):
            self.assertEqual(self.convert(value, "number"), expected, value)

    def test_boolean_takes_a_boolean_only(self):
        self.assertIs(self.convert(True, "boolean"), True)
        for value in (5, 0, 1.5, "true", "yes", Decimal(1)):
            self.refused(value, "boolean")

    def test_string_takes_text_and_the_text_of_scalars_and_nested_values(self):
        for value, expected in (("a", "a"), (5, "5"), (1.5, "1.5"), (True, "true"), (Decimal("1.50"), "1.50"), (Decimal("1E-7"), "0.0000001"), ({"d": Decimal("1E+2")}, '{"d":"100"}'), (date(2000, 1, 1), "2000-01-01"), (datetime(2000, 1, 1, 5), "2000-01-01T05:00:00"), (b"x", "eA=="), ({"a": [1, 2]}, '{"a":[1,2]}'), ([1, "b"], '[1,"b"]')):
            self.assertEqual(self.convert(value, "string"), expected, value)

    def test_date_takes_a_date_or_a_timestamp_at_midnight_utc_only(self):
        est = timezone(timedelta(hours=-5))
        self.assertEqual(self.convert(date(2000, 1, 2), "date"), date(2000, 1, 2))
        self.assertEqual(self.convert(datetime(2000, 1, 2), "date"), date(2000, 1, 2))
        self.assertEqual(self.convert(datetime(2000, 1, 2, tzinfo=UTC), "date"), date(2000, 1, 2))
        self.assertEqual(self.convert(datetime(2000, 1, 1, 19, tzinfo=est), "date"), date(2000, 1, 2))  # midnight UTC on the 2nd
        for value in (datetime(2000, 1, 2, 5), datetime(2000, 1, 2, 23, tzinfo=est), "2000-01-02", 5, 1.5, True):
            self.refused(value, "date")

    def test_timestamp_is_naive_utc_and_timestamptz_is_aware_utc(self):
        est = timezone(timedelta(hours=-5))
        naive, aware = datetime(2000, 1, 2, 5), datetime(2000, 1, 2, 5, tzinfo=UTC)
        self.assertEqual(self.convert(naive, "timestamp"), naive)
        self.assertEqual(self.convert(aware, "timestamp"), naive)
        self.assertEqual(self.convert(datetime(2000, 1, 2, 5, tzinfo=est), "timestamp"), datetime(2000, 1, 2, 10))
        self.assertEqual(self.convert(naive, "timestamptz"), aware)
        self.assertEqual(self.convert(datetime(2000, 1, 2, 5, tzinfo=est), "timestamptz"), datetime(2000, 1, 2, 10, tzinfo=UTC))
        for kind in ("timestamp", "timestamptz"):
            for value in (date(2000, 1, 2), "2000-01-02T05:00:00", 5, 1.5):
                self.refused(value, kind)

    def test_a_built_ins_text_is_read_as_iso_8601_under_a_date_or_time_type(self):
        for kind, sent, found in (
            ("timestamptz", "2000-01-02T03:04:05Z", datetime(2000, 1, 2, 3, 4, 5, tzinfo=UTC)),
            ("timestamptz", "2000-01-02T03:04:05.123456000-02:00", datetime(2000, 1, 2, 5, 4, 5, 123456, tzinfo=UTC)),
            ("timestamptz", "2000-01-02 03:04+0000", datetime(2000, 1, 2, 3, 4, tzinfo=UTC)),
            ("timestamp", "2000-01-02T03:04:05.5", datetime(2000, 1, 2, 3, 4, 5, 500000)),
            ("date", "2000-01-02", date(2000, 1, 2)),
            ("date", "2000-01-02T00:00:00", date(2000, 1, 2)),
            ("date", "2000-01-02T00:00:00Z", date(2000, 1, 2)),
            ("string", "2000-01-02", "2000-01-02"),
        ):
            self.assertEqual(self.convert(sent, kind, True), found, f"{sent} as {kind}")
        for kind, sent in (("timestamptz", "2000-01-02T03:04:05.1234567Z"), ("timestamptz", "2000-01-02"), ("timestamptz", "2000-13-02T00:00:00Z"), ("date", "20000102"), ("date", "2000-01-02T00:00:00+02:00")):
            with self.assertRaises(Refusal, msg=sent) as raised:
                self.convert(sent, kind, True)
            self.assertEqual(raised.exception.code, "type-mismatch")

    def test_a_built_ins_time_has_an_offset_exactly_where_its_type_says(self):
        naive, aware = datetime(2000, 1, 2, 5), datetime(2000, 1, 2, 5, tzinfo=UTC)
        self.assertEqual(self.convert(naive, "timestamp", True), naive)
        self.assertEqual(self.convert(aware, "timestamptz", True), aware)
        for value, kind, declare in ((naive, "timestamptz", "timestamp"), ("2000-01-02T05:00:00", "timestamptz", "timestamp"), (aware, "timestamp", "timestamptz"), ("2000-01-02T05:00:00Z", "timestamp", "timestamptz")):
            with self.assertRaisesRegex(Refusal, f"at .*declare it `{declare}`") as raised:
                self.convert(value, kind, True, "at")
            self.assertEqual(raised.exception.code, "type-mismatch")

    def test_a_nested_value_fits_only_a_string_column(self):
        for kind in ("number", "boolean", "date", "timestamp", "timestamptz"):
            self.refused({"a": 1}, kind)
            self.refused([1], kind)


class ChildCodeTests(unittest.TestCase):
    @staticmethod
    def wrapped(inner):
        try:
            try:
                raise inner
            except Exception as error:
                raise RuntimeError("dlt wrapper") from error
        except RuntimeError as outer:
            return outer

    def test_an_http_401_anywhere_in_the_cause_chain_is_a_rejected_credential(self):
        inner = Exception("boom")
        inner.response = types.SimpleNamespace(status_code=401)
        self.assertEqual(dlt_sync.child_code(self.wrapped(inner)), "credential-rejected")

    def test_an_http_answer_has_one_classifier(self):
        for status, headers, code in (
            (401, {}, "credential-rejected"),
            (403, {}, "source-inaccessible"),
            (404, {}, "source-inaccessible"),
            (403, {"Retry-After": "60"}, "source-error"),
            (403, {"retry-after": "0"}, "source-error"),
            (403, {"X-RateLimit-Remaining": "0"}, "source-error"),
            (403, {"X-RateLimit-Remaining": "5"}, "source-inaccessible"),
            (403, {"X-RateLimit-Limit": "0"}, "source-inaccessible"),
            (403, {"X-RateLimit-Requests-Remaining": "0"}, "source-inaccessible"),
            (404, {"Retry-After": "60"}, "source-inaccessible"),
            (400, {}, "source-error"),
            (408, {}, "source-error"),
            (425, {}, "source-error"),
            (429, {}, "source-error"),
            (500, {}, "source-error"),
            (302, {}, "source-error"),
        ):
            with self.subTest(status=status, headers=headers):
                self.assertEqual(dlt_sync.support.http_code(status, headers), code)
                inner = Exception("boom")
                inner.response = types.SimpleNamespace(status_code=status, headers=headers)
                self.assertEqual(dlt_sync.child_code(self.wrapped(inner)), code)

    def test_the_outermost_http_status_decides_and_beats_a_types_name(self):
        def failure(status=None, headers=(), name="Exception", cause=None):
            error = type(name, (Exception,), {})("boom")
            if status:
                error.response = types.SimpleNamespace(status_code=status, headers=dict(headers))
            error.__cause__ = cause
            return error

        def during(raised, handled):
            raised.__context__ = handled
            return raised

        limited = {"Retry-After": "60"}
        for label, chain, code in (
            ("429 over 404", failure(429, cause=failure(404)), "source-error"),
            ("limited 403 over 404", failure(403, limited, cause=failure(404)), "source-error"),
            ("503 over 401", failure(503, cause=failure(401)), "source-error"),
            ("limited 403 over 401", failure(403, limited, cause=failure(401)), "source-error"),
            ("an UnauthorizedError holding a limited 403", failure(403, limited, name="UnauthorizedError"), "source-error"),
            ("an UnauthorizedError over a limited 403", failure(name="UnauthorizedError", cause=failure(403, limited)), "source-error"),
            ("404 over 429", failure(404, cause=failure(429)), "source-inaccessible"),
            ("a wrapper over 404", failure(cause=failure(404)), "source-inaccessible"),
            ("an azure ClientAuthenticationError holding a 403", failure(403, name="ClientAuthenticationError"), "credential-rejected"),
            ("an AuthenticationError over a 404", failure(name="AuthenticationError", cause=failure(404)), "credential-rejected"),
            ("an AuthenticationError holding a 400", failure(400, name="AuthenticationError"), "credential-rejected"),
            ("an AuthenticationError under a 404", failure(404, cause=failure(name="AuthenticationError")), "source-inaccessible"),
            ("a 400 raised while handling a 401", during(failure(400), failure(401)), "credential-rejected"),
            ("a 422 over a 404", failure(422, cause=failure(404)), "source-inaccessible"),
            ("a 200 over a 429", failure(200, cause=failure(429)), "source-error"),
            ("a 400 alone", failure(400), "source-error"),
        ):
            with self.subTest(label):
                self.assertEqual(dlt_sync.child_code(chain), code)

    def test_a_type_named_for_a_refusal_of_access_is_not_a_rejected_credential(self):
        self.assertEqual(dlt_sync.child_code(type("ForbiddenError", (Exception,), {})("x")), "source-error")

    def test_a_type_named_for_an_authentication_failure_is_a_rejected_credential(self):
        for name in ("Unauthorized", "AuthenticationError", "InvalidCredentials"):
            self.assertEqual(dlt_sync.child_code(type(name, (Exception,), {})("x")), "credential-rejected", name)

    def test_a_value_that_breaks_a_declared_type_is_a_type_mismatch_wherever_it_sits_in_the_chain(self):
        failure = self.wrapped(type("DataValidationError", (Exception,), {})("column qty"))
        outer = type("PipelineStepFailed", (Exception,), {})("step")
        outer.__cause__ = failure
        self.assertEqual(dlt_sync.child_code(outer), "type-mismatch")

    def test_a_variant_column_is_a_type_mismatch(self):
        with self.assertRaises(Refusal) as refused:
            dlt_sync.check_columns({"qty__v_text": "string"}, (), Spec("orders", "merge", ("id",), None))
        self.assertEqual(refused.exception.code, "type-mismatch")

    def test_anything_else_is_a_source_error_and_a_refusal_keeps_its_own_code(self):
        other = Exception("x")
        other.response = types.SimpleNamespace(status_code=500)
        self.assertEqual(dlt_sync.child_code(other), "source-error")
        self.assertEqual(dlt_sync.child_code(ValueError("401 Unauthorized in the text only")), "source-error")
        self.assertEqual(dlt_sync.child_code(Refusal("x", None, "type-mismatch")), "type-mismatch")
        self.assertEqual(dlt_sync.child_code(dlt_sync.StagingFull()), "staging-full")

    def test_a_cause_cycle_ends(self):
        one, two = Exception("1"), Exception("2")
        one.__cause__, two.__cause__ = two, one
        self.assertEqual(dlt_sync.child_code(one), "source-error")


class ScrubTests(unittest.TestCase):
    def test_scrub_removes_every_secret_longest_first(self):
        # secret_leaves pops the last first, so the shorter secret comes out first and only the sort puts the longer one ahead.
        self.assertEqual(dlt_sync.scrub("a SEKRET-LONG b SEKRET c", ["SEKRET-LONG", "SEKRET", ""]), "a *** b *** c")

    def test_a_secret_of_several_lines_is_removed_from_a_message_cut_to_one_of_them(self):
        secret = "-----BEGIN KEY-----\n  MIIEvQIBADANBgkq  \nhkiG9w0BAQEFAASC\n"
        for cut in secret.strip().splitlines():
            self.assertEqual(dlt_sync.scrub(f"refused {cut.strip()}", [secret]), "refused ***")

    def test_a_secret_is_masked_percent_encoded_in_base64_and_as_repr_writes_it(self):
        secret = "k3y 0123/+&='abc\""
        written = (quote(secret), quote(secret, safe=""), quote_plus(secret), "k3y%200123%2f%2b%26%3d%27abc%22", quote(quote(secret, safe=""), safe=""), base64.b64encode(secret.encode()).decode(), repr(secret), str(KeyError(secret)), repr("it's " + secret))
        for text in written:
            self.assertRegex(dlt_sync.scrub(text, [secret]), r"^['\"]?(it\\'s )?\*\*\*.{0,4}$", text)

    def test_a_secret_is_masked_as_json_text_inside_json_text_writes_it(self):
        for secret in ('tok"en-0123456789', "tok\\en-0123456789", "tok\u00e9n-0123456789"):
            for ascii_only in (True, False):
                text = json.dumps({"sent": json.dumps({"k": secret}, ensure_ascii=ascii_only)}, ensure_ascii=False)
                with self.subTest(text):
                    self.assertEqual(dlt_sync.scrub(text, [secret]).count("***"), 1, text)

    def test_a_short_secrets_encodings_do_not_blank_ordinary_text(self):
        secret = "a b/c"
        text = f"{quote(secret, safe='')} {quote_plus(secret)} {base64.b64encode(secret.encode()).decode()}"
        self.assertEqual(dlt_sync.scrub(f"{text} {secret}", [secret]), f"{text} ***")

    def test_a_form_the_child_already_encoded_is_masked_as_it_is(self):
        form = quote("k3y 0123/+&=abc", safe="")
        self.assertEqual(dlt_sync.scrub(f"{form} {quote(form)}", [], [form]), f"*** {quote(form)}")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            dlt_sync.say(f"{form} {quote(form)}", types.SimpleNamespace(secrets={}, forms={form}))
        self.assertEqual(err.getvalue(), f"*** {quote(form)}\n")

    def test_a_control_character_is_escaped_in_what_is_printed_after_the_secrets_are_masked(self):
        secret = "SEKRET\x1b-0123456789"
        self.assertEqual(dlt_sync.printable(f"a\x1b[2J\r\x07\x9b\x7f {secret}\n\tb", [secret]), "a\\x1b[2J\\x0d\\x07\\x9b\\x7f ***\n\tb")


class PrintedLineTests(unittest.TestCase):
    """Each place a line of free text is printed masks the secrets first and cuts it after, so a cut never leaves part of one."""

    SECRET = "".join(f"{i:04x}" for i in range(100, 200))  # 400 characters that hold no other 8 of themselves

    def printed(self, call):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), unittest.mock.patch.dict(dlt_sync.RUN_SECRETS, {"token": self.SECRET}, clear=True):
            call()
        return err.getvalue()

    def assert_masked(self, text):
        self.assertIn("***", text)
        self.assertEqual([i for i in range(len(self.SECRET) - 7) if self.SECRET[i : i + 8] in text][:1], [], text)

    def test_a_secret_across_the_cut_is_masked_and_a_long_line_is_cut(self):
        run = types.SimpleNamespace(secrets={}, forms={self.SECRET})
        long = "x" * (dlt_sync.MAX_PRINTED - 100) + self.SECRET + "y" * dlt_sync.MAX_PRINTED
        for call in (lambda: dlt_sync.say(long, run), lambda: dlt_sync.say("short", run, long), lambda: dlt_sync.fail(long, None), lambda: dlt_sync.fail("short", long)):
            text = self.printed(call)
            self.assert_masked(text)
            self.assertLessEqual(len(text), dlt_sync.MAX_PRINTED + 40, text)
            self.assertIn("...", text)

    def test_a_long_message_keeps_its_fix(self):
        run = types.SimpleNamespace(secrets={}, forms=set())
        self.assertIn("(fix: narrow it)", self.printed(lambda: dlt_sync.say("x" * 3 * dlt_sync.MAX_PRINTED, run, "narrow it")))

    def test_publishers_refusal_is_cut_only_where_it_is_printed(self):
        detail = {"note": "n" * 200, "value": self.SECRET}
        error = dlt_sync.ApiError(422, "LOAD_REFUSED", "no", detail)
        self.assert_masked(self.printed(lambda: dlt_sync.fail(str(error), None)))

    def test_a_secret_that_json_escapes_is_masked_in_a_row_or_a_detail_printed_as_json(self):
        secret = 'pa"ss\\word-\u00e9-0123456789'
        for text in (json.dumps({"n": secret}), json.dumps({"n": secret}, ensure_ascii=False), str(dlt_sync.ApiError(422, "LOAD_REFUSED", "no", {"value": secret}))):
            masked = dlt_sync.scrub(text, [secret])
            self.assertIn('"***"', masked, text)
            self.assertNotIn("0123456789", masked)

    def test_an_unexpected_failure_is_masked_before_it_is_cut(self):
        def broken(_args):
            raise RuntimeError("x" * 300 + self.SECRET)

        with unittest.mock.patch.object(dlt_sync, "check_command", broken):
            self.assert_masked(self.printed(lambda: self.assertEqual(dlt_sync.main(["check", "s.py:s"]), 1)))

    def test_a_number_that_is_refused_is_named_whole_and_without_reprs_escapes(self):
        value = 'say "no" \\ to ' + self.SECRET
        with self.assertRaises(Refusal) as raised:
            dlt_sync.support.number_of_text(value)
        self.assertIn(value, str(raised.exception))

    def test_a_number_too_long_to_print_whole_is_named_by_its_length_and_never_in_part(self):
        most = dlt_sync.MAX_PRINTED
        for length, named in ((most, "'" + "x" * most + "'"), (most + 1, f"a text of {most + 1} characters")):
            with self.assertRaises(Refusal) as raised:
                dlt_sync.support.number_of_text("x" * length)
            self.assertEqual(str(raised.exception), f"{named} is not a number a double holds exactly")


class ManifestCheckTests(unittest.TestCase):
    MANIFEST = {
        "settings": {
            "owner": {"type": "string", "required": True, "pattern": "^[a-z]+$"},
            "format": {"type": "string", "required": False, "enum": ["csv", "json"], "maxLength": 4},
            "options": {"type": "object", "required": False, "properties": {"header": {"type": "boolean"}, "skip": {"type": "integer", "minimum": 0}}, "additionalProperties": False},
        },
        "secrets": {"key": {"required": True}, "token": {"required": False}},
        "atLeastOne": [["settings.format", "secrets.token"]],
    }
    GOOD = ({"owner": "octo", "format": "csv"}, {"key": "SEKRET-KEY"})

    def refused(self, settings=None, secrets=None):
        with self.assertRaises(Refusal) as refused:
            dlt_sync.check_manifest(self.MANIFEST, self.GOOD[0] if settings is None else settings, self.GOOD[1] if secrets is None else secrets)
        return refused.exception

    def test_a_run_that_meets_the_manifest_passes(self):
        dlt_sync.check_manifest(self.MANIFEST, *self.GOOD)
        dlt_sync.check_manifest(self.MANIFEST, {"owner": "octo", "format": None, "options": {"header": True, "skip": None}}, {"key": "k", "token": "t"})

    def test_a_missing_required_secret_is_credential_rejected_and_names_the_key(self):
        error = self.refused(secrets={})
        self.assertEqual(error.code, "credential-rejected")
        self.assertIn("secrets.key", str(error))

    def test_a_missing_or_malformed_setting_is_a_source_error_and_names_the_key_never_the_value(self):
        for settings, key in (
            ({"format": "csv"}, "owner"),
            ({"owner": None, "format": "csv"}, "owner"),
            ({"owner": 7, "format": "csv"}, "owner"),
            ({"owner": "Octo LEAKY"}, "owner"),
            ({"owner": "octo\n", "format": "csv"}, "owner"),
            ({"owner": "octo", "format": "xml LEAKY"}, "format"),
            ({"owner": "octo", "format": "csvcsv"}, "format"),
            ({"owner": "octo", "format": "csv", "options": ["LEAKY"]}, "options"),
            ({"owner": "octo", "format": "csv", "options": {"header": "LEAKY"}}, "options.header"),
            ({"owner": "octo", "format": "csv", "options": {"skip": True}}, "options.skip"),
            ({"owner": "octo", "format": "csv", "options": {"skip": "1"}}, "options.skip"),
            ({"owner": "octo", "format": "csv", "options": {"skip": -1}}, "options.skip"),
            ({"owner": "octo", "format": "csv", "options": {"LEAKY": 1}}, "options"),
            ({"owner": "octo"}, "secrets.token"),
        ):
            with self.subTest(settings=settings):
                error = self.refused(settings=settings)
                self.assertEqual(error.code, "source-error")
                self.assertIn(key, str(error))
                self.assertNotIn("LEAKY", str(error) + (error.fix or ""))

    def test_the_settings_the_source_gets_are_the_ones_that_are_set(self):
        given = {"owner": "octo", "format": "csv", "options": None}
        self.assertEqual(dlt_sync.check_manifest(self.MANIFEST, given, {"key": "k"}), {"owner": "octo", "format": "csv"})

    def test_a_key_is_matched_as_it_is_written(self):
        self.assertEqual(str(self.refused(settings={"OWNER": "Octo LEAKY", "format": "csv"})), "settings.OWNER is not a setting the source declares")
        self.assertEqual(str(self.refused(secrets={"KEY": "k"})), "secrets.KEY is not a secret the source declares")

    def test_a_key_the_manifest_does_not_declare_is_refused_on_the_side_it_was_sent_on(self):
        for settings, secrets, text in (
            ({"owner": "octo", "format": "csv", "extra": "LEAKY"}, {}, "settings.extra is not a setting the source declares"),
            ({}, {"key": "k", "EXTRA": "LEAKY"}, "secrets.EXTRA is not a secret the source declares"),
            ({"key": "LEAKY"}, {}, "settings.key is not a setting the source declares"),
            ({}, {"owner": "LEAKY"}, "secrets.owner is not a secret the source declares"),
        ):
            with self.subTest(settings=settings, secrets=secrets):
                error = self.refused(settings={"owner": "octo", "format": "csv", **settings}, secrets={"key": "k", **secrets})
                self.assertEqual((error.code, str(error)), ("source-error", text))
                self.assertNotIn("LEAKY", str(error) + str(error.fix))

    def test_a_name_declared_on_both_sides_is_refused_when_sent_on_both_and_runs_on_either_alone(self):
        manifest = {"settings": {"url": {"type": "string", "required": False}}, "secrets": {"url": {"required": False}}, "atLeastOne": [["settings.url", "secrets.url"]]}
        for settings, secrets in (({"url": "a"}, {}), ({}, {"url": "b"})):
            dlt_sync.check_manifest(manifest, settings, secrets)
        with self.assertRaises(Refusal) as refused:
            dlt_sync.check_manifest(manifest, {"url": "LEAKYA"}, {"url": "LEAKYB"})
        self.assertEqual(refused.exception.code, "source-error")
        self.assertIn("url is given as both a setting and a secret", str(refused.exception))
        self.assertNotIn("LEAKY", str(refused.exception) + str(refused.exception.fix))

    def test_a_missing_secret_is_named_before_a_malformed_setting(self):
        self.assertEqual(self.refused(settings={"owner": "Octo"}, secrets={}).code, "credential-rejected")

    def test_a_blank_string_is_unset_as_a_null_is_whatever_the_type_wanted(self):
        dlt_sync.check_manifest(self.MANIFEST, {"owner": "octo", "format": ""}, {"key": "SEKRET-KEY", "token": "t"})
        dlt_sync.check_manifest(self.MANIFEST, {"owner": "octo", "format": "", "options": None}, {"key": "SEKRET-KEY", "token": "t"})
        dlt_sync.check_manifest(self.MANIFEST, {"owner": "octo", "format": "csv", "options": ""}, {"key": "SEKRET-KEY"})
        self.assertEqual(str(self.refused(settings={"owner": ""})), "settings.owner is missing")
        self.assertEqual(str(self.refused(settings={"owner": "octo", "format": ""})), "one of settings.format, secrets.token is needed")
        self.assertEqual(str(self.refused(secrets={"key": "", "token": "t"})), "secrets.key is missing")

    def test_a_group_member_that_is_zero_or_false_counts_as_given(self):
        manifest = {"settings": {"flag": {"type": "boolean", "required": False}, "count": {"type": "integer", "required": False}}, "atLeastOne": [["settings.flag", "settings.count"]]}
        for settings in ({"flag": False}, {"count": 0}):
            dlt_sync.check_manifest(manifest, settings, {})
        with self.assertRaises(Refusal):
            dlt_sync.check_manifest(manifest, {}, {})

    def test_a_blank_url_beside_a_secret_url_does_not_name_the_same_key(self):
        manifest = {"settings": {"url": {"type": "string", "required": False}}, "secrets": {"url": {"required": False}}, "atLeastOne": [["settings.url", "secrets.url"]]}
        dlt_sync.check_manifest(manifest, {"url": ""}, {"url": "b"})


class RuleBreachTests(unittest.TestCase):
    def breach(self, rule, value):
        return dlt_sync.support.rule_breach(rule, value, "settings.x")

    def test_an_array_is_a_list_of_strings(self):
        rule = {"type": "array"}
        for good in ([], ["a", "b"]):
            self.assertIsNone(self.breach(rule, good), good)
        self.assertEqual(self.breach(rule, "LEAKY"), "settings.x must be of type array")
        for bad in (["a", 1], [["a"]], [None]):
            self.assertEqual(self.breach(rule, bad), "settings.x must be a list of strings", bad)

    def test_an_additional_properties_type_is_held_to_every_key_the_rule_does_not_name(self):
        rule = {"type": "object", "properties": {"n": {"type": "integer"}}, "additionalProperties": {"type": "string", "maxLength": 3}}
        self.assertIsNone(self.breach(rule, {"n": 1, "a": "ok", "b": None}))
        for bad, text in (({"LEAKY": 7}, "settings.x.LEAKY must be of type string"), ({"LEAKY": "long LEAKY"}, "settings.x.LEAKY is over 3 characters"), ({"n": "1"}, "settings.x.n must be of type integer")):
            self.assertEqual(self.breach(rule, bad), text, bad)

    def test_a_value_key_is_a_member_the_object_must_hold(self):
        rule = {"type": "object", "valueKey": "type", "properties": {"type": {"type": "string", "enum": ["cursor"]}, "path": {"type": "string"}}}
        self.assertIsNone(self.breach(rule, {"type": "cursor", "path": "a"}))
        for bad in ({}, {"path": "a"}, {"type": None}, {"type": ""}):
            self.assertEqual(self.breach(rule, bad), "settings.x.type is missing", bad)
        self.assertEqual(self.breach(rule, {"type": "LEAKY"}), "settings.x.type is not one of its allowed values")


    def test_a_key_that_property_names_refuses_is_named_by_its_object_only(self):
        rule = {"type": "object", "propertyNames": {"pattern": "[a-z]+"}}
        self.assertIsNone(self.breach(rule, {"a": 1, "b": 2}))
        self.assertEqual(self.breach(rule, {"a": 1, "LEAKY": 2}), "settings.x holds a key that is not allowed")


class ChangedDefaultsTests(unittest.TestCase):
    @staticmethod
    def manifest(header=True, skip=0, limit=None, extra=None):
        options = {"type": "object", "properties": {"header": {"type": "boolean", "default": header}, "skip": {"type": "integer", "default": skip}}}
        settings = {"options": options, "limit": {"type": "integer"} if limit is None else {"type": "integer", "default": limit}, **(extra or {})}
        return {"schema": 1, "builtins": [{"name": "url", "settings": settings}]}

    def test_the_same_defaults_are_no_change(self):
        self.assertEqual(dlt_sync.support.changed_defaults(self.manifest(), self.manifest()), [])

    def test_a_setting_that_had_no_default_and_gains_one_is_named(self):
        self.assertEqual(dlt_sync.support.changed_defaults(self.manifest(), self.manifest(limit=10)), ["url.limit"])
        conditional = self.manifest(extra={"limit": {"type": "integer", "defaults": [{"value": 10, "when": {"type": ["offset"]}}]}})
        self.assertEqual(dlt_sync.support.changed_defaults(self.manifest(), conditional), ["url.limit"])

    def test_a_default_that_moves_into_defaults_is_reported_as_a_condition_can_be_unset(self):
        moved = self.manifest(extra={"limit": {"type": "integer", "defaults": [{"value": 10, "when": {"type": ["t0", "t1"]}}]}})
        self.assertEqual(dlt_sync.support.changed_defaults(self.manifest(limit=10), moved), ["url.limit"])

    def test_a_default_that_changes_or_goes_is_named_by_its_path(self):
        older = self.manifest()
        self.assertEqual(dlt_sync.support.changed_defaults(older, self.manifest(header=False)), ["url.options.header"])
        self.assertEqual(dlt_sync.support.changed_defaults(older, self.manifest(header=False, skip=1)), ["url.options.header", "url.options.skip"])
        self.assertEqual(dlt_sync.support.changed_defaults(self.manifest(limit=10), older), ["url.limit"])
        self.assertEqual(dlt_sync.support.changed_defaults(older, self.manifest(skip=False)), ["url.options.skip"])  # False == 0, and is not the same default

    def test_a_conditional_default_that_changes_or_goes_is_named_and_one_that_reaches_a_new_value_is_not(self):
        def manifest(*cases):
            return {"schema": 1, "builtins": [{"name": "api", "settings": {"p": {"type": "string", "defaults": list(cases)}}}]}

        def case(value, *types, **when):
            return {"value": value, "when": {"type": list(types), **when}}

        changed = lambda older, newer: dlt_sync.support.changed_defaults(older, newer)
        older = manifest(case("c", "cursor", "header", body=None))
        self.assertEqual(changed(older, older), [])
        self.assertEqual(changed(older, manifest(case("c", "header", "cursor", "new", body=None))), [])
        self.assertEqual(changed(older, manifest(case("c", "cursor", body=None), case("c", "header", body=None))), [])
        for newer in (
            manifest(case("d", "cursor", "header", body=None)),
            manifest(case("c", "cursor", body=None)),
            manifest(case("c", "cursor", "header")),
            manifest(case("c", "cursor", "header", other=None)),
            manifest(),
            {"schema": 1, "builtins": [{"name": "api", "settings": {"p": {"type": "string", "default": "c"}}}]},
        ):
            self.assertEqual(changed(older, newer), ["api.p"], newer)
        for value, other in ((False, 0), (None, 0)):
            self.assertEqual(changed(manifest(case(value, "offset")), manifest(case(other, "offset"))), ["api.p"])

    def test_a_setting_or_source_that_is_new_is_no_change(self):
        older = self.manifest()
        self.assertEqual(dlt_sync.support.changed_defaults(older, self.manifest(extra={"new": {"type": "string", "default": "a"}})), [])
        self.assertEqual(dlt_sync.support.changed_defaults({"schema": 1, "builtins": []}, older), [])

    def test_a_setting_or_source_that_is_gone_is_named_once_whether_or_not_it_had_a_default(self):
        older = self.manifest(extra={"sheet": {"type": "string"}})
        changed = lambda newer: dlt_sync.support.changed_defaults(older, newer)
        self.assertEqual(changed({"schema": 1, "builtins": []}), ["url (gone)"])
        self.assertEqual(changed(self.manifest()), ["url.sheet (gone)"])
        without = self.manifest(extra={"sheet": {"type": "string"}, "options": {"type": "object", "properties": {"header": {"type": "boolean", "default": True}}}})
        self.assertEqual(changed(without), ["url.options.skip (gone)"])
        del without["builtins"][0]["settings"]["options"]
        self.assertEqual(changed(without), ["url.options (gone)"])


def stream_input(name="orders", columns=(("id", "number"), ("updated_at", "timestamptz")), **over):
    entry = {
        "name": name,
        "type": [{"name": n, "type": t} for n, t in columns],
        "cursorType": None if over.get("boundary") is None else dict(columns).get("updated_at", "timestamptz"),  # a boundary needs its type
        "boundary": None,
    }
    return {**entry, **over}


SECRET_ENV = {"DLT_SECRET_0": "SEKRET-VALUE"}  # the variable run_input's secret names, where the host sets the value


def run_input(tmp, **over):
    base = {
        "runId": "run-1",
        "asOf": "2026-06-01T12:00:00Z",
        "protocol": 3,
        "network": "any",
        "source": "builtin:url",
        "settings": {},
        "credential": {"hosts": ["api.example.com"]},
        "secrets": {"token": "DLT_SECRET_0"},
        "staging": {"dir": os.path.join(tmp, "staging"), "maxBytes": 1_000_000},
        "streams": [stream_input()],
    }
    return {**base, **over}


class ParseRunInputTests(unittest.TestCase):
    def parse(self, **over):
        return dlt_sync.parse_run_input(run_input("/work", **over), SECRET_ENV)

    def refused(self, code="source-error", **over):
        with self.assertRaises(Refusal, msg=repr(over)) as refused:
            self.parse(**over)
        self.assertEqual(refused.exception.code, code, over)
        return str(refused.exception)

    def test_a_valid_input_parses(self):
        run = self.parse(network="public", streams=[stream_input(cursorType="timestamp", boundary="2026-05-01T00:00:00Z")])
        self.assertEqual((run.source, run.network, run.as_of, run.preview), ("builtin:url", "public", datetime(2026, 6, 1, 12, tzinfo=UTC), False))
        self.assertEqual(run.credential, {"hosts": ["api.example.com"]})
        self.assertEqual(run.streams[0].columns, {"id": "number", "updated_at": "timestamptz"})
        self.assertEqual((run.streams[0].cursor_type, run.streams[0].boundary), ("timestamp", "2026-05-01T00:00:00Z"))
        self.assertEqual((run.staging_dir, run.max_bytes), ("/work/staging", 1_000_000))

    def test_a_secret_is_read_from_the_variable_the_request_names_and_never_from_the_request(self):
        self.assertEqual(self.parse().secrets, {"token": "SEKRET-VALUE"})
        self.assertIsNone(dlt_sync.parse_run_input({k: v for k, v in run_input("/work", secrets={}).items() if k != "credential"}).credential)

    def test_what_the_contract_does_not_allow_is_refused(self):
        bad = [
            {"protocol": 2},
            {"protocol": "3"},
            {"source": "shop.py:shop"},
            {"source": 7},
            {"secrets": {"token": "SEKRET-VALUE"}},
            {"secrets": {"token": "DLT_SECRET_9"}},
            {"secrets": {"token": "PATH"}},
            {"secrets": {"token": "dlt_secret_0"}},
            {"network": "anywhere"},
            {"staging": {"dir": "relative", "maxBytes": 1}},
            {"staging": {"dir": "/work/staging", "maxBytes": 0}},
            {"staging": {"dir": "/work/staging", "maxBytes": True}},
            {"streams": [stream_input(cursorType="string")]},
            {"streams": [stream_input(name="../x")]},
            {"asOf": "yesterday"},
            {"secrets": []},
            {"streams": [stream_input(), stream_input()]},
            {"streams": [stream_input(columns=(("id", "integer"),))]},
            {"streams": [stream_input(columns=())]},
        ]
        for over in bad:
            with self.assertRaises(Refusal, msg=repr(over)):
                self.parse(**over)
        with self.assertRaises(Refusal):
            dlt_sync.parse_run_input([])

    def test_every_field_the_contract_requires_is_required(self):
        without = lambda key: {k: v for k, v in stream_input().items() if k != key}
        for name, over in (
            ("RunInput.runId", {"runId": None}),
            ("RunInput.runId", {"runId": 7}),
            ("boundary", {"streams": [without("boundary")]}),
            ("cursorType", {"streams": [without("cursorType")]}),
            ("cursorType", {"streams": [stream_input(boundary="2026-05-01T00:00:00Z", cursorType=None)]}),
            ("RunInput.streams", {"streams": ["LEAKY"]}),
            ("RunInput.streams", {"streams": [stream_input(), None]}),
            ("type", {"streams": [stream_input(type=["LEAKY"])]}),
            ("type", {"streams": [stream_input(type=[{"name": "id", "type": "number"}, "LEAKY"])]}),
        ):
            with self.subTest(over=over):
                message = self.refused(**over)
                self.assertIn(name, message)
                self.assertNotIn("LEAKY", message)
        request = run_input("/work")
        del request["runId"]
        with self.assertRaises(Refusal):
            dlt_sync.parse_run_input(request, SECRET_ENV)

    def test_a_credentials_hosts_are_lower_cased_and_keep_their_ports(self):
        run = self.parse(credential={"hosts": ["API.Example.COM", "api.example.com:8443", "h.example.com:1", "h.example.com:65535"]}, secrets={"token": "DLT_SECRET_0"})
        self.assertEqual(run.credential["hosts"], ["api.example.com", "api.example.com:8443", "h.example.com:1", "h.example.com:65535"])

    def test_each_auth_type_names_its_own_secrets(self):
        oauth = {"type": "oauth2_client_credentials", "accessTokenUrl": "https://id.example.com/token", "accessTokenRequestData": {"scope": "read"}}
        for auth, names in (
            (None, ("token",)),
            ({}, ("token",)),
            ({"type": "bearer"}, ("token",)),
            ({"type": "api_key", "name": "X-Key", "location": "header"}, ("apiKey",)),
            ({"type": "api_key", "name": "key", "location": "query"}, ("apiKey",)),
            ({"type": "http_basic"}, ("username", "password")),
            ({"type": "http_basic"}, ("username",)),
            (oauth, ("clientId", "clientSecret")),
            ({"type": "url"}, ("url",)),
        ):
            with self.subTest(auth=auth, names=names):
                credential = {"hosts": ["api.example.com"], **({} if auth is None else {"auth": auth})}
                run = self.parse(credential=credential, secrets=dict.fromkeys(names, "DLT_SECRET_0"))
                self.assertEqual((run.credential, sorted(run.secrets)), (credential, sorted(names)))

    def test_a_malformed_credential_is_refused_naming_the_field_and_no_value(self):
        api_key = {"type": "api_key", "name": "k", "location": "header"}
        oauth = {"type": "oauth2_client_credentials", "accessTokenUrl": "https://id.example.com/token"}
        hosts = ["api.example.com"]
        for credential in (
            None,
            "LEAKY",
            {},
            {"hosts": []},
            {"hosts": ["a.example.com"] * 11},
            {"hosts": "api.example.com"},
            {"hosts": [7]},
            {"hosts": [""]},
            {"hosts": ["https://LEAKY.example.com"]},
            {"hosts": ["user@LEAKY.example.com"]},
            {"hosts": ["*.LEAKY.com"]},
            {"hosts": ["LEAKY example.com"]},
            {"hosts": ["LEAKY.example.com:0"]},
            {"hosts": ["LEAKY.example.com:65536"]},
            {"hosts": ["LEAKY.example.com:"]},
            {"hosts": ["LEAKY.example.com:https"]},
            {"hosts": ["LEAKY.example.com:443:443"]},
            {"hosts": [":443"]},
            {"hosts": ["LEAKY.example.com:+443"]},
            {"hosts": hosts, "auth": "bearer"},
            {"hosts": hosts, "auth": None},
            {"hosts": hosts, "auth": {"type": "LEAKY"}},
            {"hosts": hosts, "auth": {"type": ["bearer"]}},
            {"hosts": hosts, "auth": {**api_key, "name": ""}},
            {"hosts": hosts, "auth": {k: v for k, v in api_key.items() if k != "name"}},
            {"hosts": hosts, "auth": {**api_key, "location": "LEAKY"}},
            {"hosts": hosts, "auth": {k: v for k, v in api_key.items() if k != "location"}},
            {"hosts": hosts, "auth": {"type": "oauth2_client_credentials"}},
            {"hosts": hosts, "auth": {**oauth, "accessTokenUrl": "http://LEAKY.example.com/token"}},
            {"hosts": hosts, "auth": {**oauth, "accessTokenUrl": "https://LEAKY@example.com/token"}},
            {"hosts": hosts, "auth": {**oauth, "accessTokenUrl": "https://example.com/token?LEAKY"}},
            {"hosts": hosts, "auth": {**oauth, "accessTokenUrl": "https://example.com/token#LEAKY"}},
            {"hosts": hosts, "auth": {**oauth, "accessTokenUrl": "https:///token"}},
            {"hosts": hosts, "auth": {**oauth, "accessTokenRequestData": "LEAKY"}},
            {"hosts": hosts, "auth": {**oauth, "accessTokenRequestData": {"scope": 1}}},
        ):
            with self.subTest(credential=credential):
                message = self.refused(credential=credential)
                self.assertIn("RunInput.credential", message)
                self.assertNotIn("LEAKY", message)

    def test_a_secret_the_auth_type_does_not_name_is_refused_and_a_missing_one_is_credential_rejected(self):
        self.assertIn("secrets.LEAKYNAME", self.refused(secrets={"token": "DLT_SECRET_0", "LEAKYNAME": "DLT_SECRET_0"}))
        self.assertIn("secrets.token", self.refused("credential-rejected", secrets={}))
        oauth = {"hosts": ["a.example.com"], "auth": {"type": "oauth2_client_credentials", "accessTokenUrl": "https://id.example.com/t"}}
        self.assertIn("secrets.clientSecret", self.refused("credential-rejected", credential=oauth, secrets={"clientId": "DLT_SECRET_0"}))

    def test_secrets_without_a_credential_are_refused(self):
        request = run_input("/work")
        del request["credential"]
        with self.assertRaises(Refusal) as refused:
            dlt_sync.parse_run_input(request, SECRET_ENV)
        self.assertIn("RunInput.secrets", str(refused.exception))

    def test_preview_is_absent_or_true(self):
        self.assertTrue(self.parse(preview=True).preview)
        for bad in (False, None, "true", 1, {}):
            with self.subTest(preview=bad):
                self.assertIn("RunInput.preview", self.refused(preview=bad))

    def test_unknown_fields_are_ignored(self):
        run = self.parse(somethingNew=1, sources={"dir": "relative"}, planOnly="no", streams=[stream_input(extra=True)])
        self.assertEqual(run.streams[0].name, "orders")


class OpenSourceTests(unittest.TestCase):
    """What `open_source` refuses before the source is asked for a row."""

    def run_of(self, **over):
        request = run_input("/work", secrets={}, **over)
        if "credential" not in over:
            del request["credential"]
        return dlt_sync.parse_run_input(request, SECRET_ENV)

    def test_a_credential_of_a_type_the_source_does_not_take_is_refused_before_the_source_is_asked(self):
        asked = []
        module = types.SimpleNamespace(MANIFEST={"auth": ["url"], "settings": {}, "streams": [{"name": "rows"}]}, plan=asked.append)
        request = {**run_input("/work", secrets={"token": "DLT_SECRET_0"}), "credential": {"hosts": ["a.example.com"]}}
        with unittest.mock.patch.object(dlt_sync, "load_builtin", return_value=module):
            with self.assertRaises(Refusal) as refused:
                dlt_sync.open_source(dlt_sync.parse_run_input(request, SECRET_ENV), snake)
        self.assertEqual((refused.exception.code, asked), ("source-error", []))
        self.assertIn("takes no bearer credential", str(refused.exception))

    def source(self, plan, **over):
        pulls = []
        module = types.SimpleNamespace(
            MANIFEST={"settings": {}, "streams": [{"name": "rows"}]},
            plan=lambda settings: plan,
            pull=lambda request: pulls.append(request) or iter(()),
        )
        with unittest.mock.patch.object(dlt_sync, "load_builtin", return_value=module), unittest.mock.patch.object(dlt_sync, "load_credentials") as credentials:  # this file runs without the script's pins
            self.session = credentials.return_value.CredentialSession.return_value
            opened = dlt_sync.open_source(self.run_of(**{"streams": [stream_input("rows"), stream_input("other")], **over}), snake)
        return opened, pulls

    def test_a_cursor_with_no_key_is_a_type_mismatch_before_any_call_to_the_source(self):
        opened, pulls = self.source(dlt_sync.support.StreamPlan("merge", (), "updated_at"))
        self.assertEqual((opened["rows"].code, pulls), ("type-mismatch", []))
        self.assertNotIn("other", opened)

    def test_a_sources_plan_is_the_streams_spec(self):
        opened, pulls = self.source(dlt_sync.support.StreamPlan("merge", ("id",), "updated_at", ends=False))
        found = opened["rows"]
        self.assertEqual((found.spec, found.facts, found.ends), (Spec("rows", "merge", ("id",), "updated_at"), None, False))
        list(found.resource(("low", "high")))
        self.assertEqual([(r.settings, dict(r.columns), r.window, r.preview, r.session) for r in pulls], [({}, {"id": "number", "updated_at": "timestamptz"}, ("low", "high"), False, self.session)])
        self.assertNotIn("other", opened)

    def test_a_previews_source_is_told_and_given_the_cursors_type_for_its_bounds(self):
        plan = dlt_sync.support.StreamPlan("merge", ("id",), "seen_at")
        for over, kind in (({}, "timestamptz"), ({"cursorType": "number"}, "number"), ({"type": [{"name": "seen_at", "type": "date"}], "cursorType": "number"}, "date")):
            with self.subTest(over):
                opened, pulls = self.source(plan, preview=True, streams=[{**stream_input("rows", cursorType=None, boundary=None), "type": [{"name": "id", "type": "number"}], **over}])
                found = opened["rows"]
                self.assertIsNone(found.held, "a preview drops no row")
                list(found.resource(("low", "high")))
                declared = {entry["name"]: entry["type"] for entry in over.get("type", [{"name": "id", "type": "number"}])}
                self.assertEqual([(dict(r.columns), r.preview) for r in pulls], [({**declared, "seen_at": kind}, True)])

    def test_a_preview_with_a_cursor_and_no_key_is_still_a_type_mismatch(self):
        opened, pulls = self.source(dlt_sync.support.StreamPlan("merge", (), "updated_at"), preview=True)
        self.assertEqual((opened["rows"].code, pulls), ("type-mismatch", []))


@unittest.skipUnless(importlib.util.find_spec("dlt") and importlib.util.find_spec("pyarrow"), "needs dlt and pyarrow")
class PreviewTableTests(unittest.TestCase):
    def table(self, source, declared=None, forms=()):
        table, types, omitted = dlt_sync.preview_table(source, declared or {}, set(forms))
        return (None if table is None else {f.name: (dlt_sync.describe_type(f.type), table.column(f.name).to_pylist()) for f in table.schema}), types, omitted

    def test_an_undeclared_field_gets_the_first_type_all_its_values_convert_to(self):
        cases = {
            "boolean": ([True, None, False], "boolean", "bool"),
            "number": ([1, 2.5, None], "number", "double"),
            "number text": (["1", "2"], "string", "string"),
            "past 2**53": ([1, 2**53 + 1], "string", "string"),
            "a boolean among numbers": ([1, True], "string", "string"),
            "aware": (["2024-01-02T03:04:05Z"], "timestamptz", "timestamp[us, tz=UTC]"),
            "naive": (["2024-01-02 03:04:05"], "timestamp", "timestamp[us]"),
            "aware and naive": (["2024-01-02T03:04:05Z", "2024-01-02T03:04:05"], "string", "string"),
            "date": (["2024-01-02", None], "date", "date32[day]"),
            "mixed": (["2024-01-02", "soon"], "string", "string"),
            "all null": ([None, None], "string", "string"),
            "a time UTC cannot hold": (["0001-01-01T00:00:00+01:00"], "string", "string"),
        }
        for name, (values, kind, arrow) in cases.items():
            with self.subTest(name):
                columns, types, _ = self.table([{"field": value} for value in values])
                self.assertEqual((types, columns["field"][0]), ({"field": kind}, arrow))

    def test_a_nested_field_is_json_and_a_declared_one_converts_as_in_a_pull(self):
        import pyarrow as pa

        rows = [{"Meta": {"a": 1}, "n": "5", "s": {"b": 2}}]
        for source in (rows, [pa.Table.from_pylist(rows)]):
            columns, types, _ = self.table(source, {"n": "number", "s": "string"})
            self.assertEqual(columns, {"meta": ("json", ['{"a":1}']), "n": ("double", [5.0]), "s": ("string", ['{"b":2}'])})
            self.assertEqual(types, {"n": "number", "s": "string"})
        with self.assertRaises(Refusal) as refused:
            self.table([{"at": "2024-01-02T03:04:05"}], {"at": "timestamptz"})
        self.assertEqual(refused.exception.code, "type-mismatch")

    def source(self, count, row=lambda i: {"id": i}):
        """A source of `count` rows that says how many it was asked for and whether it was closed."""
        seen = {"asked": 0, "closed": False}

        def rows():
            try:
                for i in range(count):
                    seen["asked"] += 1
                    yield row(i)
            finally:
                seen["closed"] = True

        return rows(), seen

    def test_it_asks_for_1000_rows_and_closes_the_source(self):
        rows, seen = self.source(5000)
        columns, _, _ = self.table(rows)
        self.assertEqual((len(columns["id"][1]), seen), (1000, {"asked": 1000, "closed": True}))
        columns, _, _ = self.table(iter([[{"id": i} for i in range(1500)]]))
        self.assertEqual(len(columns["id"][1]), 1000, "a page is cut")

    def test_it_stops_with_fewer_rows_once_they_pass_the_byte_bound(self):
        import pyarrow as pa

        with unittest.mock.patch.object(dlt_sync, "PREVIEW_BYTES", 1000):
            rows, seen = self.source(50, lambda i: {"blob": "x" * 300})
            columns, _, _ = self.table(rows)
            self.assertEqual((len(columns["blob"][1]), seen), (4, {"asked": 4, "closed": True}))
            batches, seen = self.source(50, lambda i: pa.table({"blob": ["x" * 300] * 2}))
            columns, _, _ = self.table(batches)
            self.assertEqual((len(columns["blob"][1]), seen["asked"]), (4, 2))

    def test_a_field_that_holds_a_secret_is_left_out_and_a_name_that_does_fails(self):
        secret = "sekret-0123456789"
        columns, types, omitted = self.table([{"id": 1, "b": {"at": [secret]}, "a": f"<{secret}>", "n": secret}], {"n": "number"}, [secret])
        self.assertEqual((list(columns), types, omitted), (["id"], {"id": "number"}, ["a", "b", "n"]))
        for row, forms in (({secret: 1}, [secret]), ({"tokAbc0123": 1}, ["tok_abc0123"])):
            with self.subTest(row=row), self.assertRaises(Refusal) as refused:
                self.table([row], forms=forms)
            self.assertEqual(refused.exception.code, "secret-in-rows")
        with self.assertRaises(Refusal) as refused:
            self.table([{"a": secret}], forms=[secret])
        self.assertEqual(refused.exception.code, "secret-in-rows")

    def test_two_fields_of_one_name_are_a_type_mismatch(self):
        with self.assertRaises(Refusal) as refused:
            self.table([{"userName": 1, "user_name": 2}])
        self.assertEqual(refused.exception.code, "type-mismatch")

    def test_the_byte_bound_is_16_mib(self):
        rows, seen = self.source(50, lambda i: {"blob": "x" * (1 << 20)})
        self.table(rows)
        self.assertEqual(seen["asked"], 16)

    def test_an_extension_column_is_typed_by_its_values(self):
        import pyarrow as pa

        flags = pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, 0], pa.int8()))
        columns, types, _ = self.table([pa.table({"flag": flags})], forms=["sekret-0123456789"])
        self.assertEqual((types, columns["flag"]), ({"flag": "boolean"}, ("bool", [True, False])))

    def test_no_rows_is_no_table(self):
        import pyarrow as pa

        for source in (iter(()), [pa.table({"id": pa.array([], pa.int64())})]):
            self.assertEqual(self.table(source), (None, {}, []))


class WireTests(unittest.TestCase):
    def test_every_event_is_one_compact_line_ending_in_a_newline(self):
        out = io.StringIO()
        wire = dlt_sync.Wire(out)
        wire.emit("started", version=1)
        wire.emit("planned", stream="orders", ranges=[{"range": 0, "from": 1, "to": 2}])
        self.assertEqual(out.getvalue(), '{"type":"started","version":1}\n{"type":"planned","stream":"orders","ranges":[{"range":0,"from":1,"to":2}]}\n')

    def test_a_message_is_the_fixed_text_of_its_code(self):
        out = io.StringIO()
        wire = dlt_sync.Wire(out)
        for code in dlt_sync.FIXED_MESSAGES:
            wire.failed(code)
            wire.stream_failed("orders", 3, code)
        lines = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual(len(lines), 2 * len(dlt_sync.FIXED_MESSAGES))
        for line in lines:
            self.assertNotIn("message", line)  # an event is a code, a subject and fields; no free text
            self.assertIn(line["code"], dlt_sync.FIXED_MESSAGES)
        self.assertEqual(lines[1], {"type": "stream_failed", "stream": "orders", "range": 3, "code": next(iter(dlt_sync.FIXED_MESSAGES))})

    def test_a_line_over_the_protocols_frame_limit_is_refused_before_it_is_written(self):
        out = io.StringIO()
        wire = dlt_sync.Wire(out)
        objects = [{"path": f"/staging/out/orders.r0.{i}.parquet", "rows": 1, "bytes": 1} for i in range(20_000)]
        with self.assertRaises(Refusal) as refused:
            wire.emit("range_complete", stream="orders", range=0, objects=objects, **{"from": 0, "to": 1})
        self.assertEqual(refused.exception.code, "stream-too-large")
        self.assertEqual(out.getvalue(), "")
        wire.emit("range_complete", stream="orders", range=0, objects=objects[:100], **{"from": 0, "to": 1})
        self.assertEqual(len(out.getvalue().splitlines()), 1)

    def test_a_refused_hosts_detail_is_sent_and_no_other_exceptions_text_is(self):
        class Theirs(Exception):
            detail = "free text with a SECRET"

        refused = Refusal("x", None, "credential-host-refused", "evil.com:443")
        wrapped = RuntimeError("wrapped")
        wrapped.__cause__ = refused
        self.assertEqual(dlt_sync.child_detail(wrapped, ()), "evil.com:443")
        self.assertIsNone(dlt_sync.child_detail(Theirs(), ()))
        self.assertEqual(len(dlt_sync.child_detail(Refusal("x", None, "credential-host-refused", "a" * 2000), ())), 1024)
        for detail in ("sekret-tok.evil.com:443", "a" * 1020 + "sekret-tok:443"):  # the second is cut across the form
            self.assertIsNone(dlt_sync.child_detail(Refusal("x", None, "credential-host-refused", detail), {"SEKRET-Tok"}), detail[-20:])
        out = io.StringIO()
        dlt_sync.Wire(out).stream_failed("orders", None, "credential-host-refused", "evil.com:443")
        dlt_sync.Wire(out).failed("source-address-refused", None)
        self.assertEqual(
            [json.loads(line) for line in out.getvalue().splitlines()],
            [
                {"type": "stream_failed", "stream": "orders", "range": None, "code": "credential-host-refused", "detail": "evil.com:443"},
                {"type": "finished", "outcome": "failed", "code": "source-address-refused"},
            ],
        )

    def test_an_unknown_code_has_no_message_and_so_cannot_be_sent(self):
        with self.assertRaises(KeyError):
            dlt_sync.Wire(io.StringIO()).failed("free text with a SECRET")

    # child_protocol.ts lands with the host code that imports it, so this skips until then.
    HOST = Path(__file__).resolve().parents[3] / "packages/server/src/service/ingest/child_protocol.ts"

    @unittest.skipUnless(HOST.is_file(), "the host's source is not beside the skill")
    def test_the_fixed_messages_are_the_hosts(self):
        text = self.HOST.read_text()
        host_messages = dict(re.findall(r'"(ingest-[a-z-]+)": "((?:[^"\\]|\\.)*)"', text.split("CHILD_MESSAGES")[1].split("};")[0]))
        mapping = {key.lower().replace("_", "-"): value for key, value in re.findall(r'\["([A-Za-z_-]+)", "(ingest-[a-z-]+)"\]', text.split("CODE_MAP")[1].split("]);")[0])}  # the host's codes, in either spelling
        self.assertEqual(set(mapping), set(dlt_sync.FIXED_MESSAGES))
        for child, mapped in mapping.items():
            self.assertEqual(dlt_sync.FIXED_MESSAGES[child], host_messages[mapped].replace("\\'", "'"), child)


class CancelTests(unittest.TestCase):
    FLOOD = (
        "import sys, dlt_sync\n"
        "dlt_sync.die_with_parent()\n"
        "wire = dlt_sync.Wire(sys.stdout)\n"
        "wire.emit('started', version=2)\n"
        "dlt_sync.watch_cancel(wire, lambda: print('cleaned', file=sys.stderr))\n"
        "while True:\n"
        "    wire.emit('planned', stream='orders', mode='replace', cursor=None, key=None, ranges=[])\n"
    )

    def flooding_child(self):
        # bufsize=0: a buffered reader would swallow what the child wrote before the cancel into the first readline.
        child = subprocess.Popen([sys.executable, "-c", self.FLOOD], cwd=SCRIPTS, bufsize=0, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(child.kill)
        self.assertEqual(json.loads(child.stdout.readline()), {"type": "started", "version": 2})
        self.assertEqual(json.loads(child.stdout.readline())["type"], "planned")  # the loop is running
        return child

    def drain(self, child, seconds=30):
        """The rest of the child's stdout, to its end. A child still writing after `seconds` is killed and reaped, and the test fails, so a cancel that stops working cannot stall the suite."""
        expired = []
        timer = threading.Timer(seconds, lambda: (expired.append(True), child.kill()))
        timer.start()
        try:
            rest = child.stdout.read()
        finally:
            timer.cancel()
        if expired:
            child.wait(10)
            self.fail(f"the child was still writing {seconds}s after the cancel")
        return rest

    def test_a_child_that_ignores_the_cancel_fails_the_drain_instead_of_stalling_it(self):
        child = subprocess.Popen([sys.executable, "-c", "import sys\nwhile True:\n    sys.stdout.write('x' * 100 + '\\n')"], bufsize=0, stdout=subprocess.PIPE)
        self.addCleanup(child.kill)
        with self.assertRaises(AssertionError) as failed:
            self.drain(child, seconds=1)
        self.assertIn("still writing", str(failed.exception))
        self.assertIsNotNone(child.poll())

    def test_sigterm_reports_cancelled_after_cleanup_and_leaves_without_a_line_cut(self):
        child = self.flooding_child()
        child.send_signal(signal.SIGTERM)
        rest = self.drain(child)  # the child writes flat out, so the cancel lands between two events or mid-write
        self.assertEqual(child.wait(10), 0)
        self.assertIn(b"cleaned", child.stderr.read())
        self.assertTrue(rest.endswith(b"\n"))
        lines = [json.loads(line) for line in rest.splitlines()]
        self.assertEqual(lines[-1], {"type": "finished", "outcome": "cancelled"})
        # Only `planned` lines before it: the child may have written none past the two read above when the cancel won the lock.
        self.assertLessEqual({line["type"] for line in lines[:-1]}, {"planned"})

    def test_a_cancel_after_the_run_finished_writes_no_second_terminal_event(self):
        for outcome in ("done", "failed"):
            out = io.StringIO()
            wire = dlt_sync.Wire(out)
            wire.emit("finished", outcome=outcome, **({"code": "source-error"} if outcome == "failed" else {}))
            with unittest.mock.patch.object(dlt_sync.os, "_exit") as leave:
                dlt_sync.cancel_run(wire, lambda: None)
            self.assertEqual([json.loads(line)["outcome"] for line in out.getvalue().splitlines()], [outcome])
            leave.assert_called_once_with(0)

    def test_a_cleanup_that_raises_still_reports_cancelled(self):
        out = io.StringIO()

        def broken():
            raise PermissionError("denied")

        with unittest.mock.patch.object(dlt_sync.os, "_exit") as leave:
            dlt_sync.cancel_run(dlt_sync.Wire(out), broken)
        self.assertEqual(json.loads(out.getvalue()), {"type": "finished", "outcome": "cancelled"})
        leave.assert_called_once_with(0)

    def test_the_watcher_takes_the_wire_lock_in_a_thread_and_never_in_a_handler(self):
        # A handler runs on the thread that may hold the lock mid-emit, and deadlocks; the watcher waits for it instead.
        child = self.flooding_child()
        for _ in range(3):
            child.send_signal(signal.SIGTERM)  # a repeat reaches a watcher that is already leaving: harmless
        self.drain(child)  # the host reads: a child blocked on a full pipe holds the lock a cancel needs
        self.assertEqual(child.wait(10), 0)

    @unittest.skipUnless(sys.platform == "linux", "reads /proc")
    def test_a_helper_a_source_stops_with_terminate_exits_and_inherits_no_blocked_signal(self):
        code = (
            "import signal, subprocess, sys, dlt_sync\n"
            "dlt_sync.watch_cancel(dlt_sync.Wire(sys.stdout), lambda: None)\n"
            "mask = subprocess.run(['grep', 'SigBlk', '/proc/self/status'], capture_output=True, text=True).stdout.split()[-1]\n"
            "helper = subprocess.Popen(['sleep', '30'])\n"
            "helper.terminate()\n"
            "print(mask, helper.wait(timeout=10))\n"
        )
        out = subprocess.run([sys.executable, "-c", code], cwd=SCRIPTS, capture_output=True, text=True, timeout=60)
        self.assertEqual(out.stdout.split(), ["0000000000000000", str(-int(signal.SIGTERM))], out.stderr)

    def child_output(self, body, timeout=60):
        code = "import multiprocessing, os, signal, sys, time, dlt_sync\n" "dlt_sync.watch_cancel(dlt_sync.Wire(sys.stdout), lambda: None)\n" + body
        return subprocess.run([sys.executable, "-c", code], cwd=SCRIPTS, capture_output=True, text=True, timeout=timeout)

    def test_another_signal_a_source_handles_does_not_cancel_the_run(self):
        out = self.child_output(
            "signal.signal(signal.SIGALRM, lambda *_: None)\n"
            "signal.alarm(1)\n"
            "time.sleep(2)\n"
            "print('survived')\n"
        )
        self.assertEqual((out.returncode, out.stdout.strip()), (0, "survived"), out.stderr)

    @unittest.skipUnless(sys.platform == "linux", "reads /proc")
    def test_a_forked_pool_a_source_closes_does_not_cancel_the_run_and_its_workers_exit(self):
        out = self.child_output(
            "with multiprocessing.get_context('fork').Pool(2) as pool:\n"
            "    pids = pool.starmap(os.getpid, [()] * 8)\n"
            "time.sleep(0.5)\n"
            "print('survived', [p for p in set(pids) if os.path.exists(f'/proc/{p}')])\n"
        )
        self.assertEqual((out.returncode, out.stdout.strip()), (0, "survived []"), out.stderr)

    def test_a_forked_workers_own_sigterm_does_not_cancel_the_run(self):
        # Without the fork hook the worker keeps the watcher's wakeup pipe and its no-op handler, so its SIGTERM is written into the parent's pipe.
        out = self.child_output(
            "pid = os.fork()\n"
            "if pid == 0:\n"
            "    os.kill(os.getpid(), signal.SIGTERM)\n"
            "    time.sleep(5)\n"
            "    os._exit(7)\n"
            "print(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))\n"
        )
        self.assertEqual(out.stdout.strip(), str(-int(signal.SIGTERM)), out.stderr)

    def test_the_watcher_ends_instead_of_spinning_when_its_pipe_is_closed_under_it(self):
        for closing in ("os.close(signal.set_wakeup_fd(-1))", "os.closerange(3, 200)"):
            out = self.child_output(
                "import threading\n"
                "watcher = threading.enumerate()[-1]\n"
                f"{closing}\n"
                "watcher.join(3)\n"
                "print('alive' if watcher.is_alive() else 'ended')\n"
            )
            self.assertEqual(out.stdout.strip(), "ended", (closing, out.stderr))
            self.assertNotIn("Traceback", out.stderr, closing)

    def test_a_fork_started_inside_a_forked_worker_exits_cleanly(self):
        out = self.child_output(
            "ctx = multiprocessing.get_context('fork')\n"
            "def inner():\n"
            "    pass\n"
            "def worker():\n"
            "    child = ctx.Process(target=inner)\n"
            "    child.start()\n"
            "    child.join()\n"
            "    sys.exit(child.exitcode)\n"
            "outer = ctx.Process(target=worker)\n"
            "outer.start()\n"
            "outer.join()\n"
            "print(outer.exitcode)\n"
        )
        self.assertEqual(out.stdout.strip(), "0", out.stderr)

    def test_a_workers_own_sigterm_handler_survives_into_its_children(self):
        out = self.child_output(
            "def mine(*_):\n"
            "    pass\n"
            "pid = os.fork()\n"
            "if pid == 0:\n"
            "    signal.signal(signal.SIGTERM, mine)\n"
            "    grandchild = os.fork()\n"
            "    if grandchild == 0:\n"
            "        os._exit(0 if signal.getsignal(signal.SIGTERM) is mine else 3)\n"
            "    os._exit(os.waitstatus_to_exitcode(os.waitpid(grandchild, 0)[1]))\n"
            "print(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))\n"
        )
        self.assertEqual(out.stdout.strip(), "0", out.stderr)

    def test_the_child_leaves_when_the_only_reader_of_its_events_goes(self):
        code = (
            "import sys, time, dlt_sync\n"
            "wire = dlt_sync.Wire(sys.stdout)\n"
            "dlt_sync.watch_reader(wire, lambda: print('cleaned', file=sys.stderr))\n"
            "wire.emit('started', version=2)\n"
            "time.sleep(60)\n"
        )
        child = subprocess.Popen([sys.executable, "-c", code], cwd=SCRIPTS, bufsize=0, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(child.kill)
        self.assertEqual(json.loads(child.stdout.readline())["type"], "started")
        child.stdout.close()  # Publisher gone
        self.assertEqual(child.wait(10), 0)
        self.assertIn(b"cleaned", child.stderr.read())

    def test_a_sigterm_right_after_the_watcher_is_set_up_still_cancels(self):
        out = self.child_output("os.kill(os.getpid(), signal.SIGTERM)\ntime.sleep(5)\nprint('not cancelled')\n")
        self.assertEqual(out.stdout.strip(), '{"type":"finished","outcome":"cancelled"}', out.stderr)

    @unittest.skipUnless(sys.platform == "linux", "PR_SET_PDEATHSIG is Linux's")
    def test_the_child_is_killed_with_its_parent_on_linux(self):
        probe = (
            "import ctypes, dlt_sync\n"
            "dlt_sync.die_with_parent()\n"
            "value = ctypes.c_int(0)\n"
            "ctypes.CDLL(None).prctl(2, ctypes.byref(value))  # PR_GET_PDEATHSIG\n"
            "print(value.value)\n"
        )
        out = subprocess.run([sys.executable, "-c", probe], cwd=SCRIPTS, capture_output=True, text=True, check=True).stdout
        self.assertEqual(int(out), int(signal.SIGKILL))


class StdoutTests(unittest.TestCase):
    def test_a_stray_print_goes_to_stderr_and_stdout_carries_events_only(self):
        code = "import dlt_sync\nout = dlt_sync.claim_stdout()\nprint('stray')\nimport os; os.write(1, b'raw\\n')\nout.write('{}\\n'); out.flush()\n"
        result = subprocess.run([sys.executable, "-c", code], cwd=SCRIPTS, capture_output=True, text=True)
        self.assertEqual(result.stdout, "{}\n")
        self.assertIn("stray", result.stderr)
        self.assertIn("raw", result.stderr)


class FakeSource:
    """What `child_main` needs of the dlt side: opened streams and a pull that stages files."""

    def __init__(self, tmp):
        self.tmp = tmp
        self.pulls, self.ends_sent = [], []
        os.makedirs(os.path.join(tmp, "staging", "out"), exist_ok=True)
        os.makedirs(os.path.join(tmp, "staging", "dlt"), exist_ok=True)
        os.makedirs(os.path.join(tmp, "sources"), exist_ok=True)

    @staticmethod
    def found(mode="merge", key=("id",), cursor="updated_at", lag=None, stream="orders"):
        return dlt_sync.Pullable(None, Spec(stream, mode, tuple(key), cursor), dlt_sync.Facts({}, cursor, None, lag))

    @staticmethod
    def built_in(mode="merge", key=("id",), cursor="updated_at", ends=True):
        return dlt_sync.Pullable(lambda window, send_end=True: send_end, Spec("orders", mode, tuple(key), cursor), None, ends)

    def pull(self, found, window, label, size=10, rows=2, columns=None):
        self.pulls.append((found.spec.stream, window, label))
        if found.facts is None and window:
            self.ends_sent.append(found.resource(window))  # a built-in's fake answers with the `send_end` it was given
        path = Path(self.tmp, "staging", "out", f"{label}.1.parquet")
        path.write_bytes(b"x" * size)
        return [dlt_sync.Staged(path, rows, columns or {"id": "int64", "updated_at": "timestamp[us, tz=UTC]"})]


class ChildMainTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = os.path.realpath(self.tmp.name)
        self.fake = FakeSource(self.root)
        env = unittest.mock.patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        # In-process, a run must not take over this runner's SIGTERM, watch its stdout or die with its parent: CancelTests run it in a child.
        for name in ("watch_cancel", "watch_reader", "die_with_parent"):
            patch = unittest.mock.patch.object(dlt_sync, name)
            patch.start()
            self.addCleanup(patch.stop)
        umask = os.umask(0o022)
        self.addCleanup(os.umask, umask)

    def drive(self, run, opened, pull=None, stdin=None, source=None):
        out, err = io.StringIO(), io.StringIO()
        os.environ.update(SECRET_ENV)  # the host sets a run's secrets in the child's environment
        stdin = io.BytesIO(json.dumps(run).encode() + b"\n") if stdin is None else stdin
        patches = [
            unittest.mock.patch.object(dlt_sync, "versions", return_value=("1.34.0", "26.0.1")),
            unittest.mock.patch.object(dlt_sync, "snake_case", return_value=snake),
            unittest.mock.patch.object(dlt_sync, "open_source", side_effect=source or (lambda run, normalize: opened)),
            unittest.mock.patch.object(dlt_sync, "make_pull", return_value=pull or self.fake.pull),
        ]
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(contextlib.redirect_stderr(err))
            code = dlt_sync.child_main(stdin, out)
        return [json.loads(line) for line in out.getvalue().splitlines()], err.getvalue(), code

    def test_a_declared_type_hint_is_warned_as_ignored(self):
        found = self.fake.found()
        found.facts.table["columns"] = {"total": {"name": "total", "data_type": "decimal"}, "id": {"name": "id"}}
        _, err, _ = self.drive(run_input(self.root), {"orders": found})
        self.assertIn("warning: stream orders: the column type hints on total are ignored; a column's type is the one the run declares, else inferred from the values", err)
        self.assertNotIn("--type", err)
        self.assertEqual(dlt_sync.declared_type_hints({"columns": {"id": {"name": "id"}}}), [])

    def test_a_refused_address_and_a_network_error_do_not_get_the_disk_fix(self):
        for error in (dlt_sync.NonPublicAddress("10.0.0.1", False), OSError("no route"), ConnectionRefusedError(errno.ECONNREFUSED, "refused"), OSError(errno.EACCES, "denied")):  # a requests error is an OSError with no errno; a permission error with no file is a socket's
            def pull(found, window, label, error=error):
                raise error

            _, err, _ = self.drive(run_input(self.root), {"orders": self.fake.found()}, pull=pull)
            self.assertIn("stream orders:", err)
            self.assertNotIn("free space", err, repr(error))

    def test_a_full_or_read_only_disk_gets_the_disk_fix(self):
        for number in (errno.ENOSPC, errno.EDQUOT, errno.EROFS, errno.EACCES, errno.EPERM):
            def pull(found, window, label, number=number):
                raise OSError(number, "disk", "/lake/dlt-sync-staging/x")

            _, err, _ = self.drive(run_input(self.root), {"orders": self.fake.found()}, pull=pull)
            self.assertIn("(fix: check the staging directory's permissions and free space, then run again)", err, errno.errorcode[number])

    def test_an_os_error_in_a_pull_says_how_to_fix_it(self):
        def pull(found, window, label):
            raise OSError(errno.ENOSPC, "No space left on device")

        _, err, _ = self.drive(run_input(self.root), {"orders": self.fake.found()}, pull=pull)
        self.assertIn("(fix: check the staging directory's permissions and free space, then run again)", err)

    def test_the_umask_is_set_before_anything_is_written(self):
        order = []

        class Out(io.StringIO):
            def write(self, text):
                order.append("write")
                return super().write(text)

        with unittest.mock.patch.object(os, "umask", side_effect=lambda mask: order.append(("umask", mask))):
            with unittest.mock.patch.object(dlt_sync, "versions", return_value=("1.34.0", "26.0.1")):
                dlt_sync.child_main(io.BytesIO(b""), Out())
        self.assertEqual(order[0], ("umask", 0o002))
        self.assertEqual(order[1], "write")

    def test_the_first_line_is_the_protocol_and_no_input_ends_quietly(self):
        events, _, code = self.drive(None, {}, stdin=io.BytesIO(b""))
        self.assertEqual((events, code), ([{"type": "started", "version": 3}], 0))

    def test_a_built_ins_first_pull_has_no_lower_bound_and_its_last_range_sends_no_end(self):
        events, _, code = self.drive(run_input(self.root), {"orders": self.fake.built_in()})
        self.assertEqual([e["type"] for e in events], ["started", "planned"] + ["range_complete"] * 8 + ["finished"])
        planned = events[1]["ranges"]
        self.assertEqual(planned[0], {"range": 0, "from": None, "to": planned[1]["from"]})
        self.assertEqual(planned[-1]["to"], "2026-06-01T12:00:00Z")
        self.assertEqual([(e["from"], e["to"]) for e in events[2:-1]], [(r["from"], r["to"]) for r in planned])
        windows = [window for _, window, _ in self.fake.pulls]
        self.assertIsNone(windows[0][0])
        self.assertEqual(windows[-1][1], datetime(2026, 6, 1, 12, tzinfo=UTC))
        self.assertTrue(all(low for low, _ in windows[1:]) and all(high for _, high in windows))
        self.assertEqual(self.fake.ends_sent, [True] * 7 + [False])
        self.assertNotIn("codeVersion", events[1])
        self.assertEqual(code, 0)

    def test_a_built_in_with_a_boundary_keeps_both_ends_of_its_window(self):
        run = run_input(self.root, streams=[stream_input(boundary="2026-05-30T00:00:00Z")])
        self.drive(run, {"orders": self.fake.built_in()})
        self.assertEqual(self.fake.pulls[0][1], (datetime(2026, 5, 29, 23, tzinfo=UTC), datetime(2026, 6, 1, 12, tzinfo=UTC)))

    def test_a_built_in_that_cannot_be_asked_for_an_end_is_one_range_and_sends_none(self):
        for boundary, low in ((None, None), ("2026-01-01T00:00:00Z", datetime(2025, 12, 31, 23, tzinfo=UTC))):
            self.fake.pulls.clear()
            self.fake.ends_sent.clear()
            events, _, _ = self.drive(run_input(self.root, streams=[stream_input(boundary=boundary)]), {"orders": self.fake.built_in(ends=False)})
            self.assertEqual(len(events[1]["ranges"]), 1, boundary)
            self.assertEqual(events[1]["ranges"][0]["to"], "2026-06-01T12:00:00Z")
            self.assertEqual([window for _, window, _ in self.fake.pulls], [(low, datetime(2026, 6, 1, 12, tzinfo=UTC))], boundary)
            self.assertEqual(self.fake.ends_sent, [False], boundary)

    def test_a_built_ins_replace_stream_is_planned_from_nothing(self):
        run = run_input(self.root, streams=[stream_input("orders", (("id", "number"),))])
        events, _, _ = self.drive(run, {"orders": self.fake.built_in("replace", (), None)})
        self.assertEqual(events[1]["ranges"], [{"range": 0, "from": None, "to": "2026-06-01T12:00:00Z"}])
        self.assertEqual(self.fake.pulls, [("orders", None, "orders.r0")])

    def test_a_replace_stream_is_one_range_over_the_whole_span_and_takes_no_window(self):
        run = run_input(self.root, streams=[stream_input("orders", (("id", "number"),))])
        events, _, _ = self.drive(run, {"orders": self.fake.found("replace", ("id",), None)})
        self.assertEqual(events[1]["ranges"], [{"range": 0, "from": "2000-01-01T00:00:00Z", "to": "2026-06-01T12:00:00Z"}])
        self.assertEqual(events[1]["cursor"], None)
        self.assertEqual(self.fake.pulls, [("orders", None, "orders.r0")])

    def test_a_pull_stages_each_range_in_order_and_reports_absolute_paths_inside_staging(self):
        run = run_input(self.root, streams=[stream_input(boundary="2026-05-30T00:00:00Z")])
        events, _, code = self.drive(run, {"orders": self.fake.found()})
        self.assertEqual([e["type"] for e in events], ["started", "planned", "range_complete", "finished"])
        complete = events[2]
        self.assertEqual((complete["stream"], complete["range"], complete["from"], complete["to"]), ("orders", 0, "2026-05-29T23:00:00Z", "2026-06-01T12:00:00Z"))
        self.assertEqual(complete["objects"], [{"path": os.path.join(self.root, "staging", "out", "orders.r0.1.parquet"), "rows": 2, "bytes": 10}])
        window = self.fake.pulls[0][1]
        self.assertEqual(window, (datetime(2026, 5, 29, 23, tzinfo=UTC), datetime(2026, 6, 1, 12, tzinfo=UTC)))
        self.assertEqual(code, 0)

    def test_ranges_run_in_index_order_and_a_failure_ends_the_stream_with_its_range(self):
        calls = []

        def pull(found, window, label):
            calls.append(label)
            if label.endswith("r2"):
                raise RuntimeError("boom with SEKRET-VALUE inside")
            return self.fake.pull(found, window, label)

        events, err, _ = self.drive(run_input(self.root), {"orders": self.fake.found()}, pull=pull)
        self.assertEqual(calls, ["orders.r0", "orders.r1", "orders.r2"])
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual(failure, [{"type": "stream_failed", "stream": "orders", "range": 2, "code": "source-error"}])
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        self.assertNotIn("SEKRET-VALUE", err)

    def test_the_secret_reaches_neither_stdout_nor_stderr_whatever_the_error_says(self):
        def pull(found, window, label):
            error = RuntimeError("401 with SEKRET-VALUE")
            error.response = types.SimpleNamespace(status_code=401)
            raise error

        run = run_input(self.root, streams=[stream_input(boundary="2026-05-30T00:00:00Z")])
        events, err, _ = self.drive(run, {"orders": self.fake.found()}, pull=pull)
        self.assertEqual(events[-2]["code"], "credential-rejected")
        self.assertNotIn("SEKRET-VALUE", json.dumps(events) + err)

    def test_a_stream_the_source_lacks_fails_alone_and_the_others_still_run(self):
        run = run_input(self.root, streams=[stream_input("ghost"), stream_input(boundary="2026-05-30T00:00:00Z")])
        events, _, _ = self.drive(run, {"orders": self.fake.found()})
        self.assertEqual(events[1], {"type": "stream_failed", "stream": "ghost", "range": None, "code": "stream-unknown"})
        self.assertEqual([e["type"] for e in events[2:]], ["planned", "range_complete", "finished"])

    def test_a_stream_the_source_could_not_plan_fails_with_its_own_code(self):
        found = Refusal("a merge needs a primary_key")
        events, _, _ = self.drive(run_input(self.root), {"orders": found})
        self.assertEqual([e["type"] for e in events], ["started", "stream_failed", "finished"])
        self.assertEqual((events[1]["code"], events[1]["range"]), ("source-error", None))

    def test_a_cursor_or_key_the_declared_type_lacks_is_a_type_mismatch_before_any_pull(self):
        for columns in ((("id", "number"),), (("updated_at", "timestamptz"),)):
            self.fake.pulls.clear()
            events, _, _ = self.drive(run_input(self.root, streams=[stream_input(columns=columns)]), {"orders": self.fake.found()})
            self.assertEqual(events[1]["code"], "type-mismatch", columns)
            self.assertEqual(self.fake.pulls, [])

    def test_a_declared_field_that_is_no_identifier_or_a_type_of_too_many_columns_fails_before_any_pull(self):
        wide = tuple((f"c{i}", "number") for i in range(dlt_sync.MAX_COLUMNS - 1))
        base = (("id", "number"), ("updated_at", "timestamptz"))
        for columns, said, code in (
            (base + (("Order Id", "number"),), "column 'Order Id' is not an ingest identifier", "type-mismatch"),
            (base + (("a-b", "string"),), "column 'a-b' is not an ingest identifier", "type-mismatch"),
            (base + (("region__c", "string"),), "(fix: declare it region_c, or rename the field in the source)", "type-mismatch"),
            (base + (("class_", "string"),), "(fix: declare it classx, or rename the field in the source)", "type-mismatch"),
            (base + (("a__v_text", "string"),), "(fix: declare it a_v_text, or rename the field in the source)", "type-mismatch"),
            (base + wide, f"would have {dlt_sync.MAX_COLUMNS + 1} columns, over the limit of {dlt_sync.MAX_COLUMNS}", "type-mismatch"),
        ):
            self.fake.pulls.clear()
            events, err, _ = self.drive(run_input(self.root, streams=[stream_input(columns=columns)]), {"orders": self.fake.found()})
            self.assertEqual([e["type"] for e in events], ["started", "stream_failed", "finished"], said)
            self.assertEqual((events[1]["code"], events[1]["range"]), (code, None), said)
            self.assertNotIn("column", events[1], said)
            self.assertIn(said, err)
            self.assertEqual(self.fake.pulls, [])
        # The limit itself is fine.
        events, _, _ = self.drive(run_input(self.root, streams=[stream_input(columns=base + wide[:-1])]), {"orders": self.fake.found()})
        self.assertNotIn("stream_failed", [e["type"] for e in events])

    def test_a_cursor_declared_a_string_or_disagreeing_with_the_chain_is_a_type_mismatch(self):
        for columns, cursor_type in (((("id", "number"), ("updated_at", "string")), None), ((("id", "number"), ("updated_at", "timestamp")), "number")):
            events, _, _ = self.drive(run_input(self.root, streams=[stream_input(columns=columns, cursorType=cursor_type)]), {"orders": self.fake.found()})
            self.assertEqual(events[1]["code"], "type-mismatch", columns)

    def date_run(self, boundary, as_of):
        columns = (("id", "number"), ("updated_at", "date"))
        return run_input(self.root, asOf=as_of, streams=[stream_input(columns=columns, boundary=boundary)])

    def test_a_row_dated_on_the_boundarys_day_that_arrives_after_the_last_asof_is_pulled_by_the_next_run(self):
        # The last run ended at 09:00Z on the 30th, so its boundary is that instant; a row dated the 30th landing at 10:00Z was not in it.
        self.drive(self.date_run("2026-05-30T09:00:00Z", "2026-05-31T12:00:00Z"), {"orders": self.fake.found()})
        low, high = self.fake.pulls[0][1]
        self.assertEqual(low, date(2026, 5, 30))
        self.assertTrue(low <= date(2026, 5, 30) < high)

    def test_a_keyed_timestamp_cursor_and_a_keyless_replace_still_run(self):
        timestamp = run_input(self.root, streams=[stream_input(boundary="2026-05-30T09:00:00Z")])
        events, _, _ = self.drive(timestamp, {"orders": self.fake.found()})
        self.assertEqual([e["type"] for e in events], ["started", "planned", "range_complete", "finished"])
        replace = dlt_sync.Pullable(None, Spec("orders", "replace", (), None), dlt_sync.Facts({}, None, None))
        events, _, _ = self.drive(run_input(self.root, streams=[stream_input()]), {"orders": replace})
        self.assertEqual([e["type"] for e in events], ["started", "planned", "range_complete", "finished"])

    def test_the_incrementals_own_lag_sets_the_start_else_an_hour(self):
        run = run_input(self.root, streams=[stream_input(boundary="2026-05-30T12:00:00Z")])
        for lag, start in ((None, "2026-05-30T11:00:00Z"), (7200, "2026-05-30T10:00:00Z"), (0, "2026-05-30T12:00:00Z")):
            events, _, _ = self.drive(run, {"orders": self.fake.found(lag=lag)})
            self.assertEqual(events[1]["ranges"][0]["from"], start, lag)

    def test_a_date_cursors_lag_is_days_and_a_number_cursors_is_its_own_unit(self):
        columns = (("id", "number"), ("updated_at", "date"))
        run = run_input(self.root, streams=[stream_input(columns=columns, boundary="2026-05-30T09:00:00Z")])
        events, _, _ = self.drive(run, {"orders": self.fake.found(lag=2)})
        self.assertEqual(events[1]["ranges"][0]["from"], "2026-05-28T09:00:00Z")
        run = run_input(self.root, streams=[stream_input(boundary="2026-05-30T09:00:00Z")])
        events, _, _ = self.drive(run, {"orders": self.fake.found(lag=2)})
        self.assertEqual(events[1]["ranges"][0]["from"], "2026-05-30T08:59:58Z")  # a timestamp's lag is seconds

    def test_dlts_files_are_in_the_dlt_directory_the_host_made_and_home_is_a_fresh_temporary_directory(self):
        seen = {}
        os.environ["HOME"] = "/operator"
        self.start_cwd = os.getcwd()
        system_tmp = tempfile.gettempdir()  # before the run points TMPDIR at a directory it deletes

        def pull(found, window, label):
            seen.update(home=os.environ["HOME"], project=os.environ["DLT_PROJECT_DIR"], cwd=os.getcwd(), data=os.environ["DLT_DATA_DIR"], tmp=os.environ["TMPDIR"], dlt=os.path.isdir(os.path.join(self.root, "staging", "dlt")), made=os.path.isdir(os.environ["HOME"]))
            return self.fake.pull(found, window, label)

        run = run_input(self.root, streams=[stream_input(boundary="2026-05-30T00:00:00Z")])
        events, _, _ = self.drive(run, {"orders": self.fake.found()}, pull=pull)
        dlt = os.path.join(self.root, "staging", "dlt")
        self.assertEqual((seen["data"], seen["tmp"], seen["dlt"], seen["made"]), (os.path.join(dlt, "dlt-data"), os.path.join(dlt, "tmp"), True, True))
        # Never the inherited HOME, never under staging, and gone when the child is.
        self.assertNotEqual(seen["home"], "/operator")
        # One directory is HOME, dlt's project directory and the working directory, so no `.dlt/` of an operator's is read from any of them.
        self.assertEqual(os.path.realpath(seen["project"]), os.path.realpath(seen["home"]))
        self.assertEqual(os.path.realpath(seen["cwd"]), os.path.realpath(seen["home"]))
        self.assertEqual(os.getcwd(), self.start_cwd, "the working directory is put back at exit")
        self.assertFalse(seen["home"].startswith(self.root), "HOME is inside the run's directories")
        self.assertEqual(os.path.dirname(seen["home"]), system_tmp)
        self.assertFalse(os.path.exists(seen["home"]))
        self.assertEqual([o["path"] for o in events[2]["objects"]], [os.path.join(self.root, "staging", "out", "orders.r0.1.parquet")])
        self.assertEqual(os.listdir(os.path.join(self.root, "staging", "out")), ["orders.r0.1.parquet"])
        # The host's directory stays; what dlt left in it goes.
        self.assertEqual(os.listdir(dlt), [])

    def test_a_staging_directory_without_the_dlt_and_out_directories_the_host_makes_fails_the_run(self):
        shutil.rmtree(os.path.join(self.root, "staging", "out"))
        events, _, code = self.drive(run_input(self.root), {"orders": self.fake.found()})
        self.assertEqual([e["type"] for e in events], ["started", "finished"])
        self.assertEqual((events[-1]["outcome"], code), ("failed", 1))

    def test_a_range_is_never_staged_outside_out(self):
        def pull(found, window, label):
            path = Path(self.root, "staging", "dlt", f"{label}.parquet")
            path.write_bytes(b"x")
            return [dlt_sync.Staged(path, 1, {"id": "int64", "updated_at": "timestamp[us, tz=UTC]"})]

        events, _, _ = self.drive(run_input(self.root), {"orders": self.fake.found()}, pull=pull)
        self.assertEqual(events[-2]["type"], "stream_failed")
        self.assertNotIn("range_complete", [e["type"] for e in events])

    def test_a_number_cursor_plans_integer_bounds_and_windows(self):
        run = run_input(self.root, streams=[stream_input(columns=(("id", "number"), ("updated_at", "number")), cursorType="number", boundary=1780000000)])
        events, _, _ = self.drive(run, {"orders": self.fake.found()})
        self.assertEqual(events[1]["ranges"], [{"range": 0, "from": 1779996400, "to": int(AS_OF.timestamp())}])
        self.assertEqual(self.fake.pulls[0][1], (1779996400, int(AS_OF.timestamp())))

    def test_the_staging_limit_fails_the_stream_staging_full_and_discards_the_range(self):
        def pull(found, window, label):
            raise dlt_sync.StagingFull()

        events, _, _ = self.drive(run_input(self.root), {"orders": self.fake.found()}, pull=pull)
        self.assertEqual(events[-2], {"type": "stream_failed", "stream": "orders", "range": 0, "code": "staging-full"})

    def test_a_staged_file_that_a_link_carries_out_of_staging_fails_the_range_and_is_not_reported(self):
        outside = Path(self.root, "outside.parquet")
        outside.write_bytes(b"secret")

        def pull(found, window, label):
            link = Path(self.root, "staging", "out", f"{label}.1.parquet")
            link.symlink_to(outside)
            return [dlt_sync.Staged(link, 1, {"id": "int64"})]

        events, _, _ = self.drive(run_input(self.root, streams=[stream_input(boundary="2026-05-30T00:00:00Z")]), {"orders": self.fake.found()}, pull=pull)
        self.assertEqual([e["type"] for e in events], ["started", "planned", "stream_failed", "finished"])
        self.assertEqual(events[2]["code"], "source-error")
        self.assertTrue(outside.exists())  # the link is removed, never what it points at
        self.assertEqual(os.listdir(os.path.join(self.root, "staging", "out")), [])

    def test_a_range_that_fails_a_rule_discards_its_files(self):
        def pull(found, window, label):
            return self.fake.pull(found, window, label, columns={"id": "int64", "x__v_text": "string"})

        events, _, _ = self.drive(run_input(self.root, streams=[stream_input(boundary="2026-05-30T00:00:00Z")]), {"orders": self.fake.found()}, pull=pull)
        self.assertEqual(events[2]["type"], "stream_failed")
        self.assertEqual(os.listdir(os.path.join(self.root, "staging", "out")), [])

    def test_a_date_cursor_staged_as_a_date_is_not_refused_by_the_cursor_check(self):
        run = run_input(self.root, streams=[stream_input(columns=(("id", "number"), ("updated_at", "date")), boundary="2026-05-30T00:00:00Z")])

        def pull(found, window, label):
            return self.fake.pull(found, window, label, columns={"id": "int64", "updated_at": "date32[day]"})

        events, _, _ = self.drive(run, {"orders": self.fake.found()}, pull=pull)
        self.assertEqual([e["type"] for e in events], ["started", "planned", "range_complete", "finished"])
        self.assertEqual(self.fake.pulls[0][1], (date(2026, 5, 29), date(2026, 6, 2)))  # the first from is floored: 23:00 on the 29th

    def test_input_that_breaks_the_contract_fails_the_run_after_the_protocol_line(self):
        events, err, code = self.drive(run_input(self.root, protocol=7), {})
        self.assertEqual(events, [{"type": "started", "version": 3}, {"type": "finished", "outcome": "failed", "code": "source-error"}])
        self.assertEqual(code, 1)
        events, _, _ = self.drive(None, {}, stdin=io.BytesIO(b"{not json\n"))
        self.assertEqual((events[1]["type"], events[1]["outcome"]), ("finished", "failed"))

    def test_a_source_that_cannot_be_opened_fails_the_run_with_the_code_of_its_cause(self):
        def source(run, normalize):
            error = RuntimeError("login with SEKRET-VALUE")
            error.response = types.SimpleNamespace(status_code=401)
            raise error

        events, err, code = self.drive(run_input(self.root), {}, source=source)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "failed", "code": "credential-rejected"})
        self.assertNotIn("SEKRET-VALUE", err)
        self.assertEqual(code, 1)

    def test_a_source_that_is_not_a_built_in_is_never_imported(self):
        for source in ("../shop.py:shop", "builtin:../shop", "builtin:url.py"):
            out = io.StringIO()
            os.environ.update(SECRET_ENV)
            with unittest.mock.patch.object(dlt_sync, "versions", return_value=("1.34.0", "26.0.1")):
                with unittest.mock.patch.object(dlt_sync, "snake_case", return_value=snake):
                    with unittest.mock.patch.object(dlt_sync.importlib.util, "spec_from_file_location", side_effect=AssertionError("imported")):
                        with contextlib.redirect_stderr(io.StringIO()):
                            run = run_input(self.root, source=source, secrets={})
                            del run["credential"]
                            dlt_sync.child_main(io.BytesIO(json.dumps(run).encode() + b"\n"), out)
            self.assertEqual(json.loads(out.getvalue().splitlines()[-1]), {"type": "finished", "outcome": "failed", "code": "source-error"}, source)

    def test_every_network_installs_the_guard_and_only_public_drops_the_proxy_variables(self):
        os.environ["HTTPS_PROXY"] = "http://10.0.0.5:3128"
        with unittest.mock.patch.object(dlt_sync, "install_socket_guard") as guard:
            self.drive(run_input(self.root, network="public"), {"orders": self.fake.found()})
        guard.assert_called_once_with("public", None, frozenset())
        self.assertNotIn("HTTPS_PROXY", os.environ)
        with unittest.mock.patch.object(dlt_sync, "install_socket_guard") as guard:
            os.environ["HTTPS_PROXY"] = "http://10.0.0.5:3128"
            self.drive(run_input(self.root, network="any"), {"orders": self.fake.found()})
        guard.assert_called_once_with("any", None, frozenset())
        self.assertEqual(os.environ["HTTPS_PROXY"], "http://10.0.0.5:3128")

    def test_no_secret_or_setting_reaches_the_environment(self):
        os.environ["DLT_SECRET_1"] = "OTHER-VALUE"
        credential = {"hosts": ["a.example.com"], "auth": {"type": "http_basic"}}
        run = run_input(self.root, settings={"count": 4}, credential=credential, secrets={"username": "DLT_SECRET_0", "password": "DLT_SECRET_1"})
        self.drive(run, {"orders": self.fake.found()})
        self.assertEqual([k for k, v in os.environ.items() if k.startswith(("SOURCES__", "DLT_SECRET_")) or v in ("SEKRET-VALUE", "OTHER-VALUE")], [])

    def test_sync_is_a_subcommand(self):
        self.assertEqual(dlt_sync.build_parser().parse_args(["sync"]).command, "sync")


if __name__ == "__main__":
    unittest.main()
