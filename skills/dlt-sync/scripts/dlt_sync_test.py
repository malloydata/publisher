#!/usr/bin/env python3
"""Tests for dlt_sync's rules and Publisher client. Stdlib only, no dlt or pyarrow: python3 dlt_sync_test.py"""
import contextlib
import http.server
import io
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import types
import unittest
import unittest.mock
from datetime import datetime, timezone
from pathlib import Path

import dlt_sync
from dlt_sync import (
    ApiError,
    Refusal,
    Spec,
    bound_kind,
    check_columns,
    check_pins,
    check_sync_name,
    cursor_kind,
    explain_failure,
    fix_for,
    load_body,
    local_data_path,
    message_cursor,
    parse_bound,
    parse_cursor_max,
    renamed_fields,
    replace_plan,
    resolve_window,
    settle_cursor_kind,
    spec_from_hints,
)

UTC = timezone.utc
NOW = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)


def snake(name):
    return name.lower().replace(" ", "_")


def table(mode="merge", key=("id",), cursor="updated_at", name="orders", **extra):
    columns = {k: {"name": k, "nullable": False, "primary_key": True} for k in key}
    if cursor:
        columns[cursor] = {"name": cursor, "incremental": True}
    return {"name": name, "write_disposition": mode, "columns": columns, **extra}


def load(cursor="updated_at", cursor_max="2026-12-06T10:00:00.000000Z", cursor_type="TIMESTAMP WITH TIME ZONE", row_count=10):
    return {
        "commitMessage": f"dlt-sync r1 orders cursor={cursor}" if cursor else "dlt-sync r1 orders",
        "cursorMax": cursor_max,
        "cursorType": cursor_type,
        "rowCount": row_count,
    }


class PinTests(unittest.TestCase):
    def test_the_pins_pass_silently(self):
        self.assertEqual(check_pins("1.33.0", "26.0.1"), [])

    def test_another_version_warns_and_names_the_pin(self):
        warnings = check_pins("1.32.0", "26.0.1")
        self.assertEqual(len(warnings), 1)
        self.assertIn("1.33.0", warnings[0])

    def test_pyarrow_below_19_is_refused(self):
        with self.assertRaises(Refusal):
            check_pins("1.33.0", "18.1.0")
        self.assertEqual(len(check_pins("1.33.0", "19.0.0")), 1)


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


class SyncNameTests(unittest.TestCase):
    def test_a_credible_sync_name_passes(self):
        check_sync_name("shop_2", "dlt_sync")

    def test_names_credible_would_refuse(self):
        for name in ("Shop", "2shop", "_shop", "a" * 64, "", "has-dash"):
            with self.assertRaises(Refusal, msg=name):
                check_sync_name(name, "dlt_sync")

    def test_reserved_names_and_the_catalogs_own_are_refused(self):
        for name in ("main", "memory", "system", "temp", "information_schema", "pg_catalog", "materialized", "staging", "dlt_sync"):
            with self.assertRaises(Refusal, msg=name):
                check_sync_name(name, "dlt_sync")
        check_sync_name("dlt_sync", "other")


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
        with self.assertRaises(Refusal):
            self.spec(table(key=()))
        with self.assertRaises(Refusal):
            self.spec(table(cursor=None), False)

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

    def test_declared_type_hints_are_listed(self):
        hints = table()
        hints["columns"]["amount"] = {"name": "amount", "data_type": "decimal", "precision": 10, "scale": 2}
        self.assertEqual(dlt_sync.declared_type_hints(hints), ["amount"])
        self.assertEqual(dlt_sync.declared_type_hints(table()), [])


class RenameTests(unittest.TestCase):
    def test_only_changed_names_are_reported(self):
        self.assertEqual(renamed_fields(["id", "Order Id", "ok"], snake), {"Order Id": "order_id"})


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


class WindowTests(unittest.TestCase):
    def window(self, loaded=None, start=None, end=None, cursor="updated_at", initial_value=None):
        return resolve_window(start, end, loaded, cursor, "the table does not exist yet", NOW, initial_value)

    def test_with_no_load_it_starts_at_the_floor_and_says_why(self):
        window = self.window()
        self.assertEqual(window.start, datetime(2000, 1, 1, tzinfo=UTC))
        self.assertEqual(window.end, NOW)
        self.assertIn("the table does not exist yet", window.why)
        self.assertEqual(window.kind, "timestamp")

    def test_it_starts_an_hour_before_the_newest_cursor_max(self):
        window = self.window(load())
        self.assertEqual(window.start, datetime(2026, 12, 6, 9, tzinfo=UTC))
        self.assertEqual((window.kind, window.why), ("timestamp", None))

    def test_integer_cursors_are_unix_seconds_an_hour_back(self):
        window = self.window(load(cursor_max="1767268800", cursor_type="BIGINT"))
        self.assertEqual(window.start, datetime(2026, 1, 1, 11, tzinfo=UTC))
        self.assertEqual(window.kind, "unix_seconds")

    def test_a_date_or_a_naive_timestamp_is_read_as_utc(self):
        self.assertEqual(self.window(load(cursor_max="2026-12-06", cursor_type="DATE")).start, datetime(2026, 12, 5, 23, tzinfo=UTC))
        self.assertEqual(self.window(load(cursor_max="2026-12-06T10:00:00", cursor_type="TIMESTAMP")).start, datetime(2026, 12, 6, 9, tzinfo=UTC))

    def test_a_load_made_with_another_cursor_does_not_count(self):
        window = self.window(load(cursor="modified_at"))
        self.assertEqual(window.start, datetime(2000, 1, 1, tzinfo=UTC))
        self.assertIn("did not use cursor updated_at", window.why)

    def test_a_load_with_no_cursor_name_or_no_cursor_max_does_not_count(self):
        self.assertEqual(self.window(load(cursor=None)).start, datetime(2000, 1, 1, tzinfo=UTC))
        self.assertIn("no cursorMax", self.window(load(cursor_max=None)).why)

    def test_flags_override_the_state(self):
        window = self.window(load(), start="2026-01-01T00:00:00Z", end="2026-02-01T00:00:00Z")
        self.assertEqual((window.start, window.end), (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 2, 1, tzinfo=UTC)))
        self.assertIsNone(window.why)

    def test_an_empty_window_is_refused(self):
        with self.assertRaises(Refusal):
            self.window(start="2026-12-06T12:00:00Z")
        with self.assertRaises(Refusal):
            self.window(load(cursor_max="2026-12-06T13:30:00Z"))

    def test_an_int_initial_value_makes_a_first_run_unix_seconds(self):
        self.assertEqual(self.window(initial_value=0).kind, "unix_seconds")
        self.assertEqual(self.window(initial_value=True).kind, "timestamp")
        self.assertEqual(self.window(initial_value=datetime(2020, 1, 1, tzinfo=UTC)).kind, "timestamp")

    def test_a_start_flag_does_not_hide_the_stored_kind(self):
        window = self.window(load(cursor_max="1767268800", cursor_type="BIGINT"), start="1767225600")
        self.assertEqual((window.kind, window.start), ("unix_seconds", datetime(2026, 1, 1, tzinfo=UTC)))
        self.assertEqual(self.window(load(cursor_max="1767268800", cursor_type="BIGINT"), end="1767268900").kind, "unix_seconds")

    def test_digit_bounds_make_unix_seconds_and_iso_bounds_a_timestamp(self):
        self.assertEqual(self.window(start="1767225600").kind, "unix_seconds")
        self.assertEqual(self.window(start="2026-01-01T00:00:00Z", initial_value=0).kind, "timestamp")

    def test_the_stored_kind_beats_an_initial_value_and_the_initial_value_beats_the_default(self):
        self.assertEqual(self.window(load(), initial_value=0).kind, "timestamp")
        self.assertEqual(self.window(load(cursor_max="1767268800", cursor_type="BIGINT"), initial_value=None).kind, "unix_seconds")

    def test_a_bound_that_contradicts_the_stored_kind_is_refused_naming_both(self):
        with self.assertRaises(Refusal) as refused:
            self.window(load(cursor_max="1767268800", cursor_type="BIGINT"), start="2026-01-01T00:00:00Z")
        self.assertIn("unix seconds", str(refused.exception))
        self.assertIn("ISO 8601", str(refused.exception))
        with self.assertRaises(Refusal):
            self.window(load(), start="1767225600")

    def test_a_stored_load_of_another_cursor_does_not_contradict_a_bound(self):
        self.assertEqual(self.window(load(cursor="modified_at", cursor_type="BIGINT", cursor_max="5"), start="1767225600").kind, "unix_seconds")

    def test_start_and_end_in_different_forms_are_refused(self):
        with self.assertRaises(Refusal):
            self.window(start="1767225600", end="2026-02-01T00:00:00Z")

    def test_bound_kind_validates_each_bound_and_reads_the_form(self):
        self.assertIsNone(bound_kind(None, None))
        self.assertEqual(bound_kind("1767225600", None), "unix_seconds")
        self.assertEqual(bound_kind(None, "2026-02-01T00:00:00Z"), "timestamp")
        with self.assertRaises(Refusal):
            bound_kind("garbage", None)
        with self.assertRaises(Refusal):
            bound_kind(None, "2026-02-01")

    def test_an_empty_bound_and_reversed_bounds_are_refused_before_anything_else(self):
        for start, end in (("", None), (None, ""), ("2026-02-01T00:00:00Z", "2026-01-01T00:00:00Z"), ("1767225600", "1767225600")):
            with self.assertRaises(Refusal, msg=(start, end)):
                bound_kind(start, end)
        self.assertEqual(bound_kind("1767225600", "1767225601"), "unix_seconds")

    def test_settle_cursor_kind_order(self):
        self.assertEqual(settle_cursor_kind("timestamp", None, 0), "timestamp")
        self.assertEqual(settle_cursor_kind(None, "unix_seconds", None), "unix_seconds")
        self.assertEqual(settle_cursor_kind("unix_seconds", "unix_seconds", None), "unix_seconds")
        self.assertEqual(settle_cursor_kind(None, None, 5), "unix_seconds")
        self.assertEqual(settle_cursor_kind(None, None, None), "timestamp")
        with self.assertRaises(Refusal):
            settle_cursor_kind("timestamp", "unix_seconds", None)

    def test_the_cursor_name_is_read_from_the_commit_message(self):
        self.assertEqual(message_cursor("dlt-sync abc orders cursor=updated_at"), "updated_at")
        self.assertIsNone(message_cursor("dlt-sync abc orders"))
        self.assertIsNone(message_cursor("load shop.orders"))
        self.assertIsNone(message_cursor(None))

    def test_cursor_max_parsing(self):
        self.assertEqual(parse_cursor_max("2026-12-06T10:00:00.000000Z", "TIMESTAMP WITH TIME ZONE"), (datetime(2026, 12, 6, 10, tzinfo=UTC), "timestamp"))
        self.assertEqual(parse_cursor_max("100", None)[1], "unix_seconds")

    def test_bounds_follow_the_cursor_type(self):
        moment = datetime(2026, 1, 1, 12, tzinfo=UTC)
        self.assertEqual(dlt_sync.coerce_bound(moment, "unix_seconds"), 1767268800)
        self.assertEqual(dlt_sync.coerce_bound(moment, "timestamp"), moment)


class ReplacePlanTests(unittest.TestCase):
    def test_an_empty_extract_over_100_prior_rows_is_a_row_drop(self):
        with self.assertRaises(Refusal) as refused:
            replace_plan(101, 0, keyed=True)
        self.assertIn("ROW_DROP_GUARD", str(refused.exception))
        with self.assertRaises(Refusal):
            replace_plan(600, 0, keyed=False)

    def test_an_empty_extract_at_100_prior_rows_or_fewer_loads_nothing(self):
        for before in (0, 5, 100):
            plan = replace_plan(before, 0, keyed=True)
            self.assertFalse(plan.load)
            self.assertIsNone(plan.max_deleted)

    def test_a_keyed_replace_sends_the_allowance(self):
        self.assertEqual(replace_plan(50, 3, keyed=True).max_deleted, 100)
        self.assertEqual(replace_plan(1000, 3, keyed=True).max_deleted, 200)
        self.assertEqual(replace_plan(0, 3, keyed=True).max_deleted, 100)

    def test_a_keyless_replace_sends_the_prior_row_count(self):
        plan = replace_plan(120, 120, keyed=False)
        self.assertEqual((plan.load, plan.max_deleted), (True, 120))
        self.assertEqual(replace_plan(0, 5, keyed=False).max_deleted, 0)

    def test_a_keyless_net_shrink_past_the_allowance_is_a_row_drop(self):
        replace_plan(200, 100, keyed=False)
        with self.assertRaises(Refusal):
            replace_plan(201, 100, keyed=False)
        replace_plan(1000, 800, keyed=False)
        with self.assertRaises(Refusal):
            replace_plan(1000, 799, keyed=False)


class LoadBodyTests(unittest.TestCase):
    merge = Spec("orders", "merge", ("id", "line"), "updated_at")
    replace = Spec("products", "replace", (), None)

    def test_a_merge_body_has_the_fields_in_order_and_a_cursor(self):
        body = load_body(self.merge, ["/lake/b.parquet", "/lake/a.parquet"], "r1", None)
        self.assertEqual(list(body), ["mode", "key", "objects", "commitMessage", "cursor"])
        self.assertEqual(body["objects"], ["/lake/b.parquet", "/lake/a.parquet"])
        self.assertEqual(body["commitMessage"], "dlt-sync r1 orders cursor=updated_at")

    def test_a_keyless_replace_body_has_no_key_and_the_guard(self):
        body = load_body(self.replace, ["/lake/p.parquet"], "r1", 7)
        self.assertEqual(list(body), ["mode", "objects", "commitMessage", "maxDeletedRows"])
        self.assertEqual((body["mode"], body["maxDeletedRows"], body["commitMessage"]), ("replace", 7, "dlt-sync r1 products"))

    def test_the_idempotency_key_is_per_run_and_stream(self):
        self.assertEqual(dlt_sync.idempotency_key("r1", self.merge), "r1:orders")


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
        self.assertIn("--start as digits", refusal.fix)
        self.assertNotIn("add_map", refusal.fix)

    def test_a_datetime_cursor_against_int_bounds_says_to_give_iso_bounds(self):
        refusal = self.coercion("'>' not supported between instances of 'int' and 'datetime.datetime'")
        self.assertIn("ISO 8601", refusal.fix)
        self.assertNotIn("initial_value=0", refusal.fix)

    def test_a_text_cursor_gets_the_add_map_fix(self):
        refusal = self.coercion("'>' not supported between instances of 'datetime.datetime' and 'str'")
        self.assertIn("add_map", refusal.fix)

    def test_a_contract_failure_says_a_column_changed_type(self):
        chain = [("PipelineStepFailed", "x"), ("NormalizeJobFailed", "failed\nIn Table: `var` Column: `id__v_text`. Contract on `data_type` with mode `freeze` is violated")]
        self.assertIn("changed type within this run", str(explain_failure(chain)))

    def test_anything_else_is_named_by_class(self):
        self.assertIn("ValueError: boom", str(explain_failure([("PipelineStepFailed", "outer"), ("ValueError", "boom")])))
        self.assertIn("dlt failed", str(explain_failure([])))

    def test_a_generic_failure_and_a_partial_load_share_one_fix(self):
        self.assertEqual(explain_failure([("OSError", "No space left on device")]).fix, dlt_sync.RERUN_FIX)


class FixTests(unittest.TestCase):
    def error(self, reason, detail=None):
        return ApiError(422, reason, "m", detail)

    def test_a_type_change_names_the_column_and_both_types(self):
        fix = fix_for(self.error("LOAD_COLUMN_MISMATCH", {"column": "total", "tableType": "DOUBLE", "loadType": "VARCHAR", "violation": "type_change"}))
        self.assertIn("`total` is DOUBLE in the table and VARCHAR", fix)
        self.assertIn("reset", fix)

    def test_every_violation_has_a_fix_and_no_detail_has_a_generic_one(self):
        for violation in ("null_key", "missing_key", "missing_cursor", "cursor_type", "reserved_name", "case_collision", "no_columns", "not_null", "missing_column", "other"):
            self.assertTrue(fix_for(self.error("LOAD_COLUMN_MISMATCH", {"violation": violation})), violation)
        self.assertTrue(fix_for(self.error("LOAD_COLUMN_MISMATCH")))

    def test_a_null_in_a_not_null_column_and_a_missing_column_have_their_own_fixes(self):
        fixes = {v: fix_for(self.error("LOAD_COLUMN_MISMATCH", {"violation": v})) for v in ("not_null", "missing_column")}
        self.assertNotEqual(fixes["not_null"], fixes["missing_column"])
        self.assertIn("every row a value", fixes["not_null"])
        self.assertIn("add it back", fixes["missing_column"])

    def test_a_type_change_against_a_null_table_type_does_not_say_none(self):
        fix = fix_for(self.error("LOAD_COLUMN_MISMATCH", {"column": "doc", "tableType": None, "loadType": "JSON", "violation": "type_change"}))
        self.assertNotIn("None", fix)
        self.assertIn("make it one type across this run's rows in an add_map", fix)
        self.assertIn("cannot widen it to JSON: `reset` the sync", fix)

    def test_the_lost_files_conflict_destination_and_key_refusals_say_what_to_do(self):
        expected = {
            "LOAD_FILES_LOST": "drop that table (`DELETE /catalogs/<c>/schemas/<s>/tables/<t>` on the admin API) or `reset` the sync",
            "LOAD_CONFLICT": "run again",
            "SCHEMA_IS_DESTINATION": "another sync name",
            "TABLE_OWNED_ELSEWHERE": "the admin API's table DELETE does not check whether a package serves it",
            "IDEMPOTENCY_KEY_REUSED": "new run gets new keys",
            "LOAD_IN_PROGRESS": "still running on the server: wait for it, then run again",
        }
        for reason, words in expected.items():
            self.assertIn(words, fix_for(self.error(reason)), reason)

    def test_each_documented_refusal_has_a_fix(self):
        for reason in ("LOAD_DELETE_LIMIT_EXCEEDED", "OBJECT_UNREADABLE", "OBJECT_OUTSIDE_DATA_PATH", "LOAD_TOO_LARGE", "LOAD_BUSY", "CATALOG_DATABASE_NOT_CONFIGURED"):
            self.assertTrue(fix_for(self.error(reason)), reason)
        self.assertIsNone(fix_for(self.error("SOMETHING_ELSE")))


class FailedJobReasonTests(unittest.TestCase):
    def info(self, *messages, jobs=True):
        failed = [types.SimpleNamespace(failed_message=m) for m in messages]
        return types.SimpleNamespace(load_packages=[types.SimpleNamespace(jobs={"failed_jobs": failed} if jobs else {})])

    def test_the_stage_wrapper_is_stripped_and_the_cause_kept(self):
        message = "Traceback\ndlt.common.destination.exceptions.DestinationTerminalException: FileNotFoundError: gone.parquet"
        self.assertEqual(dlt_sync.failed_job_reason(self.info(message)), "FileNotFoundError: gone.parquet")

    def test_a_long_cause_is_cut_and_a_package_without_failed_jobs_reads_empty(self):
        self.assertEqual(dlt_sync.failed_job_reason(self.info("x" * 400)), "x" * 297 + "...")
        self.assertEqual(dlt_sync.failed_job_reason(self.info(jobs=False)), "")


class StagingTests(unittest.TestCase):
    def test_staging_is_under_a_directory_no_schema_can_be_named(self):
        self.assertEqual(dlt_sync.staging_dir("/lake", "shop"), Path("/lake/dlt-sync-staging/shop"))
        self.assertEqual(dlt_sync.staging_dir("/lake", "shop", "r1"), Path("/lake/dlt-sync-staging/shop/r1"))
        self.assertIsNone(re.fullmatch(r"[a-z_][a-z0-9_]*", dlt_sync.STAGING_DIR))  # the pattern Publisher's schema names must match


class SettingsTests(unittest.TestCase):
    def test_the_environment_pins_failed_jobs_to_raise_and_the_load_timeout_clears_publishers(self):
        self.assertEqual(dlt_sync.DLT_ENV["LOAD__RAISE_ON_FAILED_JOBS"], "true")
        self.assertGreater(dlt_sync.LOAD_TIMEOUT, 600)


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


class UniqueStreamsTests(unittest.TestCase):
    @staticmethod
    def planned(*pairs):
        return [(types.SimpleNamespace(name=name), spec_from_hints(table(name=stream), snake, True), None) for name, stream in pairs]

    def test_two_resources_with_one_table_name_are_refused_naming_both(self):
        with self.assertRaises(Refusal) as refused:
            dlt_sync.check_unique_streams(self.planned(("orders_a", "orders"), ("orders_b", "orders")))
        self.assertIn("'orders_a'", str(refused.exception))
        self.assertIn("'orders_b'", str(refused.exception))
        self.assertIn("orders", str(refused.exception))

    def test_resources_that_normalize_to_one_name_are_refused_the_same_way(self):
        with self.assertRaises(Refusal):
            dlt_sync.check_unique_streams(self.planned(("Order Items", "Order Items"), ("order_items", "order_items")))

    def test_distinct_streams_pass(self):
        dlt_sync.check_unique_streams(self.planned(("a", "orders"), ("b", "products")))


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
        self.assertNotIn("Credible may refuse", self.report(201, {"columnsWidened": []}, said))

    def test_a_replace_prints_no_cursor_max(self):
        self.assertNotIn("cursorMax", self.report(201, {"cursorMax": None, "columnsWidened": []}, set()))
        self.assertIn("cursorMax 2026-01-01", self.report(201, {"cursorMax": "2026-01-01", "columnsWidened": []}, set()))

    def test_a_200_is_no_change(self):
        self.assertIn("no change", self.report(200, {}, set()))


class RunGuardedTests(unittest.TestCase):
    def guarded(self, step):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            return dlt_sync.run_guarded("orders", step), err.getvalue()

    def test_a_clean_step_does_not_fail(self):
        self.assertEqual(self.guarded(lambda: None), (False, ""))

    def test_a_lost_reply_reading_a_tables_state_fails_that_stream_with_its_fix(self):
        with FakeAdmin(["drop"]) as admin:
            failed, err = self.guarded(lambda: dlt_sync.read_state(admin, "c", "s", "orders"))
        self.assertTrue(failed)
        self.assertIn("stream orders: no reply from Publisher", err)
        self.assertIn("fix: run again", err)

    def test_a_filesystem_error_fails_that_stream(self):
        def step():
            raise PermissionError("denied")

        failed, err = self.guarded(step)
        self.assertTrue(failed)
        self.assertIn("stream orders: denied", err)

    def test_a_refusal_and_a_publisher_error_still_fail_with_their_fixes(self):
        def refuse():
            raise Refusal("no", "do this")

        def api():
            raise ApiError(409, "LOAD_CONFLICT", "m", {"k": 1})

        self.assertIn("fix: do this", self.guarded(refuse)[1])
        failed, err = self.guarded(api)
        self.assertTrue(failed)
        self.assertIn("409 LOAD_CONFLICT", err)
        self.assertIn("detail", err)

    def test_the_streams_after_a_failed_one_still_run(self):
        ran = []

        def lose():
            raise dlt_sync.LostReply("x")

        with contextlib.redirect_stderr(io.StringIO()):
            outcomes = [dlt_sync.run_guarded(name, step) for name, step in (("a", lose), ("b", lambda: ran.append("b")))]
        self.assertEqual((outcomes, ran), ([True, False], ["b"]))


class SyncStreamTests(unittest.TestCase):
    def test_a_replace_over_a_table_that_lists_no_load_is_refused_before_extracting(self):
        replies = [(200, {"columns": [{"name": "id", "type": "BIGINT"}]}), (200, {"items": []})]
        args = types.SimpleNamespace(catalog="c", start=None, end=None)
        spec = Spec("tags", "replace", (), None)
        with FakeAdmin(replies) as admin, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(Refusal) as refused:
                dlt_sync.sync_stream(None, spec, None, args, admin, "s", "r1", Path("/x"), Path("/y"), snake, set())
        self.assertIn("lists no load", str(refused.exception))
        self.assertIn("reset s", refused.exception.fix)


class ResetTests(unittest.TestCase):
    def reset(self, replies, lake=None):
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
            self.assertFalse(Path(lake, "dlt-sync-staging", "shop").exists())
            self.assertTrue(other.exists())
            self.assertTrue(all(directory.exists() for directory in table_files), "a table named staging.shop keeps its files")
            self.assertEqual(out.strip(), "dropped sync shop: its tables are gone; the next run starts from scratch")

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
            with unittest.mock.patch.object(dlt_sync.shutil, "rmtree", side_effect=PermissionError("denied")):
                code, out, err, _ = self.reset([(200, {"dataPath": lake}), (200, {})])
            self.assertEqual(code, 0)
            self.assertIn("dropped sync shop", out)
            self.assertIn(str(Path(lake, "dlt-sync-staging", "shop")), err)
            self.assertIn("denied", err)

    def test_reset_on_a_remote_catalog_just_drops_the_sync(self):
        code, out, _, requests = self.reset([(200, {"dataPath": "s3://b/p"}), (200, {})])
        self.assertEqual((code, [r[0] for r in requests]), (0, ["GET", "DELETE"]))


class RemoveStagedTests(unittest.TestCase):
    def test_a_file_that_will_not_unlink_is_a_warning_naming_it_and_the_rest_still_go(self):
        with tempfile.TemporaryDirectory() as lake:
            stuck, gone = Path(lake, "t.1.parquet"), Path(lake, "t.2.parquet")
            gone.write_text("x")
            err = io.StringIO()
            real = Path.unlink

            def unlink(path, missing_ok=False):
                if path == stuck:
                    raise PermissionError("denied")
                return real(path, missing_ok=missing_ok)

            staged = [dlt_sync.Staged(stuck, 1, {}), dlt_sync.Staged(gone, 1, {})]
            with unittest.mock.patch.object(Path, "unlink", unlink), contextlib.redirect_stderr(err):
                dlt_sync.remove_staged(staged)
            self.assertIn(str(stuck), err.getvalue())
            self.assertFalse(gone.exists())


class MainTests(unittest.TestCase):
    def test_stdout_is_line_buffered_so_errors_do_not_print_before_their_headers(self):
        stdout = io.TextIOWrapper(io.BytesIO())
        with unittest.mock.patch.object(stdout, "reconfigure", wraps=stdout.reconfigure) as reconfigure, unittest.mock.patch.object(sys, "stdout", stdout), contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(dlt_sync.main(["check", "x.py:y", "--start", ""]), 1)
        reconfigure.assert_called_once_with(line_buffering=True)
        self.assertIn("is not a bound", err.getvalue())


class DataPathTests(unittest.TestCase):
    def test_a_trailing_slash_is_dropped_and_a_scheme_is_refused(self):
        self.assertEqual(local_data_path("/home/me/.dlt-sync/dlt_sync/"), "/home/me/.dlt-sync/dlt_sync")
        for recorded in ("s3://bucket/prefix", "gs://b/p", "file:///tmp/x"):
            with self.assertRaises(Refusal, msg=recorded):
                local_data_path(recorded)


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
            except (ApiError, Refusal) as error:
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
        self.assertIsInstance(result, ApiError)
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

    def test_the_newest_load_follows_an_empty_page_with_a_cursor(self):
        replies = [(200, {"items": [], "nextCursor": "a b"}), (200, {"items": [], "nextCursor": "c"}), (200, {"items": [{"id": "L"}]})]
        fake = FakeAdmin(replies)
        with fake as admin:
            self.assertEqual(dlt_sync.newest_load(admin, "/t"), {"id": "L"})
        self.assertEqual([r[1] for r in fake.requests], ["/api/v0/t/loads?limit=1", "/api/v0/t/loads?limit=1&after=a%20b", "/api/v0/t/loads?limit=1&after=c"])

    def test_no_load_at_all_is_none(self):
        with FakeAdmin([(200, {"items": []})]) as admin:
            self.assertIsNone(dlt_sync.newest_load(admin, "/t"))

    def test_a_missing_table_has_no_state_and_an_existing_one_has_its_columns(self):
        with FakeAdmin([(404, {"code": 404, "message": "m", "reason": "TABLE_NOT_FOUND"})]) as admin:
            state = dlt_sync.read_state(admin, "c", "s", "t")
        self.assertEqual((state.exists, state.columns, state.load), (False, (), None))
        replies = [(200, {"columns": [{"name": "id", "type": "BIGINT"}]}), (200, {"items": [{"rowCount": 3}]})]
        with FakeAdmin(replies) as admin:
            state = dlt_sync.read_state(admin, "c", "s", "t")
        self.assertEqual((state.exists, state.columns, state.load), (True, ("id",), {"rowCount": 3}))

    def test_a_dropped_tables_old_loads_are_not_read(self):
        fake = FakeAdmin([(404, {"code": 404, "message": "m", "reason": "TABLE_NOT_FOUND"})])
        with fake as admin:
            dlt_sync.read_state(admin, "c", "s", "t")
        self.assertEqual(len(fake.requests), 1)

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


class ImportTests(unittest.TestCase):
    def test_importing_the_module_does_not_load_dlt_or_pyarrow(self):
        code = "import sys, dlt_sync; sys.exit(any(m in sys.modules for m in ('dlt', 'pyarrow')))"
        result = subprocess.run([sys.executable, "-c", code], cwd=os.path.dirname(os.path.abspath(__file__)))
        self.assertEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main()
