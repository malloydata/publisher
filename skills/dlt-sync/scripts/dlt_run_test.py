#!/usr/bin/env python3
"""`dlt_sync.py run` against a fake Publisher: a local HTTP stub that answers the admin and serving routes the driver calls.

The driver's rules need only the standard library; the command-line tests also need dlt and pyarrow at their pins and skip without them:
python3 -m unittest dlt_run_test
"""
import contextlib
import http.server
import importlib.util
import io
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import unittest.mock
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import dlt_sync
from dlt_sync import Refusal, Spec
from dlt_sync_test import FakeSource

try:
    import dlt
    import pyarrow  # noqa: F401

    DLT_AT_PINS = {"dlt": dlt.__version__, "pyarrow": pyarrow.__version__} == dlt_sync.PINS
except ImportError:
    DLT_AT_PINS = False

UTC = timezone.utc
SCRIPTS = Path(__file__).resolve().parent
EXAMPLE = SCRIPTS.parent / "assets" / "example_source.py"
NOW = datetime(2026, 6, 1, 12, tzinfo=UTC)
COUNTS = {"rowsInserted": 2, "rowsReplaced": 0, "rowsUnchanged": 0, "rowsDeleted": 0, "rowsStale": 0, "rowCount": 2}


class FakePublisher:
    """The admin API and the serving API's `sqlQuery`, as far as `run` uses them.

    `tables` maps (sync, stream) to {"columns": {name: type}, "rows": n, "cursor_max": text}; the admin table read answers a rowCount that is
    deliberately wrong, as the real one is after a rewrite. A load that commits is recorded in `loads`; a key sent again replays its first answer."""

    def __init__(self, data_path, tables=None):
        self.data_path = str(data_path)
        self.tables = tables or {}
        self.requests = []  # (method, path, Idempotency-Key, body)
        self.loads = []  # the loads that committed
        self.answers = {}  # Idempotency-Key to (body, status, reply)
        self.refuse = {}  # (stream, range) to the (status, reply) its load answers instead; a range of None is any range of the stream
        self.lose_reply = set()  # keys whose first answer is a closed connection, after the commit
        self.sql = []
        self.listing = []  # what `GET .../loads` lists, newest first
        self.sql_status = 200
        self.connection = {"name": "lake", "type": "ducklake", "ducklakeConnection": {"catalog": {"metadataSchema": "dlt_sync"}}}  # what the serving API's connection read answers
        self.rows_in_objects = None  # reads the objects at the moment of the load, when set
        self.columns_in_objects = None  # their columns, as {name: [values]}, when set
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def handle_any(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                outer.requests.append((self.command, self.path, self.headers.get("Idempotency-Key"), body))
                try:
                    status, payload = outer.route(self.command, self.path.split("?")[0], self.headers.get("Idempotency-Key"), body)
                except ConnectionAbortedError:
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = do_PUT = do_DELETE = handle_any

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)  # a short poll, so stopping it is quick
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}/api/v0"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(10)

    def route(self, method, path, key, body):
        if path == "/api/v0/catalogs/dlt_sync":
            return 200, {"name": "dlt_sync", "dataPath": self.data_path}
        if method == "PUT" and re.fullmatch(r"/api/v0/catalogs/dlt_sync/schemas/\w+", path):
            return 201, {}
        found = re.fullmatch(r"/api/v0/catalogs/dlt_sync/schemas/(\w+)/tables/(\w+)(/loads)?", path)
        if found:
            sync, stream, loads = found.groups()
            if method == "POST" and loads:
                return self.load(sync, stream, key, body)
            if loads:
                return 200, {"items": self.listing}
            table = self.tables.get((sync, stream))
            if table is None:
                return 404, {"reason": "TABLE_NOT_FOUND", "message": "no such table"}
            return 200, {"schema": sync, "name": stream, "partitionedBy": [], "rowCount": table["rows"] + 3, "columns": [{"name": n, "type": t} for n, t in table["columns"].items()]}
        found = re.fullmatch(r"/api/v0/environments/([\w-]+)/connections/(\w+)", path)
        if found:
            if self.connection is None:
                return 404, {"reason": "CONNECTION_NOT_FOUND", "message": "no such connection"}
            return 200, self.connection
        found = re.fullmatch(r"/api/v0/environments/([\w-]+)/connections/(\w+)/sqlQuery", path)
        if found:
            self.sql.append(body["sqlStatement"])
            if self.sql_status != 200:
                return self.sql_status, {"message": "Upstream connection error."}
            table = next((t for (sync, stream), t in self.tables.items() if f'"{sync}"."{stream}"' in body["sqlStatement"]), None)
            row = {"n": str(table["rows"])}
            if "cursor_max" in body["sqlStatement"]:
                row = {"cursor_max": table.get("cursor_max"), **row}
            return 200, {"data": json.dumps({"rows": [row], "totalRows": 1}), "queryCorrelationId": None}
        return 404, {"reason": "NOT_FOUND", "message": path}

    def load(self, sync, stream, key, body):
        if key in self.answers:
            first_body, status, reply = self.answers[key]
            if first_body != body:
                return 409, {"reason": "IDEMPOTENCY_KEY_REUSED", "message": "the key was used for a different request"}
            return status, reply
        index = int(key.rsplit(":r", 1)[1]) if ":r" in key else -1
        refused = self.refuse.get((stream, index)) or self.refuse.get((stream, None))
        if refused:
            return refused
        if self.rows_in_objects is not None or self.columns_in_objects is not None:
            # Read only files under the test's own directory, as the real server reads only its allowed paths.
            root = os.path.realpath(os.path.dirname(self.data_path))
            objects = [os.path.realpath(path) for path in body["objects"]]
            if not all(path.startswith(root + os.sep) for path in objects):
                return 400, {"reason": "INVALID_REQUEST", "message": "an object outside the test's directory"}
        if self.rows_in_objects is not None:
            self.rows_in_objects.append((stream, [(os.path.exists(path), self.object_rows(path)) for path in objects]))
        if self.columns_in_objects is not None:
            self.columns_in_objects.append((stream, [self.object_columns(path) for path in objects]))
        reply = {**COUNTS, "mode": body["mode"], "id": str(uuid.uuid4()), "snapshotId": len(self.loads) + 2, "committedAt": "2026-06-01T12:00:00Z", "cursorMax": None, "columnsWidened": []}
        if body["mode"] == "merge":
            reply["cursorMax"] = "2025-01-01T09:00:00.000000Z"
        self.loads.append((sync, stream, key, body))
        self.listing.insert(0, {**reply, "commitMessage": body["commitMessage"], "author": body.get("author")})
        self.answers[key] = (body, 201, reply)
        table = self.tables.setdefault((sync, stream), {"columns": {}, "rows": 0})
        table["rows"] += 2
        if key in self.lose_reply:
            self.lose_reply.discard(key)
            raise ConnectionAbortedError()
        return 201, reply

    @staticmethod
    def object_columns(path):
        import pyarrow.parquet as pq

        table = pq.read_table(path)
        return {name: table.column(name).to_pylist() for name in table.column_names}, {field.name: str(field.type) for field in table.schema}

    @staticmethod
    def object_rows(path):
        try:
            import pyarrow.parquet as pq

            return pq.ParquetFile(path).metadata.num_rows
        except Exception:  # noqa: BLE001 - the stand-in files of the unit tests are not Parquet
            return None


def inherited_env(**env):
    """The environment a `run` subprocess starts with: this process's, less any source settings, so a developer's own SOURCES__ variables cannot change what a fixture yields."""
    return {**{name: value for name, value in os.environ.items() if not name.startswith("SOURCES__")}, **env}


def child_run(root, streams, as_of=NOW, secrets=None):
    return dlt_sync.ChildRun(as_of, "any", "shop.py:shop", {}, secrets or {"token": "SEKRET-VALUE"}, os.path.join(root, "sources"), os.path.join(root, "staging"), 10**9, tuple(streams))


class Namespace:
    catalog, environment, connection = "dlt_sync", "dlt-sync", "lake"


class RunTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = os.path.realpath(self.tmp.name)
        self.fake_source = FakeSource(self.root)
        self.publisher = FakePublisher(Path(self.root, "lake"))
        self.addCleanup(self.publisher.stop)
        self.args = Namespace()
        self.args.admin = self.args.api = self.publisher.base

    def admin(self):
        return dlt_sync.Admin(self.publisher.base)

    def table(self, sync="shop", stream="orders", rows=4, cursor_max="2025-01-01 06:00:00+00", cursor="updated_at", kind="TIMESTAMP WITH TIME ZONE"):
        self.publisher.tables[(sync, stream)] = {"columns": {"id": "BIGINT", cursor: kind}, "rows": rows, "cursor_max": cursor_max}

    def state(self, spec=None, now=NOW):
        return dlt_sync.table_state(self.admin(), self.admin(), self.args, "shop", spec or Spec("orders", "merge", ("id",), "updated_at"), now)

    def holds(self, stream, rows):
        """The fake's table for `stream` holds `rows` rows now."""
        self.publisher.tables[("shop", stream)] = {"columns": {}, "rows": rows, "cursor_max": None}

    def drive(self, streams, opened, run_id="run1", states=None, pull=None, secrets=None, budget=None):
        """Drive `run_sync` through `RunEvents` over the fake source, as `run_command` does: its exit status, what it printed and what it said."""
        stage = Path(self.root, "staging", "out")
        states = states or {s.name: dlt_sync.NO_TABLE for s in streams}
        budget = budget or dlt_sync.Budget(10**9)
        events = dlt_sync.RunEvents(self.admin(), self.admin(), self.args, "shop", run_id, stage, states, budget)
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            dlt_sync.run_sync(child_run(self.root, streams, secrets=secrets), events, opened, pull or self.fake_source.pull, budget)
        return events, out.getvalue(), err.getvalue()

    @staticmethod
    def merge_stream(boundary=None, kind="timestamptz", name="orders"):
        return dlt_sync.ChildStream(name, {}, kind, boundary, None)

    def keys(self):
        return [key for method, path, key, _ in self.publisher.requests if method == "POST" and path.endswith("/loads")]


class BoundaryTests(RunTestCase):
    def test_the_boundary_and_the_count_are_read_from_the_table_in_one_statement(self):
        self.table(rows=4)
        state = self.state()
        self.assertEqual((state.rows, state.boundary, state.kind), (4, "2025-01-01T06:00:00Z", "timestamptz"))  # the admin read said 7
        self.assertEqual(len(self.publisher.sql), 1)
        sql = self.publisher.sql[0]
        self.assertEqual(
            sql,
            "SELECT max(\"updated_at\") FILTER (WHERE isfinite(\"updated_at\") AND \"updated_at\" <= TIMESTAMPTZ '2026-06-01 12:00:00+00') AS cursor_max, "
            'count(*) AS n FROM "lake"."shop"."orders"',
        )

    def test_a_load_is_never_the_boundary(self):
        self.table(rows=4)
        self.publisher.listing.insert(0, {"cursorMax": "2031-01-01T00:00:00.000000Z", "rowCount": 99, "commitMessage": "x"})
        self.assertEqual(self.state().boundary, "2025-01-01T06:00:00Z")

    def test_both_timestamp_forms_read_the_same_instant(self):
        expected = datetime(2025, 1, 1, 6, tzinfo=UTC)
        for text in ("2025-01-01 06:00:00+00", "2025-01-01T06:00:00.000000Z", "2025-01-01T06:00:00+00:00", "2025-01-01 07:00:00+01", "2025-01-01 06:00:00", "2025-01-01 06:00:00.000"):
            self.assertEqual(dlt_sync.parse_instant(text), expected, text)
        self.assertEqual(dlt_sync.parse_instant("2025-01-01 06:00:00.5+00"), expected + timedelta(milliseconds=500))
        self.assertEqual(dlt_sync.cursor_instant("1735711200", "number"), expected)
        self.assertEqual(dlt_sync.cursor_instant("2025-01-01", "date"), datetime(2025, 1, 1, tzinfo=UTC))
        with self.assertRaises(Refusal):
            dlt_sync.parse_instant("yesterday")

    def test_a_table_that_does_not_exist_yet_has_no_boundary_and_is_never_queried(self):
        self.assertEqual(self.state(), dlt_sync.NO_TABLE)
        self.assertEqual(self.publisher.sql, [])

    def test_a_cursor_the_table_lacks_starts_at_the_floor(self):
        self.table(cursor="modified_at")
        state = self.state()
        self.assertEqual((state.rows, state.boundary), (4, None))
        self.assertNotIn("max(", self.publisher.sql[0])

    def test_a_cursor_column_that_cannot_be_one_is_refused_with_the_reset(self):
        self.table(kind="VARCHAR")
        with self.assertRaises(Refusal) as refused:
            self.state()
        self.assertIn("reset shop", refused.exception.fix)

    def test_each_cursor_type_is_capped_by_the_rule_of_its_clock(self):
        stamp = lambda kind: dlt_sync.progress_sql("lake", "shop", "orders", "updated_at", kind, NOW)  # noqa: E731
        self.assertIn("<= TIMESTAMPTZ '2026-06-01 12:00:00+00'", stamp("timestamptz"))
        self.assertIn("<= TIMESTAMP '2026-06-01 00:00:00'", stamp("timestamp"))  # the clock less 12 hours
        self.assertIn("<= DATE '2026-06-01'", stamp("date"))
        number = stamp("number")
        self.assertIn('isfinite("updated_at"::DOUBLE)', number)
        self.assertNotIn("<=", number)
        self.assertEqual(dlt_sync.progress_sql("lake", "shop", "products", None, None, NOW), 'SELECT count(*) AS n FROM "lake"."shop"."products"')

    def test_a_row_stamped_in_the_future_never_moves_the_boundary_past_the_clock(self):
        self.assertEqual(dlt_sync.mark_cap("timestamptz", NOW), "TIMESTAMPTZ '2026-06-01 12:00:00+00'")
        self.assertEqual(dlt_sync.mark_cap("timestamp", datetime(2026, 6, 1, 3, tzinfo=UTC)), "TIMESTAMP '2026-05-31 15:00:00'")

    def test_a_connection_name_cannot_break_out_of_its_quotes(self):
        self.assertIn('"la""ke"."shop"', dlt_sync.progress_sql('la"ke', "shop", "orders", None, None, NOW))

    def test_a_refused_read_says_how_to_serve_the_table(self):
        self.table()
        self.publisher.sql_status = 502
        with self.assertRaises(Refusal) as refused:
            self.state()
        self.assertIn("readableSchemas", refused.exception.fix)

    def test_the_boundary_a_stream_plans_from_is_that_table_not_a_load(self):
        self.table(rows=4, cursor_max="2026-05-30 12:00:00+00")
        state = self.state()
        stream = dlt_sync.ChildStream("orders", {}, "timestamptz", state.boundary, None)
        events, _, _ = self.drive([stream], {"orders": FakeSource.found()}, states={"orders": state})
        self.assertEqual(self.fake_source.pulls[0][1][0], datetime(2026, 5, 30, 11, tzinfo=UTC))  # the boundary less the hour's lag
        self.assertEqual(self.keys(), ["run1:orders:r0"])
        self.assertEqual(events.failures, 0)


class LakeIdentityTests(RunTestCase):
    def check(self):
        dlt_sync.check_same_lake(self.admin(), "dlt-sync", "lake", "dlt_sync")

    def test_a_connection_over_the_catalog_run_writes_passes(self):
        self.check()
        self.assertEqual([path for _, path, _, _ in self.publisher.requests], ["/api/v0/environments/dlt-sync/connections/lake"])

    def test_a_connection_over_another_catalog_is_refused_with_how_to_fix_it(self):
        self.publisher.connection["ducklakeConnection"]["catalog"]["metadataSchema"] = "other_lake"
        with self.assertRaises(Refusal) as refused:
            self.check()
        self.assertIn("reads the catalog 'other_lake', not the catalog 'dlt_sync'", str(refused.exception))
        self.assertIn("catalog.metadataSchema is 'dlt_sync'", refused.exception.fix)

    def test_a_connection_with_no_metadata_schema_a_non_ducklake_one_and_a_missing_one_are_refused(self):
        del self.publisher.connection["ducklakeConnection"]["catalog"]["metadataSchema"]
        with self.assertRaisesRegex(Refusal, "reads the default catalog"):
            self.check()
        self.publisher.connection = {"name": "lake", "type": "duckdb"}
        with self.assertRaisesRegex(Refusal, "is not a ducklake connection"):
            self.check()
        self.publisher.connection = None
        with self.assertRaisesRegex(Refusal, "refused the read of connection 'lake'"):
            self.check()


class CommitTests(RunTestCase):
    def test_each_range_is_one_load_under_a_key_of_the_run_the_stream_and_the_range(self):
        events, out, _ = self.drive([self.merge_stream()], {"orders": FakeSource.found()})
        self.assertEqual(self.keys(), [f"run1:orders:r{i}" for i in range(8)])
        sync, stream, key, body = self.publisher.loads[0]
        self.assertEqual((sync, stream), ("shop", "orders"))
        self.assertEqual(body["mode"], "merge")
        self.assertEqual((body["key"], body["cursor"], body["author"]), (["id"], "updated_at", "dlt-sync"))
        self.assertEqual(body["objects"], [os.path.join(self.root, "staging", "out", "orders.r0.1.parquet")])
        self.assertNotIn("maxDeletedRows", body)
        self.assertEqual(body["commitMessage"], "dlt-sync run1 orders r0")
        self.assertEqual(events.failures, 0)
        self.assertIn("dataAsOf 2026-06-01T12:00:00Z", out)  # the run's clock, as the builder stamps it, not cursorMax

    def test_the_key_names_the_run_the_stream_and_the_range(self):
        self.assertEqual(dlt_sync.idempotency_key("abc", "orders", 3), "abc:orders:r3")

    def test_committed_ranges_leave_no_staged_file(self):
        self.drive([self.merge_stream()], {"orders": FakeSource.found()})
        self.assertEqual(os.listdir(os.path.join(self.root, "staging", "out")), [])

    def test_a_range_with_no_rows_sends_nothing(self):
        def pull(found, window, label):
            return []

        _, out, _ = self.drive([self.merge_stream()], {"orders": FakeSource.found()}, pull=pull)
        self.assertEqual(self.keys(), [])
        self.assertIn("nothing to load", out)

    def test_a_replace_takes_its_deletion_limit_from_the_exact_row_count(self):
        self.table(stream="products", rows=1000, cursor_max=None, cursor="x")
        state = self.state(Spec("products", "replace", ("sku",), None))
        self.assertEqual(state.rows, 1000)  # the admin read said 1003
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": state})
        body = self.publisher.loads[0][3]
        self.assertEqual((body["mode"], body["maxDeletedRows"], body["key"]), ("replace", 200, ["sku"]))
        self.assertNotIn("cursor", body)
        self.assertEqual(self.keys(), ["run1:products:r0"])

    def test_the_allowance_is_a_fifth_of_the_table_and_never_under_100(self):
        self.assertEqual([dlt_sync.drop_allowance(n) for n in (0, 50, 499, 500, 599, 600, 10_000)], [100, 100, 100, 100, 119, 120, 2000])

    def test_a_keyless_replace_that_edits_every_row_of_a_big_table_and_adds_none_loads(self):
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.holds("products", 10_000)

        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=10_000)

        events, _, _ = self.drive([stream], {"products": FakeSource.found("replace", (), None, stream="products")}, states={"products": dlt_sync.TableState(10_000, None, None, None)}, pull=pull)
        self.assertEqual((events.failures, len(self.publisher.loads)), (0, 1))
        self.assertEqual(self.publisher.loads[0][3]["maxDeletedRows"], 10_000)  # the whole table: Publisher counts an edited row as a delete, and an absent limit is 0

    def test_a_keyless_replace_that_shrinks_10000_rows_to_7000_stops_and_sends_no_load(self):
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.holds("products", 10_000)

        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=7_000)

        events, _, err = self.drive([stream], {"products": FakeSource.found("replace", (), None, stream="products")}, states={"products": dlt_sync.TableState(10_000, None, None, None)}, pull=pull)
        self.assertEqual((events.failures, self.publisher.loads), (1, []))
        self.assertIn("row-drop-guard: the table would shrink from 10000 to 7000 rows, over the allowance of 2000", err)

    def test_a_keyed_replace_sends_the_allowance_as_its_limit(self):
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.holds("products", 10_000)

        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=7_000)

        events, _, _ = self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": dlt_sync.TableState(10_000, None, None, None)}, pull=pull)
        self.assertEqual(events.failures, 0)
        self.assertEqual(self.publisher.loads[0][3]["maxDeletedRows"], 2000)  # Publisher refuses the load if more keys than that leave

    def test_a_replace_reads_the_count_again_just_before_its_load(self):
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.holds("products", 1000)
        state = dlt_sync.TableState(1000, None, None)  # what the run read at its start

        def pull(found, window, label):
            self.holds("products", 5000)  # what the table holds when the range is ready: a read before the pull would still see 1000
            return self.fake_source.pull(found, window, label)

        self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": state}, pull=pull)
        self.assertEqual(self.publisher.loads[0][3]["maxDeletedRows"], 1000)  # a fifth of 5000, not of 1000
        self.assertEqual(len(self.publisher.sql), 1)
        self.assertNotIn("cursor_max", self.publisher.sql[0])

    def test_a_replace_over_a_table_that_does_not_exist_yet_may_delete_at_most_the_floor(self):
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")})
        self.assertEqual(self.publisher.loads[0][3]["maxDeletedRows"], dlt_sync.GUARD_FLOOR)

    def test_a_keyless_replace_may_rewrite_the_whole_table_and_not_shrink_it_past_the_guard(self):
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        state = dlt_sync.TableState(50, None, None)
        self.holds("products", 50)
        self.drive([stream], {"products": FakeSource.found("replace", (), None, stream="products")}, states={"products": state})
        self.assertEqual(self.publisher.loads[0][3]["maxDeletedRows"], 50)
        self.publisher.loads.clear()
        self.holds("products", 5000)
        events, _, err = self.drive([stream], {"products": FakeSource.found("replace", (), None, stream="products")}, states={"products": dlt_sync.TableState(5000, None, None)})
        self.assertEqual((self.publisher.loads, events.failures), ([], 1))
        self.assertIn("row-drop-guard", err)

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_empty_replace_empties_the_table_within_the_allowance_and_is_refused_over_it(self):
        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=0)

        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        opened = {"products": FakeSource.found("replace", ("sku",), None, stream="products")}
        self.publisher.tables[("shop", "products")] = {"columns": {"sku": "VARCHAR", "price": "DOUBLE", "added": "TIMESTAMP WITH TIME ZONE"}, "rows": 50, "cursor_max": None}
        loaded = []
        self.publisher.rows_in_objects = loaded
        self.publisher.columns_in_objects = []
        events, out, _ = self.drive([stream], opened, states={"products": dlt_sync.TableState(50, None, None)}, pull=pull)
        self.assertEqual((self.keys(), events.failures), (["run1:products:r0"], 0))
        self.assertIn("within the allowance, are removed", out)
        body = self.publisher.loads[0][3]
        self.assertEqual((body["mode"], body["maxDeletedRows"]), ("replace", 100))
        # One object of no rows, typed as the table, which is what empties it.
        self.assertEqual(loaded, [("products", [(True, 0)])])
        (_, objects), = self.publisher.columns_in_objects
        self.assertEqual(objects[0][1], {"sku": "string", "price": "double", "added": "timestamp[us, tz=UTC]"})
        # A table already empty has nothing to empty.
        self.publisher.loads.clear()
        self.publisher.tables[("shop", "products")]["rows"] = 0
        events, out, _ = self.drive([stream], opened, states={"products": dlt_sync.TableState(0, None, None)}, pull=pull, run_id="run2")
        self.assertEqual((self.publisher.loads, events.failures), ([], 0))
        self.assertIn("the extract is empty and so is the table", out)
        self.holds("products", 5000)
        events, _, err = self.drive([stream], opened, states={"products": dlt_sync.TableState(5000, None, None)}, pull=pull, run_id="run3")
        self.assertEqual((self.publisher.loads, events.failures), ([], 1))
        self.assertIn("row-drop-guard", err)

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_empty_replace_leaves_the_staging_budget_as_it_found_it(self):
        budget = dlt_sync.Budget(10**9)

        def pull(found, window, label):
            files = self.fake_source.pull(found, window, label, rows=0)
            for staged in files:
                budget.reserve(budget.size_of(staged.path))  # as the child's own staging reserves what it writes
            return files

        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.publisher.tables[("shop", "products")] = {"columns": {"sku": "VARCHAR"}, "rows": 5, "cursor_max": None}
        events, _, err = self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": dlt_sync.TableState(5, None, None)}, pull=pull, budget=budget)
        self.assertEqual((events.failures, budget.used), (0, 0), err)

    def test_a_staged_file_that_will_not_go_keeps_its_bytes_reserved(self):
        budget = dlt_sync.Budget(10**9, used=100, size_of=lambda path: 100)
        events = dlt_sync.RunEvents(self.admin(), self.admin(), self.args, "shop", "run1", Path(self.root, "staging", "out"), {}, budget)
        path = Path(self.root, "staged.parquet")
        path.write_bytes(b"x")
        with unittest.mock.patch.object(Path, "unlink", side_effect=PermissionError("denied")), contextlib.redirect_stderr(io.StringIO()):
            events.remove([{"path": str(path)}])
        self.assertEqual(budget.used, 100)
        events.remove([{"path": str(path)}])
        self.assertEqual(budget.used, 0)

    def test_a_discarded_file_that_will_not_go_is_a_warning_and_keeps_its_bytes_reserved(self):
        budget = dlt_sync.Budget(10**9, used=100, size_of=lambda path: 100)
        path = Path(self.root, "staged.parquet")
        path.write_bytes(b"x")
        with unittest.mock.patch.object(Path, "unlink", side_effect=PermissionError("denied")), contextlib.redirect_stderr(io.StringIO()) as err:
            dlt_sync.discard_staged([path], budget, "the stream failed")  # a failed stream still reports its failure
        self.assertIn("the stream failed, but", err.getvalue())
        self.assertEqual(budget.used, 100)
        dlt_sync.discard_staged([path], budget, "the stream failed")
        self.assertEqual(budget.used, 0)

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_empty_keyless_replace_sends_the_whole_table_as_its_limit(self):
        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=0)

        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.publisher.tables[("shop", "products")] = {"columns": {"sku": "VARCHAR"}, "rows": 40, "cursor_max": None}
        self.drive([stream], {"products": FakeSource.found("replace", (), None, stream="products")}, states={"products": dlt_sync.TableState(40, None, None)}, pull=pull)
        self.assertEqual(self.publisher.loads[0][3]["maxDeletedRows"], 40)

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_empty_replace_keeps_an_integer_column_an_integer(self):
        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=0)

        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        columns = {"sku": "VARCHAR", "big": "BIGINT", "mid": "INTEGER", "small": "SMALLINT", "tiny": "TINYINT", "ubig": "UBIGINT", "umid": "UINTEGER", "usmall": "USMALLINT", "utiny": "UTINYINT"}
        self.publisher.tables[("shop", "products")] = {"columns": columns, "rows": 5, "cursor_max": None}
        self.publisher.columns_in_objects = []
        events, _, err = self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": dlt_sync.TableState(5, None, None)}, pull=pull)
        self.assertEqual(events.failures, 0, err)
        (_, objects), = self.publisher.columns_in_objects
        self.assertEqual(
            objects[0][1],
            {"sku": "string", "big": "int64", "mid": "int32", "small": "int16", "tiny": "int8", "ubig": "uint64", "umid": "uint32", "usmall": "uint16", "utiny": "uint8"},
        )

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_empty_replace_keeps_the_decimal_binary_and_time_columns_a_run_stages(self):
        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=0)

        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        columns = {"sku": "VARCHAR", "price": "DECIMAL(18,3)", "wide": "DECIMAL(38,9)", "bare": "DECIMAL", "raw": "BLOB", "at": "TIME"}
        self.publisher.tables[("shop", "products")] = {"columns": columns, "rows": 5, "cursor_max": None}
        self.publisher.columns_in_objects = []
        events, _, err = self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": dlt_sync.TableState(5, None, None)}, pull=pull)
        self.assertEqual(events.failures, 0, err)
        (_, objects), = self.publisher.columns_in_objects
        self.assertEqual(objects[0][1], {"sku": "string", "price": "decimal128(18, 3)", "wide": "decimal128(38, 9)", "bare": "decimal128(18, 3)", "raw": "binary", "at": "time64[us]"})

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_empty_replace_whose_load_is_refused_releases_the_empty_objects_bytes(self):
        budget = dlt_sync.Budget(10**9)

        def pull(found, window, label):
            files = self.fake_source.pull(found, window, label, rows=0)
            for staged in files:
                budget.reserve(budget.size_of(staged.path))
            return files

        self.publisher.refuse[("products", 0)] = (422, {"reason": "LOAD_DELETE_LIMIT_EXCEEDED", "message": "too many", "detail": {}})
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.publisher.tables[("shop", "products")] = {"columns": {"sku": "VARCHAR"}, "rows": 5, "cursor_max": None}
        events, _, _ = self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": dlt_sync.TableState(5, None, None)}, pull=pull, budget=budget)
        self.assertEqual((events.failures, budget.used), (1, 0))
        self.assertEqual(os.listdir(os.path.join(self.root, "staging", "out")), [])

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_empty_replace_of_a_column_this_tool_did_not_stage_is_refused_with_the_fix(self):
        def pull(found, window, label):
            return self.fake_source.pull(found, window, label, rows=0)

        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        self.publisher.tables[("shop", "products")] = {"columns": {"sku": "STRUCT(a INTEGER)"}, "rows": 5, "cursor_max": None}
        events, _, err = self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")}, states={"products": dlt_sync.TableState(5, None, None)}, pull=pull)
        self.assertEqual((self.publisher.loads, events.failures), ([], 1))
        self.assertIn("cannot be typed", err)

    def test_a_failed_range_ends_its_own_stream_and_no_other(self):
        self.publisher.refuse[("orders", 2)] = (422, {"reason": "LOAD_COLUMN_MISMATCH", "message": "boom", "detail": {"column": "total", "violation": "type_change", "tableType": "DOUBLE", "loadType": "VARCHAR"}})
        products = dlt_sync.ChildStream("products", {}, None, None, None)
        opened = {"orders": FakeSource.found(), "products": FakeSource.found("replace", ("sku",), None, stream="products")}
        events, out, err = self.drive([self.merge_stream(), products], opened)
        self.assertEqual(self.keys(), ["run1:orders:r0", "run1:orders:r1", "run1:orders:r2", "run1:products:r0"])  # a 422 is not resent, and r3 is never sent
        self.assertEqual(events.failures, 1)
        self.assertEqual([load[1] for load in self.publisher.loads], ["orders", "orders", "products"])
        self.assertIn("stream orders stopped at range 2; the ranges before it stay committed (LOAD_COLUMN_MISMATCH)", err)  # Publisher's own reason, not the child's source-error
        self.assertIn("LOAD_COLUMN_MISMATCH", err)
        self.assertIn("`total` is DOUBLE in the table and VARCHAR in this run", err)
        self.assertIn("loaded 2 inserted", out)
        self.assertEqual(os.listdir(os.path.join(self.root, "staging", "out")), ["orders.r2.1.parquet"])  # the failed range's files are kept, the committed ones are gone
        self.assertIn("staged files kept", err)

    def test_a_failed_replace_commits_nothing(self):
        self.publisher.refuse[("products", 0)] = (422, {"reason": "LOAD_DELETE_LIMIT_EXCEEDED", "message": "too many", "detail": {}})
        stream = dlt_sync.ChildStream("products", {}, None, None, None)
        events, _, err = self.drive([stream], {"products": FakeSource.found("replace", ("sku",), None, stream="products")})
        self.assertEqual((self.publisher.loads, events.failures), ([], 1))
        self.assertIn("the replace would delete more rows than the guard allows", err)

    def test_a_server_error_is_sent_once_more_under_the_same_key(self):
        self.publisher.refuse[("orders", 0)] = (503, {"reason": "LOAD_BUSY", "message": "busy"})
        events, _, _ = self.drive([self.merge_stream()], {"orders": FakeSource.found()})
        self.assertEqual(self.keys(), ["run1:orders:r0", "run1:orders:r0"])  # once more, never a third time
        self.assertEqual(events.failures, 1)

    def test_a_load_whose_reply_was_lost_is_answered_by_its_original_result_when_sent_again(self):
        self.publisher.lose_reply.add("k1")
        body = {"mode": "merge", "key": ["id"], "objects": ["/x"], "commitMessage": "m", "cursor": "updated_at"}
        status, load = self.admin().load("/catalogs/dlt_sync/schemas/shop/tables/orders/loads", body, "k1")
        self.assertEqual(status, 201)
        self.assertEqual(self.keys(), ["k1", "k1"])
        self.assertEqual(len(self.publisher.loads), 1)  # committed once, answered twice
        self.assertEqual(load["id"], self.publisher.answers["k1"][2]["id"])

    def test_publisher_is_never_reached_through_a_proxy(self):
        dead = {name: "http://127.0.0.1:1" for name in ("HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy")}
        with unittest.mock.patch.dict(os.environ, {**dead, "NO_PROXY": "", "no_proxy": ""}):  # a machine that lists 127.0.0.1 would pass without the fix
            self.assertEqual(self.admin().get("/catalogs/dlt_sync")["name"], "dlt_sync")

    def test_a_key_sent_with_a_different_body_is_refused(self):
        body = {"mode": "merge", "key": ["id"], "objects": ["/x"], "commitMessage": "m", "cursor": "updated_at"}
        path = "/catalogs/dlt_sync/schemas/shop/tables/orders/loads"
        self.admin().load(path, body, "k1")
        with self.assertRaises(dlt_sync.ApiError) as refused:
            self.admin().load(path, {**body, "objects": ["/y"]}, "k1")
        self.assertEqual(refused.exception.reason, "IDEMPOTENCY_KEY_REUSED")
        self.assertIn("a new run gets new keys", refused.exception.fix)


class DataAsOfTests(RunTestCase):
    def test_a_stream_prints_the_end_of_its_newest_range_as_the_builder_stamps_it_and_how_far_behind_that_is(self):
        self.table(rows=4, cursor_max="2025-01-01 06:00:00+00")
        _, out, _ = self.drive([self.merge_stream("2026-05-31T12:00:00Z")], {"orders": FakeSource.found()}, states={"orders": self.state()})
        # The run's clock, not the newest cursor value the table holds (2025-01-01T09:00:00Z).
        self.assertRegex(out, r"stream orders: dataAsOf 2026-06-01T12:00:00Z, lag \d+ days")

    def test_a_stream_that_stopped_part_way_is_as_of_its_last_committed_range(self):
        self.publisher.refuse[("orders", 2)] = (422, {"reason": "LOAD_COLUMN_MISMATCH", "message": "x", "detail": {}})
        _, out, _ = self.drive([self.merge_stream()], {"orders": FakeSource.found()})
        # Eight ranges are planned and two are in when the third is refused: as of the second's end.
        self.assertIn("stream orders: dataAsOf 2006-08-09T03:00:00Z", out)

    def test_a_failed_stream_prints_none(self):
        self.publisher.refuse[("orders", 0)] = (422, {"reason": "LOAD_COLUMN_MISMATCH", "message": "x", "detail": {}})
        _, out, _ = self.drive([self.merge_stream()], {"orders": FakeSource.found()})
        self.assertNotIn("dataAsOf", out)


class GuardExemptionTests(unittest.TestCase):
    def test_under_public_only_the_publisher_endpoints_are_reached_and_the_floor_still_holds(self):
        # The connect the guard wraps is a recorder, so what reaches it is what the guard let through, and no real address is touched.
        code = (
            "import json, socket, dlt_sync\n"
            "reached, refused = [], []\n"
            "socket.socket.connect = lambda self, address: reached.append(list(address))\n"
            "dlt_sync.install_socket_guard('public', lambda error: refused.append([error.host, error.port, error.floor]), frozenset({('127.0.0.1', 4050), ('169.254.169.254', 80)}))\n"
            "for host, port in (('127.0.0.1', 4050), ('127.0.0.1', 4051), ('169.254.169.254', 80)):\n"
            "    try:\n"
            "        socket.socket().connect((host, port))\n"
            "    except PermissionError:\n"
            "        pass\n"
            "print(json.dumps({'reached': reached, 'refused': refused}))\n"
        )
        result = subprocess.run([sys.executable, "-c", code], cwd=SCRIPTS, capture_output=True, text=True)
        self.assertEqual(json.loads(result.stdout), {"reached": [["127.0.0.1", 4050]], "refused": [["127.0.0.1", 4051, False], ["169.254.169.254", 80, True]]}, result.stderr)

    def test_the_endpoints_resolve_to_their_address_and_port(self):
        self.assertEqual(dlt_sync.endpoint_addresses("http://127.0.0.1:4050/api/v0", "http://127.0.0.1:4000/api/v0"), {("127.0.0.1", 4050), ("127.0.0.1", 4000)})
        self.assertEqual(dlt_sync.endpoint_addresses("https://127.0.0.1/x"), {("127.0.0.1", 443)})
        with self.assertRaises(Refusal):
            dlt_sync.endpoint_addresses("http://does-not-resolve.invalid/x")
        with self.assertRaises(Refusal):
            dlt_sync.endpoint_addresses("http://127.0.0.1:not-a-port/x")

    def test_apply_network_passes_the_allowance_on_only_when_there_is_one(self):
        with unittest.mock.patch.object(dlt_sync, "install_socket_guard") as guard, unittest.mock.patch.dict(os.environ):
            dlt_sync.apply_network("public", None, frozenset({("127.0.0.1", 4000)}))
        guard.assert_called_once_with("public", None, frozenset({("127.0.0.1", 4000)}))
        with unittest.mock.patch.object(dlt_sync, "install_socket_guard") as guard, unittest.mock.patch.dict(os.environ):
            dlt_sync.apply_network("any")
        guard.assert_called_once_with("any", None, frozenset())  # nothing is exempt unless the run names the endpoints

    def test_run_reaches_local_addresses_by_default_and_check_only_public_ones(self):
        parser = dlt_sync.build_parser()
        self.assertEqual(parser.parse_args(["run", "s.py:x"]).network, "any")
        self.assertEqual(parser.parse_args(["check", "s.py:x"]).network, "public")
        run = parser.parse_args(["run", "s.py:x"])
        self.assertEqual((run.admin, run.api, run.environment, run.connection, run.catalog), (dlt_sync.DEFAULT_ADMIN, dlt_sync.DEFAULT_API, "dlt-sync", "lake", "dlt_sync"))


class UntypedStreamTests(RunTestCase):
    def test_a_stream_that_declares_no_types_takes_its_cursor_type_from_the_run(self):
        events, _, _ = self.drive([self.merge_stream("2026-05-30T09:00:00Z")], {"orders": FakeSource.found()})
        self.assertEqual(events.failures, 0)
        events, _, err = self.drive([self.merge_stream(kind=None)], {"orders": FakeSource.found()})
        self.assertEqual(events.failures, 1)
        self.assertIn("type-mismatch", err)

    def test_a_declared_stream_keeps_its_rules(self):
        stream = dlt_sync.ChildStream("orders", {"id": "number"}, "timestamptz", None, None)
        events, _, err = self.drive([stream], {"orders": FakeSource.found()})
        self.assertEqual((events.failures, self.keys()), (1, []))
        self.assertIn("updated_at is not among the declared fields", err)


class SecretTests(RunTestCase):
    """A secret may be any value dlt's config holds: a TOML table of credentials is a dict, a number an int."""

    SECRETS = {"credentials": {"private_key": "PRIVATE-KEY-VALUE", "ids": ["ID-ONE-12345", 424242424]}, "count": 987654321}

    def failing_pull(self, found, window, label):
        if found.spec.stream == "orders":
            raise RuntimeError("upstream refused PRIVATE-KEY-VALUE, ID-ONE-12345, 424242424 and 987654321")
        return self.fake_source.pull(found, window, label)

    def test_the_leaves_of_a_dict_or_list_and_a_number_are_all_kept_out_of_the_output(self):
        self.assertEqual(sorted(dlt_sync.secret_leaves(self.SECRETS.values())), sorted(["PRIVATE-KEY-VALUE", "ID-ONE-12345", "424242424", "987654321"]))
        self.assertEqual(dlt_sync.secret_leaves([None, True, "", {}, [], {"a": {"b": ""}}]), [])
        self.assertEqual(dlt_sync.scrub("a PRIVATE-KEY-VALUE b 987654321 c 424242424", self.SECRETS.values()), "a *** b *** c ***")

    def test_a_short_value_inside_a_table_does_not_blank_every_line_it_appears_in(self):
        table = {"port": 5, "database": "a", "password": "LONG-PASSWORD-VALUE"}
        self.assertEqual(dlt_sync.secret_leaves([table]), ["LONG-PASSWORD-VALUE"])
        self.assertEqual(dlt_sync.scrub("a table of 5 rows in database a: LONG-PASSWORD-VALUE", [table]), "a table of 5 rows in database a: ***")
        self.assertEqual(dlt_sync.scrub("port 5, token ab", ["ab", 5]), "port ***, token ***")  # what dlt declared a secret is kept whatever its length, a number too
        self.assertEqual(dlt_sync.scrub("a 4242 b", [4242]), "a *** b")
        self.assertEqual(dlt_sync.scrub("rows 5 and 12345678", [{"n": 5, "m": 12345678}]), "rows 5 and ***")  # an inner number is not a credential by its key
        self.assertEqual(dlt_sync.scrub("x 5 y a z LONG-PASSWORD-VALUE", ['{"port": 5, "database": "a", "password": "LONG-PASSWORD-VALUE"}']), "x 5 y a z ***")  # a table as JSON text: its short values stay too

    def test_a_short_value_under_a_key_that_names_a_credential_is_redacted(self):
        table = {"port": 5, "database": "a", "password": "pw1"}
        self.assertEqual(dlt_sync.scrub("port 5 db a pw1", [table]), "port 5 db a ***")
        self.assertEqual(dlt_sync.scrub("k9 x1 yy", [{"api_key": "k9"}, {"Private-Key": "x1"}]), "*** *** yy")
        for key in ("passwd", "PWD", "client_secret", "access-token", "apikey", "credentials", "Auth", "bearer", "session_id", "cookie", "signature", "ssh_key"):
            self.assertEqual(dlt_sync.secret_leaves([{key: "z9"}]), ["z9"], key)
        for key in ("port", "database", "user", "host", "keyspace", "monkey", "region"):
            self.assertEqual(dlt_sync.secret_leaves([{key: "z9"}]), [], key)
        self.assertEqual(dlt_sync.secret_leaves([{"credentials": {"inner": ["z9"]}}]), ["z9"])  # a table under a credential key is all credential
        self.assertEqual(dlt_sync.secret_leaves(['{"password": "pw1", "port": 5}']), ['{"password": "pw1", "port": 5}', "pw1"])  # as JSON text too

    @unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
    def test_an_undecorated_source_functions_secret_is_found(self):
        source = Path(self.tmp.name, "plain_vault.py")
        source.write_text("import dlt\n\ndef vault(token: str = dlt.secrets.value, count: int = 3):\n    return []\n")
        spec = importlib.util.spec_from_file_location("plain_vault", source)
        module = importlib.util.module_from_spec(spec)
        sys.modules["plain_vault"] = module
        self.addCleanup(sys.modules.pop, "plain_vault", None)
        spec.loader.exec_module(module)
        with unittest.mock.patch.dict(os.environ, {"SOURCES__VAULT__TOKEN": "TOKEN-VALUE", "SOURCES__VAULT__COUNT": "9"}):
            self.assertEqual(dlt_sync.dlt_secrets(module, "vault"), {"token": "TOKEN-VALUE"})

    def test_text_that_looks_like_a_deeply_nested_table_is_not_parsed_into_a_crash(self):
        self.assertEqual(dlt_sync.scrub("a b", ["[" * 100000]), "a b")

    def test_a_stream_that_fails_with_a_dict_secret_in_its_message_is_redacted_and_the_next_stream_runs(self):
        products = dlt_sync.ChildStream("products", {}, None, None, None)
        opened = {"orders": FakeSource.found(), "products": FakeSource.found("replace", ("sku",), None, stream="products")}
        events, out, err = self.drive([self.merge_stream(), products], opened, pull=self.failing_pull, secrets=self.SECRETS)
        self.assertEqual(events.failures, 1)
        self.assertEqual([load[1] for load in self.publisher.loads], ["products"])
        for leaked in ("PRIVATE-KEY-VALUE", "ID-ONE-12345", "424242424", "987654321"):
            self.assertNotIn(leaked, out + err)
        self.assertIn("upstream refused ***, ***, *** and ***", err)

    def test_anything_unexpected_ends_the_command_as_one_redacted_line_and_never_a_traceback(self):
        err = io.StringIO()
        with unittest.mock.patch.dict(dlt_sync.RUN_SECRETS, {"credentials": {"private_key": "PRIVATE-KEY-VALUE"}}):
            with unittest.mock.patch.object(dlt_sync, "run_command", side_effect=RuntimeError("boom PRIVATE-KEY-VALUE\nsecond line")):
                with contextlib.redirect_stderr(err):
                    self.assertEqual(dlt_sync.main(["run", "s.py:x"]), 1)
        text = err.getvalue()
        self.assertNotIn("PRIVATE-KEY-VALUE", text)
        self.assertNotIn("Traceback", text)
        self.assertEqual(len(text.strip().splitlines()), 2)  # the error line and its fix
        self.assertIn("unexpected failure: RuntimeError: boom ***", text)


class PartialTypeTests(RunTestCase):
    def test_a_stream_whose_columns_are_only_some_of_them_needs_no_key_or_cursor_among_them(self):
        stream = dlt_sync.ChildStream("orders", {"total": "number"}, "timestamptz", None, None, partial=True)
        events, _, _ = self.drive([stream], {"orders": FakeSource.found()})
        self.assertEqual((events.failures, len(self.keys())), (0, 8))

    def test_a_declared_cursor_is_still_one_the_stream_can_be_planned_by(self):
        stream = dlt_sync.ChildStream("orders", {"updated_at": "string"}, None, None, None, partial=True)
        events, _, err = self.drive([stream], {"orders": FakeSource.found()})
        self.assertEqual((events.failures, self.keys()), (1, []))
        self.assertIn("type-mismatch", err)


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
class PartialItemTests(unittest.TestCase):
    """`declared_item` and `rewrite_file` with only some columns declared: the rest stay as their values come."""

    NORMALIZE = staticmethod(lambda name: name.lower())

    def test_a_dict_keeps_its_undeclared_fields_and_converts_the_declared_ones(self):
        item = {"id": 1, "Total": "12.5", "note": {"a": 1}}
        self.assertEqual(dlt_sync.declared_item(item, {"total": "number"}, self.NORMALIZE, True), {"id": 1, "Total": 12.5, "note": {"a": 1}})
        self.assertEqual(dlt_sync.declared_item(item, {"total": "number"}, self.NORMALIZE), {"Total": 12.5})
        with self.assertRaises(Refusal):
            dlt_sync.declared_item({"total": "ten"}, {"total": "number"}, self.NORMALIZE, True)

    def test_an_arrow_batch_keeps_its_undeclared_columns_and_makes_nested_ones_json(self):
        import pyarrow as pa

        batch = pa.RecordBatch.from_pydict({"id": [1, 2], "total": ["1.5", "2"], "lines": [[{"sku": "a"}], []]})
        converted = dlt_sync.declared_item(batch, {"total": "number"}, self.NORMALIZE, True)
        converted = getattr(converted, "data", converted)  # the nested column comes with dlt's hint that it is JSON
        self.assertEqual(converted.schema.names, ["id", "total", "lines"])
        self.assertEqual(converted.column("id").to_pylist(), [1, 2])
        self.assertEqual(converted.column("total").to_pylist(), [1.5, 2.0])
        self.assertEqual(converted.column("lines").to_pylist(), ['[{"sku":"a"}]', "[]"])
        full = dlt_sync.declared_item(batch, {"total": "number"}, self.NORMALIZE)
        self.assertEqual(full.schema.names, ["total"])


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
class RunTypeFlagTests(unittest.TestCase):
    """`run --type` holds the columns it names to their types and leaves every other column as it was."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.publisher = FakePublisher(Path(self.tmp.name, "lake"))
        self.publisher.columns_in_objects = []
        self.addCleanup(self.publisher.stop)

    def run_cli(self, target, *args, **env):
        done = subprocess.run(
            [sys.executable, str(SCRIPTS / "dlt_sync.py"), "run", target, "--admin", self.publisher.base, "--api", self.publisher.base, *args],
            env=inherited_env(HOME=self.tmp.name, **env),
            capture_output=True,
            text=True,
            cwd=self.tmp.name,
        )
        return done.returncode, done.stdout, done.stderr

    def test_a_merge_typed_in_one_column_keeps_the_values_of_every_other(self):
        code, out, err = self.run_cli(f"{EXAMPLE}:shop", "--type", "orders.total=number")
        self.assertEqual(code, 0, out + err)
        (stream, objects), = [(s, o) for s, o in self.publisher.columns_in_objects if s == "orders"]
        columns, types = objects[0]
        self.assertEqual(sorted(columns), ["customer", "id", "lines", "status", "total", "updated_at"])
        self.assertEqual(columns["customer"][:2], ["customer_0", "customer_1"])
        self.assertEqual(columns["status"][:2], ["pending", "shipped"])
        self.assertEqual(columns["id"], list(range(1, 11)))
        self.assertEqual(columns["total"][:2], [10.5, 11.5])
        self.assertEqual(types["total"], "double")
        self.assertIn("lines", columns)  # the nested column is still there, as JSON

    def test_a_column_that_breaks_its_type_fails_its_stream_and_not_the_other(self):
        code, out, err = self.run_cli(f"{EXAMPLE}:shop", "--type", "orders.customer=number")
        self.assertEqual(code, 1)
        self.assertIn("type-mismatch", err)
        self.assertEqual([load[1] for load in self.publisher.loads], ["products"])

    def test_a_number_cursor_named_by_type_plans_the_window_but_is_staged_as_the_integer_it_comes(self):
        source = Path(self.tmp.name, "events.py")
        source.write_text(
            "import dlt\n\n"
            "@dlt.source(name='events')\n"
            "def events():\n"
            "    @dlt.resource(name='events', primary_key='id', write_disposition='merge')\n"
            "    def events(seq=dlt.sources.incremental('seq')):\n"
            "        for i in range(3):\n"
            "            yield {'id': i, 'seq': 1735711200 + i, 'total': i}\n"
            "    return events\n"
        )
        code, out, err = self.run_cli(f"{source}:events", "--type", "events.seq=number", "--type", "events.total=number")
        self.assertEqual(code, 0, out + err)
        (_, objects), = [(s, o) for s, o in self.publisher.columns_in_objects if s == "events"]
        columns, types = objects[0]
        self.assertEqual((types["seq"], columns["seq"]), ("int64", [1735711200, 1735711201, 1735711202]))  # Publisher refuses a DOUBLE cursor
        self.assertEqual(types["total"], "double")  # an ordinary number column is held to its type

    def test_typing_a_column_moves_no_value_of_a_field_dlt_keeps_apart_into_it(self):
        source = Path(self.tmp.name, "shapes.py")
        source.write_text(
            "import dlt\n\n"
            "@dlt.source\n"
            "def shapes():\n"
            "    @dlt.resource(write_disposition='replace')\n"
            "    def ids():\n"
            "        yield [{'user__id': 1}, {'user__id': 2, 'user_id': 3}]\n"
            "    @dlt.resource(write_disposition='replace')\n"
            "    def sums():\n"
            "        yield {'A_b': 2, 'a__b': 1}\n"
            "    return ids, sums\n"
        )
        code, out, err = self.run_cli(f"{source}:shapes", "--type", "ids.user_id=number", "--type", "sums.a_b=number")
        self.assertEqual(code, 0, out + err)
        staged = {stream: objects[0][0] for stream, objects in self.publisher.columns_in_objects}
        self.assertEqual(staged["ids"], {"user__id": [1.0, 2.0], "user_id": [None, 3.0]})
        self.assertEqual(staged["sums"], {"a_b": [2.0], "a__b": [1.0]})

    def leaky_source(self):
        source = Path(self.tmp.name, "leaky.py")
        source.write_text(
            "import dlt\n"
            "from datetime import datetime, timezone\n\n"
            "@dlt.source\n"
            "def leaky(credentials: dict = dlt.secrets.value, token: int = dlt.secrets.value):\n"
            "    @dlt.resource(primary_key='id', write_disposition='merge')\n"
            "    def orders(updated_at=dlt.sources.incremental('updated_at', initial_value=datetime(2000, 1, 1, tzinfo=timezone.utc))):\n"
            "        raise RuntimeError(f\"upstream refused key {credentials['private_key']} and {token}\")\n"
            "        yield {}\n\n"
            "    @dlt.resource(primary_key='sku', write_disposition='replace')\n"
            "    def products():\n"
            "        yield {'sku': 'a'}\n\n"
            "    return orders, products\n"
        )
        return source

    def test_a_dict_secret_in_an_environment_variable_as_json_is_redacted_and_the_next_stream_runs(self):
        source = self.leaky_source()
        code, out, err = self.run_cli(f"{source}:leaky", SOURCES__LEAKY__CREDENTIALS='{"private_key": "PRIVATE-KEY-VALUE"}', SOURCES__LEAKY__TOKEN="987654321")
        self.assertEqual(code, 1, out + err)
        self.assertNotIn("Traceback", err)
        for leaked in ("PRIVATE-KEY-VALUE", "987654321"):
            self.assertNotIn(leaked, out + err)
        self.assertIn("upstream refused key *** and ***", err)
        self.assertEqual([load[1] for load in self.publisher.loads], ["products"])

    def test_a_toml_table_of_credentials_is_redacted_and_the_next_stream_runs(self):
        source = self.leaky_source()
        Path(self.tmp.name, ".dlt").mkdir()
        Path(self.tmp.name, ".dlt", "secrets.toml").write_text('[sources.leaky]\ntoken = 987654321\n\n[sources.leaky.credentials]\nprivate_key = "PRIVATE-KEY-VALUE"\n')
        code, out, err = self.run_cli(f"{source}:leaky")
        self.assertEqual(code, 1, out + err)
        self.assertNotIn("Traceback", err)
        for leaked in ("PRIVATE-KEY-VALUE", "987654321"):
            self.assertNotIn(leaked, out + err)
        self.assertIn("upstream refused key *** and ***", err)
        self.assertEqual([load[1] for load in self.publisher.loads], ["products"])


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
class RunCommandTests(unittest.TestCase):
    """`dlt_sync.py run` end to end over the example source, against the fake Publisher."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.lake = Path(self.tmp.name, "lake")
        self.publisher = FakePublisher(self.lake)
        self.publisher.rows_in_objects = []
        self.addCleanup(self.publisher.stop)

    def run_cli(self, *args, **env):
        done = subprocess.run(
            [sys.executable, str(SCRIPTS / "dlt_sync.py"), "run", f"{EXAMPLE}:shop", "--admin", self.publisher.base, "--api", self.publisher.base, *args],
            env=inherited_env(HOME=self.tmp.name, **env),
            capture_output=True,
            text=True,
            cwd=self.tmp.name,
        )
        return done.returncode, done.stdout, done.stderr

    def test_a_first_run_loads_what_the_source_holds_and_a_second_resumes_from_the_table(self):
        code, out, err = self.run_cli()
        self.assertEqual(code, 0, out + err)
        orders = [load for load in self.publisher.loads if load[1] == "orders"]
        self.assertEqual(len(orders), 1)  # eight ranges from 2000, one of them holding the ten rows
        index, low, high = re.search(r"range (\d+) (\S+) to (\S+): 10 rows", out).groups()  # which one depends on the clock, so the output names it
        self.assertLessEqual(low, "2025-01-01T09:00:00Z")
        self.assertLess("2025-01-01T09:00:00Z", high)
        self.assertTrue(orders[0][2].endswith(f":orders:r{index}"))
        self.assertEqual([rows for stream, rows in self.publisher.rows_in_objects if stream == "orders"], [[(True, 10)]])
        products = [load for load in self.publisher.loads if load[1] == "products"]
        self.assertEqual((products[0][3]["mode"], products[0][3]["maxDeletedRows"]), ("replace", dlt_sync.GUARD_FLOOR))
        self.assertTrue(all(sync == "shop" for sync, *_ in self.publisher.loads))
        self.assertEqual(self.publisher.sql, [])  # nothing to read before the tables exist
        staged = self.lake / dlt_sync.STAGING_DIR / "shop"
        self.assertEqual([p.name for p in staged.rglob("*") if p.is_file()], [dlt_sync.RUN_LOCK])  # the lock stays: removing it would let two runs hold one

        self.publisher.tables[("shop", "orders")] = {"columns": {"id": "BIGINT", "updated_at": "TIMESTAMP WITH TIME ZONE"}, "rows": 10, "cursor_max": "2025-01-01 09:00:00+00"}
        self.publisher.tables[("shop", "products")]["columns"] = {"sku": "VARCHAR"}
        self.publisher.loads.clear()
        self.publisher.rows_in_objects.clear()
        code, out, err = self.run_cli(SOURCES__SHOP__ORDER_COUNT="13")
        self.assertEqual(code, 0, out + err)
        orders = [rows for stream, rows in self.publisher.rows_in_objects if stream == "orders"]
        self.assertEqual(orders, [[(True, 5)]])  # from one hour before the boundary: the row at 08:00 and the one at 09:00 it read before, and the three new ones
        self.assertEqual(len(self.publisher.sql), 3)  # each stream's boundary and count at the start, and the replace's count again before its load
        self.assertIn('FROM "lake"."shop"."orders"', self.publisher.sql[0])

    def test_the_harness_drops_the_callers_own_source_settings_before_it_starts_the_cli(self):
        # `inherited_env` is under test here, not the product: `run` reads a caller's SOURCES__ variables, as the test above passes one.
        with unittest.mock.patch.dict(os.environ, {"SOURCES__SHOP__ORDER_COUNT": "13"}):
            code, out, err = self.run_cli()
        self.assertEqual(code, 0, out + err)
        self.assertEqual([rows for stream, rows in self.publisher.rows_in_objects if stream == "orders"], [[(True, 10)]])

    def test_a_connection_over_another_catalog_stops_the_run_before_anything_is_written(self):
        self.publisher.connection["ducklakeConnection"]["catalog"]["metadataSchema"] = "other_lake"
        code, out, err = self.run_cli()
        self.assertEqual(code, 1, out + err)
        self.assertIn("reads the catalog 'other_lake'", err)
        self.assertIn("fix: serve environment", err)
        self.assertEqual([(r[0], r[1]) for r in self.publisher.requests], [("GET", "/api/v0/environments/dlt-sync/connections/lake")])  # not even the catalog is read, let alone created
        self.assertFalse(self.lake.exists())

    def test_a_second_run_of_a_sync_is_refused_at_once_while_the_first_holds_its_lock(self):
        first = dlt_sync.lock_sync(self.publisher.data_path, "shop")
        try:
            code, out, err = self.run_cli()
            self.assertEqual(code, 1, out + err)
            self.assertIn("error: another run of sync shop is in progress", err)
            self.assertIn("fix: wait for it to finish, then run again", err)
            self.assertEqual([r for r in self.publisher.requests if r[0] in ("PUT", "DELETE")] + self.publisher.loads, [])
        finally:
            first.close()
        code, out, err = self.run_cli()
        self.assertEqual(code, 0, out + err)  # the lock goes with the run that held it

    def test_a_table_already_at_the_column_cap_refuses_a_run_that_adds_a_column(self):
        columns = {"id": "BIGINT", "updated_at": "TIMESTAMP WITH TIME ZONE", **{f"extra_{i}": "VARCHAR" for i in range(dlt_sync.MAX_COLUMNS - 2)}}
        self.publisher.tables[("shop", "orders")] = {"columns": columns, "rows": 10, "cursor_max": "2025-01-01 09:00:00+00"}
        code, out, err = self.run_cli("--streams", "orders")
        self.assertEqual(code, 1, out + err)
        self.assertIn(f"stream orders would have {dlt_sync.MAX_COLUMNS + 4} columns, over the limit of {dlt_sync.MAX_COLUMNS}", err + out)
        self.assertEqual(self.publisher.loads, [])

    def test_an_end_alone_resumes_from_the_table_rather_than_from_the_floor(self):
        self.publisher.tables[("shop", "orders")] = {"columns": {"id": "BIGINT", "updated_at": "TIMESTAMP WITH TIME ZONE"}, "rows": 10, "cursor_max": "2025-01-01 09:00:00+00"}
        code, out, err = self.run_cli("--streams", "orders", "--end", "2025-01-02T00:00:00Z")
        self.assertEqual(code, 0, out + err)
        self.assertIn("range 0 2025-01-01T08:00:00Z to 2025-01-02T00:00:00Z", out)
        self.assertEqual(len(self.publisher.loads), 1)  # one range, not eight from 2000

    def test_run_under_public_reaches_publisher_on_loopback(self):
        code, out, err = self.run_cli("--network", "public")
        self.assertEqual(code, 0, out + err)
        self.assertTrue(self.publisher.loads)

    def test_a_publisher_refusal_names_its_fix_and_the_exit_code_is_one(self):
        self.publisher.refuse[("orders", None)] = (422, {"reason": "LOAD_COLUMN_MISMATCH", "message": "boom", "detail": {"column": "total", "violation": "type_change", "tableType": "DOUBLE", "loadType": "VARCHAR"}})  # the range with the rows; the empty ones send nothing
        code, out, err = self.run_cli()
        self.assertEqual(code, 1)
        self.assertIn("`total` is DOUBLE in the table and VARCHAR in this run", err)
        self.assertIn("staged files kept in", err)
        self.assertEqual([load[1] for load in self.publisher.loads], ["products"])  # the other stream still ran

    def test_a_publisher_that_is_not_there_is_refused_with_how_to_start_it(self):
        self.publisher.stop()
        code, out, err = self.run_cli()
        self.assertEqual(code, 1)
        self.assertIn("not reachable", err)

    def test_dlt_secrets_find_the_source_functions_secrets_in_dlts_config(self):
        source = Path(self.tmp.name, "vault_source.py")
        source.write_text("import dlt\nfrom dlt.common.typing import TSecretStrValue\n\n@dlt.source\ndef vault(token: str = dlt.secrets.value, typed: TSecretStrValue = dlt.config.value, count: int = 3):\n    return []\n")
        spec = importlib.util.spec_from_file_location("vault_source", source)
        module = importlib.util.module_from_spec(spec)
        sys.modules["vault_source"] = module  # dlt reads the module a source is declared in
        self.addCleanup(sys.modules.pop, "vault_source", None)
        spec.loader.exec_module(module)
        with unittest.mock.patch.dict(os.environ, {"SOURCES__VAULT__TOKEN": "TOKEN-VALUE", "SOURCES__VAULT__TYPED": "TYPED-VALUE", "SOURCES__VAULT__COUNT": "9"}):
            found = dlt_sync.dlt_secrets(module, "vault")
        self.assertEqual(found, {"token": "TOKEN-VALUE", "typed": "TYPED-VALUE"})  # a secret-typed hint is one whatever its default; a setting is not
        self.assertEqual(dlt_sync.scrub("a TOKEN-VALUE b TYPED-VALUE c 9", found.values()), "a *** b *** c 9")


if __name__ == "__main__":
    unittest.main()
